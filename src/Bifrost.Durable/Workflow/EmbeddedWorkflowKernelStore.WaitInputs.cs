// =============================================================================
// <copyright file="EmbeddedWorkflowKernelStore.WaitInputs.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// The inputs of waiting kernel runs on the embedded host: a signal, a signal timeout, an approval decision, an approval
/// timeout, a sleep that is due, and a run-ready row. Each one reads a snapshot, decides with no transaction open, and
/// applies the decision with <c>apply_wait_inputs_v1</c>.
/// </summary>
internal static partial class EmbeddedWorkflowKernelStore
{
    internal static Task<bool> ReplaceWakeAsync(
        WorkflowTransactions transactions, WorkflowRunIdentity run, Guid cursor, Guid token, string kind, CancellationToken cancellationToken) =>
        transactions.ExecuteScopedAsync(ExecutionTransaction.Resume, token, null, new RecoveryScope(run.Tenant, run.Scope),
            async (context, ct) =>
            {
                await using var command = new NpgsqlCommand(
                    "SELECT bifrost_server.replace_wake_v1($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)",
                    context.Transaction.Connection, context.Transaction);
                command.Parameters.AddWithValue(transactions.DocumentStore.Options.DatabaseSchemaName);
                command.Parameters.AddWithValue(run.Tenant);
                command.Parameters.AddWithValue(run.Workflow.Name);
                command.Parameters.AddWithValue(run.Workflow.Version);
                command.Parameters.AddWithValue(run.Scope);
                command.Parameters.AddWithValue(run.Generation);
                command.Parameters.AddWithValue(run.GraphDigest);
                command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Text, (object?)run.ActivationId ?? DBNull.Value);
                command.Parameters.AddWithValue(kind);
                command.Parameters.AddWithValue(cursor);
                command.Parameters.AddWithValue(token);
                return await command.ExecuteScalarAsync(ct) is true;
            }, cancellationToken);

    private static Task StageChildNotificationAsync(
        WorkflowTransactionContext context, WorkflowRunIdentity child, Guid call, CancellationToken token) =>
        StageChildNotificationAsync(context, child.Tenant, child.Scope, child.Generation, call, token);

    private static async Task StageChildNotificationAsync(
        WorkflowTransactionContext context, string tenant, string scope, long generation, Guid call, CancellationToken token)
    {
        WorkflowRunIdentity parent;
        await using (var command = new NpgsqlCommand(
            """
            SELECT r.scope, r.generation, r.workflow_name, r.workflow_version, r.graph_digest, r.deployment_id
            FROM bifrost_server.workflow_child_link AS l
            JOIN bifrost_server.workflow_run AS r ON r.run_id=l.parent_run_id AND r.generation=l.parent_generation
                AND r.service_schema=l.service_schema
            WHERE l.call_id=$1 AND l.parent_tenant=$2 AND l.child_scope=$3 AND l.child_generation=$4
                AND l.service_schema=$5 AND l.terminal_outcome IS NOT NULL AND l.consumed_by_wait_id IS NULL
            """, context.Transaction.Connection, context.Transaction))
        {
            command.Parameters.AddWithValue(call);
            command.Parameters.AddWithValue(tenant);
            command.Parameters.AddWithValue(scope);
            command.Parameters.AddWithValue(generation);
            command.Parameters.AddWithValue(context.Documents.DocumentStore.SchemaName);
            await using var reader = await command.ExecuteReaderAsync(token);
            if (!await reader.ReadAsync(token))
            {
                return;
            }

            parent = new WorkflowRunIdentity(tenant, reader.GetString(0), reader.GetInt64(1),
                new VersionedKey(reader.GetString(2), reader.GetInt32(3)), reader.GetString(4)) { ActivationId = reader.GetString(5) };
        }

        await context.SendTracedAsync(new DurableChildOutcomeMessage(parent, call));
    }

    internal static async Task<ContinuationDisposition> ResumeChildAsync(
        WorkflowTransactions transactions, WorkflowActivationCatalog activations, DurableDispatchRoutes routes,
        DurableChildOutcomeMessage message, CancellationToken cancellationToken)
    {
        var parent = message.Parent;
        var view = await ReaderKernelFor(transactions).ReadRunSnapshotAsync(KeyOf(parent), null, cancellationToken);
        if (view is null || view.GraphDigest != parent.GraphDigest ||
            (parent.ActivationId is not null && view.DeploymentId != parent.ActivationId))
        {
            return ContinuationDisposition.Reconcile;
        }

        if (view.Generation.Value > parent.Generation)
        {
            return ContinuationDisposition.Superseded;
        }

        if (view.Status == "Waiting" && view.VisitKind == WorkflowKernel.WaitKindChildren && view.Visit == message.CallId &&
            !view.Children.Any(child => child.Call.Value == message.CallId && child.Outcome is not null))
        {
            return ContinuationDisposition.Reconcile;
        }

        if (view.Generation.Value != parent.Generation || view.Status != "Waiting" ||
            view.VisitKind != WorkflowKernel.WaitKindChildren ||
            !view.Children.Any(child => child.Call.Value == message.CallId && child.Outcome is not null))
        {
            return ContinuationDisposition.Ignored;
        }

        var identity = parent with { ActivationId = view.DeploymentId };
        var host = KernelWaitHost.For(transactions, activations, routes, identity);
        var run = new WorkflowKernel.Run(parent.Workflow.Name, parent.Workflow.Version, parent.Scope,
            view.DeploymentId, view.GraphDigest, parent.Generation);
        if (host.Service is { ManualDispatch: true } && PlanKernelParentWakeOrReview(host, identity, view) is
            KernelParentWake.Input or KernelParentWake.Refill)
        {
            return await transactions.ExecuteScopedAsync(ExecutionTransaction.Resume, message.CallId, null,
                new RecoveryScope(parent.Tenant, parent.Scope), async (context, ct) =>
                {
                    var bound = KernelWaitHost.For(transactions, activations, routes, identity, context.Transaction);
                    for (int attempt = 0; attempt < 2; attempt++)
                    {
                        var snapshot = attempt == 0 ? view : await bound.Kernel.ReadRunSnapshotAsync(KeyOf(parent), context.Transaction, ct);
                        if (snapshot is not { Status: "Waiting", VisitKind: WorkflowKernel.WaitKindChildren } ||
                            snapshot.Generation.Value != identity.Generation || snapshot.DeploymentId != identity.ActivationId ||
                            !snapshot.Children.Any(child => child.Call.Value == message.CallId && child.Outcome is not null))
                        {
                            break;
                        }

                        KernelAppliedTransitionOutcome applied;
                        KernelCompositionPlan.Start? children = null;
                        switch (PlanKernelParentWakeOrReview(bound, identity, snapshot))
                        {
                            case KernelParentWake.Input input:
                                if (transactions.RecoveryEnabled && input.Transition.TargetPool is { } pool &&
                                    bound.Service!.TryGetPoolKernel(pool, out var target))
                                {
                                    await new PostgresAllocator().ConfigureWorkflowPoolAsync(context.Transaction, pool,
                                        target.ConfiguredPendingLimits, target.ConfiguredAllocationLimits, ct);
                                }

                                var result = await ApplyKernelInputAsync(bound, parent.Tenant, run, input.Wake, snapshot.Revision,
                                    snapshot.OriginJson, input.Transition, ct);
                                if (result.Commit is not { } commit)
                                {
                                    continue;
                                }

                                applied = commit.Applied;
                                children = commit.Children;
                                if (commit.Wake is not null)
                                {
                                    WorkflowTransactions.RegisterPostCommitFlushHandle(context, commit.Wake);
                                }

                                break;
                            case KernelParentWake.Refill refill:
                                children = refill.Start;
                                applied = await StartKernelChildrenAsync(bound.Kernel, bound.DataSource, bound.ServiceSchema, bound.Pool,
                                    parent.Tenant, run, snapshot.Revision, null, children, context.Transaction, ct, carriers: bound.Service);
                                if (!applied.Applied)
                                {
                                    continue;
                                }

                                break;
                            default:
                                return ContinuationDisposition.Ignored;
                        }

                        await context.ObserveWriteAsync("workflow-child-continuation", ct);
                        await StageManualAdmissionsAsync(context, transactions, applied, children, ct);
                        WorkflowTransactions.RegisterPostCommitFlushHandle(context, new CommittedKernelWake(transactions, applied));
                        return ContinuationDisposition.Selected;
                    }

                    return ContinuationDisposition.Ignored;
                }, cancellationToken);
        }

        return await ApplyKernelParentWakeAsync(host, parent.Tenant, run, identity, view, cancellationToken)
            ? ContinuationDisposition.Selected
            : ContinuationDisposition.Ignored;
    }

    internal static async Task<bool> IsQuiescingArmAsync(
        NpgsqlTransaction tx, WorkflowRunIdentity arm, CancellationToken token)
    {
        if (!TryParseForkArmScope(arm.Scope, out var scope, out var barrier, out _))
        {
            return false;
        }

        await using var cmd = new NpgsqlCommand(
            """
            WITH parent AS MATERIALIZED (
                SELECT run_id, generation, revision FROM bifrost_server.workflow_run
                WHERE tenant=$2 AND scope=$3 AND workflow_name=$4 AND workflow_version=$5 AND status='Waiting'
                FOR NO KEY UPDATE
            )
            SELECT b.quiescing FROM parent AS p
            JOIN bifrost_server.workflow_join_barrier AS b
              ON b.parent_run_id=p.run_id AND b.generation=p.generation AND b.parent_revision=p.revision
            WHERE b.barrier_id=$1 AND NOT b.joined
            FOR NO KEY UPDATE OF b
            """, tx.Connection, tx);
        cmd.Parameters.AddWithValue(barrier);
        cmd.Parameters.AddWithValue(arm.Tenant);
        cmd.Parameters.AddWithValue(scope);
        cmd.Parameters.AddWithValue(arm.Workflow.Name);
        cmd.Parameters.AddWithValue(arm.Workflow.Version);
        return await cmd.ExecuteScalarAsync(token) is true;
    }

    private static async Task<KernelAppliedTransitionOutcome?> TryJoinManualForkAsync(
        WorkflowTransactionContext context, WorkflowTransactions transactions, WorkflowActivationCatalog activations,
        DurableDispatchRoutes routes, WorkflowRunIdentity arm, OutcomeNotification notice, CancellationToken token)
    {
        if (!TryParseForkArmScope(arm.Scope, out var scope, out var barrier, out _))
        {
            return null;
        }

        var parent = arm with { Scope = scope };
        var host = KernelWaitHost.For(transactions, activations, routes, parent, context.Transaction);
        var view = await host.Kernel.ReadRunSnapshotAsync(KeyOf(parent), context.Transaction, token);
        if (view is not { Status: "Waiting", VisitKind: WorkflowKernel.WaitKindFork } ||
            view.Visit != barrier || view.DeploymentId != arm.ActivationId ||
            view.GraphDigest != arm.GraphDigest)
        {
            return null;
        }

        parent = parent with { Generation = view.Generation.Value };
        await context.EnlistChildScopeAsync(new RecoveryScope(parent.Tenant, parent.Scope), barrier, token);
        var run = new WorkflowKernel.Run(parent.Workflow.Name, parent.Workflow.Version, parent.Scope,
            view.DeploymentId, view.GraphDigest, parent.Generation);
        var wake = PlanKernelParentWakeOrReview(host, parent, view);
        if (wake is KernelParentWake.Rollback rollback)
        {
            var applied = await ApplyParentRollbackAsync(host, parent.Tenant, run, parent, view, rollback, token);
            if (applied is not { Applied: true })
            {
                throw new InvalidOperationException("The last fork arm and the parent rollback must commit together.");
            }

            await StageManualAdmissionsAsync(context, transactions, applied, null, token);
            WorkflowTransactions.RegisterPostCommitFlushHandle(context, new CommittedKernelWake(transactions, applied));
            return applied;
        }

        if (wake is not KernelParentWake.Input input)
        {
            if (view.VisitStatus == "Pending" && view.Ledger.Any(static entry => !entry.RolledBack) &&
                view.Arms.Any(static settled => OutcomeEdge(settled.Outcome) == EdgeKind.Failure))
            {
                var tx = context.Transaction;
                var runId = DurableWorkflowRunReader.Key(parent);
                await using var cmd = new NpgsqlCommand(
                    """
                    UPDATE bifrost_server.workflow_join_barrier
                    SET quiescing = true
                    WHERE barrier_id = $1 AND parent_run_id = $2 AND parent_revision = $3 AND generation = $4
                      AND NOT joined AND NOT quiescing AND remaining_arms > 0 AND failed_reason IS NOT NULL
                    """, tx.Connection, tx);
                cmd.Parameters.AddWithValue(barrier);
                cmd.Parameters.AddWithValue(runId);
                cmd.Parameters.AddWithValue(view.Revision);
                cmd.Parameters.AddWithValue(parent.Generation);
                if (await cmd.ExecuteNonQueryAsync(token) == 1)
                {
                    await UpsertKernelRollbackRowInTxAsync(tx.Connection!, tx, host.ServiceSchema, runId, parent,
                        Guid.CreateVersion7(), null, "unhandled-fork-arm-failure", "Failed", barrier, null, null, 0, false, token);
                }
            }

            return null;
        }

        var arrival = input.Transition.IsSettled ? input.Transition.WithTerminalDispatch(notice) : input.Transition;
        var result = await ApplyKernelInputAsync(host, parent.Tenant, run, input.Wake, view.Revision, view.OriginJson,
            arrival, token, waitForLock: false);
        if (result.Commit is not { } commit)
        {
            return null;
        }

        await StageManualAdmissionsAsync(context, transactions, commit.Applied, commit.Children, token);
        if (commit.Wake is not null)
        {
            WorkflowTransactions.RegisterPostCommitFlushHandle(context, commit.Wake);
        }

        WorkflowTransactions.RegisterPostCommitFlushHandle(context, new CommittedKernelWake(transactions, commit.Applied));
        return commit.Applied;
    }

    private static Task<KernelInputOutcome> ApplyManualWaitAsync(
        WorkflowTransactions transactions, KernelWaitHost host, WorkflowRunIdentity identity, WorkflowKernel.Run run,
        WorkflowKernel.RunSnapshot view, WorkflowKernel.WaitInput input, DurableCoordinator.EmbeddedKernelTransition transition,
        string write, CancellationToken cancellationToken) =>
        transactions.ExecuteScopedAsync(ExecutionTransaction.Resume, view.Visit!.Value, null,
            new RecoveryScope(identity.Tenant, identity.Scope),
            (context, token) => ApplyManualWaitInScopeAsync(context, transactions, host, identity, run, view, input, transition, write, token),
            cancellationToken);

    private static async Task<KernelInputOutcome> ApplyManualWaitInScopeAsync(
        WorkflowTransactionContext context, WorkflowTransactions transactions, KernelWaitHost host,
        WorkflowRunIdentity identity, WorkflowKernel.Run run, WorkflowKernel.RunSnapshot view,
        WorkflowKernel.WaitInput input, DurableCoordinator.EmbeddedKernelTransition transition,
        string write, CancellationToken token)
    {
        var bound = KernelWaitHost.For(transactions, host.Activations, host.Routes, identity, context.Transaction);
        var result = await ApplyKernelInputAsync(bound, identity.Tenant, run, input,
            view.Revision, view.OriginJson, transition, token);
        if (result.Commit is { } commit)
        {
            await context.ObserveWriteAsync(write, token);
            if (transition.IsSettled && TryExtractChildCallId(identity.Scope) is { } call)
            {
                await StageChildNotificationAsync(context, identity, call, token);
            }

            await StageManualAdmissionsAsync(context, transactions, commit.Applied, commit.Children, token);
            if (commit.Children is { } children)
            {
                foreach (var wake in children.Wakes)
                {
                    WorkflowTransactions.RegisterPostCommitFlushHandle(context, wake);
                }
            }
        }

        return result;
    }

    internal static async Task<DurableSleepResult> WakeSleepAsync(
        WorkflowTransactions transactions, WorkflowActivationCatalog activations, DurableDispatchRoutes routes,
        DurableSleepWake message, CancellationToken cancellationToken)
    {
        var run = message.Run;
        var key = KeyOf(run);
        var view = await ReaderKernelFor(transactions).ReadRunSnapshotAsync(key, null, cancellationToken);
        if (view is null || view.Generation.Value != run.Generation || view.GraphDigest != run.GraphDigest ||
            (run.ActivationId is not null && run.ActivationId != view.DeploymentId))
        {
            return new(null);
        }

        var pinned = run with { ActivationId = view.DeploymentId };
        var host = KernelWaitHost.For(transactions, activations, routes, pinned);
        var kernelRun = new WorkflowKernel.Run(run.Workflow.Name, run.Workflow.Version, run.Scope, view.DeploymentId, view.GraphDigest, run.Generation);
        if (view.VisitKind == WorkflowKernel.WaitKindSleep && view.Visit == message.CursorId &&
            view.VisitWakeToken == message.WakeToken && view.VisitDeadline > view.Now)
        {
            if (await ReplaceWakeAsync(transactions, pinned, message.CursorId, message.WakeToken, "early-sleep", cancellationToken))
            {
                return new(null);
            }
        }

        if (view is { Status: "Waiting", VisitKind: WorkflowKernel.WaitKindSleep, Node: not null, StateJson: not null } &&
            view.Visit == message.CursorId && view.VisitWakeToken == message.WakeToken && view.VisitDeadline <= view.Now)
        {
            var due = new WorkflowKernel.DueSleepCursor(
                run.Tenant, kernelRun, message.CursorId, view.Revision, view.Node, null, view.StateJson, view.LoopsJson ?? "{}",
                view.StagedJson, view.OriginJson, WorkflowKernel.QueueKindSleepWake);
            var transition = DurableCoordinator.PlanEmbeddedKernelSleepWake(activations, routes, due, view.Now);
            if (transition is not null)
            {
                var input = WorkflowKernel.WaitInput.Timer(key, WorkflowKernel.TimerInput.Sleep,
                    WorkflowKernel.VisitId.From(message.CursorId), WorkflowKernel.WakeToken.From(message.WakeToken));
                var outcome = host.Service is { ManualDispatch: true }
                    ? await ApplyManualWaitAsync(transactions, host, pinned, kernelRun, view, input, transition, "sleep-completed", cancellationToken)
                    : await ApplyKernelInputAsync(host, run.Tenant, kernelRun, input, view.Revision, view.OriginJson, transition, cancellationToken);
                if (outcome.Applied)
                {
                    await CompleteKernelWaitCommitAsync(host, run.Tenant, kernelRun, outcome, cancellationToken);
                }
            }
        }

        WorkflowSleepDocument receipt;
        await using (var command = host.DataSource.CreateCommand(
            """
            SELECT node_key, opened_at, due_at, resolved_at, successor_invocation
            FROM bifrost_server.workflow_timer
            WHERE service_schema = $1 AND tenant = $2 AND workflow_name = $3 AND workflow_version = $4
                AND scope = $5 AND generation = $6 AND timer_id = $7 AND wake_token = $8 AND status = 'Fired'
            """))
        {
            command.Parameters.AddWithValue(host.ServiceSchema);
            command.Parameters.AddWithValue(run.Tenant);
            command.Parameters.AddWithValue(run.Workflow.Name);
            command.Parameters.AddWithValue(run.Workflow.Version);
            command.Parameters.AddWithValue(run.Scope);
            command.Parameters.AddWithValue(run.Generation);
            command.Parameters.AddWithValue(message.CursorId);
            command.Parameters.AddWithValue(message.WakeToken);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return new(null);
            }

            var opened = await reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
            var dueAt = await reader.GetFieldValueAsync<DateTimeOffset>(2, cancellationToken);
            var completed = await reader.GetFieldValueAsync<DateTimeOffset>(3, cancellationToken);
            var origin = view.OriginJson is { } json
                ? JsonSerializer.Deserialize(json, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin)
                : null;
            receipt = new WorkflowSleepDocument(message.CursorId, pinned, reader.GetString(0), opened, dueAt - opened, dueAt,
                message.WakeToken, completed >= origin?.ExecutionDeadline ? DurableSleepOutcome.Expired : DurableSleepOutcome.Completed, completed)
            {
                SuccessorInvocation = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetGuid(4),
            };
        }

        return new(receipt, receipt.SuccessorInvocation is { } successor
            ? await ReconstructKernelIntentAsync(host, run.Tenant, successor, cancellationToken)
            : null);
    }

    /// <summary>Delivers a signal in the transaction of a caller. The caller owns the commit.</summary>
    /// <returns>Null when the PostgreSQL kernel does not own the run. If not, the result and the work after the commit of the caller.</returns>
    /// <remarks>
    /// The snapshot read takes no lock, and the decision runs before the kernel call. The call itself runs in a
    /// savepoint of the caller, passes no reserved slot, and so locks no pool row: an open caller transaction delays no
    /// start in the pool. Its run lock lasts until the caller commits. A deadlock comes back as SQLSTATE 40P01, which
    /// means: roll back and retry the transaction.
    /// </remarks>
    internal static async Task<(DurableSignalDeliveryResult Result, CallerTransactionCommit Commit)?> TryDeliverKernelSignalInCallerTransactionAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        NpgsqlTransaction transaction,
        WorkflowRunIdentity run,
        WorkflowSignal signal,
        JsonElement payload,
        string? actor,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(transactions.DataSource, transaction.Connection!, transaction, cancellationToken))
        {
            return null;
        }

        var delivered = await DeliverKernelSignalCoreAsync(
            transactions, activations, routes, transaction, run, signal, payload, actor, callbackCursor: null, cancellationToken);
        if (delivered is not { } done)
        {
            return null;
        }

        var commit = done.Applied is { Commit: not null } applied
            ? new CallerTransactionCommit(() => CompleteKernelWaitCommitAsync(done.Host, run.Tenant, done.Run, applied, CancellationToken.None))
            : CallerTransactionCommit.None;
        return (done.Result, commit);
    }

    /// <summary>Reads the unexpired signal wait of a kernel-owned run from a snapshot. The read takes no lock.</summary>
    /// <returns>Null when the PostgreSQL kernel does not own the run. Otherwise the open cursor, if any.</returns>
    internal static async Task<KernelCallbackCursor?> TryFindKernelCallbackCursorAsync(
        WorkflowTransactions transactions,
        WorkflowRunIdentity run,
        string signalName,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(transactions.DataSource, cancellationToken))
        {
            return null;
        }

        var view = await ReaderKernelFor(transactions).ReadRunSnapshotAsync(KeyOf(run), null, cancellationToken);
        if (view is null)
        {
            return null;
        }

        bool open = view.Generation.Value == run.Generation
            && view.Status == "Waiting"
            && view.VisitKind == WorkflowKernel.WaitKindSignal
            && view.VisitStatus == "Pending"
            && StringComparer.Ordinal.Equals(view.VisitName, signalName)
            && StringComparer.Ordinal.Equals(view.GraphDigest, run.GraphDigest)
            && (run.ActivationId is null || StringComparer.Ordinal.Equals(run.ActivationId, view.DeploymentId))
            && (view.VisitDeadline is not { } deadline || view.Now < deadline);
        return new KernelCallbackCursor(open ? view.Visit : null);
    }

    internal sealed record KernelCallbackCursor(Guid? Cursor);

    /// <summary>Delivers a signal to a kernel-owned run in two exchanges: the snapshot read and the kernel call.</summary>
    /// <returns>Null when the PostgreSQL kernel does not own the run.</returns>
    internal static async Task<DurableSignalDeliveryResult?> TryDeliverKernelSignalAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowRunIdentity run,
        WorkflowSignal signal,
        JsonElement payload,
        string? actor,
        CancellationToken cancellationToken,
        Guid? callbackCursor = null)
    {
        if (!await IsWorkflowSchemaPresentAsync(transactions.DataSource, cancellationToken))
        {
            return null;
        }

        var delivered = await DeliverKernelSignalCoreAsync(
            transactions, activations, routes, null, run, signal, payload, actor, callbackCursor, cancellationToken);
        if (delivered is not { } done)
        {
            return null;
        }

        if (done.Applied is { } applied)
        {
            await CompleteKernelWaitCommitAsync(done.Host, run.Tenant, done.Run, applied, cancellationToken);
        }

        return done.Result;
    }

    /// <summary>
    /// The signal protocol of DR-7 for one delivery. A signal is sent first with no proposal, because the host does not
    /// know if the run waits: a run that does not wait buffers it in that one exchange, and a run that waits answers
    /// <c>WaitingForDecision</c> with a snapshot. The host checks the payload against the pinned workflow, decides from that
    /// snapshot, and applies the decision with the revision of the snapshot.
    /// </summary>
    /// <remarks>
    /// The first send needs the pinned program on this host, so that the host can check the declared signal and its schema
    /// before anything is stored. When the identity names no activation that the host holds, the host reads a snapshot
    /// first, as a callback does. A <c>Stale</c> answer is a lost race: the host decides again from the snapshot of the
    /// answer. After three lost races it asks the function to store the signal with its wake in one commit. A callback
    /// names one wait: it never buffers, and it never reaches a replaced or expired cursor. A repeated identity with other
    /// content is a conflict.
    /// </remarks>
    private static async Task<(DurableSignalDeliveryResult Result, KernelInputOutcome? Applied, WorkflowKernel.Run Run, KernelWaitHost Host)?> DeliverKernelSignalCoreAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        NpgsqlTransaction? callerTransaction,
        WorkflowRunIdentity run,
        WorkflowSignal signal,
        JsonElement payload,
        string? actor,
        Guid? callbackCursor,
        CancellationToken cancellationToken)
    {
        var key = KeyOf(run);
        string payloadJson = payload.GetRawText();
        var input = WorkflowKernel.WaitInput.Signal(
            key,
            WorkflowKernel.SignalDeliveryId.From(signal.DeliveryKey),
            signal.Name,
            payloadJson,
            WorkflowKernel.SignalFingerprint.From(CanonicalJsonDigest.ComputeHex(payload)),
            WorkflowKernel.RunGeneration.From(run.Generation),
            signal.PayloadSchema,
            actor,
            adapterDigest: null);
        WorkflowKernel.RunSnapshot? view;
        if (callbackCursor is null && transactions.EmbeddedKernel is not { ManualDispatch: true }
            && DurableCoordinator.TryValidateKernelSignalContract(activations, run, signal.Name, signal.PayloadSchema, payload))
        {
            var early = await SendEarlyKernelSignalAsync(transactions, activations, routes, callerTransaction, run, signal, input, actor, cancellationToken);
            if (early.Done is { } finished)
            {
                return finished;
            }

            if (early.Waiting is null)
            {
                return null;
            }

            view = early.Waiting;
        }
        else
        {
            view = await ReaderKernelFor(transactions).ReadRunSnapshotAsync(key, callerTransaction, cancellationToken);
        }

        if (view is null)
        {
            return null;
        }

        var pinnedRun = run with { ActivationId = view.DeploymentId };
        var host = KernelWaitHost.For(transactions, activations, routes, pinnedRun, callerTransaction);
        var kernelRun = new WorkflowKernel.Run(run.Workflow.Name, run.Workflow.Version, run.Scope, view.DeploymentId, view.GraphDigest, run.Generation);
        var ignored = (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Ignored), (KernelInputOutcome?)null, kernelRun, host);
        if ((run.ActivationId is not null && !StringComparer.Ordinal.Equals(run.ActivationId, view.DeploymentId))
            || !StringComparer.Ordinal.Equals(run.GraphDigest, view.GraphDigest))
        {
            return ignored;
        }

        bool validated = false;
        bool readView = true;
        int lostRaces = 0;
        for (int attempt = 0; attempt < WaitInputAttemptLimit; attempt++)
        {
            bool live = view.Generation.Value == run.Generation
                && view.Status is "Running" or "Waiting"
                && view.Node is not null
                && view.StateJson is not null;
            JsonElement state = live ? ParseState(view.StateJson) : default;
            if (live && !validated)
            {
                if (host.Service is not { ManualDispatch: true } ||
                    !await HasBufferedDeliveryAsync(host, pinnedRun, signal, payload, cancellationToken))
                {
                    DurableCoordinator.ValidateKernelSignalDelivery(
                        host.Activations, pinnedRun, view.OriginJson, state, signal.Name, signal.PayloadSchema, payload, view.Now);
                }

                validated = true;
            }

            bool waits = live
                && view.Status == "Waiting"
                && view.VisitKind == WorkflowKernel.WaitKindSignal
                && view.Visit is not null
                && StringComparer.Ordinal.Equals(view.VisitName, signal.Name)
                && (view.NextSignal is null || view.NextSignal.Delivery.Value == signal.DeliveryKey)
                && (view.VisitDeadline is not { } deadline || view.Now < deadline);
            if (callbackCursor is { } named && (!waits || view.Visit != named))
            {
                return await FindCallbackDuplicateAsync(host, named, signal, actor, cancellationToken) is { } repeated
                    ? (repeated, null, kernelRun, host)
                    : ignored;
            }

            KernelInputOutcome outcome;
            if (waits && lostRaces < WorkflowKernel.SignalLostRaceLimit)
            {
                var transition = DurableCoordinator.PlanEmbeddedKernelSignalConsumed(
                    host.Activations, host.Routes, pinnedRun, view.Revision, view.Node!, state, ParseLoops(view.LoopsJson), view.OriginJson, payload, view.Now,
                    signal.DeliveryKey);
                if (transition is null)
                {
                    return ignored;
                }

                outcome = callerTransaction is null && host.Service is { ManualDispatch: true }
                    ? await ApplyManualWaitAsync(transactions, host, pinnedRun, kernelRun, view, input, transition, "signal-delivery", cancellationToken)
                    : await ApplyKernelInputAsync(host, run.Tenant, kernelRun, input, view.Revision, view.OriginJson, transition, cancellationToken);
            }
            else
            {
                var send = lostRaces >= WorkflowKernel.SignalLostRaceLimit ? input.StoreRequest() : input;
                var result = (await host.Kernel.ApplyWaitInputsAsync([send], host.Options(host.Pool), cancellationToken))[0];
                outcome = new KernelInputOutcome(result.Code, result, null, null, null);
            }

            switch (outcome.Code)
            {
                case WorkflowKernel.WaitInputCode.Applied when outcome.Transition?.Failure is not null:
                    return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Buffered), outcome, kernelRun, host);

                case WorkflowKernel.WaitInputCode.Applied:
                {
                    Guid cursorId = view.Visit!.Value;
                    DateTimeOffset at = outcome.AppliedAt ?? view.Now;
                    var receipt = readView
                        ? new WorkflowSignalCursorDocument(
                            cursorId, pinnedRun, view.Node!, signal.Name, signal.PayloadSchema, view.UpdatedAt, view.VisitDeadline, view.VisitWakeToken,
                            DurableSignalOutcome.Signaled, signal.DeliveryKey, actor, at)
                        {
                            SuccessorInvocation = outcome.Transition?.NextIntent?.InvocationId,
                        }
                        : await LoadKernelSignalCursorAsync(host, cursorId, cancellationToken);
                    return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Consumed, receipt, outcome.Transition?.NextIntent), outcome, kernelRun, host);
                }

                case WorkflowKernel.WaitInputCode.Buffered:
                    return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Buffered), null, kernelRun, host);

                case WorkflowKernel.WaitInputCode.Duplicate:
                {
                    var receipt = outcome.Result!.Facts.Visit is { } consumedBy
                        ? await LoadKernelSignalCursorAsync(host, consumedBy.Value, cancellationToken)
                        : null;
                    var intent = receipt?.SuccessorInvocation is { } successor
                        ? await ReconstructKernelIntentAsync(host, run.Tenant, successor, cancellationToken)
                        : null;
                    return (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Duplicate, receipt, intent), null, kernelRun, host);
                }

                case WorkflowKernel.WaitInputCode.Conflict:
                    throw new InvalidOperationException(SignalPayloadConflictMessage);

                case WorkflowKernel.WaitInputCode.Stale:
                case WorkflowKernel.WaitInputCode.WaitingForDecision:
                case WorkflowKernel.WaitInputCode.Expired:
                {
                    if (outcome.Code != WorkflowKernel.WaitInputCode.WaitingForDecision)
                    {
                        lostRaces = outcome.Code == WorkflowKernel.WaitInputCode.Expired ? WorkflowKernel.SignalLostRaceLimit : lostRaces + 1;
                    }

                    var fresh = outcome.Result!.Match<WorkflowKernel.WaitSnapshot?>(
                        applied: static _ => null,
                        duplicate: static _ => null,
                        decidedNotAdvanced: static _ => null,
                        buffered: static _ => null,
                        waitingForDecision: static snapshot => snapshot,
                        stale: static snapshot => snapshot,
                        busy: static _ => null,
                        conflict: static _ => null,
                        forbidden: static _ => null,
                        notFound: static _ => null,
                        superseded: static _ => null,
                        terminal: static _ => null,
                        expired: static _ => null,
                        notDue: static _ => null,
                        invalid: static _ => null);
                    if (fresh is null)
                    {
                        var again = await host.Kernel.ReadRunSnapshotAsync(key, host.CallerTransaction, cancellationToken);
                        if (again is null)
                        {
                            return ignored;
                        }

                        view = again;
                        readView = true;
                    }
                    else
                    {
                        view = SignalViewOf(view.UpdatedAt, fresh, signal.Name);
                        readView = fresh.VisitOpenedAt is not null;
                    }

                    continue;
                }

                case WorkflowKernel.WaitInputCode.DecidedNotAdvanced:
                case WorkflowKernel.WaitInputCode.Busy:
                case WorkflowKernel.WaitInputCode.Forbidden:
                case WorkflowKernel.WaitInputCode.NotFound:
                case WorkflowKernel.WaitInputCode.Superseded:
                case WorkflowKernel.WaitInputCode.Terminal:
                case WorkflowKernel.WaitInputCode.NotDue:
                case WorkflowKernel.WaitInputCode.Invalid:
                    return ignored;

                default:
                    throw new InvalidOperationException("The store returned a wait input code outside its closed set.");
            }
        }

        return ignored;
    }

    /// <summary>
    /// Sends a signal with no proposal, the first exchange of DR-7 when the host holds the pinned program. A run that does
    /// not wait for the signal stores it, and the delivery ends in this exchange. A run that waits for it returns a
    /// snapshot, and the caller decides from that snapshot. The send goes through the reader kernel of the snapshot read
    /// that it replaces, on the data source of the caller.
    /// </summary>
    /// <returns>
    /// <c>Done</c> when the delivery has its result. <c>Waiting</c> when the run waits for the signal. Both null when the
    /// PostgreSQL kernel does not own the run.
    /// </returns>
    private static async Task<((DurableSignalDeliveryResult Result, KernelInputOutcome? Applied, WorkflowKernel.Run Run, KernelWaitHost Host)? Done, WorkflowKernel.RunSnapshot? Waiting)> SendEarlyKernelSignalAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        NpgsqlTransaction? callerTransaction,
        WorkflowRunIdentity run,
        WorkflowSignal signal,
        WorkflowKernel.WaitInput input,
        string? actor,
        CancellationToken cancellationToken)
    {
        var host = KernelWaitHost.For(transactions, activations, routes, run, callerTransaction);
        var kernelRun = new WorkflowKernel.Run(run.Workflow.Name, run.Workflow.Version, run.Scope, run.ActivationId ?? string.Empty, run.GraphDigest, run.Generation);
        var ignored = (new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Ignored), (KernelInputOutcome?)null, kernelRun, host);
        var result = (await ReaderKernelFor(transactions).ApplyWaitInputsAsync([input], host.Options(host.Pool), cancellationToken))[0];
        switch (result.Code)
        {
            case WorkflowKernel.WaitInputCode.NotFound:
                return (null, null);

            case WorkflowKernel.WaitInputCode.Buffered:
                return ((new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Buffered), null, kernelRun, host), null);

            case WorkflowKernel.WaitInputCode.Duplicate:
            {
                var receipt = result.Facts.Visit is { } consumedBy
                    ? await LoadKernelSignalCursorAsync(host, consumedBy.Value, cancellationToken)
                    : null;
                var intent = receipt?.SuccessorInvocation is { } successor
                    ? await ReconstructKernelIntentAsync(host, run.Tenant, successor, cancellationToken)
                    : null;
                return ((new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Duplicate, receipt, intent), null, kernelRun, host), null);
            }

            case WorkflowKernel.WaitInputCode.Conflict:
                throw new InvalidOperationException(SignalPayloadConflictMessage);

            case WorkflowKernel.WaitInputCode.WaitingForDecision:
            {
                var fresh = result.Match<WorkflowKernel.WaitSnapshot?>(
                    applied: static _ => null,
                    duplicate: static _ => null,
                    decidedNotAdvanced: static _ => null,
                    buffered: static _ => null,
                    waitingForDecision: static snapshot => snapshot,
                    stale: static snapshot => snapshot,
                    busy: static _ => null,
                    conflict: static _ => null,
                    forbidden: static _ => null,
                    notFound: static _ => null,
                    superseded: static _ => null,
                    terminal: static _ => null,
                    expired: static _ => null,
                    notDue: static _ => null,
                    invalid: static _ => null);
                return fresh is null
                    ? (ignored, null)
                    : (null, SignalViewOf(fresh.VisitOpenedAt ?? fresh.Now, fresh, signal.Name));
            }

            case WorkflowKernel.WaitInputCode.Applied:
            case WorkflowKernel.WaitInputCode.DecidedNotAdvanced:
            case WorkflowKernel.WaitInputCode.Stale:
            case WorkflowKernel.WaitInputCode.Busy:
            case WorkflowKernel.WaitInputCode.Forbidden:
            case WorkflowKernel.WaitInputCode.Superseded:
            case WorkflowKernel.WaitInputCode.Terminal:
            case WorkflowKernel.WaitInputCode.Expired:
            case WorkflowKernel.WaitInputCode.NotDue:
            case WorkflowKernel.WaitInputCode.Invalid:
                return (ignored, null);

            default:
                throw new InvalidOperationException("The store returned a wait input code outside its closed set.");
        }
    }

    /// <summary>
    /// Makes the view of a run from the snapshot that a signal call returned. The visit opens when the run enters the
    /// wait, so its open time stands for the time of the run row that a snapshot read gives.
    /// </summary>
    private static WorkflowKernel.RunSnapshot SignalViewOf(DateTimeOffset updatedAt, WorkflowKernel.WaitSnapshot fresh, string signalName) =>
        new(
            fresh.Generation,
            fresh.Revision.Value,
            fresh.Status,
            fresh.Node,
            fresh.OriginJson,
            fresh.DeploymentId,
            fresh.GraphDigest,
            fresh.Format,
            fresh.StateJson,
            fresh.LoopsJson,
            fresh.StagedJson,
            fresh.Visit is null ? (short)0 : WorkflowKernel.WaitKindSignal,
            fresh.Visit?.Value,
            fresh.Visit is null ? null : "Pending",
            fresh.VisitDeadline,
            fresh.VisitWakeToken?.Value,
            fresh.Visit is null ? null : signalName,
            fresh.NextSignal,
            null,
            fresh.Now,
            fresh.VisitOpenedAt ?? updatedAt);

    /// <summary>Checks for an identical buffered delivery before invoking the state-dependent validation binding.</summary>
    private static async ValueTask<bool> HasBufferedDeliveryAsync(
        KernelWaitHost host, WorkflowRunIdentity run, WorkflowSignal signal, JsonElement payload, CancellationToken token)
    {
        await using var owned = host.CallerTransaction is null ? await host.DataSource.OpenConnectionAsync(token) : null;
        await using var query = new NpgsqlCommand(
            """
            SELECT EXISTS (
                SELECT 1 FROM bifrost_server.workflow_signal
                WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4
                  AND deduplication_id = $5 AND signal_name = $6 AND payload_schema = $7 AND payload_sha256 = $8
                  AND NOT consumed AND (awakeable_generation IS NULL OR awakeable_generation = $9))
            """, host.CallerTransaction?.Connection ?? owned, host.CallerTransaction);
        query.Parameters.AddWithValue(run.Tenant);
        query.Parameters.AddWithValue(run.Workflow.Name);
        query.Parameters.AddWithValue(run.Workflow.Version);
        query.Parameters.AddWithValue(run.Scope);
        query.Parameters.AddWithValue(signal.DeliveryKey);
        query.Parameters.AddWithValue(signal.Name);
        query.Parameters.AddWithValue(signal.PayloadSchema);
        query.Parameters.AddWithValue(CanonicalJsonDigest.ComputeHex(payload));
        query.Parameters.AddWithValue(run.Generation);
        return await query.ExecuteScalarAsync(token) is true;
    }

    /// <summary>
    /// Answers a callback that does not name the open wait. A redelivery of the callback that resolved the cursor is a
    /// duplicate. Any other callback is ignored and stores nothing.
    /// </summary>
    private static async Task<DurableSignalDeliveryResult?> FindCallbackDuplicateAsync(
        KernelWaitHost host, Guid cursor, WorkflowSignal signal, string? actor, CancellationToken cancellationToken)
    {
        var receipt = await LoadKernelSignalCursorAsync(host, cursor, cancellationToken);
        if (receipt is null
            || receipt.Outcome != DurableSignalOutcome.Signaled
            || !StringComparer.Ordinal.Equals(receipt.DeliveryId, signal.DeliveryKey)
            || !StringComparer.Ordinal.Equals(receipt.SignalName, signal.Name)
            || !StringComparer.Ordinal.Equals(receipt.Actor, actor))
        {
            return null;
        }

        var intent = receipt.SuccessorInvocation is { } successor
            ? await ReconstructKernelIntentAsync(host, receipt.Run.Tenant, successor, cancellationToken)
            : null;
        return new DurableSignalDeliveryResult(DurableSignalDeliveryStatus.Duplicate, receipt, intent);
    }

    private static async Task<WorkflowSignalCursorDocument?> LoadKernelSignalCursorAsync(KernelWaitHost host, Guid cursorId, CancellationToken cancellationToken)
    {
        if (host.CallerTransaction is { Connection: { } callerConnection } caller)
        {
            return await TryLoadKernelSignalCursorDocumentAsync(callerConnection, caller, cursorId, cancellationToken);
        }

        await using var conn = await host.DataSource.OpenConnectionAsync(cancellationToken);
        return await TryLoadKernelSignalCursorDocumentAsync(conn, null, cursorId, cancellationToken);
    }

    internal static async Task<DispatchIntent?> ReconstructKernelIntentAsync(KernelWaitHost host, string tenant, Guid invocationId, CancellationToken cancellationToken)
    {
        if (host.CallerTransaction is { Connection: { } callerConnection } caller)
        {
            return await TryReconstructKernelIntentByInvocationOnConnectionAsync(
                host.DataSource, callerConnection, caller, host.Activations, host.ServiceSchema, tenant, invocationId, cancellationToken);
        }

        await using var conn = await host.DataSource.OpenConnectionAsync(cancellationToken);
        return await TryReconstructKernelIntentByInvocationOnConnectionAsync(
            host.DataSource, conn, null, host.Activations, host.ServiceSchema, tenant, invocationId, cancellationToken);
    }

    /// <summary>
    /// Consumes the buffered signal that a registration or an applied input returned, and each further one of the chain.
    /// The host holds the new state already, so each signal costs one exchange: no claim and no read.
    /// </summary>
    /// <remarks>
    /// The run-ready row of the run stays as the wake until the signal is consumed. When this method stops early, for a
    /// lost race or a failed decision, the next sweep of the pool reads the run and decides again.
    /// </remarks>
    internal static async Task<DispatchIntent?> ConsumeBufferedKernelSignalsAsync(
        KernelWaitHost host,
        string tenant,
        WorkflowKernel.Run run,
        WorkflowRunIdentity runIdentity,
        int revision,
        string node,
        JsonElement state,
        ImmutableDictionary<string, int> loops,
        string? runOriginJson,
        WorkflowKernel.BufferedSignal? buffered,
        DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        var key = KeyOf(tenant, run);
        while ((buffered = await Registry.EmbeddedSignalAdmission.DiscardUnfitAsync(host, runIdentity, node, buffered, cancellationToken)) is not null)
        {
            JsonElement payload = ParseState(buffered.PayloadJson);
            var transition = DurableCoordinator.PlanEmbeddedKernelSignalConsumed(
                host.Activations, host.Routes, runIdentity, revision, node, state, loops, runOriginJson, payload, now, buffered.Delivery.Value);
            if (transition is null)
            {
                return null;
            }

            var input = WorkflowKernel.WaitInput.Signal(
                key,
                buffered.Delivery,
                buffered.Name,
                buffered.PayloadJson,
                WorkflowKernel.SignalFingerprint.From(CanonicalJsonDigest.ComputeHex(payload)),
                expectedGeneration: null,
                payloadSchema: null,
                actor: buffered.Actor);
            var outcome = await ApplyKernelInputAsync(host, tenant, run, input, revision, runOriginJson, transition, cancellationToken);
            if (!outcome.Applied)
            {
                return null;
            }

            await CompleteKernelWaitCommitAsync(host, tenant, run, outcome, cancellationToken);
            var applied = AppliedOf(outcome.Result);
            buffered = applied?.BufferedSignal;
            if (buffered is null || transition.NextNode is null || applied is null)
            {
                return outcome.Commit?.Applied.FirstIntent;
            }

            revision = applied.Revision.Value;
            node = transition.NextNode;
            state = transition.StateElement;
            loops = transition.LoopIterations;
            now = applied.Now;
        }

        return null;
    }

    private static WorkflowKernel.WaitApplied? AppliedOf(WorkflowKernel.WaitInputResult? result) =>
        result?.Match<WorkflowKernel.WaitApplied?>(
            applied: static value => value,
            duplicate: static _ => null,
            decidedNotAdvanced: static _ => null,
            buffered: static _ => null,
            waitingForDecision: static _ => null,
            stale: static _ => null,
            busy: static _ => null,
            conflict: static _ => null,
            forbidden: static _ => null,
            notFound: static _ => null,
            superseded: static _ => null,
            terminal: static _ => null,
            expired: static _ => null,
            notDue: static _ => null,
            invalid: static _ => null);

    /// <summary>Fires the timeout of a signal wait of a kernel-owned run.</summary>
    /// <returns>Null when the PostgreSQL kernel does not own the run.</returns>
    /// <remarks>
    /// PostgreSQL decides the deadline: the function fires the timeout only when the deadline of the visit is at or before
    /// its clock sample. The host only plans the timeout edge from the snapshot.
    /// </remarks>
    internal static async Task<DurableSignalTimeoutResult?> TryExpireKernelSignalAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowRunIdentity run,
        Guid cursorId,
        Guid? expectedWakeToken,
        CancellationToken cancellationToken)
    {
        if (!await IsWorkflowSchemaPresentAsync(transactions.DataSource, cancellationToken))
        {
            return null;
        }

        var key = KeyOf(run);
        var view = await ReaderKernelFor(transactions).ReadRunSnapshotAsync(key, null, cancellationToken);
        if (view is null)
        {
            return null;
        }

        var host = KernelWaitHost.For(transactions, activations, routes, run with { ActivationId = view.DeploymentId });
        var none = new DurableSignalTimeoutResult(null);
        bool atVisit = view.Generation.Value == run.Generation
            && view.Status == "Waiting"
            && view.VisitKind == WorkflowKernel.WaitKindSignal
            && view.Visit == cursorId
            && view.Node is not null
            && view.StateJson is not null;
        if (!atVisit)
        {
            var existing = await LoadKernelSignalCursorAsync(host, cursorId, cancellationToken);
            if (existing is null
                || existing.Run.Tenant != run.Tenant || existing.Run.Scope != run.Scope
                || existing.Run.Generation != run.Generation || existing.Run.Workflow != run.Workflow
                || existing.Outcome is null)
            {
                return none;
            }

            var replayed = existing.Outcome == DurableSignalOutcome.TimedOut
                && (expectedWakeToken is null || existing.WakeToken == expectedWakeToken)
                && existing.SuccessorInvocation is { } successor
                    ? await ReconstructKernelIntentAsync(host, run.Tenant, successor, cancellationToken)
                    : null;
            return new DurableSignalTimeoutResult(existing, replayed);
        }

        if (view.VisitDeadline is null
            || (expectedWakeToken is not null && view.VisitWakeToken != expectedWakeToken)
            || view.Now < view.VisitDeadline)
        {
            return none;
        }

        var kernelRun = new WorkflowKernel.Run(run.Workflow.Name, run.Workflow.Version, run.Scope, view.DeploymentId, view.GraphDigest, run.Generation);
        var due = new WorkflowKernel.DueSleepCursor(
            run.Tenant, kernelRun, cursorId, view.Revision, view.Node!, null, view.StateJson!, view.LoopsJson ?? "{}", view.StagedJson, view.OriginJson,
            WorkflowKernel.QueueKindSignalTimeout);
        var transition = DurableCoordinator.PlanEmbeddedKernelSignalTimeout(activations, routes, due, view.Now);
        if (transition is null)
        {
            return none;
        }

        var input = WorkflowKernel.WaitInput.Timer(
            key,
            WorkflowKernel.TimerInput.SignalTimeout,
            WorkflowKernel.VisitId.From(cursorId),
            expectedWakeToken is { } token ? WorkflowKernel.WakeToken.From(token) : null);
        var outcome = await ApplyKernelInputAsync(host, run.Tenant, kernelRun, input, view.Revision, view.OriginJson, transition, cancellationToken);
        if (!outcome.Applied)
        {
            return none;
        }

        await CompleteKernelWaitCommitAsync(host, run.Tenant, kernelRun, outcome, cancellationToken);
        var pinnedRun = run with { ActivationId = view.DeploymentId };
        var ticket = new WorkflowSignalCursorDocument(
            cursorId, pinnedRun, view.Node!, view.VisitName ?? string.Empty, string.Empty, view.UpdatedAt, view.VisitDeadline, view.VisitWakeToken,
            DurableSignalOutcome.TimedOut, null, null, outcome.AppliedAt)
        {
            SuccessorInvocation = outcome.Transition?.NextIntent?.InvocationId,
        };
        return new DurableSignalTimeoutResult(await LoadKernelSignalCursorAsync(host, cursorId, cancellationToken) ?? ticket, outcome.Transition?.NextIntent);
    }

    /// <summary>Decides an approval of a kernel-owned run, or fires its timeout, in two exchanges.</summary>
    /// <returns>Null when the PostgreSQL kernel has no such approval for the run.</returns>
    /// <remarks>
    /// <para>
    /// The decision and the advance of the run are one commit: the function saves the decision and moves the run in the
    /// same call, under the lock of the run. The function checks the required grant and the deadline against its own
    /// clock sample. A repeated decision id returns the saved receipt, and another outcome for a decided approval is a
    /// conflict.
    /// </para>
    /// <para>
    /// The observer gets the staged writes before the call, because a kernel call has no point between its writes and
    /// its commit. A fault at one of these points therefore commits nothing.
    /// </para>
    /// </remarks>
    internal static async Task<DurableApprovalResult?> TryResolveKernelApprovalAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowRunIdentity run,
        Guid cursorId,
        DurableApprovalOutcome outcome,
        WorkflowApprovalDecision? decision,
        Guid? wakeToken,
        CancellationToken cancellationToken)
    {
        if (decision is not null && transactions.EmbeddedKernel is { IsReady: true, ManualDispatch: true } && cursorId != Guid.Empty)
        {
            return await transactions.ExecuteScopedAsync(ExecutionTransaction.Resume, cursorId, null,
                new RecoveryScope(run.Tenant, run.Scope),
                (context, token) => ResolveApprovalInScopeAsync(
                    transactions, activations, routes, run, cursorId, outcome, decision, wakeToken, context, token), cancellationToken);
        }

        if (!await IsWorkflowSchemaPresentAsync(transactions.DataSource, cancellationToken))
        {
            return null;
        }

        return await ResolveApprovalInScopeAsync(
            transactions, activations, routes, run, cursorId, outcome, decision, wakeToken, null, cancellationToken);
    }

    private static async Task<DurableApprovalResult?> ResolveApprovalInScopeAsync(
        WorkflowTransactions transactions, WorkflowActivationCatalog activations, DurableDispatchRoutes? routes,
        WorkflowRunIdentity run, Guid cursorId, DurableApprovalOutcome outcome, WorkflowApprovalDecision? decision,
        Guid? wakeToken, WorkflowTransactionContext? context, CancellationToken cancellationToken)
    {
        var key = KeyOf(run);
        string invocationHex = cursorId.ToString("N");
        var none = new DurableApprovalResult(null);
        bool announced = false;
        for (int attempt = 0; attempt < WaitInputAttemptLimit; attempt++)
        {
            var view = await ReaderKernelFor(transactions).ReadRunSnapshotAsync(key, context?.Transaction, cancellationToken);
            if (view is null)
            {
                return null;
            }

            var kernelRun = new WorkflowKernel.Run(run.Workflow.Name, run.Workflow.Version, run.Scope, view.DeploymentId, view.GraphDigest, run.Generation);
            var pinnedRun = run with { ActivationId = view.DeploymentId };
            var host = KernelWaitHost.For(transactions, activations, routes, pinnedRun, context?.Transaction);
            bool atVisit = view.Generation.Value == run.Generation
                && view.Status == "Waiting"
                && view.VisitKind == WorkflowKernel.WaitKindApproval
                && view.Visit == cursorId
                && view.Node is not null
                && view.StateJson is not null;
            if (atVisit && view.VisitStatus != "Pending")
            {
                if (!await ApplySavedKernelApprovalAsync(host, run.Tenant, kernelRun, pinnedRun, view, cancellationToken))
                {
                    return none;
                }

                continue;
            }

            var visit = WorkflowKernel.VisitId.From(cursorId);
            WorkflowKernel.WaitInput input = outcome == DurableApprovalOutcome.TimedOut || decision is null
                ? WorkflowKernel.WaitInput.Timer(
                    key, WorkflowKernel.TimerInput.ApprovalTimeout, visit, wakeToken is { } token ? WorkflowKernel.WakeToken.From(token) : null)
                : WorkflowKernel.WaitInput.Approval(
                    key,
                    visit,
                    WorkflowKernel.DecisionId.From(decision.Id),
                    outcome == DurableApprovalOutcome.Approved ? WorkflowKernel.ApprovalOutcome.Approved : WorkflowKernel.ApprovalOutcome.Rejected,
                    decision.Actor,
                    WorkflowKernel.RunGeneration.From(run.Generation),
                    [.. decision.Grants]);
            KernelInputOutcome applied;
            WorkflowApprovalDocument? staged = null;
            bool manual = host.Service is { ManualDispatch: true };
            if (atVisit)
            {
                if (!manual && !announced && host.Observer is { } begin)
                {
                    announced = true;
                    await begin.ReachAsync(
                        new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.BeforeBegin, invocationHex), cancellationToken);
                }

                var transition = DurableCoordinator.PlanEmbeddedKernelApprovalDecision(
                    activations, routes, pinnedRun, view.Revision, view.Node!, ParseState(view.StateJson), ParseLoops(view.LoopsJson), view.OriginJson, outcome, view.Now);
                if (transition is null)
                {
                    return none;
                }

                staged = BuildApprovalDocument(
                    cursorId, pinnedRun, view.Node!, view.UpdatedAt, view.VisitDeadline, view.VisitWakeToken, outcome.ToString(),
                    decision?.Id ?? view.VisitWakeToken, decision?.Actor, view.Now, null);
                transition = transition.WithTerminalApproval(staged, transition.TerminalApprovalGrant);
                cancellationToken.ThrowIfCancellationRequested();
                try
                {
                    if (manual)
                    {
                        applied = context is not null
                            ? await ApplyManualWaitInScopeAsync(context, transactions, host, pinnedRun, kernelRun, view, input, transition, "approval-decision", cancellationToken)
                            : await ApplyManualWaitAsync(transactions, host, pinnedRun, kernelRun, view, input, transition, "approval-decision", cancellationToken);
                    }
                    else
                    {
                        applied = await ApplyKernelInputAsync(
                            host, run.Tenant, kernelRun, input, view.Revision, view.OriginJson, transition, cancellationToken,
                            _ => ObserveFlushAsync(host, invocationHex, cancellationToken));
                    }
                }
                catch (NpgsqlException exception) when (exception is not PostgresException server
                    || server.SqlState is PostgresErrorCodes.StatementCompletionUnknown or PostgresErrorCodes.TransactionResolutionUnknown)
                {
                    throw new WorkflowCommitUncertainException(ExecutionTransaction.Resume, cursorId, exception);
                }
            }
            else
            {
                var result = (await host.Kernel.ApplyWaitInputsAsync([input], host.Options(host.Pool), cancellationToken))[0];
                applied = new KernelInputOutcome(result.Code, result, null, null, null);
            }

            switch (applied.Code)
            {
                case WorkflowKernel.WaitInputCode.Applied:
                {
                    DateTimeOffset at = applied.AppliedAt ?? view.Now;
                    if (!manual && host.Observer is { } committed)
                    {
                        await committed.ReachAsync(
                            new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.AfterCommit, invocationHex), cancellationToken);
                    }

                    if (context is not null)
                    {
                        var committedHost = KernelWaitHost.For(transactions, activations, routes, pinnedRun);
                        WorkflowTransactions.RegisterPostCommitFlushHandle(context, new CommittedManualStart(
                            new CallerTransactionCommit(() => CompleteKernelWaitCommitAsync(
                                committedHost, run.Tenant, kernelRun, applied, CancellationToken.None))));
                    }
                    else
                    {
                        await CompleteKernelWaitCommitAsync(host, run.Tenant, kernelRun, applied, cancellationToken);
                    }

                    var receipt = staged! with
                    {
                        DecidedAt = at,
                        SuccessorInvocation = applied.Commit?.Applied.FirstIntent?.InvocationId,
                    };
                    return new DurableApprovalResult(receipt, applied.Commit?.Applied.FirstIntent);
                }

                case WorkflowKernel.WaitInputCode.Forbidden:
                    throw new UnauthorizedAccessException("The actor does not have the declared approval grant.");

                case WorkflowKernel.WaitInputCode.Conflict:
                {
                    var winner = await FindKernelApprovalAsync(host, cursorId, cancellationToken);
                    if (winner is { Outcome: not null } && winner.Run == pinnedRun && winner.DecisionId != decision?.Id)
                    {
                        return new DurableApprovalResult(winner, null);
                    }

                    throw new InvalidOperationException("The approval decision identity already has different evidence.");
                }

                case WorkflowKernel.WaitInputCode.NotFound:
                    return null;

                case WorkflowKernel.WaitInputCode.Duplicate:
                case WorkflowKernel.WaitInputCode.Expired:
                {
                    var saved = await FindKernelApprovalAsync(host, cursorId, cancellationToken);
                    if (saved is null || saved.Run.Generation != run.Generation ||
                        (applied.Code == WorkflowKernel.WaitInputCode.Expired && saved.Outcome != DurableApprovalOutcome.TimedOut))
                    {
                        return none;
                    }

                    Guid? expectedId = decision?.Id ?? wakeToken;
                    var replayed = saved.DecisionId == expectedId && saved.SuccessorInvocation is { } successor
                        ? await ReconstructKernelIntentAsync(host, run.Tenant, successor, cancellationToken)
                        : null;
                    return new DurableApprovalResult(saved, replayed);
                }

                case WorkflowKernel.WaitInputCode.Stale:
                case WorkflowKernel.WaitInputCode.WaitingForDecision:
                case WorkflowKernel.WaitInputCode.DecidedNotAdvanced:
                    continue;

                case WorkflowKernel.WaitInputCode.Buffered:
                case WorkflowKernel.WaitInputCode.Busy:
                case WorkflowKernel.WaitInputCode.Superseded:
                case WorkflowKernel.WaitInputCode.Terminal:
                case WorkflowKernel.WaitInputCode.NotDue:
                case WorkflowKernel.WaitInputCode.Invalid:
                    return none;

                default:
                    throw new InvalidOperationException("The store returned a wait input code outside its closed set.");
            }
        }

        return none;
    }

    private static async Task<WorkflowApprovalDocument?> FindKernelApprovalAsync(KernelWaitHost host, Guid approvalId, CancellationToken cancellationToken)
    {
        await using var conn = await host.DataSource.OpenConnectionAsync(cancellationToken);
        return await TryFindKernelApprovalDocumentOnConnectionAsync(conn, null, host.ServiceSchema, approvalId, cancellationToken);
    }

    /// <summary>
    /// Advances a run whose approval has a saved decision and that still waits (DR-7, rule 6). The host evaluates the
    /// saved outcome and calls again with the saved decision id, and the function applies it with no deadline test.
    /// </summary>
    /// <returns>False when the saved decision could not be applied.</returns>
    private static async Task<bool> ApplySavedKernelApprovalAsync(
        KernelWaitHost host,
        string tenant,
        WorkflowKernel.Run run,
        WorkflowRunIdentity pinnedRun,
        WorkflowKernel.RunSnapshot view,
        CancellationToken cancellationToken)
    {
        DurableApprovalOutcome? savedOutcome = view.VisitStatus switch
        {
            "Approved" => DurableApprovalOutcome.Approved,
            "Rejected" => DurableApprovalOutcome.Rejected,
            "TimedOut" => DurableApprovalOutcome.TimedOut,
            _ => null,
        };
        if (savedOutcome is not { } outcome || view.Visit is not { } approvalId || view.Node is null)
        {
            return false;
        }

        var transition = DurableCoordinator.PlanEmbeddedKernelApprovalDecision(
            host.Activations, host.Routes, pinnedRun, view.Revision, view.Node, ParseState(view.StateJson), ParseLoops(view.LoopsJson), view.OriginJson, outcome,
            view.SavedDecision?.DecidedAt ?? view.Now);
        if (transition is null)
        {
            return false;
        }

        var document = BuildApprovalDocument(
            approvalId, pinnedRun, view.Node, view.UpdatedAt, view.VisitDeadline, view.VisitWakeToken, view.VisitStatus,
            view.SavedDecision?.Decision.Value, view.SavedDecision?.Actor, view.SavedDecision?.DecidedAt ?? view.Now, null);
        transition = transition.WithTerminalApproval(document, transition.TerminalApprovalGrant);
        var key = KeyOf(tenant, run);
        var visit = WorkflowKernel.VisitId.From(approvalId);
        WorkflowKernel.WaitInput input = outcome == DurableApprovalOutcome.TimedOut || view.SavedDecision is null
            ? WorkflowKernel.WaitInput.Timer(key, WorkflowKernel.TimerInput.ApprovalTimeout, visit, wakeToken: null)
            : WorkflowKernel.WaitInput.Approval(
                key,
                visit,
                view.SavedDecision.Decision,
                outcome == DurableApprovalOutcome.Approved ? WorkflowKernel.ApprovalOutcome.Approved : WorkflowKernel.ApprovalOutcome.Rejected,
                view.SavedDecision.Actor,
                expectedGeneration: null,
                grants: string.IsNullOrEmpty(view.VisitName) ? [] : [view.VisitName]);
        var applied = await ApplyKernelInputAsync(host, tenant, run, input, view.Revision, view.OriginJson, transition, cancellationToken);
        if (!applied.Applied)
        {
            return false;
        }

        await CompleteKernelWaitCommitAsync(host, tenant, run, applied, cancellationToken);
        return true;
    }

    /// <summary>
    /// Serves one due row of a pool: a sleep, the timeout of a signal wait or of an approval, or a run-ready row.
    /// The claim returned the state of the run, so a timer costs one more exchange. A run-ready row means that an input
    /// waits for the run: the host reads the snapshot and applies that input. For a parent, the input is a settled
    /// child or a barrier with no arm left: one snapshot gives the children or the arms, and the fold or the join costs
    /// two exchanges.
    /// </summary>
    /// <remarks>
    /// This is also the recovery of a host that stopped between a registration and the input that was ready for it: the
    /// function wrote the run-ready row in the commit of the registration, and any host of the pool claims it.
    /// </remarks>
    internal static async Task ApplyDueKernelWaitAsync(
        KernelWaitHost host,
        WorkflowKernel.DueSleepCursor due,
        DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        var key = KeyOf(due.Tenant, due.Run);
        var runIdentity = new WorkflowRunIdentity(
            due.Tenant, due.Run.Scope, due.Run.Generation, new VersionedKey(due.Run.WorkflowName, due.Run.WorkflowVersion), due.Run.GraphDigest)
        {
            ActivationId = due.Run.DeploymentId,
        };
        if (due.QueueKind == WorkflowKernel.QueueKindRunReady)
        {
            var view = await host.Kernel.ReadRunSnapshotAsync(key, null, cancellationToken);
            if (view is null || view.Status != "Waiting" || view.Node is null || view.StateJson is null)
            {
                return;
            }

            if (view.VisitKind == WorkflowKernel.WaitKindSignal && view.NextSignal is { } buffered)
            {
                await ConsumeBufferedKernelSignalsAsync(
                    host, due.Tenant, due.Run, runIdentity, view.Revision, view.Node, ParseState(view.StateJson), ParseLoops(view.LoopsJson),
                    view.OriginJson, buffered, view.Now, cancellationToken);
            }
            else if (view.VisitKind == WorkflowKernel.WaitKindApproval && view.VisitStatus != "Pending")
            {
                _ = await ApplySavedKernelApprovalAsync(host, due.Tenant, due.Run, runIdentity, view, cancellationToken);
            }
            else if (view.VisitKind == WorkflowKernel.WaitKindFork ||
                     (view.VisitKind == WorkflowKernel.WaitKindChildren && host.Service is not { ManualDispatch: true }))
            {
                await ApplyKernelParentWakeAsync(host, due.Tenant, due.Run, runIdentity, view, cancellationToken);
            }

            return;
        }

        DurableCoordinator.EmbeddedKernelTransition? transition;
        WorkflowKernel.WaitInput input;
        var visit = WorkflowKernel.VisitId.From(due.CursorId);
        if (due.QueueKind == WorkflowKernel.QueueKindSignalTimeout)
        {
            transition = DurableCoordinator.PlanEmbeddedKernelSignalTimeout(host.Activations, host.Routes, due, now);
            input = WorkflowKernel.WaitInput.Timer(key, WorkflowKernel.TimerInput.SignalTimeout, visit, wakeToken: null);
        }
        else if (due.QueueKind == WorkflowKernel.QueueKindApprovalTimeout)
        {
            transition = DurableCoordinator.PlanEmbeddedKernelApprovalDecision(
                host.Activations, host.Routes, runIdentity, due.Revision, due.CurrentNode, ParseState(due.StateJson), ParseLoops(due.LoopsJson),
                due.RunOriginJson, DurableApprovalOutcome.TimedOut, now);
            WorkflowKernel.WakeToken? expected = null;
            if (transition?.TerminalEndNode is not null &&
                host.Activations.FindPinned(runIdentity.ActivationId, runIdentity.GraphDigest)?.FindWorkflow(runIdentity.Workflow) is { } table &&
                table.Nodes.TryGetValue(transition.TerminalEndNode, out var end) && end.Emit is not null)
            {
                if (await FindKernelApprovalAsync(host, due.CursorId, cancellationToken) is not { WakeToken: { } token } saved ||
                    saved.Run != runIdentity)
                {
                    return;
                }

                expected = WorkflowKernel.WakeToken.From(token);
                transition = transition.WithTerminalApproval(
                    saved with { Outcome = DurableApprovalOutcome.TimedOut, DecisionId = token, DecidedAt = now },
                    transition.TerminalApprovalGrant);
            }

            input = WorkflowKernel.WaitInput.Timer(key, WorkflowKernel.TimerInput.ApprovalTimeout, visit, expected);
        }
        else
        {
            transition = DurableCoordinator.PlanEmbeddedKernelSleepWake(host.Activations, host.Routes, due, now);
            input = WorkflowKernel.WaitInput.Timer(key, WorkflowKernel.TimerInput.Sleep, visit, wakeToken: null);
        }

        if (transition is null)
        {
            return;
        }

        var outcome = await ApplyKernelInputAsync(host, due.Tenant, due.Run, input, due.Revision, due.RunOriginJson, transition, cancellationToken);
        if (!outcome.Applied)
        {
            return;
        }

        await CompleteKernelWaitCommitAsync(host, due.Tenant, due.Run, outcome, cancellationToken);
        if (AppliedOf(outcome.Result) is { BufferedSignal: { } next } applied && transition.NextNode is { } nextNode)
        {
            await ConsumeBufferedKernelSignalsAsync(
                host, due.Tenant, due.Run, runIdentity, applied.Revision.Value, nextNode, transition.StateElement, transition.LoopIterations,
                due.RunOriginJson, next, applied.Now, cancellationToken);
        }
    }
}
