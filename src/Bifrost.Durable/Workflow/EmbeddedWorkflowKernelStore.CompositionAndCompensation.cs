// =============================================================================
// <copyright file="EmbeddedWorkflowKernelStore.CompositionAndCompensation.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Data;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Durable.Workflow.Recovery;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow;

internal static partial class EmbeddedWorkflowKernelStore
{
    private const string ForkScopeMarker = "\u001ffork:";
    private const string RerunChildScopePrefix = "bifrost-child:rerun:";

    private static readonly ConditionalWeakTable<NpgsqlDataSource, ConcurrentDictionary<(string Schema, string ActivationId), byte>> RecordedKernelActivations = new();

    internal static bool IsCascadingChildOrForkArmScope(string scope) =>
        scope.Contains(ForkScopeMarker, StringComparison.Ordinal) ||
        (scope.StartsWith(DurableCoordinator.ChildScopePrefix, StringComparison.Ordinal) &&
         !scope.StartsWith(RerunChildScopePrefix, StringComparison.Ordinal));

    internal static bool TryParseForkArmScope(
        string scope,
        out string parentScope,
        out Guid barrierId,
        out int armIndex)
    {
        parentScope = string.Empty;
        barrierId = Guid.Empty;
        armIndex = -1;

        int markerIdx = scope.LastIndexOf(ForkScopeMarker, StringComparison.Ordinal);
        if (markerIdx <= 0)
        {
            return false;
        }

        string tail = scope[(markerIdx + ForkScopeMarker.Length)..];
        int colonIdx = tail.IndexOf(':', StringComparison.Ordinal);
        if (colonIdx != 32 ||
            !Guid.TryParseExact(tail[..32], "N", out barrierId) ||
            !int.TryParse(tail[(colonIdx + 1)..], NumberStyles.None, CultureInfo.InvariantCulture, out armIndex) ||
            armIndex < 0)
        {
            return false;
        }

        parentScope = scope[..markerIdx];
        return true;
    }

    /// <remarks>
    /// The insert needs a result set even on conflict. Otherwise Npgsql can advance to the independent
    /// recovery fence receipt before the fence reads its own result.
    /// </remarks>
    internal static async Task EnsureKernelActivationRecordedAsync(
        NpgsqlDataSource? dataSource,
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string serviceSchema,
        ActivationManifest manifest,
        CancellationToken cancellationToken)
    {
        if (dataSource is not null)
        {
            var confirmed = RecordedKernelActivations.GetValue(
                dataSource,
                static _ => new ConcurrentDictionary<(string, string), byte>());
            if (confirmed.ContainsKey((serviceSchema, manifest.Identity)))
            {
                return;
            }
        }

        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_activation
                (service_schema, activation_id, service_name, graph_digest, canonical_json, recorded_at)
            VALUES ($1, $2, $3, $4, $5, clock_timestamp())
            ON CONFLICT (service_schema, activation_id) DO NOTHING
            RETURNING 1
            """,
            conn,
            tx);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(manifest.Identity);
        cmd.Parameters.AddWithValue(manifest.Service);
        cmd.Parameters.AddWithValue(manifest.GraphDigest);
        cmd.Parameters.AddWithValue(manifest.CanonicalJson);
        await using (var call = tx is null ? await EnterFenceAsync(dataSource, cancellationToken) : WorkflowKernel.FencedCall.None)
        {
            await call.ExecuteStatementAsync(cmd, cancellationToken);
        }

        if (dataSource is not null)
        {
            var confirmed = RecordedKernelActivations.GetValue(
                dataSource,
                static _ => new ConcurrentDictionary<(string, string), byte>());
            confirmed.TryAdd((serviceSchema, manifest.Identity), 1);
        }
    }

    /// <summary>
    /// Starts a kernel run whose first position needs more than the start lane: a wait, a composition, an end with a
    /// message, or a start with history. The host plans the position, the children and the terminal message before its
    /// transaction. The transaction seeds the run at revision 0 and commits the first transition as one kernel call.
    /// </summary>
    internal static async Task<KernelAppliedTransitionOutcome> TryInsertWaitingOrComposedKernelStartAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        NpgsqlDataSource dataSource,
        string serviceSchema,
        string poolName,
        string tenant,
        WorkflowKernel.Run run,
        string? operationKey,
        DurableCoordinator.EmbeddedKernelTransition transition,
        CancellationToken cancellationToken,
        string? initialStateJsonOverride = null)
    {
        Guid runId = transition.DeterministicRunId ?? Guid.CreateVersion7();
        var nowUtc = transactions.Clock.GetUtcNow();
        var planned = PlanKernelStart(transactions, activations, routes, poolName, transition, nowUtc);
        if (planned is null)
        {
            return NotApplied;
        }

        await using var fence = await EnterFenceAsync(dataSource, cancellationToken);
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        await fence.StageAsync(tx, cancellationToken);

        bool seeded = await SeedZeroRevisionKernelRunInTxAsync(
            conn,
            tx,
            serviceSchema,
            tenant,
            run,
            runId,
            operationKey,
            transition.RunOriginJson,
            initialStateJsonOverride ?? transition.StateJson,
            transition.LoopsJson,
            cancellationToken,
            fence: fence);
        if (!seeded)
        {
            await tx.RollbackAsync(cancellationToken);
            return NotApplied;
        }

        var applied = await CommitKernelTransitionAsync(
            ControlKernelFor(null, serviceSchema, poolName), poolName, tenant, run, 0, null, transition, planned.Records, tx, cancellationToken,
            plannedComposition: planned.Composition,
            carriers: transactions.EmbeddedKernel);
        if (!applied.Applied)
        {
            await tx.RollbackAsync(cancellationToken);
            return NotApplied;
        }

        await fence.CommitAsync(tx, cancellationToken);
        await FlushRelayWakesAsync(planned.Wakes, null);
        return applied;
    }

    /// <summary>
    /// Stages the start of a kernel run in the transaction of a caller. The host plans the first position, the children
    /// and the terminal message before it writes, so no binding runs once the run row exists in that transaction.
    /// </summary>
    /// <returns>The outcome, and the relay wakes to flush after the caller commits.</returns>
    internal static async Task<(KernelAppliedTransitionOutcome Outcome, IReadOnlyList<IOutboxFlushHandle> Wakes)> TryStageKernelStartOnExistingTransactionAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        string poolName,
        string tenant,
        WorkflowKernel.Run run,
        string? operationKey,
        DurableCoordinator.EmbeddedKernelTransition transition,
        string initialStateJson,
        Guid deliveryId,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken)
    {
        Guid runId = transition.DeterministicRunId ?? Guid.CreateVersion7();
        var planned = PlanKernelStart(transactions, activations, routes, poolName, transition, nowUtc);
        if (planned is null)
        {
            return (NotApplied, []);
        }

        bool seeded = await SeedZeroRevisionKernelRunInTxAsync(
            conn,
            tx,
            serviceSchema,
            tenant,
            run,
            runId,
            operationKey,
            transition.RunOriginJson,
            initialStateJson,
            transition.LoopsJson,
            cancellationToken,
            generationAlreadyInserted: true);
        if (!seeded)
        {
            return (NotApplied, []);
        }

        var applied = await CommitKernelTransitionAsync(
            ControlKernelFor(null, serviceSchema, poolName), poolName, tenant, run, 0, null, transition, planned.Records, tx, cancellationToken,
            plannedComposition: planned.Composition,
            carriers: transactions.EmbeddedKernel);
        return (applied, applied.Applied ? planned.Wakes : []);
    }

    /// <summary>
    /// Plans the first transition of a start before any write: the composition that it enters, and the terminal message of
    /// an end with an emission. It runs the functions of the program and sends nothing to the store.
    /// </summary>
    /// <returns>The plan, or null when the composition cannot be planned.</returns>
    private static KernelStartPlan? PlanKernelStart(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        string poolName,
        DurableCoordinator.EmbeddedKernelTransition transition,
        DateTimeOffset nowUtc)
    {
        KernelCompositionPlan? composition = null;
        var effective = transition;
        var wakes = new List<IOutboxFlushHandle>();
        if (EntersComposition(transition))
        {
            composition = PlanKernelComposition(activations, routes, transactions.TerminalMessages, poolName, 0, transition.RunOriginJson, transition, nowUtc);
            switch (composition)
            {
                case KernelCompositionPlan.Start started:
                    wakes.AddRange(started.Wakes);
                    return new KernelStartPlan(composition, [], null, wakes);
                case KernelCompositionPlan.Folded folded:
                    wakes.AddRange(folded.Wakes);
                    effective = folded.Transition;
                    break;
                default:
                    return null;
            }
        }

        var projected = ProjectKernelTerminalMessage(transactions.TerminalMessages, activations, effective, transition.RunOriginJson, 1);
        if (projected is not { } message)
        {
            return new KernelStartPlan(composition, [], null, wakes);
        }

        if (composition is KernelCompositionPlan.Folded carrying)
        {
            carrying.Transition.Carry([message.Record]);
            wakes.Add(message.Wake);
            return new KernelStartPlan(composition, [], new KernelStartMessage(effective.TerminalEndNode!, message.EmissionId, message.Schema), wakes);
        }

        wakes.Add(message.Wake);
        return new KernelStartPlan(
            composition, [message.Record], new KernelStartMessage(effective.TerminalEndNode!, message.EmissionId, message.Schema), wakes);
    }

    /// <summary>The plan of the first transition of a start.</summary>
    /// <param name="Composition">The planned composition, or null.</param>
    /// <param name="Records">The rows that commit with the transition.</param>
    /// <param name="Message">The terminal message of an end with an emission, or null.</param>
    /// <param name="Wakes">The relay wakes to flush after the commit.</param>
    private sealed record KernelStartPlan(
        KernelCompositionPlan? Composition, IReadOnlyList<WorkflowKernel.KernelSideRecord> Records, KernelStartMessage? Message, IReadOnlyList<IOutboxFlushHandle> Wakes);

    /// <summary>The terminal message of a start that ends: its end node, emission id and message schema.</summary>
    private sealed record KernelStartMessage(string End, Guid EmissionId, string Schema);

    private static async Task<bool> SeedZeroRevisionKernelRunInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        string tenant,
        WorkflowKernel.Run run,
        Guid runId,
        string? operationKey,
        string? originJson,
        string initialStateJson,
        string initialLoopsJson,
        CancellationToken cancellationToken,
        bool generationAlreadyInserted = false,
        WorkflowKernel.FencedCall? fence = null)
    {
        fence ??= WorkflowKernel.FencedCall.None;
        if (!generationAlreadyInserted)
        {
            await using var genCmd = new NpgsqlCommand(
                """
                INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                VALUES ($1, $2, $3)
                ON CONFLICT (tenant, scope) DO NOTHING
                RETURNING generation
                """,
                conn,
                tx);
            genCmd.Parameters.AddWithValue(tenant);
            genCmd.Parameters.AddWithValue(run.Scope);
            genCmd.Parameters.AddWithValue(run.Generation);
            if (await fence.ScalarInTransactionAsync(genCmd, cancellationToken) is null)
            {
                return false;
            }
        }

        await using var insCmd = new NpgsqlCommand(
            """
            WITH timing AS (
                SELECT clock_timestamp() AS now
            ),
            ins AS (
                INSERT INTO bifrost_server.workflow_run
                    (run_id, tenant, workflow_name, workflow_version, scope, deployment_id, graph_digest,
                     generation, revision, status, current_node, operation_key, current_effect_scope,
                     staged_dispatch, service_schema, run_origin, started_at, updated_at)
                SELECT $1, $2, $3, $4, $5, $6, $7,
                       $8, 0, 'Running', NULL, $9, NULL,
                       NULL, $10, NULLIF($11, '')::jsonb, t.now, t.now
                FROM timing AS t
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
                RETURNING run_id, started_at
            ),
            cp AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT ins.run_id, 0, $8, NULL, NULL, $12::jsonb,
                       CASE WHEN $13 = '{}' THEN '{}'::jsonb ELSE $13::jsonb END,
                       NULL, ins.started_at
                FROM ins
            )
            SELECT count(*)::int FROM ins
            """,
            conn,
            tx);
        insCmd.Parameters.AddWithValue(runId);
        insCmd.Parameters.AddWithValue(tenant);
        insCmd.Parameters.AddWithValue(run.WorkflowName);
        insCmd.Parameters.AddWithValue(run.WorkflowVersion);
        insCmd.Parameters.AddWithValue(run.Scope);
        insCmd.Parameters.AddWithValue(run.DeploymentId);
        insCmd.Parameters.AddWithValue(run.GraphDigest);
        insCmd.Parameters.AddWithValue(run.Generation);
        insCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)operationKey ?? DBNull.Value });
        insCmd.Parameters.AddWithValue(serviceSchema);
        insCmd.Parameters.AddWithValue(originJson ?? string.Empty);
        insCmd.Parameters.AddWithValue(initialStateJson);
        insCmd.Parameters.AddWithValue(initialLoopsJson);
        return Convert.ToInt32(await fence.ScalarInTransactionAsync(insCmd, cancellationToken), CultureInfo.InvariantCulture) > 0;
    }

    internal static async Task<WorkflowChildSelection?> TryReadKernelChildSelectionAsync(
        NpgsqlConnection conn,
        string serviceSchema,
        WorkflowRunIdentity parent,
        Guid? occurrence,
        CancellationToken cancellationToken)
    {
        await using var regCmd = new NpgsqlCommand("SELECT to_regclass('bifrost_server.workflow_child_wait') IS NOT NULL", conn);
        if (await regCmd.ExecuteScalarAsync(cancellationToken) is not true)
        {
            return null;
        }

        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);
        Guid parentRunId;
        Guid? activeCursorId = null;
        await using (var pCmd = new NpgsqlCommand(
            """
            SELECT run_id, deployment_id, graph_digest, staged_dispatch::text
            FROM bifrost_server.workflow_run
            WHERE service_schema = $1
              AND tenant = $2
              AND workflow_name = $3
              AND workflow_version = $4
              AND scope = $5
              AND generation = $6
            """,
            conn,
            tx))
        {
            pCmd.Parameters.AddWithValue(serviceSchema);
            pCmd.Parameters.AddWithValue(parent.Tenant);
            pCmd.Parameters.AddWithValue(parent.Workflow.Name);
            pCmd.Parameters.AddWithValue(parent.Workflow.Version);
            pCmd.Parameters.AddWithValue(parent.Scope);
            pCmd.Parameters.AddWithValue(parent.Generation);
            await using var reader = await pCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            parentRunId = reader.GetGuid(0);
            string depId = reader.GetString(1);
            string digest = reader.GetString(2);
            if (!string.Equals(parent.ActivationId, depId, StringComparison.Ordinal) ||
                !string.Equals(parent.GraphDigest, digest, StringComparison.Ordinal))
            {
                return null;
            }

            string? stagedJson = await reader.IsDBNullAsync(3, cancellationToken) ? null : reader.GetString(3);
            if (!string.IsNullOrWhiteSpace(stagedJson))
            {
                activeCursorId = JsonSerializer.Deserialize(stagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch)?.CursorId;
            }
        }

        Guid targetWaitId = occurrence ?? activeCursorId ?? Guid.Empty;
        if (targetWaitId == Guid.Empty)
        {
            return null;
        }

        string nodeKey;
        long rev;
        string membersJson;
        Guid[] eligibleIds;
        Guid? winner;
        Guid? successor;
        await using (var wCmd = new NpgsqlCommand(
            """
            SELECT parent_node, parent_revision, members_json::text, eligible_ids, winner_call_id, successor_cursor_id
            FROM bifrost_server.workflow_child_wait
            WHERE wait_id = $1 AND parent_run_id = $2
            """,
            conn,
            tx))
        {
            wCmd.Parameters.AddWithValue(targetWaitId);
            wCmd.Parameters.AddWithValue(parentRunId);
            await using var reader = await wCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            nodeKey = reader.GetString(0);
            rev = reader.GetInt32(1);
            membersJson = reader.GetString(2);
            eligibleIds = await reader.GetFieldValueAsync<Guid[]>(3, cancellationToken);
            winner = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetGuid(4);
            successor = await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetGuid(5);
        }

        var members = JsonSerializer.Deserialize(membersJson, DurableDefaultJsonContext.Default.KernelChildMemberRecordArray) ?? [];
        Guid[] memberCallIds = [.. members.Select(m => m.CallId)];
        var terminals = new Dictionary<Guid, (long? Seq, EdgeKind? Outcome)>();
        if (memberCallIds.Length > 0)
        {
            await using var lCmd = new NpgsqlCommand(
                """
                SELECT call_id, terminal_sequence, terminal_outcome
                FROM bifrost_server.workflow_child_link
                WHERE parent_run_id = $1
                  AND call_id = ANY($2::uuid[])
                  AND terminal_outcome IS NOT NULL
                """,
                conn,
                tx);
            lCmd.Parameters.AddWithValue(parentRunId);
            lCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = memberCallIds });
            await using var reader = await lCmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                Guid cid = reader.GetGuid(0);
                long seq = reader.GetInt64(1);
                string outStr = reader.GetString(2);
                EdgeKind? parsedOut = OutcomeEdge(outStr);
                terminals[cid] = (seq > 0 ? seq : null, parsedOut);
            }
        }

        var eligibleSet = eligibleIds.ToHashSet();
        var children = ImmutableArray.CreateBuilder<WorkflowChildStatus>(members.Length);
        foreach (var member in members)
        {
            terminals.TryGetValue(member.CallId, out var term);
            children.Add(new WorkflowChildStatus(
                member.Key,
                member.CallId,
                eligibleSet.Contains(member.CallId),
                term.Seq,
                term.Outcome));
        }

        await tx.CommitAsync(cancellationToken);
        return new WorkflowChildSelection(targetWaitId, nodeKey, rev, children.MoveToImmutable(), winner, successor);
    }

    /// <summary>
    /// Builds the ledger entry of a compensable job that succeeded, as a side record that commits with the transition of
    /// that job under its lease check (defect B-10). The entry belongs to the run that did the job: a fork arm writes it
    /// on its own run, with its fork and arm index.
    /// </summary>
    /// <remarks>
    /// The evidence binding runs here, before the kernel call, in a read transaction of its own. When evidence is
    /// registered and it does not confirm the effect, the job gets no entry.
    /// </remarks>
    /// <returns>The entry, or null when the evidence does not confirm the effect.</returns>
    internal static async Task<WorkflowKernel.KernelSideRecord?> ReadKernelLedgerEntryAsync(
        NpgsqlDataSource dataSource,
        ScopedCompensationEvidenceProvider compensationEvidence,
        WorkflowRunIdentity stepRunIdentity,
        string nodeKey,
        Guid invocationId,
        Guid workId,
        Guid effectGuid,
        CancellationToken cancellationToken)
    {
        string effectId = effectGuid.ToString("N");
        var notice = new OutcomeNotification(new DispatchAddress(stepRunIdentity.Tenant, stepRunIdentity.Scope, stepRunIdentity.Generation, invocationId), workId, 1);
        var (registered, verified) = await compensationEvidence.FindOutsideKernelTransactionAsync(dataSource, notice, cancellationToken);
        if (registered)
        {
            if (string.IsNullOrWhiteSpace(verified))
            {
                return null;
            }

            effectId = verified;
        }

        return AppliedLedgerEntry(stepRunIdentity, nodeKey, invocationId, workId, effectId);
    }

    internal static WorkflowKernel.KernelSideRecord AppliedLedgerEntry(
        WorkflowRunIdentity stepRunIdentity, string nodeKey, Guid invocationId, Guid workId, string effectId)
    {
        Guid? fork = null;
        int? armIndex = null;
        if (TryParseForkArmScope(stepRunIdentity.Scope, out _, out Guid barrier, out int arm))
        {
            fork = barrier;
            armIndex = arm;
        }

        return WorkflowKernel.KernelSideRecord.LedgerEntry(
            WorkflowKernel.InvocationId.From(invocationId), WorkflowKernel.WorkId.From(workId), nodeKey, effectId, outcomeRevision: 1, fork, armIndex);
    }

    /// <summary>One ledger entry that a rollback has not compensated yet, in the order in which the rollback takes it.</summary>
    /// <param name="StepOrd">The step ordinal of the entry on its run.</param>
    /// <param name="NodeKey">The node of the job.</param>
    /// <param name="InvocationId">The invocation of the job.</param>
    /// <param name="EffectId">The effect id of the job.</param>
    /// <param name="EntryRun">The run that holds the entry: the run itself or one of its fork arms.</param>
    internal sealed record KernelLedgerItem(long StepOrd, string NodeKey, Guid InvocationId, string EffectId, Guid EntryRun);

    /// <summary>The identity of a rollback: its id, actor, reason and the status of the run when it ends.</summary>
    internal sealed record KernelRollbackIdentity(Guid RollbackId, string? Actor, string Reason, string FinalOutcome);

    /// <summary>
    /// One planned rollback step: the transition, the ledger marks that commit with it, the rollback row and the retry
    /// delay. The step of a rollback that stops with an undo that failed has no row, so the stored rollback stays open.
    /// </summary>
    internal sealed record KernelRollbackStep(
        DurableCoordinator.EmbeddedKernelTransition Transition,
        IReadOnlyList<WorkflowKernel.KernelSideRecord> Marks,
        WorkflowKernel.RollbackRecord? Row,
        TimeSpan? RetryDelay);

    /// <summary>What the start of the rollback of an unhandled step failure did. The set is closed.</summary>
    internal abstract record KernelFailureRollback
    {
        private KernelFailureRollback()
        {
        }

        /// <summary>The first rollback step committed under the claim of the failed step.</summary>
        internal sealed record Started : KernelFailureRollback;

        /// <summary>Nothing committed: the run has no entry to roll back, or the claim did not hold.</summary>
        internal sealed record NotStarted : KernelFailureRollback;

        /// <summary>Nothing committed: a compensation function of the program failed, so the run must go to review.</summary>
        internal sealed record PlanFailed(Exception Error) : KernelFailureRollback;
    }

    /// <summary>
    /// Reads the ledger entries of a run and of its fork arms that are not rolled back, newest first, with no lock. The
    /// commit of the rollback step checks the revision of the run, and a mark changes only an entry that is not rolled back.
    /// </summary>
    internal static async Task<IReadOnlyList<KernelLedgerItem>> ReadPendingKernelLedgerAsync(
        NpgsqlDataSource dataSource,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        return await ReadPendingKernelLedgerAsync(conn, null, tenant, workflowName, workflowVersion, scope, cancellationToken);
    }

    internal static async Task<IReadOnlyList<KernelLedgerItem>> ReadPendingKernelLedgerAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? transaction,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            WITH RECURSIVE owners(run_id) AS (
                SELECT wr.run_id
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = $1 AND wr.workflow_name = $2 AND wr.workflow_version = $3 AND wr.scope = $4
                UNION
                SELECT a.run_id
                FROM owners AS o
                JOIN bifrost_server.workflow_join_barrier AS b ON b.parent_run_id = o.run_id
                JOIN bifrost_server.workflow_arm_outcome AS a ON a.barrier_id = b.barrier_id
            )
            SELECT l.step_ord, l.node_key, l.invocation_id, l.effect_id, l.run_id
            FROM bifrost_server.workflow_compensation_ledger AS l
            JOIN owners AS o ON o.run_id = l.run_id
            WHERE NOT l.rolled_back
            ORDER BY l.recorded_at DESC, l.arm_index DESC NULLS LAST, l.step_ord DESC
            """,
            conn,
            transaction);
        cmd.Parameters.AddWithValue(tenant);
        cmd.Parameters.AddWithValue(workflowName);
        cmd.Parameters.AddWithValue(workflowVersion);
        cmd.Parameters.AddWithValue(scope);
        var items = new List<KernelLedgerItem>();
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new KernelLedgerItem(reader.GetInt64(0), reader.GetString(1), reader.GetGuid(2), reader.GetString(3), reader.GetGuid(4)));
        }

        return items;
    }

    internal static async Task<(StoredKernelRunRow? Row, KernelAppliedTransitionOutcome? RollbackOutcome, bool NotifyCancelled)> CancelOrCompensateKernelRunAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        NpgsqlTransaction transaction,
        string serviceSchema,
        WorkflowRunIdentity run,
        long activeGeneration,
        Guid decisionId,
        string actor,
        string reason,
        bool compensate,
        CancellationToken cancellationToken)
    {
        var dataSource = transactions.DataSource;
        var conn = transaction.Connection!;
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, transaction, cancellationToken))
        {
            return (null, null, false);
        }

        Guid runId;
        long generation;
        int revision;
        string status;
        string? currentNode;
        Guid? activeWorkId;
        string graphDigest;
        string deploymentId;
        string? originJson;
        string? stagedJson;
        string stateJson;
        string loopsJson;
        await using (var lockCmd = new NpgsqlCommand(
            """
            SELECT wr.run_id, wr.generation, wr.revision, wr.status, wr.current_node, wr.active_work_id,
                   wr.graph_digest, wr.deployment_id, wr.run_origin::text, wr.staged_dispatch::text,
                   COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}')
            FROM bifrost_server.workflow_run AS wr
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = wr.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            WHERE wr.tenant = $1
              AND wr.workflow_name = $2
              AND wr.workflow_version = $3
              AND wr.scope = $4
              AND wr.service_schema = $5
            FOR NO KEY UPDATE OF wr
            """,
            conn,
            transaction))
        {
            lockCmd.Parameters.AddWithValue(run.Tenant);
            lockCmd.Parameters.AddWithValue(run.Workflow.Name);
            lockCmd.Parameters.AddWithValue(run.Workflow.Version);
            lockCmd.Parameters.AddWithValue(run.Scope);
            lockCmd.Parameters.AddWithValue(serviceSchema);
            await using var reader = await lockCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return (null, null, false);
            }

            runId = reader.GetGuid(0);
            generation = reader.GetInt64(1);
            revision = reader.GetInt32(2);
            status = reader.GetString(3);
            currentNode = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetString(4);
            activeWorkId = await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetGuid(5);
            graphDigest = reader.GetString(6);
            deploymentId = reader.GetString(7);
            originJson = await reader.IsDBNullAsync(8, cancellationToken) ? null : reader.GetString(8);
            stagedJson = await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetString(9);
            stateJson = reader.GetString(10);
            loopsJson = reader.GetString(11);
        }

        if (runId != WorkflowRunDocument.Key(run) ||
            generation != run.Generation ||
            !string.Equals(graphDigest, run.GraphDigest, StringComparison.Ordinal) ||
            !string.Equals(deploymentId, run.ActivationId, StringComparison.Ordinal))
        {
            return (null, null, false);
        }

        bool isOpen = activeGeneration == run.Generation &&
            (string.Equals(status, "Running", StringComparison.Ordinal) || string.Equals(status, "Waiting", StringComparison.Ordinal));
        if (!isOpen)
        {
            var unchanged = await TryReadKernelRunAsync(dataSource, conn, transaction, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
            return (unchanged, null, false);
        }

        var pending = await ReadPendingKernelLedgerAsync(conn, transaction, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
        if (pending.Count == 0)
        {
            var cancelled = await CancelKernelRunAsync(dataSource, transaction, serviceSchema, run, activeGeneration, decisionId, actor, reason, cancellationToken);
            return (cancelled, null, cancelled is not null && string.Equals(cancelled.Status, "Cancelled", StringComparison.Ordinal));
        }

        if (!compensate)
        {
            var refused = await TryReadKernelRunAsync(dataSource, conn, transaction, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
            return (refused, null, false);
        }

        if (run.Scope.StartsWith(DurableCoordinator.ChildScopePrefix, StringComparison.Ordinal) ||
            await TryReadKernelRollbackStateInTxAsync(conn, transaction, runId, cancellationToken) is not null)
        {
            var existing = await TryReadKernelRunAsync(dataSource, conn, transaction, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
            return (existing, null, false);
        }

        DateTimeOffset rawNow = transactions.Clock.GetUtcNow();
        DateTimeOffset nowUtc = new(rawNow.UtcTicks - (rawNow.UtcTicks % TimeSpan.TicksPerMicrosecond), TimeSpan.Zero);
        var pinnedRun = run with { ActivationId = deploymentId };
        var execution = DurableCoordinator.CreateKernelExecutionStatic(activations, pinnedRun, originJson, nowUtc);
        if (execution is null)
        {
            var missingActivation = await TryReadKernelRunAsync(dataSource, conn, transaction, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
            return (missingActivation, null, false);
        }

        if (activeWorkId is { } workId)
        {
            await using var releaseCmd = new NpgsqlCommand("SELECT bifrost_server.release_slot_v2($1, $2, $3, true)", conn, transaction);
            releaseCmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = [run.Tenant] });
            releaseCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [workId] });
            releaseCmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [Guid.Empty] });
            _ = await releaseCmd.ExecuteScalarAsync(cancellationToken);
        }

        await using (var deleteQueue = new NpgsqlCommand(
            """
            DELETE FROM bifrost_server.workflow_queue
            WHERE tenant = $1
              AND workflow_name = $2
              AND workflow_version = $3
              AND scope = $4
            """,
            conn,
            transaction))
        {
            deleteQueue.Parameters.AddWithValue(run.Tenant);
            deleteQueue.Parameters.AddWithValue(run.Workflow.Name);
            deleteQueue.Parameters.AddWithValue(run.Workflow.Version);
            deleteQueue.Parameters.AddWithValue(run.Scope);
            await deleteQueue.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var clearActive = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run
            SET active_work_id = NULL,
                lease_id = NULL,
                lease_expires_at = NULL
            WHERE run_id = $1
            """,
            conn,
            transaction))
        {
            clearActive.Parameters.AddWithValue(runId);
            await clearActive.ExecuteNonQueryAsync(cancellationToken);
        }

        string defaultPool = ResolveDefaultKernelPool(transactions, activations, pinnedRun);
        var kernelRun = new WorkflowKernel.Run(run.Workflow.Name, run.Workflow.Version, run.Scope, deploymentId, graphDigest, run.Generation);
        var step = PlanKernelRollbackStep(
            execution,
            routes,
            defaultPool,
            pinnedRun,
            revision,
            ParseState(stateJson),
            ParseLoopsJson(loopsJson),
            pending,
            new KernelRollbackIdentity(decisionId, actor, reason, "Cancelled"),
            nowUtc);
        var unwound = await CommitKernelTransitionAsync(
            ControlKernelFor(dataSource, serviceSchema, defaultPool),
            defaultPool,
            run.Tenant,
            kernelRun,
            revision,
            claim: null,
            step.Transition,
            step.Marks,
            callerTransaction: transaction,
            cancellationToken,
            rollback: step.Row,
            retryDelay: step.RetryDelay,
            fromSucceeded: true,
            carriers: transactions.EmbeddedKernel);
        var updated = await TryReadKernelRunAsync(dataSource, conn, transaction, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
        return (updated, unwound.Applied ? unwound : null, unwound.Applied);
    }

    /// <summary>
    /// Plans the next step of a rollback from the state of the run and its pending ledger entries. It runs the
    /// compensation functions of the program and sends nothing to the store, so the caller holds no transaction while it
    /// runs (DR-8).
    /// </summary>
    /// <remarks>
    /// Synchronous compensations run one after the other on the state, and each one adds the mark of its entry. The first
    /// compensation that is a dispatch ends the plan: the run dispatches it, and its completion plans the next step. When
    /// no entry is left, the run ends with the final status of the rollback.
    /// </remarks>
    internal static KernelRollbackStep PlanKernelRollbackStep(
        DurableCoordinator.CoordinatorExecution execution,
        DurableDispatchRoutes? routes,
        string defaultPool,
        WorkflowRunIdentity runIdentity,
        int expectedRevision,
        JsonElement state,
        ImmutableDictionary<string, int> loops,
        IReadOnlyList<KernelLedgerItem> pending,
        KernelRollbackIdentity rollback,
        DateTimeOffset now,
        IReadOnlyList<WorkflowKernel.KernelSideRecord>? marks = null,
        int nextAttempt = 1,
        TimeSpan? retryDelay = null)
    {
        var marked = new List<WorkflowKernel.KernelSideRecord>(marks ?? []);
        foreach (var entry in pending)
        {
            var compContext = new CompensationContext(
                entry.InvocationId.ToString("N"), entry.EffectId, rollback.RollbackId, entry.StepOrd, entry.NodeKey);
            var compDef = execution.Table.FindCompensation(entry.NodeKey, compContext)
                ?? throw new InvalidOperationException($"Node '{entry.NodeKey}' no longer declares its recorded compensation.");
            if (compDef.Dispatch is not null)
            {
                Guid cursorId = Guid.CreateVersion7();
                DateTimeOffset deadline = now.AddHours(1);
                var compIntent = execution.Planner.PrepareCompensation(runIdentity, entry.NodeKey, cursorId, state, compContext, deadline, nextAttempt);
                string compPool = routes?.Find(runIdentity.GraphDigest, compIntent.Job)?.Pool ?? defaultPool;
                TimeSpan? delay = retryDelay is { Ticks: > 0 } positive ? positive : null;
                string compStagedJson = JsonSerializer.Serialize(
                    new EmbeddedKernelStagedDispatch(
                        cursorId,
                        compIntent.InvocationId,
                        EmbeddedKernelStagedDispatch.CompactKey(compIntent.InvocationId, compIntent.OperationKey),
                        deadline.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
                        WakeAtUtc: delay is { } d ? (now + d).UtcDateTime.ToString("O", CultureInfo.InvariantCulture) : null,
                        RollbackId: rollback.RollbackId,
                        CompensationStepOrd: entry.StepOrd,
                        CompensationEntryRunId: entry.EntryRun,
                        CompensationOriginalInvocationId: entry.InvocationId,
                        CompensationEffectId: entry.EffectId,
                        CompensationKey: compDef.Compensation,
                        CompensationAttempt: nextAttempt,
                        RollbackFinalOutcome: rollback.FinalOutcome,
                        RollbackActor: rollback.Actor,
                        RollbackReason: rollback.Reason,
                        RollbackCompleted: false),
                    DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
                var dispatch = new DurableCoordinator.EmbeddedKernelTransition(
                    expectedRevision,
                    runIdentity,
                    execution.Inputs,
                    execution.IngressActor,
                    execution.WorkClass,
                    "Running",
                    state,
                    loops,
                    cursorId,
                    compIntent,
                    deterministicRunId: null,
                    originJson: null,
                    targetPool: compPool,
                    customStagedJson: compStagedJson);
                return new KernelRollbackStep(
                    dispatch,
                    marked,
                    new WorkflowKernel.RollbackRecord(
                        rollback.RollbackId, rollback.Actor, rollback.Reason, rollback.FinalOutcome, entry.StepOrd,
                        WorkflowKernel.InvocationId.From(compIntent.InvocationId), nextAttempt, Completed: false),
                    delay);
            }

            var syncFn = compDef.Function
                ?? throw new InvalidOperationException($"Node '{entry.NodeKey}' declares neither a synchronous nor an asynchronous compensation.");
            var ctxElem = execution.Walker.CompensationArgument(compContext);
            JsonElement reduced = execution.Bindings.Invoke(syncFn, [state, ctxElem]).Clone();
            if (reduced.ValueKind == JsonValueKind.Undefined)
            {
                throw new InvalidOperationException("The compensation binding did not return a valid workflow state.");
            }

            state = reduced;
            marked.Add(WorkflowKernel.KernelSideRecord.LedgerRolledBack(entry.StepOrd, entry.EntryRun));
            nextAttempt = 1;
            retryDelay = null;
        }

        string settledJson = JsonSerializer.Serialize(
            new EmbeddedKernelStagedDispatch(
                Guid.Empty,
                RollbackId: rollback.RollbackId,
                RollbackFinalOutcome: rollback.FinalOutcome,
                RollbackActor: rollback.Actor,
                RollbackReason: rollback.Reason,
                RollbackCompleted: true),
            DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
        var end = new DurableCoordinator.EmbeddedKernelTransition(
            expectedRevision,
            runIdentity,
            execution.Inputs,
            execution.IngressActor,
            execution.WorkClass,
            rollback.FinalOutcome,
            state,
            loops,
            nextCursorId: null,
            nextIntent: null,
            deterministicRunId: null,
            originJson: null,
            customStagedJson: settledJson);
        return new KernelRollbackStep(
            end,
            marked,
            new WorkflowKernel.RollbackRecord(rollback.RollbackId, rollback.Actor, rollback.Reason, rollback.FinalOutcome, null, null, 0, Completed: true),
            null);
    }

    /// <summary>
    /// Reads the ledger entries that the failure of a step of <paramref name="run"/> rolls back. A fork arm gives its
    /// entries to the rollback of its parent, so it has none.
    /// </summary>
    /// <remarks>
    /// A step that succeeds can fail its run in the same commit, for example when the deadline of the next dispatch passed.
    /// Its entry is then in <paramref name="failed"/> and not yet in the store, and it is the newest entry. The caller holds
    /// the lease of the run, so no other writer takes the ordinal that the store gives to the entry. After an operator
    /// restart a step can apply the effect that it applied before. The store holds one entry for each invocation of a run,
    /// so that step has its stored entry and no second one.
    /// </remarks>
    /// <param name="dataSource">The store of the run.</param>
    /// <param name="run">The run that failed.</param>
    /// <param name="failed">The side records of the transition that fails the run.</param>
    /// <param name="cancellationToken">Stops the read.</param>
    /// <returns>The entries in the order in which the rollback takes them.</returns>
    internal static async Task<IReadOnlyList<KernelLedgerItem>> ReadFailureRollbackLedgerAsync(
        NpgsqlDataSource dataSource,
        WorkflowRunIdentity run,
        IReadOnlyList<WorkflowKernel.KernelSideRecord>? failed,
        CancellationToken cancellationToken)
    {
        if (TryParseForkArmScope(run.Scope, out _, out _, out _))
        {
            return [];
        }

        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        var stored = await ReadPendingKernelLedgerAsync(
            conn, null, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
        var applied = failed?.Where(static record => record.Kind == WorkflowKernel.KernelSideRecord.LedgerEntryKind).ToArray() ?? [];
        if (applied.Length == 0)
        {
            return stored;
        }

        await using var cmd = new NpgsqlCommand(
            """
            SELECT wr.run_id,
                   COALESCE((SELECT max(l.step_ord) FROM bifrost_server.workflow_compensation_ledger AS l WHERE l.run_id = wr.run_id), 0),
                   ARRAY(SELECT l.invocation_id FROM bifrost_server.workflow_compensation_ledger AS l
                         WHERE l.run_id = wr.run_id AND l.invocation_id = ANY ($5))
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1 AND wr.workflow_name = $2 AND wr.workflow_version = $3 AND wr.scope = $4
            """,
            conn);
        cmd.Parameters.AddWithValue(run.Tenant);
        cmd.Parameters.AddWithValue(run.Workflow.Name);
        cmd.Parameters.AddWithValue(run.Workflow.Version);
        cmd.Parameters.AddWithValue(run.Scope);
        cmd.Parameters.AddWithValue(Array.ConvertAll(applied, static entry => entry.Uuid1!.Value));
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return stored;
        }

        Guid runId = reader.GetGuid(0);
        long last = reader.GetInt64(1);
        Guid[] known = await reader.GetFieldValueAsync<Guid[]>(2, cancellationToken);
        return
        [
            .. applied.Where(entry => !known.Contains(entry.Uuid1!.Value)).Select((entry, index) => new KernelLedgerItem(last + index + 1, entry.Text1!, entry.Uuid1!.Value, entry.Text2!, runId)).Reverse(),
            .. stored,
        ];
    }

    /// <summary>
    /// Gives the first step of a rollback the records of the transition that it replaces: the ledger entry of the step and
    /// the evidence of a failure. The settlement of a child or of an arm waits for the end of the rollback.
    /// </summary>
    internal static KernelRollbackStep WithRecordsOfFailure(KernelRollbackStep step, IReadOnlyList<WorkflowKernel.KernelSideRecord>? failed) =>
        failed is { Count: > 0 }
            ? step with { Marks = [.. failed.Where(static record => !record.IsSettlement), .. step.Marks] }
            : step;

    /// <summary>
    /// Plans the first step of the rollback of a run whose step failed with no handler. It runs the compensation functions
    /// of the program and reads no store.
    /// </summary>
    /// <returns>The step, or null when there is no entry to roll back.</returns>
    internal static KernelRollbackStep? PlanKernelFailureRollback(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        string defaultPool,
        WorkflowRunIdentity run,
        int expectedRevision,
        JsonElement state,
        ImmutableDictionary<string, int> loops,
        IReadOnlyList<KernelLedgerItem> pending,
        string? runOriginJson,
        string? failureReason,
        DateTimeOffset nowUtc)
    {
        var execution = pending.Count == 0 ? null : DurableCoordinator.CreateKernelExecutionStatic(activations, run, runOriginJson, nowUtc);
        return execution is null
            ? null
            : PlanKernelRollbackStep(
                execution, routes, defaultPool, run, expectedRevision, state, loops, pending,
                new KernelRollbackIdentity(Guid.CreateVersion7(), null, failureReason ?? "unhandled-step-failure", "Failed"), nowUtc);
    }

    /// <summary>
    /// Begins the rollback of a run whose step failed with no handler while the run has ledger entries that are not
    /// rolled back. The step lease of the failed step is the claim: the first rollback step commits under it, as one call
    /// of <c>commit_transition_v1</c> with the marks of its synchronous compensations.
    /// </summary>
    /// <remarks>
    /// The plan runs the compensation functions of the program and reads no store. So each exception of the plan other than
    /// a cancellation is a fault of the program that repeats on each try: the method then writes nothing and gives the
    /// fault, and the caller moves the run to review (DR-5). A fault of the store leaves the method.
    /// </remarks>
    /// <returns>What the attempt did.</returns>
    internal static async Task<KernelFailureRollback> TryStartUnhandledKernelFailureRollbackAsync(
        EmbeddedWorkflowKernelService kernelService,
        WorkflowKernel kernel,
        NpgsqlDataSource dataSource,
        string defaultPool,
        string tenant,
        WorkflowKernel.Run kernelRun,
        int expectedRevision,
        Guid sourceWorkId,
        Guid sourceLeaseId,
        WorkflowRunIdentity runIdentity,
        JsonElement currentState,
        ImmutableDictionary<string, int> currentLoops,
        string? runOriginJson,
        string? failureReason,
        IReadOnlyList<WorkflowKernel.KernelSideRecord>? failedRecords,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken,
        WorkflowKernel.CarrierLeaseClaim? carrierClaim = null)
    {
        var pending = await ReadFailureRollbackLedgerAsync(dataSource, runIdentity, failedRecords, cancellationToken);
        KernelRollbackStep step;
        try
        {
            if (PlanKernelFailureRollback(
                    activations, routes, defaultPool, runIdentity, expectedRevision, currentState, currentLoops, pending, runOriginJson, failureReason,
                    nowUtc) is not { } planned)
            {
                return new KernelFailureRollback.NotStarted();
            }

            step = planned;
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            return new KernelFailureRollback.PlanFailed(error);
        }

        var unwound = await CommitKernelTransitionAsync(
            kernel,
            defaultPool,
            tenant,
            kernelRun,
            expectedRevision,
            carrierClaim is null ? new WorkflowKernel.StepLeaseClaim(WorkflowKernel.WorkId.From(sourceWorkId), WorkflowKernel.LeaseId.From(sourceLeaseId)) : null,
            step.Transition,
            WithRecordsOfFailure(step, failedRecords).Marks,
            callerTransaction: null,
            cancellationToken,
            rollback: step.Row,
            retryDelay: step.RetryDelay,
            carrierClaim: carrierClaim,
            carriers: kernelService);
        if (!unwound.Applied)
        {
            return new KernelFailureRollback.NotStarted();
        }

        NotifyKernelAfterTransitionCommit(kernelService, unwound);
        return new KernelFailureRollback.Started();
    }

    /// <summary>
    /// Plans the step after a compensation ran. A success runs the reducer of the compensation, marks its entry and gives
    /// the next rollback step. A failure with attempts left dispatches the same compensation again after its delay. Any
    /// other failure ends the run, and the rollback stays open. It runs the functions of the program and reads no store.
    /// <paramref name="undone"/> gets the reduced state and the mark of the entry before the next step is planned, so a
    /// caller that moves a failed plan to review commits the undo that ran.
    /// </summary>
    /// <returns>The step, or null when the program does not hold the compensation of <paramref name="compStaged"/>.</returns>
    internal static KernelRollbackStep? PlanKernelCompensationOutcome(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        string defaultPool,
        EmbeddedKernelStepPayload payload,
        EmbeddedKernelStagedDispatch compStaged,
        AllocationOutcome outcome,
        DurableTypedResult? typedResult,
        IReadOnlyList<KernelLedgerItem> pending,
        DateTimeOffset nowUtc,
        Action<JsonElement, WorkflowKernel.KernelSideRecord>? undone = null)
    {
        var run = payload.RunIdentity;
        int expectedRevision = payload.ExpectedRunRevision;
        string originJson = JsonSerializer.Serialize(
            new EmbeddedKernelRunOrigin(
                payload.Inputs.CapturedAt,
                payload.Inputs.FactsJson,
                payload.IngressActor,
                payload.WorkClass is { } wc ? (int)wc : null,
                ExecutionDeadline: payload.Inputs.ExecutionDeadline),
            DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin);
        var execution = DurableCoordinator.CreateKernelExecutionStatic(activations, run, originJson, nowUtc);
        if (execution is null ||
            !execution.Table.Nodes.TryGetValue(payload.Intent.Node, out var nodeDef) ||
            nodeDef.Compensation?.Dispatch is not { } compDispatch ||
            compStaged.RollbackId is not { } rollbackId)
        {
            return null;
        }

        var rollback = new KernelRollbackIdentity(
            rollbackId, compStaged.RollbackActor, compStaged.RollbackReason ?? string.Empty, compStaged.RollbackFinalOutcome ?? "Failed");
        int currentAttempt = compStaged.CompensationAttempt ?? 1;
        if (outcome.Kind == AllocationOutcomeKind.Succeeded)
        {
            JsonElement nextState = compDispatch.OnSuccess is { } reducer && typedResult is not null
                ? execution.Bindings.Invoke(reducer, [payload.State, typedResult.Value]).Clone()
                : payload.State.Clone();
            Guid? entryRun = compStaged.CompensationEntryRunId;
            long? entryStep = compStaged.CompensationStepOrd;
            var rest = pending.Where(item => !(item.StepOrd == entryStep && (entryRun is null || item.EntryRun == entryRun))).ToArray();
            WorkflowKernel.KernelSideRecord? mark = entryStep is { } done ? WorkflowKernel.KernelSideRecord.LedgerRolledBack(done, entryRun) : null;
            if (mark is { } entry)
            {
                undone?.Invoke(nextState, entry);
            }

            return PlanKernelRollbackStep(
                execution, routes, defaultPool, run, expectedRevision, nextState, payload.LoopIterations, rest, rollback, nowUtc,
                marks: mark is { } undoneEntry ? [undoneEntry] : null);
        }

        if (outcome.Kind == AllocationOutcomeKind.Failed && currentAttempt < (compDispatch.Retry?.MaxAttempts ?? 1))
        {
            return PlanKernelRollbackStep(
                execution, routes, defaultPool, run, expectedRevision, payload.State, payload.LoopIterations, pending, rollback, nowUtc,
                nextAttempt: currentAttempt + 1, retryDelay: compDispatch.Retry?.Delay);
        }

        bool review = outcome.Kind == AllocationOutcomeKind.ReviewRequired;
        return new KernelRollbackStep(
            StopRollback(payload, compStaged, review ? "ReviewRequired" : "Failed", payload.State, review ? compStaged.CompensationStepOrd : null, failure: null),
            [],
            Row: null,
            RetryDelay: null);
    }

    /// <summary>
    /// Makes the transition that ends the work of a compensation step while its rollback stays open. The staged data keeps
    /// the identity of the rollback for the readers of the run.
    /// </summary>
    private static DurableCoordinator.EmbeddedKernelTransition StopRollback(
        EmbeddedKernelStepPayload payload,
        EmbeddedKernelStagedDispatch compStaged,
        string status,
        JsonElement state,
        long? activeStep,
        WorkflowKernel.DecisionFailure? failure) =>
        new(
            payload.ExpectedRunRevision,
            payload.RunIdentity,
            payload.Inputs,
            payload.IngressActor,
            payload.WorkClass,
            status,
            state,
            payload.LoopIterations,
            nextCursorId: null,
            nextIntent: null,
            deterministicRunId: null,
            originJson: null,
            customStagedJson: JsonSerializer.Serialize(
                compStaged with { CompensationStepOrd = activeStep, RollbackCompleted = false },
                DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch))
        {
            Failure = failure,
        };

    /// <summary>
    /// Plans the step after a compensation ran, and moves the run to review when a function of the program fails (DR-5).
    /// The plan reads no store, so each exception other than a cancellation repeats on each try, and a retry would run the
    /// compensation job that succeeded again. When the reducer of the job ran, its state and the mark of its entry commit
    /// with the review. When it did not, the entry stays pending and the evidence holds the result of the job.
    /// </summary>
    private static KernelRollbackStep? PlanKernelCompensationOutcomeOrReview(
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        string defaultPool,
        EmbeddedKernelStepPayload payload,
        EmbeddedKernelStagedDispatch compStaged,
        AllocationOutcome outcome,
        DurableTypedResult? typedResult,
        IReadOnlyList<KernelLedgerItem> pending,
        DateTimeOffset nowUtc)
    {
        (JsonElement State, WorkflowKernel.KernelSideRecord Mark)? finished = null;
        try
        {
            return PlanKernelCompensationOutcome(
                activations, routes, defaultPool, payload, compStaged, outcome, typedResult, pending, nowUtc,
                undone: (state, mark) => finished = (state, mark));
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            string? evidence = finished is null && typedResult is { } kept && kept.Value.ValueKind != JsonValueKind.Undefined
                ? "{\"result\":" + kept.Value.GetRawText() + "}"
                : null;
            var failure = WorkflowKernel.DecisionFailure.Of(
                error, WorkflowKernel.DecisionInputKind.Job, payload.Intent.Node, payload.Intent.InvocationId.ToString("D"), evidence);
            return new KernelRollbackStep(
                StopRollback(payload, compStaged, "ReviewRequired", finished?.State ?? payload.State, activeStep: null, failure),
                finished is { } undo ? [undo.Mark] : [],
                Row: null,
                RetryDelay: null);
        }
    }

    /// <summary>
    /// Commits the outcome of a compensation step under its step lease, as <see cref="PlanKernelCompensationOutcome"/>
    /// plans it, or the move to review when a function of the program fails.
    /// </summary>
    /// <returns>True when the outcome committed. False when the program has no such compensation or the claim did not hold.</returns>
    internal static async Task<bool> CompleteKernelCompensationStepAsync(
        EmbeddedWorkflowKernelService kernelService,
        WorkflowKernel kernel,
        NpgsqlDataSource dataSource,
        string defaultPool,
        string tenant,
        WorkflowKernel.Run kernelRun,
        int expectedRevision,
        Guid sourceWorkId,
        Guid sourceLeaseId,
        EmbeddedKernelStepPayload payload,
        EmbeddedKernelStagedDispatch compStaged,
        AllocationOutcome outcome,
        DurableTypedResult? typedResult,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken,
        WorkflowKernel.CarrierLeaseClaim? carrierClaim = null)
    {
        var pending = await ReadPendingKernelLedgerAsync(
            dataSource, tenant, kernelRun.WorkflowName, kernelRun.WorkflowVersion, kernelRun.Scope, cancellationToken);
        if (PlanKernelCompensationOutcomeOrReview(
                activations, routes, defaultPool, payload, compStaged, outcome, typedResult, pending, nowUtc) is not { } step)
        {
            return false;
        }

        WorkflowKernel.StepLeaseClaim? claim = carrierClaim is null
            ? new WorkflowKernel.StepLeaseClaim(WorkflowKernel.WorkId.From(sourceWorkId), WorkflowKernel.LeaseId.From(sourceLeaseId))
            : null;
        var unwound = await CommitKernelTransitionAsync(
            kernel, defaultPool, tenant, kernelRun, expectedRevision, claim, step.Transition, step.Marks, callerTransaction: null, cancellationToken,
            rollback: step.Row, retryDelay: step.RetryDelay, carrierClaim: carrierClaim, carriers: kernelService);
        if (!unwound.Applied)
        {
            return false;
        }

        NotifyKernelAfterTransitionCommit(kernelService, unwound);
        return true;
    }

    internal static async Task<DurableCompensationResult?> TryCancelAndCompensateKernelRunAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        IDurableCompensationEvidence? compensationEvidence,
        WorkflowRunIdentity run,
        DurableCompensationRequest request,
        CancellationToken cancellationToken)
    {
        var dataSource = transactions.DataSource;
        string serviceSchema = transactions.DocumentStore.Options.DatabaseSchemaName;
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return null;
        }

        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        var notice = request.Proof;
        var address = notice.Address;

        Guid compId = DurableCoordinator.CompensationIdentity("visit", address.Tenant, address.InvocationId);
        Guid decDocId = DurableCoordinator.CompensationIdentity("decision", address.Tenant, request.DecisionId);

        await using (var decCheck = new NpgsqlCommand(
            "SELECT compensation_id FROM bifrost_server.workflow_compensation_receipt WHERE service_schema = $1 AND decision_doc_id = $2",
            conn,
            tx))
        {
            decCheck.Parameters.AddWithValue(serviceSchema);
            decCheck.Parameters.AddWithValue(decDocId);
            if (await decCheck.ExecuteScalarAsync(cancellationToken) is Guid existingForDec && existingForDec != compId)
            {
                await tx.RollbackAsync(cancellationToken);
                return new DurableCompensationResult(false, Reason: "The decision already names another compensation.");
            }
        }

        await using (var existingCmd = new NpgsqlCommand(
            """
            SELECT decision_id, tenant, workflow_name, workflow_version, scope, generation,
                   invocation_id, work_id, proof_revision, effect_id, compensation_key, actor,
                   result_state::text, recorded_at
            FROM bifrost_server.workflow_compensation_receipt
            WHERE compensation_id = $1
            """,
            conn,
            tx))
        {
            existingCmd.Parameters.AddWithValue(compId);
            await using var reader = await existingCmd.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                Guid savedDecId = reader.GetGuid(0);
                string savedTenant = reader.GetString(1);
                string savedWf = reader.GetString(2);
                int savedVer = reader.GetInt32(3);
                string savedScope = reader.GetString(4);
                long savedGen = reader.GetInt64(5);
                Guid savedInv = reader.GetGuid(6);
                Guid savedWork = reader.GetGuid(7);
                long savedProofRev = reader.GetInt64(8);
                string savedEffect = reader.GetString(9);
                string savedCompKey = reader.GetString(10);
                string savedActor = reader.GetString(11);
                string savedStateText = reader.GetString(12);
                DateTimeOffset savedAt = await reader.GetFieldValueAsync<DateTimeOffset>(13, cancellationToken);
                await reader.CloseAsync();

                var savedNotice = new OutcomeNotification(new DispatchAddress(savedTenant, savedScope, savedGen, savedInv), savedWork, savedProofRev);
                using var stDoc = JsonDocument.Parse(savedStateText);
                var savedDoc = new WorkflowCompensationDocument(
                    compId,
                    savedDecId,
                    run,
                    savedNotice,
                    savedEffect,
                    savedCompKey,
                    savedActor,
                    stDoc.RootElement.Clone(),
                    savedAt);
                await tx.RollbackAsync(cancellationToken);
                return savedTenant == run.Tenant &&
                    savedWf == run.Workflow.Name &&
                    savedVer == run.Workflow.Version &&
                    savedScope == run.Scope &&
                    savedGen == run.Generation &&
                    savedNotice == notice &&
                    (savedDecId != request.DecisionId || savedActor == request.Actor)
                        ? new DurableCompensationResult(false, savedDoc)
                        : new DurableCompensationResult(false, Reason: "The saved compensation has different evidence.");
            }
        }

        Guid runId;
        int currentRev;
        string status;
        string depId;
        string graphDigest;
        string? originJson;
        string stateJson;
        string loopsJson;
        await using (var rCmd = new NpgsqlCommand(
            """
            SELECT wr.run_id, wr.revision, wr.status, wr.deployment_id, wr.graph_digest, wr.run_origin::text,
                   COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}')
            FROM bifrost_server.workflow_run AS wr
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = wr.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            WHERE wr.service_schema = $1
              AND wr.tenant = $2
              AND wr.workflow_name = $3
              AND wr.workflow_version = $4
              AND wr.scope = $5
              AND wr.generation = $6
            """,
            conn,
            tx))
        {
            rCmd.Parameters.AddWithValue(serviceSchema);
            rCmd.Parameters.AddWithValue(run.Tenant);
            rCmd.Parameters.AddWithValue(run.Workflow.Name);
            rCmd.Parameters.AddWithValue(run.Workflow.Version);
            rCmd.Parameters.AddWithValue(run.Scope);
            rCmd.Parameters.AddWithValue(run.Generation);
            await using var reader = await rCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                await reader.CloseAsync();
                await tx.RollbackAsync(cancellationToken);
                return null;
            }

            runId = reader.GetGuid(0);
            currentRev = reader.GetInt32(1);
            status = reader.GetString(2);
            depId = reader.GetString(3);
            graphDigest = reader.GetString(4);
            originJson = await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetString(5);
            stateJson = reader.GetString(6);
            loopsJson = reader.GetString(7);
        }

        if (compensationEvidence is null ||
            run.Scope.StartsWith(DurableCoordinator.ChildScopePrefix, StringComparison.Ordinal) ||
            status != "Succeeded")
        {
            await tx.RollbackAsync(cancellationToken);
            return new DurableCompensationResult(false, Reason: "The original committed effect could not be established.");
        }

        string? ledgerNode = null;
        await using (var ledCmd = new NpgsqlCommand(
            """
            SELECT node_key
            FROM bifrost_server.workflow_compensation_ledger
            WHERE run_id = $1 AND invocation_id = $2 AND work_id = $3 AND NOT rolled_back
            ORDER BY step_ord DESC
            LIMIT 1
            """,
            conn,
            tx))
        {
            ledCmd.Parameters.AddWithValue(runId);
            ledCmd.Parameters.AddWithValue(address.InvocationId);
            ledCmd.Parameters.AddWithValue(notice.WorkId);
            ledgerNode = await ledCmd.ExecuteScalarAsync(cancellationToken) as string;
        }

        string? verifiedEffect = await compensationEvidence.FindAppliedEffectAsync(tx, notice, cancellationToken);
        await tx.RollbackAsync(cancellationToken);
        var pinnedRun = run with { ActivationId = depId };
        var execution = DurableCoordinator.CreateKernelExecutionStatic(activations, pinnedRun, originJson, transactions.Clock.GetUtcNow());
        if (ledgerNode is null ||
            string.IsNullOrWhiteSpace(verifiedEffect) ||
            execution is null ||
            execution.Table.FindCompensation(ledgerNode, new CompensationContext(address.InvocationId.ToString("N"), verifiedEffect))
                is not { Function: { } compFn } compensation)
        {
            return new DurableCompensationResult(false, Reason: "No authored compensation has verified applied effect evidence.");
        }

        using var st = JsonDocument.Parse(stateJson);
        var ctxJson = execution.Walker.CompensationArgument(new CompensationContext(compensation.Invocation, compensation.Effect));
        JsonElement compState = execution.Bindings.Invoke(compFn, [st.RootElement, ctxJson]).Clone();
        if (compState.ValueKind == JsonValueKind.Undefined)
        {
            throw new InvalidOperationException("The compensation requires a valid workflow state result.");
        }

        await using var fence = await EnterFenceAsync(dataSource, cancellationToken);
        await using var writeTx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        await fence.StageAsync(writeTx, cancellationToken);
        await using (var lockRun = new NpgsqlCommand(
            "SELECT 1 FROM bifrost_server.workflow_run WHERE run_id = $1 AND revision = $2 AND status = 'Succeeded' FOR UPDATE",
            conn,
            writeTx))
        {
            lockRun.Parameters.AddWithValue(runId);
            lockRun.Parameters.AddWithValue(currentRev);
            if (await fence.ScalarInTransactionAsync(lockRun, cancellationToken) is null)
            {
                await writeTx.RollbackAsync(cancellationToken);
                return new DurableCompensationResult(false, Reason: "The workflow moved while its compensation was planned.");
            }
        }

        DateTimeOffset recordedAt = transactions.Clock.GetUtcNow();

        await using (var insRec = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_compensation_receipt
                (compensation_id, decision_doc_id, decision_id, service_schema, tenant, workflow_name, workflow_version,
                 scope, generation, invocation_id, work_id, proof_revision, effect_id, compensation_key, actor, result_state, recorded_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16::jsonb, $17)
            """,
            conn,
            writeTx))
        {
            insRec.Parameters.AddWithValue(compId);
            insRec.Parameters.AddWithValue(decDocId);
            insRec.Parameters.AddWithValue(request.DecisionId);
            insRec.Parameters.AddWithValue(serviceSchema);
            insRec.Parameters.AddWithValue(run.Tenant);
            insRec.Parameters.AddWithValue(run.Workflow.Name);
            insRec.Parameters.AddWithValue(run.Workflow.Version);
            insRec.Parameters.AddWithValue(run.Scope);
            insRec.Parameters.AddWithValue(run.Generation);
            insRec.Parameters.AddWithValue(address.InvocationId);
            insRec.Parameters.AddWithValue(notice.WorkId);
            insRec.Parameters.AddWithValue(notice.Revision);
            insRec.Parameters.AddWithValue(verifiedEffect);
            insRec.Parameters.AddWithValue(compensation.Compensation);
            insRec.Parameters.AddWithValue(request.Actor);
            insRec.Parameters.AddWithValue(compState.GetRawText());
            insRec.Parameters.AddWithValue(recordedAt);
            await insRec.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var updRun = new NpgsqlCommand(
            """
            WITH upd AS (
                UPDATE bifrost_server.workflow_run
                SET revision = $2 + 1,
                    status = 'Cancelled',
                    current_node = NULL,
                    current_effect_scope = NULL,
                    updated_at = $4
                WHERE run_id = $1 AND revision = $2
                RETURNING run_id
            )
            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            SELECT upd.run_id, $2 + 1, $5, NULL, NULL, $3::jsonb, $6::jsonb, '{"c":"00000000-0000-0000-0000-000000000000","ts":"Cancelled"}'::jsonb, $4
            FROM upd
            """,
            conn,
            writeTx))
        {
            updRun.Parameters.AddWithValue(runId);
            updRun.Parameters.AddWithValue(currentRev);
            updRun.Parameters.AddWithValue(compState.GetRawText());
            updRun.Parameters.AddWithValue(recordedAt);
            updRun.Parameters.AddWithValue(run.Generation);
            updRun.Parameters.AddWithValue(loopsJson);
            await updRun.ExecuteNonQueryAsync(cancellationToken);
        }

        await fence.CommitAsync(writeTx, cancellationToken);
        var savedReceipt = new WorkflowCompensationDocument(
            compId,
            request.DecisionId,
            pinnedRun,
            notice,
            verifiedEffect,
            compensation.Compensation,
            request.Actor,
            compState,
            recordedAt);
        return new DurableCompensationResult(true, savedReceipt);
    }

    /// <summary>
    /// Rolls back a kernel run for an operator. The host reads the run and its pending ledger entries with no lock,
    /// plans the first rollback step with no transaction open, and commits it as one call of
    /// <c>commit_transition_v1</c>. A run that waits at a fork whose arms still run is marked for quiescing instead; its
    /// join wake begins the rollback.
    /// </summary>
    internal static async Task<DurableRollbackResult?> TryRollbackKernelWorkflowAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes? routes,
        WorkflowRunIdentity run,
        DurableRollbackRequest request,
        CancellationToken cancellationToken)
    {
        var dataSource = transactions.DataSource;
        string serviceSchema = transactions.DocumentStore.Options.DatabaseSchemaName;
        await using var conn = await dataSource.OpenConnectionAsync(cancellationToken);
        if (!await IsWorkflowSchemaPresentAsync(dataSource, conn, null, cancellationToken))
        {
            return null;
        }

        Guid runId;
        int currentRev;
        string status;
        string? currentNode;
        bool leaseLive;
        string depId;
        string graphDigest;
        string? originJson;
        string? stagedJson;
        string stateJson;
        string loopsJson;
        await using (var rCmd = new NpgsqlCommand(
            """
            SELECT wr.run_id, wr.revision, wr.status, wr.current_node,
                   (wr.active_work_id IS NOT NULL AND wr.lease_id IS NOT NULL AND wr.lease_expires_at > clock_timestamp()),
                   wr.deployment_id, wr.graph_digest, wr.run_origin::text, wr.staged_dispatch::text,
                   COALESCE(cp.state_envelope::text, '{}'), COALESCE(cp.loop_iterations::text, '{}')
            FROM bifrost_server.workflow_run AS wr
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = wr.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            WHERE wr.service_schema = $1
              AND wr.tenant = $2
              AND wr.workflow_name = $3
              AND wr.workflow_version = $4
              AND wr.scope = $5
              AND wr.generation = $6
            """,
            conn))
        {
            rCmd.Parameters.AddWithValue(serviceSchema);
            rCmd.Parameters.AddWithValue(run.Tenant);
            rCmd.Parameters.AddWithValue(run.Workflow.Name);
            rCmd.Parameters.AddWithValue(run.Workflow.Version);
            rCmd.Parameters.AddWithValue(run.Scope);
            rCmd.Parameters.AddWithValue(run.Generation);
            await using var reader = await rCmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            runId = reader.GetGuid(0);
            currentRev = reader.GetInt32(1);
            status = reader.GetString(2);
            currentNode = await reader.IsDBNullAsync(3, cancellationToken) ? null : reader.GetString(3);
            leaseLive = reader.GetBoolean(4);
            depId = reader.GetString(5);
            graphDigest = reader.GetString(6);
            originJson = await reader.IsDBNullAsync(7, cancellationToken) ? null : reader.GetString(7);
            stagedJson = await reader.IsDBNullAsync(8, cancellationToken) ? null : reader.GetString(8);
            stateJson = reader.GetString(9);
            loopsJson = reader.GetString(10);
        }

        if (run.Scope.StartsWith(DurableCoordinator.ChildScopePrefix, StringComparison.Ordinal) &&
            !run.Scope.StartsWith(RerunChildScopePrefix, StringComparison.Ordinal))
        {
            return new DurableRollbackResult(false, Reason: "Child workflow generations are owned by their parent run.");
        }

        if (await TryReadKernelRollbackStateInTxAsync(conn, null, runId, cancellationToken) is { } existingRb)
        {
            return existingRb.RollbackId == request.DecisionId &&
                existingRb.Actor == request.Actor &&
                existingRb.Reason == request.Reason
                    ? new DurableRollbackResult(false, existingRb)
                    : new DurableRollbackResult(false, existingRb, Reason: "A rollback is already recorded for this workflow generation.");
        }

        var pending = await ReadPendingKernelLedgerAsync(dataSource, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
        if (pending.Count == 0)
        {
            return new DurableRollbackResult(false, Reason: "The workflow has no completed compensable visits to roll back.");
        }

        if (status == "ReviewRequired")
        {
            return new DurableRollbackResult(false, Reason: "The active forward visit cannot be rolled back while awaiting operator review.");
        }

        if (status == "Running" && leaseLive)
        {
            return new DurableRollbackResult(false, Reason: "The active forward visit is claimed and has not yet reached a terminal boundary.");
        }

        DateTimeOffset rawNow = transactions.Clock.GetUtcNow();
        DateTimeOffset nowUtc = new(rawNow.UtcTicks - (rawNow.UtcTicks % TimeSpan.TicksPerMicrosecond), TimeSpan.Zero);
        var pinnedRun = run with { ActivationId = depId };
        var execution = DurableCoordinator.CreateKernelExecutionStatic(activations, pinnedRun, originJson, nowUtc);
        if (execution is null)
        {
            return new DurableRollbackResult(false, Reason: "The workflow activation is unavailable.");
        }

        if (status == "Waiting" && currentNode is not null && execution.Table.Nodes.TryGetValue(currentNode, out var curDef)
            && curDef.Kind == NodeKind.Fork
            && (string.IsNullOrWhiteSpace(stagedJson) ? null : JsonSerializer.Deserialize(stagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch))
                is { CursorId: var forkId })
        {
            if (await TryQuiesceKernelForkAsync(dataSource, conn, serviceSchema, runId, pinnedRun, currentRev, forkId, request, cancellationToken) is { } quiesced)
            {
                return quiesced;
            }

            pending = await ReadPendingKernelLedgerAsync(dataSource, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, cancellationToken);
        }

        string defaultPool = ResolveDefaultKernelPool(transactions, activations, pinnedRun);
        var kernelRun = new WorkflowKernel.Run(run.Workflow.Name, run.Workflow.Version, run.Scope, depId, graphDigest, run.Generation);
        var step = PlanKernelRollbackStep(
            execution, routes, defaultPool, pinnedRun, currentRev, ParseState(stateJson), ParseLoopsJson(loopsJson), pending,
            new KernelRollbackIdentity(request.DecisionId, request.Actor, request.Reason, "Cancelled"), nowUtc);
        var unwound = await CommitKernelTransitionAsync(
            ControlKernelFor(dataSource, serviceSchema, defaultPool),
            defaultPool,
            run.Tenant,
            kernelRun,
            currentRev,
            claim: null,
            step.Transition,
            step.Marks,
            callerTransaction: null,
            cancellationToken,
            rollback: step.Row,
            retryDelay: step.RetryDelay,
            fromSucceeded: true,
            carriers: transactions.EmbeddedKernel);
        if (!unwound.Applied)
        {
            return new DurableRollbackResult(false, Reason: "Unable to advance workflow rollback.");
        }

        var finalRb = await TryReadKernelRollbackStateInTxAsync(conn, null, runId, cancellationToken);
        NotifyKernelAfterTransitionCommit(transactions, unwound);
        return new DurableRollbackResult(true, finalRb, unwound.FirstIntent);
    }

    /// <summary>
    /// Marks the open fork of a waiting run for quiescing and records the rollback, when arms of the fork still run. The
    /// run does not move: the join wake of the fork begins the rollback when the last arm settles. No binding runs here.
    /// </summary>
    /// <returns>The accepted result, or null when the fork has no running arm and the rollback can begin now.</returns>
    private static async Task<DurableRollbackResult?> TryQuiesceKernelForkAsync(
        NpgsqlDataSource dataSource,
        NpgsqlConnection conn,
        string serviceSchema,
        Guid runId,
        WorkflowRunIdentity pinnedRun,
        int expectedRevision,
        Guid forkId,
        DurableRollbackRequest request,
        CancellationToken cancellationToken)
    {
        await using var fence = await EnterFenceAsync(dataSource, cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        await fence.StageAsync(tx, cancellationToken);
        await using (var lockRun = new NpgsqlCommand(
            "SELECT 1 FROM bifrost_server.workflow_run WHERE run_id = $1 AND revision = $2 AND status = 'Waiting' FOR NO KEY UPDATE",
            conn,
            tx))
        {
            lockRun.Parameters.AddWithValue(runId);
            lockRun.Parameters.AddWithValue(expectedRevision);
            if (await fence.ScalarInTransactionAsync(lockRun, cancellationToken) is null)
            {
                await tx.RollbackAsync(cancellationToken);
                return new DurableRollbackResult(false, Reason: "Unable to advance workflow rollback.");
            }
        }

        await using (var quiesce = new NpgsqlCommand(
            "UPDATE bifrost_server.workflow_join_barrier SET quiescing = true WHERE barrier_id = $1 AND NOT joined AND remaining_arms > 0 RETURNING remaining_arms",
            conn,
            tx))
        {
            quiesce.Parameters.AddWithValue(forkId);
            if (await quiesce.ExecuteScalarAsync(cancellationToken) is not int)
            {
                await tx.RollbackAsync(cancellationToken);
                return null;
            }
        }

        await UpsertKernelRollbackRowInTxAsync(
            conn,
            tx,
            serviceSchema,
            runId,
            pinnedRun,
            request.DecisionId,
            request.Actor,
            request.Reason,
            "Cancelled",
            quiescingForkId: forkId,
            activeStepOrd: null,
            activeCompInv: null,
            activeAttempt: 0,
            completed: false,
            cancellationToken);
        await fence.CommitAsync(tx, cancellationToken);
        return new DurableRollbackResult(true, new WorkflowRollbackState(request.DecisionId, request.Reason, request.Actor, EdgeKind.Cancelled, forkId));
    }

    internal static async Task<WorkflowWorkRerunResult> IssueKernelWorkRerunInTxAsync(
        WorkflowTransactions transactions,
        WorkflowActivationCatalog activations,
        DurableDispatchRoutes routes,
        WorkflowTransactionContext context,
        RemoteJobPrincipal principal,
        WorkflowWorkRerun request,
        IWorkflowWorkRerunAccess access,
        IWorkerEffectPlan? effects,
        WorkflowEffectJournal? journal,
        CancellationToken cancellationToken)
    {
        var conn = context.Transaction.Connection!;
        var tx = context.Transaction;
        string serviceSchema = transactions.DocumentStore.Options.DatabaseSchemaName;
        var address = request.Parent;

        var kernelWork = await TryResolveKernelWorkByWorkIdAsync(
            transactions.DataSource,
            serviceSchema,
            address.Tenant,
            request.ParentWorkId,
            cancellationToken);
        if (kernelWork is null)
        {
            await using var priorMatchCmd = new NpgsqlCommand(
                """
                SELECT 1
                FROM bifrost_server.workflow_work_rerun
                WHERE parent_work_id = $1
                  AND service_schema = $2
                  AND tenant = $3
                  AND scope = $4
                  AND generation = $5
                  AND parent_invocation_id = $6
                """,
                conn,
                tx);
            priorMatchCmd.Parameters.AddWithValue(request.ParentWorkId);
            priorMatchCmd.Parameters.AddWithValue(serviceSchema);
            priorMatchCmd.Parameters.AddWithValue(address.Tenant);
            priorMatchCmd.Parameters.AddWithValue(address.Scope);
            priorMatchCmd.Parameters.AddWithValue(address.Generation);
            priorMatchCmd.Parameters.AddWithValue(address.InvocationId);
            if (await priorMatchCmd.ExecuteScalarAsync(cancellationToken) is not null)
            {
                var byInv = await TryResolveKernelWorkByInvocationIdAsync(
                    transactions.DataSource,
                    serviceSchema,
                    address.Tenant,
                    address.InvocationId,
                    cancellationToken);
                if (byInv is not null)
                {
                    kernelWork = byInv with { WorkId = request.ParentWorkId };
                }
            }
        }

        if (kernelWork is null ||
            kernelWork.RunRow.Scope != address.Scope ||
            kernelWork.RunRow.Generation != address.Generation ||
            kernelWork.InvocationId != address.InvocationId ||
            DurableCoordinator.ReconstructKernelIntentStatic(activations, kernelWork) is not { } originalIntent ||
            !await access.AllowsAsync(principal, originalIntent, request, cancellationToken))
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.NotFound);
        }

        await using (var decCollisionCmd = new NpgsqlCommand(
            "SELECT parent_work_id FROM bifrost_server.workflow_work_rerun WHERE tenant = $1 AND decision_id = $2",
            conn,
            tx))
        {
            decCollisionCmd.Parameters.AddWithValue(address.Tenant);
            decCollisionCmd.Parameters.AddWithValue(request.DecisionId);
            if (await decCollisionCmd.ExecuteScalarAsync(cancellationToken) is Guid otherParent &&
                otherParent != request.ParentWorkId)
            {
                return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Conflict);
            }
        }

        await using (var priorCmd = new NpgsqlCommand(
            """
            SELECT decision_id, expected_work_revision, actor, reason, root_work_id, child_scope,
                   child_invocation_id, child_work_id, parent_outcome_revision, external_case_id,
                   external_case_revision, issued_at
            FROM bifrost_server.workflow_work_rerun
            WHERE parent_work_id = $1
            """,
            conn,
            tx))
        {
            priorCmd.Parameters.AddWithValue(request.ParentWorkId);
            await using var reader = await priorCmd.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                Guid savedDecId = reader.GetGuid(0);
                long savedExpRev = reader.GetInt64(1);
                string savedActor = reader.GetString(2);
                string savedReason = reader.GetString(3);
                Guid rootWorkId = reader.GetGuid(4);
                string childScope = reader.GetString(5);
                Guid childInvId = reader.GetGuid(6);
                Guid priorChildWorkId = reader.GetGuid(7);
                long parentOutRev = reader.GetInt64(8);
                Guid? extCase = await reader.IsDBNullAsync(9, cancellationToken) ? null : reader.GetGuid(9);
                long? extRev = await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetInt64(10);
                DateTimeOffset issuedAt = await reader.GetFieldValueAsync<DateTimeOffset>(11, cancellationToken);
                await reader.CloseAsync();

                bool sameExt = request.ExternalEffect is null
                    ? extCase is null
                    : extCase == request.ExternalEffect.CaseId && extRev == request.ExternalEffect.Revision;
                if (savedDecId == request.DecisionId &&
                    savedExpRev == request.ExpectedWorkRevision &&
                    savedActor == principal.ActorId &&
                    savedReason == request.Reason &&
                    sameExt)
                {
                    var replayReceipt = new WorkflowWorkRerunReceipt(
                        new WorkflowWorkLineage(request.ParentWorkId, rootWorkId),
                        new DispatchAddress(address.Tenant, childScope, childScope == address.Scope ? address.Generation : 1, childInvId),
                        new AllocationReceipt(childInvId, priorChildWorkId, issuedAt),
                        parentOutRev);
                    return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Existing, replayReceipt);
                }

                return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Conflict);
            }
        }

        if (request.ExpectedWorkRevision != 1)
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Conflict);
        }

        var row = kernelWork.RunRow;
        if (originalIntent.Executable is null ||
            WorkflowProgramResolver.For(activations).FindPinnedActivation(row.Tenant, row.ActivationId, row.GraphDigest) is not { } activation ||
            !activation.Manifest.Workers.Contains(originalIntent.Executable) ||
            routes.Find(row.GraphDigest, originalIntent.Job) is not { } route)
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
        }

        string lockedStatus;
        Guid? lockedStopDecisionId;
        await using (var lockRunCmd = new NpgsqlCommand(
            "SELECT status, stop_decision_id FROM bifrost_server.workflow_run WHERE run_id = $1 FOR UPDATE",
            conn,
            tx))
        {
            lockRunCmd.Parameters.AddWithValue(WorkflowRunDocument.Key(originalIntent.Run));
            await using var lockReader = await lockRunCmd.ExecuteReaderAsync(cancellationToken);
            if (!await lockReader.ReadAsync(cancellationToken))
            {
                return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.NotFound);
            }

            lockedStatus = lockReader.GetString(0);
            lockedStopDecisionId = await lockReader.IsDBNullAsync(1, cancellationToken) ? null : lockReader.GetGuid(1);
        }

        DateTimeOffset rawNow = transactions.Clock.GetUtcNow();
        DateTimeOffset nowUtc = new(rawNow.UtcTicks - (rawNow.UtcTicks % TimeSpan.TicksPerMicrosecond), TimeSpan.Zero);
        if (originalIntent.AdmissionDeadline <= nowUtc)
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.DeadlineElapsed);
        }

        bool isCancelled = kernelWork.TerminalOutcome == AllocationOutcomeKind.Cancelled &&
            (lockedStatus is "Cancelled" or "Stopped");
        bool isReview = lockedStatus == "ReviewRequired" &&
            !string.IsNullOrEmpty(kernelWork.StepNode);

        if (!isCancelled && !isReview)
        {
            return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
        }

        Guid inheritedEffectId = kernelWork.StepStaged?.InheritedEffectId
            ?? (Guid.TryParseExact(kernelWork.StepEffectScope ?? row.CurrentEffectScope, "N", out var parsedEff) ? parsedEff : kernelWork.InvocationId);
        WorkflowEffectTransfer? transfer = null;

        if (isCancelled)
        {
            if (request.ExternalEffect is not null ||
                kernelWork.StepStaged?.EffectTransfer is not null ||
                kernelWork.Attempt > 0 ||
                lockedStopDecisionId is null ||
                TryParseForkArmScope(row.Scope, out _, out _, out _) ||
                row.Scope.StartsWith(DurableCoordinator.ChildScopePrefix, StringComparison.Ordinal) ||
                await WorkflowEffectJournal.HasVisitEffectCasesAsync(context, address, cancellationToken, unclaimed: true))
            {
                return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
            }
        }
        else
        {
            if (effects is null || journal is null)
            {
                return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
            }

            using var inputDoc = JsonDocument.Parse(originalIntent.InputBytes.AsMemory());
            var isoReq = new IsolatedWorkerRequest(
                Guid.CreateVersion7(),
                address,
                inheritedEffectId,
                row.ActivationId,
                originalIntent.Executable,
                originalIntent.InputSchema,
                originalIntent.ResultSchema,
                inputDoc.RootElement.Clone(),
                nowUtc.AddMinutes(5),
                SpendLimit: 1)
            {
                WorkId = request.ParentWorkId,
                OperationKey = originalIntent.OperationKey,
            };
            var manifest = effects.Describe(isoReq);

            if (request.ExternalEffect is { } reviewed)
            {
                var priorTransfer = kernelWork.StepStaged?.EffectTransfer;
                if (manifest is not { Count: 1 } ||
                    manifest.Single().Key.OccurrenceId != inheritedEffectId ||
                    (priorTransfer is not null && (priorTransfer.CaseId != reviewed.CaseId || priorTransfer.Intent != manifest.Single())))
                {
                    return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
                }

                transfer = await journal.VerifyTransferAsync(
                    context,
                    priorTransfer?.Original ?? address,
                    priorTransfer?.OriginalWorkId ?? request.ParentWorkId,
                    reviewed,
                    manifest.Single(),
                    cancellationToken);
                if (transfer is null)
                {
                    return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
                }
            }
            else if (kernelWork.StepStaged?.EffectTransfer is not null ||
                manifest is not { Count: 0 } ||
                await WorkflowEffectJournal.HasVisitEffectCasesAsync(context, address, cancellationToken))
            {
                return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Ineligible);
            }
        }

        Guid rootWork = request.ParentWorkId;
        await using (var rootLookup = new NpgsqlCommand(
            "SELECT root_work_id FROM bifrost_server.workflow_work_rerun WHERE child_work_id = $1 LIMIT 1",
            conn,
            tx))
        {
            rootLookup.Parameters.AddWithValue(request.ParentWorkId);
            if (await rootLookup.ExecuteScalarAsync(cancellationToken) is Guid foundRoot)
            {
                rootWork = foundRoot;
            }
        }

        Guid childInvocationId = Guid.CreateVersion7();
        Guid childWorkId = Guid.CreateVersion7();
        Guid childCursorId = Guid.CreateVersion7();
        bool forkNewRun = isCancelled;
        string targetScope = forkNewRun ? $"{RerunChildScopePrefix}{childInvocationId:N}" : row.Scope;
        long targetGen = forkNewRun ? 1 : row.Generation;

        var targetRunIdentity = originalIntent.Run with { Scope = targetScope, Generation = targetGen };
        var replacementIntent = originalIntent with
        {
            Run = targetRunIdentity,
            InvocationId = childInvocationId,
            CursorId = childCursorId,
            OperationKey = childInvocationId.ToString("N"),
        };

        string stagedJson = JsonSerializer.Serialize(
            new EmbeddedKernelStagedDispatch(
                childCursorId,
                childInvocationId,
                EmbeddedKernelStagedDispatch.CompactKey(childInvocationId, replacementIntent.OperationKey),
                replacementIntent.AdmissionDeadline.UtcDateTime.ToString("O", CultureInfo.InvariantCulture),
                InheritedEffectId: inheritedEffectId,
                EffectTransfer: transfer),
            DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch);
        string effectScope = inheritedEffectId.ToString("N");
        string originJson = row.Origin is not null
            ? JsonSerializer.Serialize(row.Origin, DurableDefaultJsonContext.Default.EmbeddedKernelRunOrigin)
            : string.Empty;

        if (forkNewRun)
        {
            var forkedKernelRun = new WorkflowKernel.Run(
                row.WorkflowName,
                row.WorkflowVersion,
                targetScope,
                row.ActivationId,
                row.GraphDigest,
                1);
            Guid forkedRunId = WorkflowRunDocument.Key(targetRunIdentity);
            bool seeded = await SeedZeroRevisionKernelRunInTxAsync(
                conn,
                tx,
                serviceSchema,
                address.Tenant,
                forkedKernelRun,
                forkedRunId,
                replacementIntent.OperationKey,
                originJson,
                kernelWork.StepStateJson,
                row.LoopsJson,
                cancellationToken);
            if (!seeded)
            {
                return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Conflict);
            }

            await using var updForked = new NpgsqlCommand(
                """
                WITH upd AS (
                    UPDATE bifrost_server.workflow_run
                    SET revision = 1,
                        status = 'Running',
                        current_node = $2,
                        current_effect_scope = $3,
                        staged_dispatch = $4::jsonb,
                        updated_at = $5
                    WHERE run_id = $1
                    RETURNING run_id
                )
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT upd.run_id, 1, 1, $2, $3, $6::jsonb, $7::jsonb, $4::jsonb, $5
                FROM upd
                """,
                conn,
                tx);
            updForked.Parameters.AddWithValue(forkedRunId);
            updForked.Parameters.AddWithValue(kernelWork.StepNode);
            updForked.Parameters.AddWithValue(effectScope);
            updForked.Parameters.AddWithValue(stagedJson);
            updForked.Parameters.AddWithValue(nowUtc);
            updForked.Parameters.AddWithValue(kernelWork.StepStateJson);
            updForked.Parameters.AddWithValue(string.IsNullOrWhiteSpace(row.LoopsJson) ? "{}" : row.LoopsJson);
            await updForked.ExecuteNonQueryAsync(cancellationToken);
        }
        else
        {
            await using var updReview = new NpgsqlCommand(
                """
                WITH upd AS (
                    UPDATE bifrost_server.workflow_run
                    SET revision = $2 + 1,
                        status = 'Running',
                        current_node = $3,
                        current_effect_scope = $4,
                        staged_dispatch = $5::jsonb,
                        active_work_id = NULL,
                        lease_id = NULL,
                        lease_expires_at = NULL,
                        attempt = 0,
                        updated_at = $6
                    WHERE run_id = $1
                      AND revision = $2
                      AND status = 'ReviewRequired'
                    RETURNING run_id
                )
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT upd.run_id, $2 + 1, $9, $3, $4, $7::jsonb, $8::jsonb, $5::jsonb, $6
                FROM upd
                RETURNING run_id
                """,
                conn,
                tx);
            updReview.Parameters.AddWithValue(row.RunId);
            updReview.Parameters.AddWithValue(row.Revision);
            updReview.Parameters.AddWithValue(kernelWork.StepNode);
            updReview.Parameters.AddWithValue(effectScope);
            updReview.Parameters.AddWithValue(stagedJson);
            updReview.Parameters.AddWithValue(nowUtc);
            updReview.Parameters.AddWithValue(kernelWork.StepStateJson);
            updReview.Parameters.AddWithValue(string.IsNullOrWhiteSpace(row.LoopsJson) ? "{}" : row.LoopsJson);
            updReview.Parameters.AddWithValue(row.Generation);
            if (await updReview.ExecuteScalarAsync(cancellationToken) is null)
            {
                return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Conflict);
            }
        }

        await using (var enqueueCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_queue
                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind, reserved_work_id)
            VALUES ($1, $2, $3, $4, $5, $6, $7, NULL, 3, $8)
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
            SET pool = EXCLUDED.pool,
                invocation_id = EXCLUDED.invocation_id,
                queued_at = EXCLUDED.queued_at,
                not_before = NULL,
                queue_kind = 3,
                reserved_work_id = EXCLUDED.reserved_work_id
            """,
            conn,
            tx))
        {
            enqueueCmd.Parameters.AddWithValue(route.Pool);
            enqueueCmd.Parameters.AddWithValue(address.Tenant);
            enqueueCmd.Parameters.AddWithValue(row.WorkflowName);
            enqueueCmd.Parameters.AddWithValue(row.WorkflowVersion);
            enqueueCmd.Parameters.AddWithValue(targetScope);
            enqueueCmd.Parameters.AddWithValue(childInvocationId);
            enqueueCmd.Parameters.AddWithValue(nowUtc);
            enqueueCmd.Parameters.AddWithValue(childWorkId);
            await enqueueCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        long parentOutcomeRev = 2;
        await using (var recCmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_work_rerun
                (parent_work_id, service_schema, tenant, workflow_name, workflow_version, scope, generation,
                 parent_invocation_id, decision_id, expected_work_revision, actor, reason, root_work_id,
                 child_scope, child_invocation_id, child_work_id, child_cursor_id, parent_outcome_revision,
                 external_case_id, external_case_revision, issued_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21)
            """,
            conn,
            tx))
        {
            recCmd.Parameters.AddWithValue(request.ParentWorkId);
            recCmd.Parameters.AddWithValue(serviceSchema);
            recCmd.Parameters.AddWithValue(address.Tenant);
            recCmd.Parameters.AddWithValue(row.WorkflowName);
            recCmd.Parameters.AddWithValue(row.WorkflowVersion);
            recCmd.Parameters.AddWithValue(row.Scope);
            recCmd.Parameters.AddWithValue(row.Generation);
            recCmd.Parameters.AddWithValue(address.InvocationId);
            recCmd.Parameters.AddWithValue(request.DecisionId);
            recCmd.Parameters.AddWithValue(request.ExpectedWorkRevision);
            recCmd.Parameters.AddWithValue(principal.ActorId);
            recCmd.Parameters.AddWithValue(request.Reason);
            recCmd.Parameters.AddWithValue(rootWork);
            recCmd.Parameters.AddWithValue(targetScope);
            recCmd.Parameters.AddWithValue(childInvocationId);
            recCmd.Parameters.AddWithValue(childWorkId);
            recCmd.Parameters.AddWithValue(childCursorId);
            recCmd.Parameters.AddWithValue(parentOutcomeRev);
            recCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = request.ExternalEffect?.CaseId is { } ec ? ec : DBNull.Value });
            recCmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = request.ExternalEffect?.Revision is { } er ? er : DBNull.Value });
            recCmd.Parameters.AddWithValue(nowUtc);
            await recCmd.ExecuteNonQueryAsync(cancellationToken);
        }

        context.StageQueuedCarrierWake(route.Pool);

        var issuedReceipt = new WorkflowWorkRerunReceipt(
            new WorkflowWorkLineage(request.ParentWorkId, rootWork),
            replacementIntent.Address,
            new AllocationReceipt(childInvocationId, childWorkId, nowUtc),
            parentOutcomeRev);
        return new WorkflowWorkRerunResult(WorkflowWorkRerunStatus.Issued, issuedReceipt);
    }

    private static async Task UpsertKernelRollbackRowInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string serviceSchema,
        Guid runId,
        WorkflowRunIdentity run,
        Guid rollbackId,
        string? actor,
        string reason,
        string finalOutcome,
        Guid? quiescingForkId,
        long? activeStepOrd,
        Guid? activeCompInv,
        int activeAttempt,
        bool completed,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_rollback
                (run_id, service_schema, tenant, workflow_name, workflow_version, scope, generation,
                 rollback_id, actor, reason, final_outcome, quiescing_fork_id, active_step_ord,
                 active_comp_invocation_id, active_attempt, completed, started_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, clock_timestamp())
            ON CONFLICT (run_id) DO UPDATE
            SET quiescing_fork_id = EXCLUDED.quiescing_fork_id,
                active_step_ord = EXCLUDED.active_step_ord,
                active_comp_invocation_id = EXCLUDED.active_comp_invocation_id,
                active_attempt = EXCLUDED.active_attempt,
                completed = EXCLUDED.completed,
                completed_at = CASE WHEN EXCLUDED.completed THEN clock_timestamp() ELSE bifrost_server.workflow_rollback.completed_at END
            """,
            conn,
            tx);
        cmd.Parameters.AddWithValue(runId);
        cmd.Parameters.AddWithValue(serviceSchema);
        cmd.Parameters.AddWithValue(run.Tenant);
        cmd.Parameters.AddWithValue(run.Workflow.Name);
        cmd.Parameters.AddWithValue(run.Workflow.Version);
        cmd.Parameters.AddWithValue(run.Scope);
        cmd.Parameters.AddWithValue(run.Generation);
        cmd.Parameters.AddWithValue(rollbackId);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)actor ?? DBNull.Value });
        cmd.Parameters.AddWithValue(reason);
        cmd.Parameters.AddWithValue(finalOutcome);
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = quiescingForkId is { } qf ? qf : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = activeStepOrd is { } ord ? ord : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Uuid, Value = activeCompInv is { } inv ? inv : DBNull.Value });
        cmd.Parameters.AddWithValue(activeAttempt);
        cmd.Parameters.AddWithValue(completed);
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<WorkflowRollbackState?> TryReadKernelRollbackStateInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        Guid runId,
        CancellationToken cancellationToken)
    {
        await using var cmd = new NpgsqlCommand(
            """
            SELECT rollback_id, reason, actor, final_outcome, quiescing_fork_id,
                   active_step_ord, active_comp_invocation_id, active_attempt, completed
            FROM bifrost_server.workflow_rollback
            WHERE run_id = $1
            """,
            conn,
            tx);
        cmd.Parameters.AddWithValue(runId);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        EdgeKind finalEdge = reader.GetString(3) switch
        {
            "Failed" or "Failure" => EdgeKind.Failure,
            "Superseded" => EdgeKind.Superseded,
            _ => EdgeKind.Cancelled,
        };
        return new WorkflowRollbackState(
            reader.GetGuid(0),
            reader.GetString(1),
            await reader.IsDBNullAsync(2, cancellationToken) ? null : reader.GetString(2),
            finalEdge,
            await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetGuid(4),
            await reader.IsDBNullAsync(5, cancellationToken) ? null : reader.GetInt64(5),
            await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetGuid(6),
            reader.GetInt32(7),
            reader.GetBoolean(8));
    }

    private static ImmutableDictionary<string, int> ParseLoopsJson(string? loopsJson) =>
        string.IsNullOrWhiteSpace(loopsJson) || loopsJson == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(loopsJson, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32)
                ?? ImmutableDictionary<string, int>.Empty;

    /// <summary>
    /// Decides whether a kernel visit owns the carrier lease of an effect claim (defect B-16). The caller already holds
    /// the generation row. The first statement locks the run row of the claim and returns its lease expiry, so a writer
    /// of the lease makes the decision wait. The second statement samples the clock once, after the lock. An expiry
    /// equal to the sample is stale, and the decision takes no time from the caller.
    /// </summary>
    internal static async Task<(bool Owned, WorkflowEffectTransfer? EffectTransfer)> TryObserveOwnedKernelVisitInTxAsync(
        WorkflowTransactionContext context,
        WorkflowEffectClaim claim,
        CancellationToken cancellationToken)
    {
        var conn = context.Transaction.Connection;
        if (conn is null || !await IsWorkflowSchemaPresentAsync(null, conn, context.Transaction, cancellationToken))
        {
            return (false, null);
        }

        await using var batch = new NpgsqlBatch(conn, context.Transaction);
        var cmd = new NpgsqlBatchCommand(
            """
            SELECT wr.staged_dispatch::text, wr.lease_expires_at
            FROM bifrost_server.workflow_slot AS ws
            JOIN bifrost_server.workflow_run AS wr
              ON wr.tenant = ws.tenant
             AND wr.workflow_name = ws.workflow_name
             AND wr.workflow_version = ws.workflow_version
             AND wr.scope = ws.scope
            WHERE ws.tenant = $1
              AND ws.work_id = $4
              AND ws.invocation_id = $5
              AND wr.scope = $2
              AND wr.generation = $3
              AND wr.status = 'Running'
              AND wr.active_work_id = $4
              AND wr.lease_id = $6
              AND EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = wr.tenant
                    AND g.scope = wr.scope
                    AND g.generation = $3)
            LIMIT 1
            FOR NO KEY UPDATE OF wr
            """);
        cmd.Parameters.Add(new NpgsqlParameter { Value = claim.Address.Tenant });
        cmd.Parameters.Add(new NpgsqlParameter { Value = claim.Address.Scope });
        cmd.Parameters.Add(new NpgsqlParameter { Value = claim.Address.Generation });
        cmd.Parameters.Add(new NpgsqlParameter { Value = claim.WorkId });
        cmd.Parameters.Add(new NpgsqlParameter { Value = claim.Address.InvocationId });
        cmd.Parameters.Add(new NpgsqlParameter { Value = claim.LeaseId });
        batch.BatchCommands.Add(cmd);
        batch.BatchCommands.Add(new NpgsqlBatchCommand("SELECT clock_timestamp()"));

        string? stagedJson = null;
        DateTime? expiry = null;
        await using (var reader = await batch.ExecuteReaderAsync(cancellationToken))
        {
            if (await reader.ReadAsync(cancellationToken))
            {
                stagedJson = await reader.IsDBNullAsync(0, cancellationToken) ? null : reader.GetString(0);
                expiry = await reader.IsDBNullAsync(1, cancellationToken) ? null : await reader.GetFieldValueAsync<DateTime>(1, cancellationToken);
            }

            _ = await reader.NextResultAsync(cancellationToken);
            _ = await reader.ReadAsync(cancellationToken);
            var now = await reader.GetFieldValueAsync<DateTime>(0, cancellationToken);
            if (expiry is not { } value || value <= now)
            {
                return (false, null);
            }
        }

        WorkflowEffectTransfer? transfer = !string.IsNullOrWhiteSpace(stagedJson)
            ? JsonSerializer.Deserialize(stagedJson, DurableDefaultJsonContext.Default.EmbeddedKernelStagedDispatch)?.EffectTransfer
            : null;
        return (true, transfer);
    }
}
