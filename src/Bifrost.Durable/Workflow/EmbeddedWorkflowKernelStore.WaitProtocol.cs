// =============================================================================
// <copyright file="EmbeddedWorkflowKernelStore.WaitProtocol.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// The waits of the embedded host on the kernel protocol (DR-7). Each way into a sleep, a signal wait or an approval is
/// one call of <c>register_wait_v1</c>, and each input for a waiting run is one call of <c>apply_wait_inputs_v1</c>.
/// </summary>
/// <remarks>
/// <para>
/// The host decides between two exchanges. It reads a snapshot with no lock, or takes the state that a claim or a
/// registration returned. Then it plans the transition with the one planner of the workflow, with no transaction open.
/// Then it sends the decision with the revision that it read. The function checks that revision under its locks, so a
/// decision from an old snapshot commits nothing and comes back as <c>Stale</c> with a new snapshot.
/// </para>
/// <para>
/// A registration and the input that follows it are two commits. Between them the run is <c>Waiting</c> with its visit.
/// When an input is ready for that visit, the function wrote a run-ready queue row in the same commit, so a host that
/// stops after the registration loses nothing: the next sweep of the pool claims the row and applies the input.
/// </para>
/// </remarks>
internal static partial class EmbeddedWorkflowKernelStore
{
    private const int WaitInputAttemptLimit = 8;
    private static readonly ConcurrentDictionary<(NpgsqlDataSource? Store, string Schema, string Pool), ControlKernel> ControlKernels = new();

    /// <summary>What the host does after the commit of a wait transition. It only wakes pools and the relay: the rows are the durable state.</summary>
    /// <param name="Applied">The outcome for the pool hints.</param>
    /// <param name="Wake">The relay wake of a terminal message, or null.</param>
    internal sealed record KernelWaitCommit(KernelAppliedTransitionOutcome Applied, IOutboxFlushHandle? Wake);

    /// <summary>The result of one input for a waiting kernel run.</summary>
    /// <param name="Code">The result code of the kernel function.</param>
    /// <param name="Result">The closed result of the kernel function.</param>
    /// <param name="Transition">The transition that was applied, or null.</param>
    /// <param name="AppliedAt">The clock sample of the function for an applied input.</param>
    /// <param name="Commit">The work after the commit, or null. In a caller-owned transaction the caller runs it after its commit.</param>
    internal sealed record KernelInputOutcome(
        WorkflowKernel.WaitInputCode Code,
        WorkflowKernel.WaitInputResult? Result,
        DurableCoordinator.EmbeddedKernelTransition? Transition,
        DateTimeOffset? AppliedAt,
        KernelWaitCommit? Commit)
    {
        /// <summary>Gets a value indicating whether the input and its successor are committed, or staged in the transaction of the caller.</summary>
        internal bool Applied => this.Code == WorkflowKernel.WaitInputCode.Applied;
    }

    /// <summary>The services that one wait call of the embedded host needs.</summary>
    internal sealed class KernelWaitHost
    {
        /// <summary>Gets the kernel that sends the calls.</summary>
        internal required WorkflowKernel Kernel { get; init; }

        /// <summary>Gets the pool of the queue rows and the visits of the run.</summary>
        internal required string Pool { get; init; }

        /// <summary>Gets the service schema of the host.</summary>
        internal required string ServiceSchema { get; init; }

        /// <summary>Gets the store of the host.</summary>
        internal required NpgsqlDataSource DataSource { get; init; }

        /// <summary>Gets the activations of the host.</summary>
        internal required WorkflowActivationCatalog Activations { get; init; }

        /// <summary>Gets the dispatch routes of the host.</summary>
        internal DurableDispatchRoutes? Routes { get; init; }

        /// <summary>Gets the kernel service of this process, or null in a process that runs no pool.</summary>
        internal EmbeddedWorkflowKernelService? Service { get; init; }

        /// <summary>Gets the terminal messages of the host, or null when it emits none.</summary>
        internal DurableTerminalMessages? TerminalMessages { get; init; }

        /// <summary>Gets a value indicating whether the host records history rows.</summary>
        internal bool RecordHistory { get; init; }

        /// <summary>Gets the observer of the transaction checkpoints, or null.</summary>
        internal ITransactionObserver? Observer { get; init; }

        /// <summary>Gets the transaction of a caller that owns the commit, or null.</summary>
        internal NpgsqlTransaction? CallerTransaction { get; init; }

        /// <summary>Gets the report of a relay wake that failed after the commit.</summary>
        internal Action<Exception>? ReportWakeFailure { get; init; }

        /// <summary>Makes the host of a call that comes through the transactions of the coordinator.</summary>
        internal static KernelWaitHost For(
            WorkflowTransactions transactions,
            WorkflowActivationCatalog activations,
            DurableDispatchRoutes? routes,
            WorkflowRunIdentity run,
            NpgsqlTransaction? callerTransaction = null)
        {
            string schema = transactions.DocumentStore.Options.DatabaseSchemaName;
            string pool = ResolveDefaultKernelPool(transactions, activations, run);
            var service = transactions.EmbeddedKernel is { IsReady: true } ready ? ready : null;
            WorkflowKernel kernel = service is not null && service.TryGetPoolKernel(pool, out var poolKernel)
                ? poolKernel
                : ControlKernelFor(transactions.DataSource, schema, pool);
            return new KernelWaitHost
            {
                Kernel = kernel,
                Pool = pool,
                ServiceSchema = schema,
                DataSource = transactions.DataSource,
                Activations = activations,
                Routes = routes,
                Service = service,
                TerminalMessages = transactions.TerminalMessages,
                RecordHistory = transactions.RecordHistoryEnabled,
                Observer = transactions.Observer,
                CallerTransaction = callerTransaction,
                ReportWakeFailure = error => transactions.ReportOutboxFlushFailure(ExecutionTransaction.Outcome, Guid.Empty, error),
            };
        }

        /// <summary>Gives the options of one call of <c>apply_wait_inputs_v1</c> for a successor in <paramref name="pool"/>.</summary>
        internal WorkflowKernel.WaitInputBatchOptions Options(string pool, bool waitForLock = true)
        {
            EmbeddedWorkflowKernelService.EmbeddedPoolKernel? target = null;
            _ = this.Service?.TryGetPoolKernel(pool, out target);
            return new WorkflowKernel.WaitInputBatchOptions
            {
                Pool = pool,
                PendingLimits = target?.ConfiguredPendingLimits,
                AllocationLimits = target?.ConfiguredAllocationLimits,
                WaitForLock = waitForLock,
                CallerTransaction = this.CallerTransaction,
            };
        }
    }

    /// <summary>
    /// A kernel that only sends wait calls. A process that runs no pool uses it, and so does a store transaction that
    /// registers a wait on its own connection.
    /// </summary>
    private sealed class ControlKernel(NpgsqlDataSource? dataSource, string serviceSchema, string pool) : WorkflowKernel
    {
        protected override NpgsqlDataSource DataSource =>
            dataSource ?? throw new InvalidOperationException("This kernel only runs calls in the transaction of its caller.");

        protected override string DefaultPool => pool;

        protected override TimeSpan StepLeaseDuration => TimeSpan.FromSeconds(30);

        protected override string ServiceSchema => serviceSchema;

        protected override bool PrefixGenerationScope => false;

        protected override string SerializeCarrierStubPayload(string workflowName, int workflowVersion) =>
            throw new NotSupportedException("A control kernel starts no carrier.");

        protected override void OnTimedWaitScheduled(string pool, DateTimeOffset wakeAtUtc)
        {
            if (dataSource is not null)
            {
                Allocation.PostgresWakeNotifier.SharedFor(dataSource).ScheduleNotify(pool);
            }
        }
    }

    private static ControlKernel ControlKernelFor(NpgsqlDataSource? dataSource, string serviceSchema, string pool) =>
        ControlKernels.GetOrAdd((dataSource, serviceSchema, pool), static key => new ControlKernel(key.Store, key.Schema, key.Pool));

    /// <summary>Gives the kernel that reads snapshots for a call whose run is not yet known.</summary>
    private static WorkflowKernel ReaderKernelFor(WorkflowTransactions transactions)
    {
        string schema = transactions.DocumentStore.Options.DatabaseSchemaName;
        return ControlKernelFor(transactions.DataSource, schema, "__kernel_ctrl:" + schema);
    }

    private static WorkflowKernel.RunKey KeyOf(string tenant, WorkflowKernel.Run run) =>
        WorkflowKernel.RunKey.From(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope);

    private static WorkflowKernel.RunKey KeyOf(WorkflowRunIdentity run) =>
        WorkflowKernel.RunKey.From(run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope);

    private static ImmutableDictionary<string, int> ParseLoops(string? loopsJson) =>
        string.IsNullOrWhiteSpace(loopsJson) || loopsJson == "{}"
            ? ImmutableDictionary<string, int>.Empty
            : JsonSerializer.Deserialize(loopsJson, DurableDefaultJsonContext.Default.ImmutableDictionaryStringInt32)
                ?? ImmutableDictionary<string, int>.Empty;

    private static JsonElement ParseState(string? stateJson)
    {
        using var document = JsonDocument.Parse(string.IsNullOrEmpty(stateJson) ? "{}" : stateJson);
        return document.RootElement.Clone();
    }

    /// <summary>
    /// Gives the wait of a planned transition as the kernel reads it: a sleep, a signal wait or an approval.
    /// A deadline is a duration, which the function adds to its own clock sample (U-16).
    /// </summary>
    /// <returns>The wait, or null when the transition does not enter one of these waits.</returns>
    internal static WorkflowKernel.WaitTarget? ToWaitTarget(DurableCoordinator.EmbeddedKernelTransition transition)
    {
        if (transition.NextNode is null || transition.HasDispatch)
        {
            return null;
        }

        var visit = WorkflowKernel.VisitId.From(transition.PreparedInvocationId ?? Guid.CreateVersion7());
        WorkflowKernel.WaitDeadline? timeout = transition.WaitDelay is { } delay ? WorkflowKernel.WaitDeadline.After(delay) : null;
        WorkflowKernel.WakeToken? token = transition.WakeToken is { } wake ? WorkflowKernel.WakeToken.From(wake) : null;
        return transition.WaitKind switch
        {
            KernelWaitKind.Sleep when timeout is { } due => WorkflowKernel.WaitTarget.Sleep(visit, due),
            KernelWaitKind.Signal when !string.IsNullOrEmpty(transition.SignalName) => WorkflowKernel.WaitTarget.Signal(
                visit,
                transition.SignalName,
                timeout is null ? null : token,
                string.IsNullOrEmpty(transition.SignalPayloadSchema) ? null : transition.SignalPayloadSchema,
                timeout),
            KernelWaitKind.Approval => WorkflowKernel.WaitTarget.Approval(
                visit,
                timeout is null ? null : token,
                string.IsNullOrEmpty(transition.ApprovalRequiredGrant) ? null : transition.ApprovalRequiredGrant,
                prompt: null,
                timeout),
            _ => null,
        };
    }

    /// <summary>
    /// Commits the wait of a planned transition with <c>register_wait_v1</c>: the checkpoint, the visit, its timer and the
    /// release of the pool place of the step, in one exchange. With a caller transaction the call runs in that transaction.
    /// </summary>
    /// <param name="kernel">The kernel that sends the call.</param>
    /// <param name="pool">The pool of the queue row of the wait.</param>
    /// <param name="tenant">The tenant of the run.</param>
    /// <param name="run">The run.</param>
    /// <param name="expectedRevision">The revision that the host read. A run that its start seeded in this transaction has revision 0.</param>
    /// <param name="claim">The step lease of the caller, or null for a run that holds no lease.</param>
    /// <param name="transition">The planned transition into the wait.</param>
    /// <param name="callerTransaction">The transaction of a caller that owns the commit, or null.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The registered wait, or null when the claim did not hold or the transition enters no such wait.</returns>
    internal static async Task<WorkflowKernel.RegisteredWait?> RegisterKernelWaitAsync(
        WorkflowKernel kernel,
        string pool,
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        WorkflowKernel.StepLeaseClaim? claim,
        DurableCoordinator.EmbeddedKernelTransition transition,
        NpgsqlTransaction? callerTransaction,
        CancellationToken cancellationToken)
    {
        if (ToWaitTarget(transition) is not { } wait || transition.NextNode is not { } node)
        {
            return null;
        }

        var registration = new WorkflowKernel.WaitRegistration
        {
            Run = KeyOf(tenant, run),
            Generation = WorkflowKernel.RunGeneration.From(run.Generation),
            Revision = expectedRevision == 0 ? WorkflowKernel.RunRevision.Seeded : WorkflowKernel.RunRevision.From(expectedRevision),
            Claim = claim,
            Wait = wait,
            Node = node,
            StateJson = transition.StateJson,
            LoopsJson = transition.LoopsJson,
            StagedJson = transition.StagedJson,
            Pool = pool,
            SideRecords = transition.SideRecords ?? [],
            CallerTransaction = callerTransaction,
        };
        var result = await kernel.RegisterWaitAsync(registration, cancellationToken);
        return result.Match<WorkflowKernel.RegisteredWait?>(
            applied: static registered => registered,
            stale: static _ => null,
            busy: static _ => null,
            notFound: static _ => null,
            superseded: static _ => null,
            terminal: static _ => null,
            invalid: static invalid => throw new InvalidOperationException("The kernel refused the wait: " + invalid.Reason));
    }

    /// <summary>
    /// Applies one input to a waiting run with the transition that the host planned from <paramref name="expectedRevision"/>.
    /// The call is one exchange. It commits the input, the new checkpoint and the successor together, or nothing.
    /// </summary>
    /// <remarks>
    /// <para>
    /// With <paramref name="waitForLock"/> false, a locked run gives <c>Busy</c> at once and writes nothing. The pool
    /// sweep serves a parent wake that way, so one held run never stops the sweep of its pool (DR-7, rule 3).
    /// </para>
    /// <para>
    /// A dispatch successor in a pool of this process reserves a local place first. With that place and room in the pool
    /// the function grants the lease in the same commit, and the step starts here with no claim. A call in a caller-owned
    /// transaction reserves nothing, so it locks no pool row.
    /// </para>
    /// <para>
    /// A terminal message is projected before the call and commits as a side record. A run that ends as a child or as a
    /// fork arm sends its settlement as a side record too, so its outcome and the wake of its parent are one commit. A
    /// successor that starts children or a fork is planned before the call, and the input and the start are one
    /// transaction.
    /// </para>
    /// </remarks>
    internal static async Task<KernelInputOutcome> ApplyKernelInputAsync(
        KernelWaitHost host,
        string tenant,
        WorkflowKernel.Run run,
        WorkflowKernel.WaitInput input,
        int expectedRevision,
        string? runOriginJson,
        DurableCoordinator.EmbeddedKernelTransition transition,
        CancellationToken cancellationToken,
        Func<bool, Task>? staged = null,
        bool waitForLock = true)
    {
        var expected = WorkflowKernel.RunRevision.From(expectedRevision);
        string pool = host.Pool;
        WorkflowKernel.WaitSuccessor successor;
        IReadOnlyList<WorkflowKernel.KernelSideRecord> sides = [];
        IOutboxFlushHandle? relayWake = null;
        EmbeddedWorkflowKernelService.EmbeddedPoolKernel? reservedKernel = null;
        WorkflowKernel.StepLeaseClaim? reserved = null;
        Guid invocationId = Guid.Empty;
        Guid effectId = Guid.Empty;
        string? effectScope = null;
        KernelCompositionPlan.Start? children = null;
        IReadOnlyList<IOutboxFlushHandle> carriedWakes = [];
        if (transition.Failure is null && EntersComposition(transition))
        {
            DateTimeOffset planNow = host.Service?.Clock.GetUtcNow() ?? TimeProvider.System.GetUtcNow();
            try
            {
                var composition = PlanKernelComposition(
                    host.Activations, host.Routes, host.TerminalMessages, host.Pool, expectedRevision, runOriginJson, transition,
                    planNow, composesFromRevision: expectedRevision + 1);
                if (composition is KernelCompositionPlan.Folded folded)
                {
                    transition = folded.Transition;
                    carriedWakes = folded.Wakes;
                }
                else
                {
                    children = composition as KernelCompositionPlan.Start;
                    if (children is null)
                    {
                        return new KernelInputOutcome(WorkflowKernel.WaitInputCode.Invalid, null, null, null, null);
                    }
                }
            }
            catch (Exception error) when (error is not OperationCanceledException)
            {
                var inputKind = input.Kind switch
                {
                    1 => WorkflowKernel.DecisionInputKind.Approval,
                    2 => WorkflowKernel.DecisionInputKind.Signal,
                    3 => WorkflowKernel.DecisionInputKind.Timer,
                    4 => WorkflowKernel.DecisionInputKind.Child,
                    5 => WorkflowKernel.DecisionInputKind.Arm,
                    _ => WorkflowKernel.DecisionInputKind.Position,
                };
                var compositionFailure = WorkflowKernel.DecisionFailure.Of(
                    error,
                    inputKind,
                    transition.NextNode ?? string.Empty,
                    input.InputId ?? input.Visit?.Value.ToString("D") ?? expectedRevision.ToString(System.Globalization.CultureInfo.InvariantCulture));
                var priorSides = transition.SideRecords;
                transition = DurableCoordinator.ReviewEmbeddedKernelDecision(
                    expectedRevision,
                    transition.RunIdentity,
                    runOriginJson,
                    transition.StateElement,
                    transition.LoopIterations,
                    compositionFailure,
                    planNow);
                if (priorSides is { Count: > 0 })
                {
                    transition.Carry(priorSides);
                }
            }
        }

        bool composes = children is not null;
        if (transition.Failure is { } failure)
        {
            successor = WorkflowKernel.WaitSuccessor.Review(failure);
        }
        else if (composes)
        {
            successor = WorkflowKernel.WaitSuccessor.PassToComposition();
        }
        else if (transition.HasDispatch && transition.NextNode is { } dispatchNode)
        {
            pool = transition.TargetPool ?? host.Pool;
            invocationId = transition.PreparedInvocationId ?? Guid.CreateVersion7();
            effectId = invocationId;
            if (host.CallerTransaction is null
                && host.Service is { } service
                && service.TryGetPoolKernel(pool, out var target)
                && target.SlotTracker.TryReserve(1) == 1)
            {
                reservedKernel = target;
                effectId = Guid.CreateVersion7();
                reserved = new WorkflowKernel.StepLeaseClaim(
                    WorkflowKernel.WorkId.From(Guid.CreateVersion7()), WorkflowKernel.LeaseId.From(Guid.CreateVersion7()));
            }

            effectScope = effectId.ToString("N");

            successor = WorkflowKernel.WaitSuccessor.Dispatch(
                dispatchNode,
                WorkflowKernel.InvocationId.From(invocationId),
                reserved,
                effectScope,
                string.IsNullOrEmpty(transition.StagedJson) ? null : transition.StagedJson,
                pool);
        }
        else if (ToWaitTarget(transition) is { } wait)
        {
            successor = WorkflowKernel.WaitSuccessor.WaitAt(
                transition.NextNode!, wait, string.IsNullOrEmpty(transition.StagedJson) ? null : transition.StagedJson);
        }
        else if (transition.NextNode is null)
        {
            successor = WorkflowKernel.WaitSuccessor.Finish(transition.Status switch
            {
                "Succeeded" => WorkflowKernel.RunEnd.Completed,
                "Cancelled" => WorkflowKernel.RunEnd.Cancelled,
                _ => WorkflowKernel.RunEnd.Failed,
            });
            if (transition.TerminalEndNode is { } end
                && TryProjectKernelTerminalMessage(host, transition, runOriginJson, expectedRevision + 1, end) is { } message)
            {
                sides = [message.Record];
                relayWake = message.Wake;
            }
        }
        else
        {
            return new KernelInputOutcome(WorkflowKernel.WaitInputCode.Invalid, null, null, null, null);
        }

        if (!composes && transition.Failure is null && transition.SideRecords is { Count: > 0 } carried)
        {
            sides = [.. sides, .. carried];
        }

        var proposal = new WorkflowKernel.WaitProposal(expected, successor, transition.StateJson)
        {
            LoopsJson = transition.LoopsJson,
            SideRecords = sides,
        };
        WorkflowKernel.WaitInputResult result;
        bool granted = false;
        try
        {
            if (staged is not null)
            {
                await staged(sides.Count > 0);
            }

            if (children is not null)
            {
                return await ApplyInputThenStartChildrenAsync(
                    host, tenant, run, input.WithProposal(proposal), expectedRevision, transition, children, waitForLock, cancellationToken);
            }

            result = (await host.Kernel.ApplyWaitInputsAsync([input.WithProposal(proposal)], host.Options(pool, waitForLock), cancellationToken))[0];
            if (result.Code != WorkflowKernel.WaitInputCode.Applied)
            {
                return new KernelInputOutcome(result.Code, result, null, null, null);
            }

            var applied = result.Match(
                applied: static value => value,
                duplicate: static _ => Unreachable(),
                decidedNotAdvanced: static _ => Unreachable(),
                buffered: static _ => Unreachable(),
                waitingForDecision: static _ => Unreachable(),
                stale: static _ => Unreachable(),
                busy: static _ => Unreachable(),
                conflict: static _ => Unreachable(),
                forbidden: static _ => Unreachable(),
                notFound: static _ => Unreachable(),
                superseded: static _ => Unreachable(),
                terminal: static _ => Unreachable(),
                expired: static _ => Unreachable(),
                notDue: static _ => Unreachable(),
                invalid: static _ => Unreachable());
            if (applied.Lease is { } lease && reservedKernel is not null)
            {
                var payload = transition.CreatePayload(run, applied.Revision.Value, invocationId, effectId, effectScope!);
                var grant = new AllocatedWorkGrant(
                    tenant,
                    invocationId,
                    lease.Claim.Work.Value,
                    lease.TakenAt,
                    new AllocationLease(lease.Claim.Work.Value, lease.Claim.Lease.Value, lease.ExpiresAt, string.Empty))
                {
                    ResidentPayload = payload,
                    KernelLease = true,
                };
                granted = reservedKernel.DispatchWithAlreadyReservedSlot(grant);
            }

            bool queued = transition.HasDispatch && transition.NextNode is not null && applied.Lease is null;
            DateTimeOffset? wake = applied.BufferedSignal is not null ? applied.Now : applied.NextDeadline;
            if (host.CallerTransaction is null)
            {
                await FlushRelayWakesAsync(carriedWakes, host.ReportWakeFailure);
            }

            var outcome = new KernelAppliedTransitionOutcome(true, transition.NextIntent, pool, queued ? null : wake, queued);
            return new KernelInputOutcome(result.Code, result, transition, applied.Now, new KernelWaitCommit(outcome, relayWake));
        }
        finally
        {
            if (reservedKernel is not null && !granted)
            {
                reservedKernel.SlotTracker.Release(1);
            }
        }
    }

    private static WorkflowKernel.WaitApplied Unreachable() =>
        throw new InvalidOperationException("The kernel result has no applied value.");

    /// <summary>
    /// Applies an input whose successor starts children or a fork. The input and the start are one transaction: the
    /// wait-input function consumes the input and takes the run out of its wait, and the composition command then
    /// starts the children from that revision.
    /// </summary>
    /// <remarks>
    /// The children were planned before this transaction began, so no function of the program runs while it is open
    /// (DR-8). Both calls lock the one run of the transition. The first call writes no queue row, so the wake of the
    /// parent, which a settled child writes, is never hidden behind a dispatch row.
    /// </remarks>
    private static async Task<KernelInputOutcome> ApplyInputThenStartChildrenAsync(
        KernelWaitHost host,
        string tenant,
        WorkflowKernel.Run run,
        WorkflowKernel.WaitInput proposed,
        int expectedRevision,
        DurableCoordinator.EmbeddedKernelTransition transition,
        KernelCompositionPlan.Start children,
        bool waitForLock,
        CancellationToken cancellationToken)
    {
        NpgsqlConnection? owned = host.CallerTransaction is null ? await host.DataSource.OpenConnectionAsync(cancellationToken) : null;
        await using var disposeOwned = owned;
        await using var ownedTransaction = owned is null ? null : await owned.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
        NpgsqlTransaction tx = ownedTransaction ?? host.CallerTransaction!;
        var options = new WorkflowKernel.WaitInputBatchOptions
        {
            Pool = host.Pool,
            WaitForLock = waitForLock,
            CallerTransaction = tx,
            InternallyOwnedTransaction = ownedTransaction is not null,
        };
        var result = (await host.Kernel.ApplyWaitInputsAsync([proposed], options, cancellationToken))[0];
        if (result.Code != WorkflowKernel.WaitInputCode.Applied)
        {
            if (ownedTransaction is not null)
            {
                await ownedTransaction.RollbackAsync(cancellationToken);
            }

            return new KernelInputOutcome(result.Code, result, null, null, null);
        }

        var composed = await StartKernelChildrenAsync(
            host.Kernel, null, host.ServiceSchema, host.Pool, tenant, run, expectedRevision + 1, claim: null, children, tx, cancellationToken);
        if (!composed.Applied)
        {
            if (ownedTransaction is null)
            {
                throw new InvalidOperationException("The children of the run could not start. Roll back the transaction.");
            }

            await ownedTransaction.RollbackAsync(cancellationToken);
            return new KernelInputOutcome(WorkflowKernel.WaitInputCode.Stale, null, null, null, null);
        }

        if (ownedTransaction is not null)
        {
            await ownedTransaction.CommitAsync(cancellationToken);
            await FlushRelayWakesAsync(children.Wakes, host.ReportWakeFailure);
        }

        return new KernelInputOutcome(result.Code, result, transition, result.Facts.Now, new KernelWaitCommit(composed, null));
    }

    /// <summary>Wakes the relay for terminal messages that a commit wrote. A failure is reported and the relay sends the message later.</summary>
    internal static async Task FlushRelayWakesAsync(IReadOnlyList<IOutboxFlushHandle> wakes, Action<Exception>? report)
    {
        foreach (var wake in wakes)
        {
            try
            {
                await wake.FlushAsync(CancellationToken.None);
            }
            catch (Exception error)
            {
                report?.Invoke(error);
            }
        }
    }

    /// <summary>
    /// Projects the terminal message of a run that ends at an emitting end node. It runs the projection of the program
    /// before the kernel call, so no function runs while a kernel transaction is open (DR-8).
    /// </summary>
    internal static (WorkflowKernel.KernelSideRecord Record, IOutboxFlushHandle Wake)? TryProjectKernelTerminalMessage(
        KernelWaitHost host,
        DurableCoordinator.EmbeddedKernelTransition transition,
        string? runOriginJson,
        int committedRevision,
        string terminalEndNode)
    {
        if (host.TerminalMessages is not { } terminalMessages)
        {
            return null;
        }

        var execution = DurableCoordinator.CreateKernelExecutionStatic(host.Activations, transition.RunIdentity, runOriginJson, DateTimeOffset.UnixEpoch);
        if (execution is null
            || !execution.Table.Nodes.TryGetValue(terminalEndNode, out var endDefinition)
            || endDefinition.Emit is not { } emission)
        {
            return null;
        }

        var arrival = BuildKernelTerminalArrival(
            execution,
            transition.RunIdentity,
            committedRevision,
            transition.StateElement,
            transition.LoopIterations,
            terminalEndNode,
            transition.TerminalApproval,
            transition.TerminalApprovalGrant,
            transition.TerminalDispatch,
            transition.TerminalChildCall);
        var message = terminalMessages.ProjectKernelMessage(execution.Activation, execution.Bindings, emission, arrival);
        return (message.Record, message.Wake);
    }

    /// <summary>
    /// Runs the work after the commit of a wait transition: the relay wake and the pool hints. A run that ended as a
    /// child or as a fork arm wrote its settlement and the wake of its parent in that commit, so the host only hints the
    /// pools to look for the run-ready row.
    /// </summary>
    internal static async Task CompleteKernelWaitCommitAsync(
        KernelWaitHost host,
        string tenant,
        WorkflowKernel.Run run,
        KernelInputOutcome outcome,
        CancellationToken cancellationToken)
    {
        if (outcome.Commit is not { } commit || outcome.Transition is not { } transition)
        {
            return;
        }

        if (commit.Wake is { } wake)
        {
            if (transition.TerminalEndNode is { } end && AppliedOf(outcome.Result) is { } committed)
            {
                var ended = transition.RunIdentity;
                try
                {
                    await RecordKernelWaitHistoryAsync(
                        host, ended, "TerminalEmitted", end, committed.Now, WorkflowEmissionReceipt.Key(ended, committed.Revision.Value, end), null,
                        cancellationToken, afterCommit: true);
                }
                catch (Exception error) when (error is not OperationCanceledException)
                {
                    host.ReportWakeFailure?.Invoke(error);
                }
            }

            try
            {
                await wake.FlushAsync(CancellationToken.None);
            }
            catch (Exception error)
            {
                host.ReportWakeFailure?.Invoke(error);
            }
        }

        NotifyKernelAfterTransitionCommit(host.Service, commit.Applied);
        if (transition.NextNode is null && IsCascadingChildOrForkArmScope(run.Scope))
        {
            host.Service?.HintParentWake();
        }
    }

    /// <summary>
    /// Writes a history row for a committed wait transition, when the host records history. The row is derived from the
    /// committed visit, and it is written after the commit, or in the transaction of a caller that owns the commit.
    /// </summary>
    internal static async Task RecordKernelWaitHistoryAsync(
        KernelWaitHost host,
        WorkflowRunIdentity run,
        string kind,
        string node,
        DateTimeOffset at,
        Guid subject,
        string? detail,
        CancellationToken cancellationToken,
        bool afterCommit = false)
    {
        if (!host.RecordHistory)
        {
            return;
        }

        Guid runId = WorkflowRunDocument.Key(run);
        if (!afterCommit && host.CallerTransaction is { Connection: { } callerConnection } caller)
        {
            await AppendKernelHistoryInTxAsync(
                callerConnection, caller, host.ServiceSchema, runId, run.Tenant, run.Scope, run.Generation, kind, node, at, subject,
                attempt: null, detail, cancellationToken);
            return;
        }

        await using var conn = await host.DataSource.OpenConnectionAsync(cancellationToken);
        await using var tx = await conn.BeginTransactionAsync(cancellationToken);
        await AppendKernelHistoryInTxAsync(
            conn, tx, host.ServiceSchema, runId, run.Tenant, run.Scope, run.Generation, kind, node, at, subject,
            attempt: null, detail, cancellationToken);
        await tx.CommitAsync(cancellationToken);
    }

    /// <summary>Tells the observer that the staged content of a wait transition is complete and that the commit follows.</summary>
    /// <remarks>
    /// A kernel call is one exchange, so no point exists between its writes and its commit. The host reports the staged
    /// writes before it sends the call. A fault at one of these points therefore commits nothing.
    /// </remarks>
    private static async Task ObserveStagedAsync(KernelWaitHost host, string invocationHex, IReadOnlyList<string> writes, CancellationToken cancellationToken)
    {
        if (host.Observer is not { } observer)
        {
            return;
        }

        foreach (string write in writes)
        {
            await observer.ReachAsync(
                new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.AfterWrite, invocationHex, write), cancellationToken);
        }

        await observer.ReachAsync(
            new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.BeforeCommit, invocationHex), cancellationToken);
    }
}
