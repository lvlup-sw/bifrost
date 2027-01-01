// =============================================================================
// <copyright file="EmbeddedWorkflowKernelStore.WaitProtocol.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Buffers;
using Bifrost.Conventions;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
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

    /// <summary>
    /// One input with its planned successor, ready to send. The plan opens no transaction, so a page of plans can go to
    /// the function as one set.
    /// </summary>
    private sealed class KernelInputPlan(string tenant, WorkflowKernel.Run run, int expectedRevision)
    {
        /// <summary>Gets the tenant of the run.</summary>
        internal string Tenant { get; } = tenant;

        /// <summary>Gets the run.</summary>
        internal WorkflowKernel.Run Run { get; } = run;

        /// <summary>Gets the revision from which the host planned.</summary>
        internal int ExpectedRevision { get; } = expectedRevision;

        /// <summary>Gets or sets the input with its proposal.</summary>
        internal WorkflowKernel.WaitInput Input { get; set; } = null!;

        /// <summary>Gets or sets the transition to commit. It can differ from the first plan: a composition can fold it.</summary>
        internal DurableCoordinator.EmbeddedKernelTransition Transition { get; set; } = null!;

        /// <summary>Gets or sets the pool of the call: the pool of the successor.</summary>
        internal string Pool { get; set; } = null!;

        /// <summary>Gets or sets the children that the successor starts, or null.</summary>
        internal KernelCompositionPlan.Start? Children { get; set; }

        /// <summary>
        /// Gets or sets the first step of the rollback that the input begins in place of the end of the run, or null. It is
        /// planned from the revision after the input, and its marks hold the records of the transition.
        /// </summary>
        internal KernelRollbackStep? Rollback { get; set; }

        /// <summary>Gets a value indicating whether the input needs a second call in its transaction.</summary>
        internal bool FollowsInput => this.Children is not null || this.Rollback is not null;

        /// <summary>Gets or sets the relay wake of a terminal message, or null.</summary>
        internal IOutboxFlushHandle? RelayWake { get; set; }

        /// <summary>Gets or sets the relay wakes that a folded composition carries.</summary>
        internal IReadOnlyList<IOutboxFlushHandle> CarriedWakes { get; set; } = [];

        /// <summary>Gets or sets the pool whose local place this plan holds, or null when it holds none.</summary>
        internal EmbeddedWorkflowKernelService.EmbeddedPoolKernel? ReservedKernel { get; set; }

        /// <summary>Gets or sets the invocation of a dispatch successor.</summary>
        internal Guid InvocationId { get; set; }

        /// <summary>Gets or sets the effect of a dispatch successor.</summary>
        internal Guid EffectId { get; set; }

        /// <summary>Gets or sets the effect scope of a dispatch successor.</summary>
        internal string? EffectScope { get; set; }

        /// <summary>Gives back the local place, when this plan still holds it. A second call does nothing.</summary>
        internal void ReleaseSlot()
        {
            var held = this.ReservedKernel;
            this.ReservedKernel = null;
            held?.SlotTracker.Release(1);
        }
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
            WorkflowKernel kernel = service is not null
                && ReferenceEquals(service.WorkloadDataSource, transactions.DataSource)
                && service.TryGetPoolKernel(pool, out var poolKernel)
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
                Observer = transactions.Observer,
                CallerTransaction = callerTransaction,
                ReportWakeFailure = transactions.ReportRelayWakeFailure,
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

        protected override NpgsqlDataSource? FencedDataSource => dataSource;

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
                Allocation.PostgresWakeNotifier.Shared(dataSource).Notifier.ScheduleNotify(pool);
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

    private static JsonElement ParseState(string? stateJson) =>
        DetachedJson.ParseElement(string.IsNullOrEmpty(stateJson) ? "{}" : stateJson);

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct InputPlanSlotScope(KernelInputPlan plan) : IDisposable
    {
        public void Dispose() => plan.ReleaseSlot();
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
        CancellationToken cancellationToken,
        WorkflowKernel.CarrierLeaseClaim? carrierClaim = null,
        WorkflowKernel.InvocationId? lapsedCarrier = null)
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
            CarrierClaim = carrierClaim,
            LapsedCarrier = lapsedCarrier,
            Wait = wait,
            Node = node,
            StateJson = transition.StateJson,
            LoopsJson = transition.LoopsJson,
            StagedJson = transition.StagedDispatch.ToStoredJson(),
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
    /// successor that starts children, a fork or a rollback is planned before the call, and the input and the start are one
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
        string? observedInvocation = null,
        bool waitForLock = true)
    {
        if (PlanKernelInput(host, tenant, run, input, expectedRevision, runOriginJson, transition) is not { } plan)
        {
            return new KernelInputOutcome(WorkflowKernel.WaitInputCode.Invalid, null, null, null, null);
        }

        using var slotScope = new InputPlanSlotScope(plan);
        plan = await PlanRollbackAfterInputAsync(host, plan, runOriginJson, cancellationToken);
        if (observedInvocation is not null)
        {
            _ = plan.Input.Proposal ?? throw new InvalidOperationException("Planned input is missing its wait proposal.");
            await ObserveFlushAsync(host, observedInvocation, cancellationToken);
        }

        if (plan.FollowsInput)
        {
            return await ApplyInputThenFollowAsync(host, plan, waitForLock, cancellationToken);
        }

        var result = (await host.Kernel.ApplyWaitInputsAsync([plan.Input], host.Options(plan.Pool, waitForLock), cancellationToken))[0];
        var outcome = StartGrantedKernelStep(plan, result);
        if (outcome.Applied && host.CallerTransaction is null)
        {
            await FlushRelayWakesAsync(plan.CarriedWakes, host.ReportWakeFailure);
        }

        return outcome;
    }

    /// <summary>
    /// Plans the successor of one input and, for a dispatch in a pool of this process, reserves one local place. It
    /// reads no store. The caller gives the place back with <see cref="KernelInputPlan.ReleaseSlot"/>.
    /// </summary>
    /// <returns>The plan, or null when the transition has no successor that the kernel can commit.</returns>
    private static KernelInputPlan? PlanKernelInput(
        KernelWaitHost host,
        string tenant,
        WorkflowKernel.Run run,
        WorkflowKernel.WaitInput input,
        int expectedRevision,
        string? runOriginJson,
        DurableCoordinator.EmbeddedKernelTransition transition)
    {
        var expected = WorkflowKernel.RunRevision.From(expectedRevision);
        string pool = host.Pool;
        WorkflowKernel.WaitSuccessor successor;
        IReadOnlyList<WorkflowKernel.KernelSideRecord> sides = [];
        IOutboxFlushHandle? relayWake = null;
        EmbeddedWorkflowKernelService.EmbeddedPoolKernel? reservedKernel = null;
        Guid invocationId = Guid.Empty;
        Guid effectId = Guid.Empty;
        string? effectScope = null;
        KernelCompositionPlan.Start? children = null;
        IReadOnlyList<IOutboxFlushHandle> carriedWakes = [];
        DateTimeOffset planNow = host.Service?.Clock.GetUtcNow() ?? TimeProvider.System.GetUtcNow();
        if (transition.Failure is null && EntersComposition(transition) &&
            !TryFoldInputComposition(host, input, expectedRevision, runOriginJson, planNow, ref transition, out children, out carriedWakes))
        {
            return null;
        }

        var (decisionKind, decisionIdentity) = DecisionOfInput(input, expectedRevision);
        (transition, var terminalMessage) = ProjectKernelTerminalMessageOrReview(
            host.TerminalMessages, host.Activations, transition, runOriginJson, expectedRevision, decisionKind, decisionIdentity, planNow);
        bool composes = children is not null;
        if (transition.Failure is { } failure)
        {
            successor = WorkflowKernel.WaitSuccessor.Review(failure);
            sides = transition.CarriedRecords ?? [];
        }
        else if (composes)
        {
            successor = WorkflowKernel.WaitSuccessor.PassToComposition();
        }
        else if (transition.HasDispatch && transition.NextNode is { } dispatchNode)
        {
            successor = PlanDispatchWaitSuccessor(
                host,
                tenant,
                run,
                transition,
                dispatchNode,
                out pool,
                out reservedKernel,
                out invocationId,
                out effectId,
                out effectScope);
        }
        else if (ToWaitTarget(transition) is { } wait && transition.NextNode is { } waitNode)
        {
            successor = WorkflowKernel.WaitSuccessor.WaitAt(
                waitNode, wait, string.IsNullOrEmpty(transition.StagedDispatch.ToStoredJson()) ? null : transition.StagedDispatch.ToStoredJson());
        }
        else if (transition.NextNode is null)
        {
            successor = WorkflowKernel.WaitSuccessor.Finish(transition.Status switch
            {
                "Succeeded" => WorkflowKernel.RunEnd.Completed,
                "Cancelled" => WorkflowKernel.RunEnd.Cancelled,
                _ => WorkflowKernel.RunEnd.Failed,
            });
            if (terminalMessage is { } message)
            {
                sides = [message.Record];
                relayWake = message.Wake;
            }
        }
        else
        {
            return null;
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
        return new KernelInputPlan(tenant, run, expectedRevision)
        {
            Input = input.WithProposal(proposal),
            Transition = transition,
            Pool = pool,
            Children = children,
            RelayWake = relayWake,
            CarriedWakes = carriedWakes,
            ReservedKernel = reservedKernel,
            InvocationId = invocationId,
            EffectId = effectId,
            EffectScope = effectScope,
        };
    }

    private static bool TryFoldInputComposition(
        KernelWaitHost host,
        WorkflowKernel.WaitInput input,
        int expectedRevision,
        string? runOriginJson,
        DateTimeOffset planNow,
        ref DurableCoordinator.EmbeddedKernelTransition transition,
        out KernelCompositionPlan.Start? children,
        out IReadOnlyList<IOutboxFlushHandle> carriedWakes)
    {
        children = null;
        carriedWakes = [];
        try
        {
            var composition = PlanKernelComposition(
                host.Activations,
                host.Routes,
                host.TerminalMessages,
                host.Pool,
                expectedRevision,
                runOriginJson,
                transition,
                planNow,
                composesFromRevision: expectedRevision + 1);
            if (composition is KernelCompositionPlan.Folded folded)
            {
                transition = folded.Transition;
                carriedWakes = folded.Wakes;
                return true;
            }

            children = composition as KernelCompositionPlan.Start;
            return children is not null;
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            var compositionFailure = FailureOfInput(error, input, transition.NextNode, expectedRevision);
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

            return true;
        }
    }

    private static WorkflowKernel.WaitSuccessor PlanDispatchWaitSuccessor(
        KernelWaitHost host,
        string tenant,
        WorkflowKernel.Run run,
        DurableCoordinator.EmbeddedKernelTransition transition,
        string dispatchNode,
        out string pool,
        out EmbeddedWorkflowKernelService.EmbeddedPoolKernel? reservedKernel,
        out Guid invocationId,
        out Guid effectId,
        out string effectScope)
    {
        pool = transition.TargetPool ?? host.Pool;
        reservedKernel = null;
        WorkflowKernel.StepLeaseClaim? reserved = null;
        invocationId = transition.PreparedInvocationId ?? Guid.CreateVersion7();
        effectId = invocationId;
        string? stagedJson = string.IsNullOrEmpty(transition.StagedDispatch.ToStoredJson()) ? null : transition.StagedDispatch.ToStoredJson();
        CarrierIntent? carrier = host.Service is { } carrierHost && carrierHost.TryGetPoolKernel(pool, out var carrierTarget)
            ? carrierHost.CarrierFor(carrierTarget, tenant, run, transition, continuation: true)
            : null;
        if (carrier is not null)
        {
            invocationId = carrier.Request.InvocationId;
            effectId = invocationId;
            effectScope = effectId.ToString("N");
            return WorkflowKernel.WaitSuccessor.CarriedDispatch(
                dispatchNode,
                WorkflowKernel.InvocationId.From(invocationId),
                pool,
                carrier,
                effectScope,
                stagedJson);
        }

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
        return WorkflowKernel.WaitSuccessor.Dispatch(
            dispatchNode,
            WorkflowKernel.InvocationId.From(invocationId),
            reserved,
            effectScope,
            stagedJson,
            pool);
    }

    /// <summary>
    /// Gives a plan that ends the run as failed the first step of a rollback, when applied steps of the run are open. A run
    /// leaves a wait or a join in this way when the deadline of the next step passed.
    /// </summary>
    /// <remarks>
    /// It runs before the transaction of the input, so no compensation function runs while a transaction is open (DR-8).
    /// Only a run that waits is read, so no step can add a ledger entry before the input commits, and the input checks the
    /// revision. A compensation function that throws moves the run to review.
    /// </remarks>
    /// <returns>The plan to send. A plan that ends no run as failed comes back as it is, with no read.</returns>
    private static async Task<KernelInputPlan> PlanRollbackAfterInputAsync(
        KernelWaitHost host,
        KernelInputPlan plan,
        string? runOriginJson,
        CancellationToken cancellationToken)
    {
        var failed = plan.Transition;
        if (plan.Children is not null || failed is not { Failure: null, NextNode: null, Status: "Failed" })
        {
            return plan;
        }

        var pending = await ReadFailureRollbackLedgerAsync(host.DataSource, failed.RunIdentity, failed.SideRecords, cancellationToken);
        DateTimeOffset now = host.Service?.Clock.GetUtcNow() ?? TimeProvider.System.GetUtcNow();
        KernelRollbackStep? step;
        try
        {
            step = PlanKernelFailureRollback(
                host.Activations, host.Routes, host.Pool, failed.RunIdentity, plan.ExpectedRevision + 1, failed.StateElement, failed.LoopIterations,
                pending, runOriginJson, failureReason: null, now);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            var review = DurableCoordinator.ReviewEmbeddedKernelDecision(
                plan.ExpectedRevision,
                failed.RunIdentity,
                runOriginJson,
                failed.StateElement,
                failed.LoopIterations,
                FailureOfInput(error, plan.Input, node: null, plan.ExpectedRevision),
                now);
            return PlanKernelInput(host, plan.Tenant, plan.Run, plan.Input, plan.ExpectedRevision, runOriginJson, review)
                ?? throw new InvalidOperationException("Failed to build review fallback plan after rollback planning error.");
        }

        if (step is not null)
        {
            plan.Rollback = WithRecordsOfFailure(step, failed.SideRecords);
            plan.RelayWake = null;
            plan.Input = plan.Input.WithProposal(
                new WorkflowKernel.WaitProposal(
                    WorkflowKernel.RunRevision.From(plan.ExpectedRevision), WorkflowKernel.WaitSuccessor.PassToComposition(), failed.StateJson)
                {
                    LoopsJson = failed.LoopsJson,
                });
        }

        return plan;
    }

    /// <summary>Gives the evidence of a function of the program that threw while the host planned the successor of an input.</summary>
    private static WorkflowKernel.DecisionFailure FailureOfInput(Exception error, WorkflowKernel.WaitInput input, string? node, int expectedRevision)
    {
        var (kind, identity) = DecisionOfInput(input, expectedRevision);
        return WorkflowKernel.DecisionFailure.Of(error, kind, node ?? string.Empty, identity);
    }

    /// <summary>Gives the kind and the identity that the evidence of a failed decision uses for one input.</summary>
    private static (WorkflowKernel.DecisionInputKind Kind, string Identity) DecisionOfInput(WorkflowKernel.WaitInput input, int expectedRevision) =>
        (input.Kind switch
            {
                1 => WorkflowKernel.DecisionInputKind.Approval,
                2 => WorkflowKernel.DecisionInputKind.Signal,
                3 => WorkflowKernel.DecisionInputKind.Timer,
                4 => WorkflowKernel.DecisionInputKind.Child,
                5 => WorkflowKernel.DecisionInputKind.Arm,
                _ => WorkflowKernel.DecisionInputKind.Position,
            },
            input.InputId ?? input.Visit?.Value.ToString("D") ?? expectedRevision.ToString(System.Globalization.CultureInfo.InvariantCulture));

    /// <summary>
    /// Reads the result of one planned input. For a granted lease it starts the step on the reserved place, and in each
    /// other case it gives the place back. A started step owns its place, so the plan forgets it. It awaits nothing, so the
    /// steps of a call start before the next call of the page and before the work after the commit.
    /// </summary>
    private static KernelInputOutcome StartGrantedKernelStep(KernelInputPlan plan, WorkflowKernel.WaitInputResult result)
    {
        using var slotScope = new InputPlanSlotScope(plan);
        if (AppliedOf(result) is not { } applied)
        {
            return new KernelInputOutcome(result.Code, result, null, null, null);
        }

        var transition = plan.Transition;
        if (applied.Lease is { } lease && plan.ReservedKernel is { } reservedKernel)
        {
            var effectScope = plan.EffectScope ?? throw new InvalidOperationException("Granted dispatch is missing its effect scope.");
            var payload = transition.CreatePayload(plan.Run, applied.Revision.Value, plan.InvocationId, plan.EffectId, effectScope);
            var grant = new AllocatedWorkGrant(
                plan.Tenant,
                plan.InvocationId,
                lease.Claim.Work.Value,
                lease.TakenAt,
                new AllocationLease(lease.Claim.Work.Value, lease.Claim.Lease.Value, lease.ExpiresAt, string.Empty))
            {
                ResidentPayload = payload,
                KernelLease = true,
            };
            if (reservedKernel.DispatchWithAlreadyReservedSlot(grant))
            {
                plan.ReservedKernel = null;
            }
        }

        bool queued = transition.HasDispatch && transition.NextNode is not null && applied.Lease is null;
        DateTimeOffset? wake = applied.BufferedSignal is not null ? applied.Now : applied.NextDeadline;
        var outcome = new KernelAppliedTransitionOutcome(true, transition.NextIntent, plan.Pool, queued ? null : wake, queued);
        return new KernelInputOutcome(result.Code, result, transition, applied.Now, new KernelWaitCommit(outcome, plan.RelayWake));
    }

    /// <summary>
    /// Applies an input whose successor starts children, a fork or a rollback. The input and the start are one transaction:
    /// the wait-input function consumes the input and takes the run out of its wait, and the second command then starts the
    /// children or commits the first rollback step from that revision.
    /// </summary>
    /// <remarks>
    /// The children and the rollback step were planned before this transaction began, so no function of the program runs while it is open
    /// (DR-8). Both calls lock the one run of the transition. The first call writes no queue row, so the wake of the
    /// parent, which a settled child writes, is never hidden behind a dispatch row.
    /// </remarks>
    private static async Task<KernelInputOutcome> ApplyInputThenFollowAsync(
        KernelWaitHost host,
        KernelInputPlan plan,
        bool waitForLock,
        CancellationToken cancellationToken)
    {
        if (host.CallerTransaction is { } callerTx)
        {
            return await ApplyInputThenFollowOnCallerTxAsync(host, plan, waitForLock, callerTx, cancellationToken);
        }

        await using var scope = await WorkflowConnectionScope.OpenAsync(host.DataSource, cancellationToken);
        await using var ownedTx = await scope.BeginRepeatableAttemptAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken);
        var (result, followed) = await ExecuteInputThenFollowStepAsync(
            host,
            plan,
            waitForLock,
            ownedTx.Transaction,
            internallyOwnedTransaction: true,
            cancellationToken);
        if (result.Code != WorkflowKernel.WaitInputCode.Applied)
        {
            await ownedTx.RollbackAsync(cancellationToken);
            return new KernelInputOutcome(result.Code, result, null, null, null);
        }

        if (followed is not { Applied: true } appliedFollow)
        {
            await ownedTx.RollbackAsync(cancellationToken);
            return new KernelInputOutcome(WorkflowKernel.WaitInputCode.Stale, null, null, null, null);
        }

        await FencedCommit.CommitAsync(ownedTx, cancellationToken);
        await FlushRelayWakesAsync(plan.Children?.Wakes ?? plan.CarriedWakes, host.ReportWakeFailure);
        return new KernelInputOutcome(result.Code, result, plan.Transition, result.Facts.Now, new KernelWaitCommit(appliedFollow, null));
    }

    private static async Task<KernelInputOutcome> ApplyInputThenFollowOnCallerTxAsync(
        KernelWaitHost host,
        KernelInputPlan plan,
        bool waitForLock,
        NpgsqlTransaction callerTx,
        CancellationToken cancellationToken)
    {
        var (result, followed) = await ExecuteInputThenFollowStepAsync(
            host,
            plan,
            waitForLock,
            callerTx,
            internallyOwnedTransaction: false,
            cancellationToken);
        if (result.Code != WorkflowKernel.WaitInputCode.Applied)
        {
            return new KernelInputOutcome(result.Code, result, null, null, null);
        }

        if (followed is not { Applied: true } appliedFollow)
        {
            throw new InvalidOperationException("The children or the rollback of the run could not start. Roll back the transaction.");
        }

        return new KernelInputOutcome(result.Code, result, plan.Transition, result.Facts.Now, new KernelWaitCommit(appliedFollow, null));
    }

    private static async Task<(WorkflowKernel.WaitInputResult Result, KernelAppliedTransitionOutcome? Followed)> ExecuteInputThenFollowStepAsync(
        KernelWaitHost host,
        KernelInputPlan plan,
        bool waitForLock,
        NpgsqlTransaction tx,
        bool internallyOwnedTransaction,
        CancellationToken cancellationToken)
    {
        var options = new WorkflowKernel.WaitInputBatchOptions
        {
            Pool = host.Pool,
            WaitForLock = waitForLock,
            CallerTransaction = tx,
            InternallyOwnedTransaction = internallyOwnedTransaction,
        };
        var result = (await host.Kernel.ApplyWaitInputsAsync([plan.Input], options, cancellationToken))[0];
        if (result.Code != WorkflowKernel.WaitInputCode.Applied)
        {
            return (result, null);
        }

        var childrenPlan = plan.Children;
        var followed = plan.Rollback is { } rollback
            ? await CommitKernelTransitionAsync(
                host.Kernel, host.Pool, plan.Tenant, plan.Run, plan.ExpectedRevision + 1, claim: null, rollback.Transition, rollback.Marks, tx, cancellationToken,
                rollback: rollback.Row, retryDelay: rollback.RetryDelay, carriers: host.Service)
            : await StartKernelChildrenAsync(
                host.Kernel,
                null,
                host.ServiceSchema,
                host.Pool,
                plan.Tenant,
                plan.Run,
                plan.ExpectedRevision + 1,
                claim: null,
                childrenPlan ?? throw new InvalidOperationException("Follow-up input plan requires either a rollback or child start."),
                tx,
                cancellationToken,
                carriers: host.Service);
        return (result, followed);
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

    /// <summary>Tells the observer that the flush of a wait transition follows.</summary>
    /// <remarks>
    /// A kernel call is one exchange, so no point exists between its writes and its commit. The observer runs before the
    /// flush and after its commit, and nothing between them. A host that fails before the flush commits nothing, and a
    /// test that needs a crash inside the transaction kills the host.
    /// </remarks>
    private static async Task ObserveFlushAsync(KernelWaitHost host, string invocationHex, CancellationToken cancellationToken)
    {
        if (host.Observer is not { } observer)
        {
            return;
        }

        await observer.ReachAsync(
            new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.BeforeCommit, invocationHex), cancellationToken);
    }
}
