// =============================================================================
// <copyright file="WorkflowDurablePositions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Conventions;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Supervisor;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// The one declaration of the durable positions of a workflow run (U-12, task 3.14). Each position names the evidence that
/// commits with it, the method that discovers it on a fresh host with empty queues, and the method that recovers it.
/// BFI007 fails the build when a position has no binding, or a binding with no body. The successor matrix of DR-8 is
/// <see cref="WorkflowSuccessor"/>, and BFI007 checks it against this declaration.
/// </summary>
[DurablePositionCatalog(typeof(WorkflowPositionBindings))]
internal enum WorkflowDurablePosition
{
    /// <summary>A queue row of a start, a retry delay or a cross-pool step that has no room. The pool claims it when it is due.</summary>
    [DurablePosition(
        Evidence = typeof(WorkflowKernel.RecoveredStep),
        Discovery = nameof(WorkflowPositionBindings.DiscoverQueued),
        Wake = DurableWakeSource.Queue,
        Recovery = nameof(WorkflowPositionBindings.RecoverQueued))]
    Queued,

    /// <summary>A kernel lease with its owner and expiry. A live owner renews it; another host takes it back when it expires.</summary>
    [DurablePosition(
        Evidence = typeof(AllocationLease),
        Discovery = nameof(WorkflowPositionBindings.DiscoverExecuting),
        Wake = DurableWakeSource.Lease,
        Recovery = nameof(WorkflowPositionBindings.RecoverExecuting))]
    Executing,

    /// <summary>
    /// A step in a supervised pool: the allocator intent row, then the supervised lease that the allocator grants. The
    /// work is a visit document of a document run, or a step of a kernel run whose intent payload names the run and pins
    /// its choices (<see cref="SupervisedVisit"/>, task 4.1 step (v-c)). A kernel step is rebuilt from the run row, and its
    /// outcome commits through the outcome sink of the kernel.
    /// </summary>
    [DurablePosition(
        Evidence = typeof(SupervisedClaim),
        Discovery = nameof(WorkflowPositionBindings.DiscoverCarrierWork),
        Wake = DurableWakeSource.Allocator,
        Recovery = nameof(WorkflowPositionBindings.RecoverCarrierWork))]
    CarrierWork,

    /// <summary>
    /// A step of a kernel run in a direct pool that needs a carrier: the allocator intent row whose payload names the run,
    /// then the carrier lease that the pool kernel takes. The step itself is rebuilt from the run row. An intent whose
    /// admission window passes before a grant is settled by the deadline sweeper
    /// (<see cref="WorkflowPendingDeadlineSweeper.SweepLapsedKernelCarriersAsync"/>): the run takes its planned
    /// <c>DeadlineElapsed</c> continuation and the pending row is freed in one commit, or only the pending row is freed when
    /// the run is no longer carried.
    /// </summary>
    [DurablePosition(
        Evidence = typeof(WorkflowKernel.CarriedStep),
        Discovery = nameof(WorkflowPositionBindings.DiscoverCarriedStep),
        Wake = DurableWakeSource.Allocator,
        Recovery = nameof(WorkflowPositionBindings.RecoverCarriedStep))]
    CarriedStep,

    /// <summary>A sleep: its timer row with the wake token and the due time. It is consumed once when it is due.</summary>
    [DurablePosition(
        Evidence = typeof(WorkflowKernel.DueSleepCursor),
        Discovery = nameof(WorkflowPositionBindings.DiscoverSleeping),
        Wake = DurableWakeSource.Queue,
        Recovery = nameof(WorkflowPositionBindings.RecoverSleeping))]
    Sleeping,

    /// <summary>A signal or approval wait: the bound cursor, its optional deadline and the decision identity.</summary>
    [DurablePosition(
        Evidence = typeof(WorkflowKernel.WaitSnapshot),
        Discovery = nameof(WorkflowPositionBindings.DiscoverAwaitingInput),
        Wake = DurableWakeSource.InputOrTimeout,
        Recovery = nameof(WorkflowPositionBindings.RecoverAwaitingInput))]
    AwaitingInput,

    /// <summary>A parent that waits for its children or the arms of a fork: the link or barrier and the outcome rows.</summary>
    [DurablePosition(
        Evidence = typeof(WorkflowKernel.RunSnapshot),
        Discovery = nameof(WorkflowPositionBindings.DiscoverAwaitingParticipants),
        Wake = DurableWakeSource.Participant,
        Recovery = nameof(WorkflowPositionBindings.RecoverAwaitingParticipants))]
    AwaitingParticipants,

    /// <summary>A paused run or a run in review: the reason, the kept position and the operator action that may follow.</summary>
    [DurablePosition(
        Evidence = typeof(WorkflowKernel.RunSnapshot),
        Discovery = nameof(WorkflowPositionBindings.DiscoverOperatorHold),
        Wake = DurableWakeSource.Operator,
        Recovery = nameof(WorkflowPositionBindings.RecoverOperatorHold))]
    OperatorHold,

    /// <summary>A registration whose input is stored with its run-ready row, before the input is applied.</summary>
    [DurablePosition(
        Evidence = typeof(WorkflowKernel.WaitRegistration),
        Discovery = nameof(WorkflowPositionBindings.DiscoverRegistrationInterrupted),
        Wake = DurableWakeSource.Queue,
        Recovery = nameof(WorkflowPositionBindings.RecoverRegistrationInterrupted))]
    RegistrationInterrupted,

    /// <summary>A settled run whose terminal message is in <c>workflow_emission_receipt</c> and not yet relayed.</summary>
    [DurablePosition(
        Evidence = typeof(ClaimedEmissionRelay),
        Discovery = nameof(WorkflowPositionBindings.DiscoverDeliveryPending),
        Wake = DurableWakeSource.Relay,
        Recovery = nameof(WorkflowPositionBindings.RecoverDeliveryPending))]
    DeliveryPending,
}

/// <summary>
/// The successor matrix of DR-8, with the two holds of DR-5 and the operator. Each row names the positions where the
/// transition can leave the run, so each successor has a recovery binding. A row that ends the run is terminal.
/// </summary>
[DurableSuccessorMatrix(typeof(WorkflowDurablePosition))]
internal enum WorkflowSuccessor
{
    /// <summary>Dispatch in the same pool: the state and the rotated lease.</summary>
    [DurableSuccessor(WorkflowDurablePosition.Executing)]
    DispatchInTheSamePool,

    /// <summary>Dispatch in another pool: a direct lease when the target has room, otherwise a queue row.</summary>
    [DurableSuccessor(WorkflowDurablePosition.Executing, WorkflowDurablePosition.Queued)]
    DispatchInAnotherPool,

    /// <summary>
    /// Dispatch in a pool that needs a carrier: the allocator intent row, never a queue row. A supervised pool grants it
    /// through the supervisor, and a direct pool through its pool kernel.
    /// </summary>
    [DurableSuccessor(WorkflowDurablePosition.CarrierWork, WorkflowDurablePosition.CarriedStep)]
    DispatchInACarrierPool,

    /// <summary>Retry delay: the slot is released and the queue row is due later.</summary>
    [DurableSuccessor(WorkflowDurablePosition.Queued)]
    RetryDelay,

    /// <summary>Sleep, signal or approval wait: the visit and its timer.</summary>
    [DurableSuccessor(WorkflowDurablePosition.Sleeping, WorkflowDurablePosition.AwaitingInput)]
    Wait,

    /// <summary>An input stored with its wake while the run could not take it.</summary>
    [DurableSuccessor(WorkflowDurablePosition.RegistrationInterrupted)]
    InputStoredWithItsWake,

    /// <summary>Child start or fork start: the link or barrier, and the new runs with their queue rows.</summary>
    [DurableSuccessor(WorkflowDurablePosition.AwaitingParticipants, WorkflowDurablePosition.Queued)]
    ChildOrForkStart,

    /// <summary>A child or an arm settles: its outcome on the link or barrier, and the wake of the parent when it is the last.</summary>
    [DurableSuccessor(WorkflowDurablePosition.Queued, Terminal = true)]
    ChildOrArmSettles,

    /// <summary>A compensable job succeeds: the ledger entry with the state, then the next dispatch.</summary>
    [DurableSuccessor(WorkflowDurablePosition.Executing, WorkflowDurablePosition.Queued)]
    CompensableJobSucceeds,

    /// <summary>A rollback step: the ledger mark, the state and the next dispatch.</summary>
    [DurableSuccessor(WorkflowDurablePosition.Executing, WorkflowDurablePosition.Queued)]
    RollbackStep,

    /// <summary>End: the terminal state and the released slot.</summary>
    [DurableSuccessor(Terminal = true)]
    End,

    /// <summary>End with a message: the terminal state and the receipt that the relay sends after the commit.</summary>
    [DurableSuccessor(WorkflowDurablePosition.DeliveryPending, Terminal = true)]
    EndWithAMessage,

    /// <summary>A decision that fails (DR-5): the stored result and the review hold.</summary>
    [DurableSuccessor(WorkflowDurablePosition.OperatorHold)]
    DecisionFails,

    /// <summary>An operator pause: the kept position and the raised generation.</summary>
    [DurableSuccessor(WorkflowDurablePosition.OperatorHold)]
    OperatorPause,
}

/// <summary>One duty of a durable position: the type and member that do it, and the kernel function that it calls, if any.</summary>
/// <param name="Owner">The type that owns the member.</param>
/// <param name="Entry">The name of the member.</param>
/// <param name="Function">The qualified name of the kernel function that the member calls, or <see langword="null"/> for a plain read.</param>
internal sealed record DurableDuty(System.Type Owner, string Entry, string? Function);

/// <summary>
/// The discovery and recovery bindings of <see cref="WorkflowDurablePosition"/>. Each method names the real member that does
/// the duty on a fresh host. A test of <c>Bifrost.Durable.Tests</c> checks that each member exists and each function is in
/// the store, and a restart case for each position and host proves that the duty is found and finished.
/// </summary>
internal static class WorkflowPositionBindings
{
    /// <summary>The sweep of a pool at start, at its timer and at a peer wake reads the due queue rows.</summary>
    /// <returns>The duty.</returns>
    public static DurableDuty DiscoverQueued() =>
        new(typeof(EmbeddedWorkflowKernelService), nameof(EmbeddedWorkflowKernelService.SweepPoolAsync), null);

    /// <summary>The queued claim grants a lease for each due row, with the room of the pool.</summary>
    /// <returns>The duty.</returns>
    public static DurableDuty RecoverQueued() =>
        new(typeof(WorkflowKernel), nameof(WorkflowKernel.ClaimQueuedLeasesAsync), "bifrost_server.claim_queued_leases_v2");

    /// <summary>The timed read of a pool returns the earliest expiry of a lease of another host and arms the pool timer.</summary>
    /// <returns>The duty.</returns>
    public static DurableDuty DiscoverExecuting() =>
        new(typeof(WorkflowKernel), nameof(WorkflowKernel.ReadTimedHorizonAsync), null);

    /// <summary>The expired claim takes back each lease that expired, and the saved outcome is reconciled before a new run.</summary>
    /// <returns>The duty.</returns>
    public static DurableDuty RecoverExecuting() =>
        new(typeof(WorkflowKernel), nameof(WorkflowKernel.ClaimExpiredLeasesAsync), "bifrost_server.claim_expired_leases_v2");

    /// <summary>
    /// The supervisor finds a compatible intent or an expired carrier lease of its pool. The claim reads the visit document,
    /// or for a kernel run the run row under the lock order generation, run, intent (<see cref="SupervisorStore.LoadSupervisedVisitAsync"/>).
    /// </summary>
    /// <returns>The duty.</returns>
    public static DurableDuty DiscoverCarrierWork() =>
        new(typeof(AttemptSupervisor), nameof(AttemptSupervisor.ClaimCompatibleAsync), null);

    /// <summary>
    /// The supervisor advances the claim, and the step runs once with its effect identity. The outcome of a step of a kernel
    /// run goes to <see cref="EmbeddedWorkflowKernelService.SettleSupervisedOutcomeAsync"/>, which commits it in one fenced
    /// call under the carrier claim.
    /// </summary>
    /// <returns>The duty.</returns>
    public static DurableDuty RecoverCarrierWork() =>
        new(typeof(AttemptSupervisor), nameof(AttemptSupervisor.AdvanceAsync), null);

    /// <summary>
    /// The sweep of a carrier pool, at start, at each wake and idle tick of the pool pump and at the pool timer, probes for
    /// the intents of kernel runs that wait for a grant and for carriers whose lease ended.
    /// </summary>
    /// <returns>The duty.</returns>
    public static DurableDuty DiscoverCarriedStep() =>
        new(typeof(EmbeddedWorkflowKernelService), nameof(EmbeddedWorkflowKernelService.SweepPoolAsync), null);

    /// <summary>
    /// The pool kernel takes the intent in the order of the pool, claims the carrier lease, rebuilds the step from the run
    /// row and runs it once with its effect identity.
    /// </summary>
    /// <returns>The duty.</returns>
    public static DurableDuty RecoverCarriedStep() =>
        new(typeof(WorkflowKernel), nameof(WorkflowKernel.ClaimCarriedStepsAsync), null);

    /// <summary>The read of the earliest due wake arms the timer of the pool.</summary>
    /// <returns>The duty.</returns>
    public static DurableDuty DiscoverSleeping() =>
        new(typeof(WorkflowKernel), nameof(WorkflowKernel.ReadEarliestDueWakeAsync), null);

    /// <summary>The due-wait claim consumes the timer once and reads the trailing pool wake horizon.</summary>
    /// <returns>The duty.</returns>
    public static DurableDuty RecoverSleeping() =>
        new(typeof(WorkflowKernel), nameof(WorkflowKernel.ClaimDueWaitsWithHorizonAsync), "bifrost_server.claim_due_waits_v2");

    /// <summary>An input reads the snapshot of the run with no lock, which holds the bound cursor.</summary>
    /// <returns>The duty.</returns>
    public static DurableDuty DiscoverAwaitingInput() =>
        new(typeof(WorkflowKernel), nameof(WorkflowKernel.ReadRunSnapshotAsync), "bifrost_server.read_workflow_snapshots_v1");

    /// <summary>The apply commits the decided input, or the winning timeout, against the cursor.</summary>
    /// <returns>The duty.</returns>
    public static DurableDuty RecoverAwaitingInput() =>
        new(typeof(WorkflowKernel), nameof(WorkflowKernel.ApplyWaitInputsAsync), "bifrost_server.apply_wait_inputs_v1");

    /// <summary>The last settlement writes the run-ready row of the parent, which the queued claim takes.</summary>
    /// <returns>The duty.</returns>
    public static DurableDuty DiscoverAwaitingParticipants() =>
        new(typeof(WorkflowKernel), nameof(WorkflowKernel.ClaimQueuedLeasesAsync), "bifrost_server.claim_queued_leases_v2");

    /// <summary>The parent advances from one snapshot of its settled participants as its own transition.</summary>
    /// <returns>The duty.</returns>
    public static DurableDuty RecoverAwaitingParticipants() =>
        new(typeof(WorkflowKernel), nameof(WorkflowKernel.CommitTransitionAsync), "bifrost_server.commit_transition_v1");

    /// <summary>The operator reads the run, its reason and its kept position.</summary>
    /// <returns>The duty.</returns>
    public static DurableDuty DiscoverOperatorHold() =>
        new(typeof(WorkflowKernel), nameof(WorkflowKernel.ReadRunSnapshotAsync), "bifrost_server.read_workflow_snapshots_v1");

    /// <summary>An authorized resume raises the generation and binds the kept position again.</summary>
    /// <returns>The duty.</returns>
    public static DurableDuty RecoverOperatorHold() =>
        new(typeof(WorkflowKernel), nameof(WorkflowKernel.AdvanceAllocatorGenerationAndSupersedeOpenWorkAsync), null);

    /// <summary>The run-ready row that commits with the stored input is taken by the queued claim.</summary>
    /// <returns>The duty.</returns>
    public static DurableDuty DiscoverRegistrationInterrupted() =>
        new(typeof(WorkflowKernel), nameof(WorkflowKernel.ClaimQueuedLeasesAsync), "bifrost_server.claim_queued_leases_v2");

    /// <summary>The stored input or the saved decision is applied once.</summary>
    /// <returns>The duty.</returns>
    public static DurableDuty RecoverRegistrationInterrupted() =>
        new(typeof(WorkflowKernel), nameof(WorkflowKernel.ApplyWaitInputsAsync), "bifrost_server.apply_wait_inputs_v1");

    /// <summary>The relay claims the unsent receipts at startup and after each commit with a receipt.</summary>
    /// <returns>The duty.</returns>
    public static DurableDuty DiscoverDeliveryPending() =>
        new(typeof(SqlDeliveryAndEmissionStore), nameof(SqlDeliveryAndEmissionStore.ClaimEmissionRelaysAsync), "bifrost_server.claim_emission_relays_v1");

    /// <summary>The relay sends the message with its stable identity and settles the receipt.</summary>
    /// <returns>The duty.</returns>
    public static DurableDuty RecoverDeliveryPending() =>
        new(typeof(SqlDeliveryAndEmissionStore), nameof(SqlDeliveryAndEmissionStore.SettleEmissionRelaysAsync), "bifrost_server.settle_emission_relays_v1");
}
