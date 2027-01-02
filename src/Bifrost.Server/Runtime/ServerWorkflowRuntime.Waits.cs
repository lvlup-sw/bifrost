// =============================================================================
// <copyright file="ServerWorkflowRuntime.Waits.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Globalization;
using System.Text.Json;
using Bifrost.Buffers;
using Bifrost.Conventions;
using Bifrost.Durable.Workflow;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution;
using Bifrost.Services;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server;

/// <summary>
/// The waits of the server host. Each wait commits through the three operations of the kernel protocol (DR-7).
/// </summary>
/// <remarks>
/// <para>
/// A run enters a wait through <c>register_wait_v1</c>: the <c>Waiting</c> status, the visit and the timer are one
/// commit (defect B-4). An approval, a signal and a timer leave a wait through <c>apply_wait_inputs_v1</c>: the input
/// and the successor of the run are one commit (defect B-5). The server holds no lock while a worker evaluates a
/// legacy graph. It reads a snapshot, asks the worker, and sends the answer as a proposal with the revision that it
/// read. A proposal for another revision writes nothing.
/// </para>
/// <para>
/// A worker graph that the server holds no node table for cannot name the signal of a wait. The server opens such a
/// wait with the signal name <see cref="UntypedSignalWaitName"/>. A signal for that run is stored with its own name.
/// The server then offers each stored signal to the worker, oldest first. When the worker accepts one, the server
/// registers the wait again with the name of that signal and applies the signal. Each of the two commits is a
/// correct state, and the second visit has a run-ready wake, so a host that stops between them loses nothing.
/// </para>
/// </remarks>
public sealed partial class ServerWorkflowRuntime
{
    /// <summary>The signal name of a wait that the server cannot name, because it holds no node table for the graph.</summary>
    internal const string UntypedSignalWaitName = "bifrost.server.untyped-wait";

    private const int WaitRaceLimit = 8;

    /// <summary>The largest number of timers of one page that the workers evaluate at the same time.</summary>
    private const int DueEvaluationConcurrency = 16;

    private const int ApprovalEvaluationLimit = 3;

    /// <summary>
    /// How many times a decision is sent again to a run that another transaction holds. A busy run is not a lost race:
    /// the holder commits in milliseconds, so the decision waits with a short pause that doubles to 8 ms, for about two
    /// seconds at most, and then reads what the holder stored.
    /// </summary>
    private const int ApprovalBusyLimit = 256;

    private static readonly TimeSpan LongestWaitDelay = TimeSpan.FromDays(36_500);

    private readonly ConcurrentDictionary<Guid, byte> workReleasedByWaitRegistration = new();

    /// <summary>
    /// Gets or sets a probe that runs immediately before each legacy evaluation of a wait input. A test uses it to
    /// see that the server holds no lock at that point.
    /// </summary>
    internal Func<ServerWaitEvaluation, CancellationToken, ValueTask>? BeforeWaitEvaluationProbe { get; set; }

    private static bool IsWaitContinuation(SpeculativeContinuationV1 continuation) =>
        continuation.NextDispatch is null && !string.IsNullOrWhiteSpace(continuation.NextNode);

    private static WorkflowKernel.RunKey KeyOf(string tenant, string workflowName, int workflowVersion, string scope) =>
        WorkflowKernel.RunKey.From(tenant, workflowName, workflowVersion, scope);

    private static T Refuse<T>(string reason) => throw new InvalidOperationException(reason);

    private WorkflowKernel.WaitInputBatchOptions WaitInputOptions(bool waitForLock = false) =>
        new()
        {
            Pool = this.options.DefaultPool,
            PendingLimits = this.pendingLimits,
            AllocationLimits = this.allocationLimits,
            WaitForLock = waitForLock,
        };

    private CancellationToken RuntimeStopToken() =>
        Volatile.Read(ref this.resources.TimersDisposed) ? new CancellationToken(canceled: true) : this.resources.StopToken;

    private static TimeSpan? SleepDelayFromMs(int? sleepDurationMs) =>
        sleepDurationMs is { } ms ? TimeSpan.FromMilliseconds(Math.Max(0, ms)) : null;

    /// <summary>
    /// Describes the wait at <paramref name="nodeKey"/>: a sleep when the planner or worker gave a duration, an approval or a
    /// named signal wait when the node table of the graph says so, and the unnamed signal wait in each other case.
    /// </summary>
    private static WorkflowKernel.WaitTarget DescribeWait(
        RegisteredWorkflowBinding? binding,
        string nodeKey,
        TimeSpan? sleepDelay,
        DateTimeOffset? sleepUntil = null)
    {
        var visit = WorkflowKernel.VisitId.From(Guid.CreateVersion7());
        if (sleepUntil is { } until)
        {
            return WorkflowKernel.WaitTarget.Sleep(visit, WorkflowKernel.WaitDeadline.At(until));
        }

        if (sleepDelay is { } delay)
        {
            return WorkflowKernel.WaitTarget.Sleep(visit, WorkflowKernel.WaitDeadline.After(ClampDelay(delay)));
        }

        if (binding?.Table is { } table && table.Nodes.TryGetValue(nodeKey, out var node))
        {
            WorkflowKernel.WaitDeadline? timeout = node.Timeout is { } authored ? WorkflowKernel.WaitDeadline.After(ClampDelay(authored)) : null;
            if (node.Kind == NodeKind.Sleep)
            {
                return WorkflowKernel.WaitTarget.Sleep(visit, timeout ?? WorkflowKernel.WaitDeadline.After(TimeSpan.Zero));
            }

            WorkflowKernel.WakeToken? token = timeout is null ? null : WorkflowKernel.WakeToken.From(Guid.CreateVersion7());
            if (node.Kind == NodeKind.Approval)
            {
                return WorkflowKernel.WaitTarget.Approval(visit, token, node.ApprovalGrant, prompt: null, timeout);
            }

            if (node.Kind == NodeKind.Signal && node.Signal is { } signal)
            {
                return WorkflowKernel.WaitTarget.Signal(visit, signal.SignalName, token, signal.PayloadSchema, timeout);
            }
        }

        return WorkflowKernel.WaitTarget.Signal(visit, UntypedSignalWaitName, wakeToken: null);
    }

    /// <summary>Describes a wait of a run. It reads the node table of the pinned deployment only when the wait is not a sleep.</summary>
    /// <remarks>A run of a published program takes the node table of its pinned program, with no read when the host holds it.</remarks>
    private async ValueTask<WorkflowKernel.WaitTarget> DescribeWaitAsync(
        string tenant,
        WorkflowKernel.Run run,
        string nodeKey,
        TimeSpan? sleepDelay,
        CancellationToken cancellationToken,
        DateTimeOffset? sleepUntil = null)
    {
        if (sleepUntil is not null || sleepDelay is not null)
        {
            return DescribeWait(null, nodeKey, sleepDelay, sleepUntil);
        }

        if (await this.ResolveProgramAsync(tenant, run.DeploymentId, run.GraphDigest, cancellationToken) is { } program)
        {
            return DescribeWait(new RegisteredWorkflowBinding(run.DeploymentId, run.GraphDigest, program.Table(run.WorkflowName, run.WorkflowVersion)), nodeKey, null);
        }

        return DescribeWait(
            await this.ReadWorkflowBindingAsync(tenant, run.WorkflowName, run.WorkflowVersion, run.DeploymentId, cancellationToken),
            nodeKey,
            sleepDelay);
    }

    private static TimeSpan ClampDelay(TimeSpan delay) =>
        delay < TimeSpan.Zero ? TimeSpan.Zero : delay > LongestWaitDelay ? LongestWaitDelay : delay;

    /// <summary>
    /// Commits a wait with its visit and its timer in one exchange. With <paramref name="claim"/> the run leaves a
    /// step, and the function releases the pool place of that step in the same commit.
    /// </summary>
    /// <returns>True when the wait is committed. False when the claim or the revision is not current.</returns>
    private async ValueTask<bool> EnterWaitAsync(
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        SpeculativeContinuationV1 continuation,
        WorkflowKernel.StepLeaseClaim? claim,
        CancellationToken cancellationToken,
        ServerTransition? planned = null)
    {
        var transition = planned ?? this.ValidatedTransition(continuation);
        if (transition.Children is { } children)
        {
            return await this.EnterCompositionAsync(tenant, run, expectedRevision, children, transition.WaitPool, claim, cancellationToken);
        }

        var wait = await this.DescribeWaitAsync(tenant, run, continuation.NextNode!, transition.SleepDelay, cancellationToken, transition.SleepUntil);
        var result = await this.kernel.RegisterWaitAsync(
            new WorkflowKernel.WaitRegistration
            {
                Run = KeyOf(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope),
                Generation = WorkflowKernel.RunGeneration.From(run.Generation),
                Revision = WorkflowKernel.RunRevision.From(expectedRevision),
                Claim = claim,
                Wait = wait,
                Node = continuation.NextNode!,
                StateJson = transition.StateJson,
                LoopsJson = transition.LoopsJson,
                Pool = transition.WaitPool ?? this.options.DefaultPool,
                SideRecords = transition.SideRecords ?? [],
            },
            cancellationToken);
        var (registered, signalStored) = result.Match(
            applied: static wait => (true, wait.BufferedSignal is not null),
            stale: static _ => (false, false),
            busy: static _ => (false, false),
            notFound: static _ => (false, false),
            superseded: static _ => (false, false),
            terminal: static _ => (false, false),
            invalid: static invalid => Refuse<(bool, bool)>(invalid.Reason));
        if (!registered)
        {
            return false;
        }

        if (claim is { } released)
        {
            this.workReleasedByWaitRegistration[released.Work.Value] = 0;
        }

        if (signalStored || IsUntypedSignalWait(wait))
        {
            await this.OfferStoredSignalsAsync(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, cancellationToken);
        }

        return true;
    }

    /// <summary>
    /// Tells if a wait is the unnamed signal wait. The function cannot tell this host that a stored signal is ready for
    /// such a wait, so the host reads the stored signals when a run enters it.
    /// </summary>
    private static bool IsUntypedSignalWait(WorkflowKernel.WaitTarget? wait) =>
        wait is { Kind: WorkflowKernel.WaitKindSignal } && string.Equals(wait.SignalName, UntypedSignalWaitName, StringComparison.Ordinal);

    /// <summary>
    /// Calls <c>register_wait_v1</c> inside the transaction of a start or of an operator verb, for a run that holds no
    /// lease. The run row and the wait then commit together with the other writes of that transaction.
    /// </summary>
    /// <returns>The deadline of the new visit, or null.</returns>
    private ValueTask<DateTimeOffset?> RegisterWaitInTransactionAsync(
        NpgsqlTransaction transaction,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long generation,
        int revision,
        WorkflowKernel.WaitTarget wait,
        string nodeKey,
        string stateJson,
        string loopsJson,
        CancellationToken cancellationToken) =>
        ServerWorkflowStore.RegisterWaitInTransactionAsync(
            transaction,
            this.options.DefaultPool,
            tenant,
            workflowName,
            workflowVersion,
            scope,
            generation,
            revision,
            wait,
            nodeKey,
            stateJson,
            loopsJson,
            cancellationToken);

    /// <summary>
    /// Gives a run that an operator verb moved to a new generation its wait, inside the transaction of the verb. With
    /// <paramref name="keepOpenVisit"/> the open visit of the node keeps its id and its deadline and moves to the new
    /// generation and revision, so an approval stays decidable and its deadline still fires. With no open visit, or
    /// without the flag, the visits of the old generation close and the wait is registered again.
    /// </summary>
    /// <returns>The deadline of the visit, or null.</returns>
    private ValueTask<DateTimeOffset?> RebindOrRegisterWaitInTransactionAsync(
        NpgsqlTransaction transaction,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        Guid runId,
        long priorGeneration,
        long newGeneration,
        int newRevision,
        string nodeKey,
        bool keepOpenVisit,
        WorkflowKernel.WaitTarget freshWait,
        string stateJson,
        string loopsJson,
        CancellationToken cancellationToken) =>
        ServerWorkflowStore.RebindOrRegisterWaitInTransactionAsync(
            transaction,
            this.options.DefaultPool,
            tenant,
            workflowName,
            workflowVersion,
            scope,
            runId,
            priorGeneration,
            newGeneration,
            newRevision,
            nodeKey,
            keepOpenVisit,
            freshWait,
            stateJson,
            loopsJson,
            cancellationToken);

    /// <summary>
    /// Makes the proposal for a wait input. A run of a published program is planned in process with the shared planner,
    /// and its signal payload is admitted against the pinned schema first (DR-5, DR-12). A legacy graph asks its worker.
    /// No transaction of this host is open during the call, so the run row, the visit row and the signal rows are not locked.
    /// </summary>
    /// <param name="tenant">The tenant of the run.</param>
    /// <param name="run">The run.</param>
    /// <param name="revision">The revision of the snapshot.</param>
    /// <param name="nodeKey">The node of the wait.</param>
    /// <param name="stateJson">The stored state envelope.</param>
    /// <param name="loopsJson">The stored loop counters.</param>
    /// <param name="kind">The kind of the input.</param>
    /// <param name="arguments">The arguments of the input, as a worker reads them.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <param name="inputIdentity">The identity of the input, such as the delivery id of a signal, or null.</param>
    /// <returns>The proposal, or null with a flag that tells if the input is refused for good.</returns>
    private async ValueTask<(ServerTransition? Transition, bool Refused)> EvaluateWaitInputAsync(
        string tenant,
        WorkflowKernel.Run run,
        int revision,
        string? nodeKey,
        string stateJson,
        string? loopsJson,
        BindingEvaluateKindV1 kind,
        object[] arguments,
        CancellationToken cancellationToken,
        string? inputIdentity = null)
    {
        var state = DeserializeStoredStateEnvelope(stateJson);
        if (state is null)
        {
            return (null, false);
        }

        if (ServerProgramPlanner.IsProgramDeployment(run.DeploymentId))
        {
            return await this.EvaluatePortableWaitInputAsync(tenant, run, revision, nodeKey, state, loopsJson, kind, arguments, inputIdentity, cancellationToken);
        }

        if (this.BeforeWaitEvaluationProbe is { } probe)
        {
            await probe(new ServerWaitEvaluation(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, kind), cancellationToken);
        }

        var loops = JsonSerializer.Deserialize<Dictionary<string, int>>(string.IsNullOrEmpty(loopsJson) ? "{}" : loopsJson, WireOptions)
            ?? new Dictionary<string, int>(StringComparer.Ordinal);
        var evaluated = await this.remoteBindings.EvaluateItemAsync(
            tenant,
            run.DeploymentId,
            run.GraphDigest,
            new BindingEvaluateItemV1
            {
                ItemId = Guid.CreateVersion7().ToString("N"),
                EvaluateKind = kind,
                WorkflowName = run.WorkflowName,
                WorkflowVersion = run.WorkflowVersion,
                CurrentNode = nodeKey,
                ExpectedRunRevision = revision,
                CurrentState = state,
                Arguments = arguments,
                LoopIterations = loops,
                EvaluatedAtUtc = this.clock.GetUtcNow().ToString("O", CultureInfo.InvariantCulture),
            },
            cancellationToken);
        if (evaluated.Succeeded && evaluated.Continuation is { } continuation && this.TryPrepareStateEnvelope(continuation.NextState, out var validated, out _))
        {
            return (ServerTransition.FromContinuation(this, continuation, validated), false);
        }

        return (null, evaluated.ErrorCode is "InvalidSignal" or "RejectedSignal");
    }

    /// <summary>
    /// Makes the wait proposal for a decided transition. For a dispatch it reserves a place of this host when the pool
    /// can take the step directly, so the function can grant the lease in the commit of the input. A transition that ends
    /// the run in failure or goes to review commits that end with its evidence.
    /// </summary>
    private async ValueTask<DecidedSuccessor> DecideSuccessorAsync(
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        ServerTransition transition,
        CancellationToken cancellationToken)
    {
        var continuation = transition.Continuation;
        var lane = this.LaneOf(transition.Pool);
        var decided = new DecidedSuccessor(tenant, run, expectedRevision, continuation, transition, lane);
        decided.CanUseKernelQueue = transition.HasDispatch && transition.NextNode is not null && transition.CanDirect &&
            !this.AdmitThroughAllocatorOnly && lane.AllocationLimits.RelaxedPriority is null && lane.AllocationLimits.FairnessKey is null &&
            !IsStagedDeadlinePassed(continuation.NextDispatch!, this.clock.GetUtcNow());
        using var reservation = decided.CanUseKernelQueue && lane.Dispatcher.AvailableDirectSlots > 0
            ? lane.Dispatcher.ReserveDirectSlots(1)
            : default;
        WorkflowKernel.WaitSuccessor successor;
        if (transition.HasDispatch && transition.NextNode is { } dispatchNode)
        {
            bool allowDirect = decided.CanUseKernelQueue && (!reservation.IsEmpty || lane.Dispatcher.AvailableDirectSlots < 0);
            successor = WorkflowKernel.WaitSuccessor.Dispatch(
                dispatchNode,
                WorkflowKernel.InvocationId.From(decided.InvocationId),
                allowDirect
                    ? new WorkflowKernel.StepLeaseClaim(WorkflowKernel.WorkId.From(decided.WorkId), WorkflowKernel.LeaseId.From(decided.LeaseId))
                    : null,
                decided.EffectScope,
                transition.StagedDispatch.ToStoredJson(),
                pool: ReferenceEquals(lane, this.defaultLane) ? null : lane.Name,
                queueInKernel: decided.CanUseKernelQueue);
        }
        else if (transition.NextNode is { } waitNode)
        {
            decided.NextWait = await this.DescribeWaitAsync(tenant, run, waitNode, transition.SleepDelay, cancellationToken, transition.SleepUntil);
            successor = WorkflowKernel.WaitSuccessor.WaitAt(waitNode, decided.NextWait);
        }
        else
        {
            successor = transition.RunStatus switch
            {
                ServerWorkflowRunStatus.ReviewRequired when transition.Failure is { } failure => WorkflowKernel.WaitSuccessor.Review(failure),
                ServerWorkflowRunStatus.Failed => WorkflowKernel.WaitSuccessor.Finish(WorkflowKernel.RunEnd.Failed),
                ServerWorkflowRunStatus.Cancelled => WorkflowKernel.WaitSuccessor.Finish(WorkflowKernel.RunEnd.Cancelled),
                _ => WorkflowKernel.WaitSuccessor.FinishSucceeded(),
            };
        }

        decided.Proposal = new WorkflowKernel.WaitProposal(WorkflowKernel.RunRevision.From(expectedRevision), successor, transition.StateJson)
        {
            LoopsJson = transition.LoopsJson,
            SideRecords = transition.Failure is null ? transition.SideRecords ?? [] : [],
        };
        decided.AcceptReservation(reservation);
        return decided;
    }

    /// <summary>
    /// Finishes one decision after the call of the function. For an applied input it starts the granted step, hands a
    /// step to the allocator when the pool takes no kernel queue row, or tells the waiters of a finished run. In each
    /// case it gives back a reserved place that the function did not use. After the call the place has one owner, so a
    /// second call gives nothing back.
    /// </summary>
    /// <returns>True when the run now waits for a signal that can be stored already, so the caller must offer the stored signals.</returns>
    private async ValueTask<bool> CompleteDecisionAsync(
        DecidedSuccessor decided,
        WorkflowKernel.WaitApplied? applied,
        CancellationToken cancellationToken)
    {
        using var reservation = decided.TakeReservation();
        if (applied is null)
        {
            return false;
        }

        var run = decided.Run;
        await this.EvictObservedSnapshotAsync(decided.Tenant, run.WorkflowName, run.WorkflowVersion, run.Scope);
        var transition = decided.Transition;
        if (transition.HasDispatch && transition.NextNode is { } dispatchNode)
        {
            await this.DispatchWaitSuccessorAsync(decided, applied, dispatchNode, reservation, cancellationToken);
            return false;
        }

        if (transition.IsSettled)
        {
            this.PulseAttachWaiters(decided.Tenant, run.WorkflowName, run.WorkflowVersion, run.Scope);
            return false;
        }

        return applied.BufferedSignal is not null || IsUntypedSignalWait(decided.NextWait);
    }

    private async ValueTask DispatchWaitSuccessorAsync(
        DecidedSuccessor decided,
        WorkflowKernel.WaitApplied applied,
        string dispatchNode,
        SlotReservation reservation,
        CancellationToken cancellationToken)
    {
        if (applied.Lease is { } granted)
        {
            if (this.StartGrantedStep(decided, granted, reservation) is { } unused)
            {
                await decided.Lane.Kernel.ReleaseUnusedKernelLeaseAsync(unused);
            }

            return;
        }

        if (decided.CanUseKernelQueue)
        {
            decided.Lane.Kernel.RecordQueuedWaiterAdded();
            this.ArmLocalWakeTimer(this.clock.GetUtcNow(), notifyPeers: true, decided.Lane.Name);
            return;
        }

        var run = decided.Run;
        var nextDispatch = decided.Continuation.NextDispatch
            ?? throw new InvalidOperationException("Wait successor dispatch requires NextDispatch.");
        using var checkpoint = new CheckpointPublication(staged: true);
        try
        {
            await this.EnqueueWorkflowDispatchAsync(
                decided.Tenant,
                run.WorkflowName,
                run.WorkflowVersion,
                run.Scope,
                run.DeploymentId,
                run.GraphDigest,
                run.Generation,
                decided.ExpectedRevision + 1,
                dispatchNode,
                decided.EffectScope,
                decided.Continuation.NextState,
                decided.Continuation.LoopIterations,
                nextDispatch,
                cancellationToken,
                pool: decided.Lane.Name);
        }
        catch (Exception)
        {
            PostgresWakeNotifier.Shared(this.dataSource).Notifier.ScheduleNotify(UnadmittedCheckpointWakeKey);
            throw;
        }
    }

    /// <summary>Starts the granted job immediately. While draining, returns an unused lease to release after the call.</summary>
    private AllocatedWorkGrant? StartGrantedStep(DecidedSuccessor decided, WorkflowKernel.GrantedStepLease granted, SlotReservation reservation)
    {
        var run = decided.Run;
        var payload = decided.Transition.CreatePayload(run, decided.ExpectedRevision + 1, decided.InvocationId, decided.EffectId, decided.EffectScope);
        var lease = new AllocationLease(
            decided.WorkId,
            decided.LeaseId,
            granted.ExpiresAt,
            SerializeCarrierStubPayload(run.WorkflowName, run.WorkflowVersion));
        var grant = new AllocatedWorkGrant(decided.Tenant, decided.InvocationId, decided.WorkId, granted.TakenAt, lease)
        {
            ResidentPayload = payload,
            KernelLease = true,
        };
        if (!reservation.IsEmpty)
        {
            if (decided.Lane.Dispatcher.TryDispatchReservedDirectGrant(reservation, grant))
            {
                return null;
            }

            if (this.Drain is { IsAccepting: false })
            {
                return grant;
            }
        }

        this.StartRecoveredGrantTask(decided.LeaseId, grant, decided.LeaseId, this.RuntimeStopToken(), decided.Lane);
        return null;
    }

    /// <summary>
    /// Applies one wait input with the continuation that the worker returned for the revision that the host read.
    /// The input and the successor of the run are one commit.
    /// </summary>
    /// <returns>The code and the clock sample of the function, and a flag that tells if the run now waits for a signal.</returns>
    private async ValueTask<(WorkflowKernel.WaitInputCode Code, DateTimeOffset Now, bool NextWaitsForSignal)> ApplyDecidedInputAsync(
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        WorkflowKernel.WaitInput input,
        ServerTransition continuation,
        CancellationToken cancellationToken,
        int maxAttempts = WaitRaceLimit)
    {
        if (continuation.Children is { } children)
        {
            return await this.ApplyInputThenStartChildrenAsync(tenant, run, expectedRevision, input, continuation, children, cancellationToken);
        }

        if (continuation.Rollback is { } rollback)
        {
            return await this.ApplyInputThenRollBackAsync(tenant, run, expectedRevision, input, continuation, rollback, cancellationToken);
        }

        var decided = await this.DecideSuccessorAsync(tenant, run, expectedRevision, continuation, cancellationToken);
        return await this.ApplyDecidedInputAsync(decided, input.WithProposal(decided.Proposal), cancellationToken, maxAttempts);
    }

    /// <summary>Applies one decided wait input. A busy run gets the same proposal again, up to the limit.</summary>
    /// <returns>The code and the clock sample of the function, and a flag that tells if the run now waits for a signal.</returns>
    private async ValueTask<(WorkflowKernel.WaitInputCode Code, DateTimeOffset Now, bool NextWaitsForSignal)> ApplyDecidedInputAsync(
        DecidedSuccessor decided,
        WorkflowKernel.WaitInput proposed,
        CancellationToken cancellationToken,
        int maxAttempts = WaitRaceLimit)
    {
        using var pending = new PendingDecision(decided);
        int limit = Math.Max(1, maxAttempts);
        for (int attempt = 1; ; attempt++)
        {
            var result = (await this.kernel.ApplyWaitInputsAsync([proposed], decided.Lane.WaitInputOptions(), cancellationToken))[0];
            if (result.Code != WorkflowKernel.WaitInputCode.Busy || attempt == limit)
            {
                bool offer = await this.CompleteDecisionAsync(decided, AppliedOrNull(result), cancellationToken);
                return (result.Code, result.Facts.Now, offer);
            }

            await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        }
    }

    [ResourcePrimitive]
    private readonly struct PendingDecision(DecidedSuccessor decided) : IDisposable
    {
        public void Dispose() => decided.ReleaseReservation();
    }

    private static WorkflowKernel.WaitApplied? AppliedOrNull(WorkflowKernel.WaitInputResult result) =>
        result.Match<WorkflowKernel.WaitApplied?>(
            applied: static applied => applied,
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

    /// <summary>
    /// Delivers one signal through the kernel. The signal is acknowledged only after the function stored it or applied
    /// it. Only one run uses each exchange, so wait for its current writer before checking the delivery ID.
    /// The worker decides between exchanges with no lock held. Shared batches still skip locked rows.
    /// </summary>
    private async ValueTask<ServerWorkflowSnapshot> DeliverServerSignalAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        ServerWorkflowSignalRequest signal,
        long? requiredAwakeableGeneration,
        CancellationToken cancellationToken)
    {
        string payloadText = ToJsonElement(signal.Payload).GetRawText();
        var key = KeyOf(tenant, workflowName, workflowVersion, scope);
        var delivery = WorkflowKernel.SignalDeliveryId.From(signal.DeduplicationId);
        var input = WorkflowKernel.WaitInput.Signal(
            key,
            delivery,
            signal.SignalName,
            payloadText,
            WorkflowKernel.SignalFingerprint.From(ComputePayloadSha256Hex(payloadText)),
            expectedGeneration: requiredAwakeableGeneration is { } fenced ? WorkflowKernel.RunGeneration.From(fenced) : null);

        using var attempt = new SignalAttempt(this, tenant, workflowName, workflowVersion, scope, signal, payloadText, requiredAwakeableGeneration);
        var result = await attempt.DeliverAsync(input, cancellationToken);
        bool offer = await attempt.CompleteAsync(result, cancellationToken);
        (bool stored, string? bufferedStatus) = result.Match<(bool Stored, string? Status)>(
            applied: static _ => (false, null),
            duplicate: static _ => (false, null),
            decidedNotAdvanced: static _ => (false, null),
            buffered: static facts => (true, facts.Status),
            waitingForDecision: static _ => Refuse<(bool, string?)>("The signal was not stored. Send it again."),
            stale: static _ => Refuse<(bool, string?)>("The signal was not stored. Send it again."),
            busy: static _ => Refuse<(bool, string?)>("The workflow run is busy and the signal was not stored. Send it again."),
            conflict: static _ => Refuse<(bool, string?)>("The signal delivery identity already exists with a different payload or schema."),
            forbidden: static _ => Refuse<(bool, string?)>("The signal was refused."),
            notFound: attempt.NotFound,
            superseded: attempt.Superseded,
            terminal: attempt.Terminal,
            expired: static _ => Refuse<(bool, string?)>("The signal was not stored. Send it again."),
            notDue: static _ => Refuse<(bool, string?)>("The signal was not stored. Send it again."),
            invalid: static invalid => Refuse<(bool, string?)>(invalid.Reason));
        if (stored && attempt.RefusedForGood)
        {
            _ = await this.kernel.ApplyWaitInputsAsync(
                [WorkflowKernel.WaitInput.DiscardSignal(key, delivery)], this.WaitInputOptions(waitForLock: true), cancellationToken);
        }
        else if (offer || attempt.NotTaken || (stored && (bufferedStatus is null || bufferedStatus == "Waiting")))
        {
            var offered = await this.OfferBufferedSignalsAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);
            if (offered is not null)
            {
                return offered;
            }
        }

        return await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken)
            ?? throw new KeyNotFoundException($"Workflow run '{workflowName}@{workflowVersion}/{scope}' does not exist.");
    }

    private sealed class SignalAttempt(
        ServerWorkflowRuntime owner,
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        ServerWorkflowSignalRequest signal,
        string payloadText,
        long? requiredAwakeableGeneration) : IDisposable
    {
        private DecidedSuccessor? last;
        private bool notTaken;
        private string? refusedAtDelivery;

        internal bool NotTaken => this.notTaken;

        internal bool RefusedForGood { get; private set; }

        internal async ValueTask<WorkflowKernel.WaitInputResult> DeliverAsync(WorkflowKernel.WaitInput input, CancellationToken cancellationToken)
        {
            try
            {
                return await owner.kernel.DeliverSignalAsync(
                    input, this.DecideAsync, owner.WaitInputOptions(waitForLock: true), cancellationToken, proposalOptions: this.Options);
            }
            catch (InvalidOperationException) when (this.notTaken)
            {
                if (this.refusedAtDelivery is not null)
                {
                    throw new InvalidOperationException(this.refusedAtDelivery);
                }

                return (await owner.kernel.ApplyWaitInputsAsync([input.StoreRequest()], owner.WaitInputOptions(waitForLock: true), cancellationToken))[0];
            }
        }

        internal async ValueTask<bool> CompleteAsync(WorkflowKernel.WaitInputResult result, CancellationToken cancellationToken) =>
            this.last is { } decided && await owner.CompleteDecisionAsync(decided, AppliedOrNull(result), cancellationToken);

        internal (bool Stored, string? Status) NotFound(WorkflowKernel.WaitInputFacts _) =>
            throw new KeyNotFoundException($"Workflow run '{workflowName}@{workflowVersion}/{scope}' does not exist.");

        internal (bool Stored, string? Status) Superseded(WorkflowKernel.WaitInputFacts facts) =>
            Refuse<(bool, string?)>($"Awakeable generation {requiredAwakeableGeneration} was superseded by generation {facts.Generation?.Value} on '{scope}'.");

        internal (bool Stored, string? Status) Terminal(WorkflowKernel.WaitInputFacts _) =>
            Refuse<(bool, string?)>($"Workflow run '{workflowName}@{workflowVersion}/{scope}' is already terminal.");

        public void Dispose() => this.last?.ReleaseReservation();

        private WorkflowKernel.WaitInputBatchOptions? Options() => this.last?.Lane.WaitInputOptions(waitForLock: true);

        private async ValueTask<WorkflowKernel.WaitProposal> DecideAsync(WorkflowKernel.WaitSnapshot snapshot, CancellationToken token)
        {
            this.last?.ReleaseReservation();
            this.last = null;
            var run = new WorkflowKernel.Run(workflowName, workflowVersion, scope, snapshot.DeploymentId, snapshot.GraphDigest, snapshot.Generation.Value);
            var (continuation, refused) = await owner.EvaluateWaitInputAsync(
                tenant,
                run,
                snapshot.Revision.Value,
                snapshot.Node,
                snapshot.StateJson ?? "{}",
                snapshot.LoopsJson,
                BindingEvaluateKindV1.SignalDelivered,
                [SignalArgument(signal.SignalName, payloadText)],
                token,
                signal.DeduplicationId);
            if (continuation is null)
            {
                this.notTaken = true;
                this.RefusedForGood = refused;
                this.refusedAtDelivery = refused && ServerProgramPlanner.IsProgramDeployment(snapshot.DeploymentId)
                    ? $"The signal payload does not fit the schema that the program of '{workflowName}@{workflowVersion}/{scope}' pins, and nothing was stored."
                    : null;
                throw new InvalidOperationException("The worker did not take the signal.");
            }

            if (continuation.FollowsInput)
            {
                this.notTaken = true;
                throw new InvalidOperationException("The signal starts children or a rollback, so it is stored first and applied with that start.");
            }

            this.last = await owner.DecideSuccessorAsync(tenant, run, snapshot.Revision.Value, continuation, token);
            return this.last.Proposal;
        }
    }

    private static JsonElement SignalArgument(string signalName, string payloadJson)
    {
        return JsonSerializer.SerializeToElement(new { signalName, payload = DetachedJson.ParseElement(payloadJson) }, WireOptions);
    }

    /// <summary>
    /// Offers the stored signals of a waiting run to the worker, oldest first, until the run leaves its signal wait or
    /// no stored signal is taken. One run is offered by one caller of this host at a time.
    /// </summary>
    /// <returns>The newest snapshot of the run, or null when the run does not exist.</returns>
    private async ValueTask<ServerWorkflowSnapshot?> OfferBufferedSignalsAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        await this.OfferStoredSignalsAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);
        return await this.QueryWorkflowStateAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);
    }

    /// <summary>Offers the stored signals of a run, as <see cref="OfferBufferedSignalsAsync"/> does, and reads no snapshot.</summary>
    private async ValueTask OfferStoredSignalsAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        using var lease = await this.resources.Signals.AcquireAsync((tenant, workflowName, workflowVersion, scope), cancellationToken);
        await this.OfferBufferedSignalsCoreAsync(tenant, workflowName, workflowVersion, scope, cancellationToken);
    }

    private async ValueTask OfferBufferedSignalsCoreAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        CancellationToken cancellationToken)
    {
        var key = KeyOf(tenant, workflowName, workflowVersion, scope);
        var tried = new HashSet<string>(StringComparer.Ordinal);
        int observedRevision = -1;
        long afterSequence = 0;
        int lostRaces = 0;
        while (lostRaces < WaitRaceLimit)
        {
            var wait = await this.ReadSignalWaitAsync(tenant, workflowName, workflowVersion, scope, afterSequence, cancellationToken);
            if (wait is null)
            {
                return;
            }

            if (wait.Revision != observedRevision && ResetSignalCursor(tried, ref afterSequence, wait, out observedRevision))
            {
                continue;
            }

            StoredSignal? next = null;
            foreach (var candidate in wait.Signals)
            {
                if (tried.Contains(candidate.DeliveryId))
                {
                    continue;
                }

                next = candidate;
                break;
            }

            if (next is null)
            {
                if (AdvanceSignalPage(wait, ref afterSequence))
                {
                    continue;
                }

                return;
            }

            var delivery = WorkflowKernel.SignalDeliveryId.From(next.DeliveryId);
            if (next.AwakeableGeneration is { } fenced && fenced != wait.Generation)
            {
                _ = await this.kernel.ApplyWaitInputsAsync(
                    [WorkflowKernel.WaitInput.DiscardSignal(key, delivery)], this.WaitInputOptions(waitForLock: true), cancellationToken);
                continue;
            }

            var run = new WorkflowKernel.Run(workflowName, workflowVersion, scope, wait.DeploymentId, wait.GraphDigest, wait.Generation);
            var (continuation, refused) = await this.EvaluateWaitInputAsync(
                tenant,
                run,
                wait.Revision,
                wait.Node,
                wait.StateJson,
                wait.LoopsJson,
                BindingEvaluateKindV1.SignalDelivered,
                [SignalArgument(next.Name, next.PayloadJson)],
                cancellationToken,
                next.DeliveryId);
            if (continuation is null && refused)
            {
                _ = await this.kernel.ApplyWaitInputsAsync(
                    [WorkflowKernel.WaitInput.DiscardSignal(key, delivery)], this.WaitInputOptions(waitForLock: true), cancellationToken);
                continue;
            }

            if (continuation is null)
            {
                tried.Add(next.DeliveryId);
                afterSequence = next.Sequence;
                continue;
            }

            int revision = wait.Revision;
            if (string.Equals(wait.VisitSignalName, UntypedSignalWaitName, StringComparison.Ordinal))
            {
                var named = await this.kernel.RegisterWaitAsync(
                    new WorkflowKernel.WaitRegistration
                    {
                        Run = key,
                        Generation = WorkflowKernel.RunGeneration.From(wait.Generation),
                        Revision = WorkflowKernel.RunRevision.From(revision),
                        Wait = WorkflowKernel.WaitTarget.Signal(WorkflowKernel.VisitId.From(Guid.CreateVersion7()), next.Name, wakeToken: null),
                        Node = wait.Node,
                        StateJson = wait.StateJson,
                        LoopsJson = wait.LoopsJson,
                        Pool = this.options.DefaultPool,
                    },
                    cancellationToken);
                if (LostRegistrationRace(ref lostRaces, named))
                {
                    continue;
                }

                revision++;
            }

            var input = WorkflowKernel.WaitInput.Signal(
                key,
                delivery,
                next.Name,
                next.PayloadJson,
                WorkflowKernel.SignalFingerprint.From(string.IsNullOrEmpty(next.PayloadSha256) ? ComputePayloadSha256Hex(next.PayloadJson) : next.PayloadSha256),
                expectedGeneration: next.AwakeableGeneration is { } generation ? WorkflowKernel.RunGeneration.From(generation) : null);
            var (code, _, _) = await this.ApplyDecidedInputAsync(tenant, run, revision, input, continuation, cancellationToken);
            if (code == WorkflowKernel.WaitInputCode.Applied)
            {
                continue;
            }

            lostRaces++;
            if (code is not (WorkflowKernel.WaitInputCode.Conflict or WorkflowKernel.WaitInputCode.Invalid or WorkflowKernel.WaitInputCode.Expired))
            {
                continue;
            }

            tried.Add(next.DeliveryId);
            afterSequence = next.Sequence;
        }

        static bool ResetSignalCursor(HashSet<string> tried, ref long afterSequence, SignalWait wait, out int observedRevision)
        {
            bool restart = afterSequence > 0;
            observedRevision = wait.Revision;
            tried.Clear();
            afterSequence = 0;
            return restart;
        }

        static bool AdvanceSignalPage(SignalWait wait, ref long afterSequence)
        {
            if (wait.Signals.Count != 64)
            {
                return false;
            }

            afterSequence = wait.Signals[^1].Sequence;
            return true;
        }

        static bool LostRegistrationRace(ref int lostRaces, WorkflowKernel.WaitRegistrationResult named)
        {
            if (named.Code == WorkflowKernel.WaitInputCode.Applied)
            {
                return false;
            }

            lostRaces++;
            return true;
        }
    }

    /// <summary>
    /// Reads, in one statement and with no lock, the signal visit of a waiting run and the stored signals that the
    /// visit can take. A named visit takes the signals of its name. The unnamed visit takes each stored signal.
    /// </summary>
    private ValueTask<SignalWait?> ReadSignalWaitAsync(
        string tenant,
        string workflowName,
        int workflowVersion,
        string scope,
        long afterSequence,
        CancellationToken cancellationToken) =>
        ServerWorkflowStore.ReadSignalWaitAsync(
            this.dataSource,
            tenant,
            workflowName,
            workflowVersion,
            scope,
            UntypedSignalWaitName,
            afterSequence,
            cancellationToken);

    /// <summary>
    /// Decides a server approval. The first exchange returns the snapshot of the waiting run and stores nothing. The
    /// worker decides with no lock held. The second exchange commits the decision and the successor of the run
    /// together, so no committed approval has a run that did not advance (defect B-5).
    /// </summary>
    private async ValueTask<WorkflowInspectedApproval?> DecideApprovalThroughKernelAsync(
        Guid approvalId,
        Guid decisionId,
        string actor,
        bool approved,
        IReadOnlySet<string> grants,
        CancellationToken cancellationToken)
    {
        var visit = await this.ReadApprovalVisitAsync(approvalId, cancellationToken);
        return visit is null
            ? null
            : (await this.DecideVisitThroughKernelAsync(visit, decisionId, actor, approved, grants, cancellationToken)).Approval;
    }

    /// <summary>
    /// Decides an approval for the authenticated tenant of the approval route (DR-12). The route reads the visit once.
    /// A visit of another tenant is not found, so the route does not show that it exists. A decision that the visit
    /// already holds is replayed when it has the same decision id, outcome and actor, and is a conflict otherwise
    /// (U-17). A pending visit is decided through the kernel, as <see cref="DecideServerApprovalAsync"/> does, with
    /// no second read of the visit.
    /// </summary>
    /// <param name="tenant">The tenant of the authenticated caller.</param>
    /// <param name="approvalId">The approval.</param>
    /// <param name="decisionId">The identity of the decision, chosen by the caller.</param>
    /// <param name="actor">The actor of the authenticated caller.</param>
    /// <param name="approved">True to approve, false to reject.</param>
    /// <param name="grants">The grants of the authenticated caller.</param>
    /// <param name="cancellationToken">A token that cancels the call.</param>
    /// <returns>The closed outcome of the decision.</returns>
    internal async ValueTask<ServerApprovalDecision> DecideTenantApprovalAsync(
        string tenant,
        Guid approvalId,
        Guid decisionId,
        string actor,
        bool approved,
        IReadOnlySet<string> grants,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(actor);
        ArgumentNullException.ThrowIfNull(grants);
        if (approvalId == Guid.Empty || decisionId == Guid.Empty)
        {
            return ServerApprovalDecision.NotFound();
        }

        var visit = await this.ReadApprovalVisitAsync(approvalId, cancellationToken);
        if (visit is null || !string.Equals(visit.Tenant, tenant, StringComparison.Ordinal))
        {
            return ServerApprovalDecision.NotFound();
        }

        string outcome = approved ? nameof(WorkflowKernel.ApprovalOutcome.Approved) : nameof(WorkflowKernel.ApprovalOutcome.Rejected);
        if (visit.SavedDecisionId is { } savedDecision)
        {
            var saved = visit.Saved();
            return savedDecision == decisionId && IsDecision(saved, decisionId, outcome, actor)
                ? ServerApprovalDecision.Replayed(saved)
                : ServerApprovalDecision.Conflict(saved);
        }

        VisitDecision decided;
        try
        {
            decided = await this.DecideVisitThroughKernelAsync(visit, decisionId, actor, approved, grants, cancellationToken);
        }
        catch (UnauthorizedAccessException)
        {
            return ServerApprovalDecision.Forbidden();
        }

        if (decided.Approval is not { } approval || !IsDecision(approval, decisionId, outcome, actor))
        {
            return ServerApprovalDecision.Conflict(decided.Approval);
        }

        return decided.CommittedHere ? ServerApprovalDecision.Committed(approval) : ServerApprovalDecision.Replayed(approval);
    }

    private static bool IsDecision(WorkflowInspectedApproval approval, Guid decisionId, string outcome, string actor) =>
        approval.DecisionId == decisionId
        && string.Equals(approval.Status, outcome, StringComparison.Ordinal)
        && string.Equals(approval.Actor, actor, StringComparison.Ordinal);

    /// <summary>
    /// Decides a visit that the caller has read, as <see cref="DecideApprovalThroughKernelAsync"/> describes. The result
    /// tells whether this call stored the decision. A call that finds the decision already stored, by a request that
    /// raced it, did not: its answer is the first receipt, as a duplicate (U-17).
    /// </summary>
    private async ValueTask<VisitDecision> DecideVisitThroughKernelAsync(
        ApprovalVisit visit,
        Guid decisionId,
        string actor,
        bool approved,
        IReadOnlySet<string> grants,
        CancellationToken cancellationToken)
    {
        Guid approvalId = visit.ApprovalId;
        var key = KeyOf(visit.Tenant, visit.WorkflowName, visit.WorkflowVersion, visit.Scope);
        string[] held = [.. grants];
        var outcome = approved ? WorkflowKernel.ApprovalOutcome.Approved : WorkflowKernel.ApprovalOutcome.Rejected;
        var input = WorkflowKernel.WaitInput.Approval(
            key, WorkflowKernel.VisitId.From(approvalId), WorkflowKernel.DecisionId.From(decisionId), outcome, actor, expectedGeneration: null, held);
        int busy = 0;
        TimeSpan pause = TimeSpan.FromMilliseconds(1);
        for (int attempt = 0; attempt < WaitRaceLimit; attempt++)
        {
            var first = (await this.kernel.ApplyWaitInputsAsync([input], this.WaitInputOptions(), cancellationToken))[0];
            var step = first.Match<(ApprovalStep Step, WorkflowKernel.WaitSnapshot? Snapshot, WorkflowKernel.WaitSavedDecision? Saved)>(
                applied: static _ => (ApprovalStep.Done, null, null),
                duplicate: static _ => (ApprovalStep.Saved, null, null),
                decidedNotAdvanced: static saved => (ApprovalStep.ContinueSaved, saved.Snapshot, saved),
                buffered: static _ => (ApprovalStep.Gone, null, null),
                waitingForDecision: static snapshot => (ApprovalStep.Decide, snapshot, null),
                stale: static _ => (ApprovalStep.Gone, null, null),
                busy: static _ => (ApprovalStep.Again, null, null),
                conflict: static _ => (ApprovalStep.Saved, null, null),
                forbidden: static _ => throw new UnauthorizedAccessException("The actor does not have the declared approval grant."),
                notFound: static _ => (ApprovalStep.Gone, null, null),
                superseded: static _ => (ApprovalStep.Gone, null, null),
                terminal: static _ => (ApprovalStep.Gone, null, null),
                expired: static _ => (ApprovalStep.Gone, null, null),
                notDue: static _ => (ApprovalStep.Gone, null, null),
                invalid: static invalid => Refuse<(ApprovalStep, WorkflowKernel.WaitSnapshot?, WorkflowKernel.WaitSavedDecision?)>(invalid.Reason));
            if (step.Step == ApprovalStep.Gone)
            {
                return new VisitDecision(null, CommittedHere: false);
            }

            if (step.Step == ApprovalStep.Done)
            {
                return new VisitDecision(visit.Decided(approved ? "Approved" : "Rejected", decisionId, actor, first.Facts.Now), CommittedHere: true);
            }

            if (step.Step == ApprovalStep.Saved)
            {
                return new VisitDecision((await this.ReadApprovalVisitAsync(approvalId, cancellationToken))?.Saved(), CommittedHere: false);
            }

            if (step.Step == ApprovalStep.Again && busy < ApprovalBusyLimit)
            {
                busy++;
                attempt--;
                await Task.Delay(pause, cancellationToken);
                pause = pause < TimeSpan.FromMilliseconds(8) ? pause * 2 : pause;
                continue;
            }

            if (step.Step == ApprovalStep.Again || step.Snapshot is not { } snapshot)
            {
                await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
                continue;
            }

            var saved = step.Saved;
            string outcomeText = saved?.Outcome ?? outcome.ToString();
            Guid appliedDecision = saved?.Decision?.Value ?? decisionId;
            string appliedActor = saved?.Actor ?? actor;
            var run = new WorkflowKernel.Run(
                visit.WorkflowName, visit.WorkflowVersion, visit.Scope, snapshot.DeploymentId, snapshot.GraphDigest, snapshot.Generation.Value);
            ServerTransition? continuation = null;
            for (int evaluation = 0; evaluation < ApprovalEvaluationLimit && continuation is null; evaluation++)
            {
                (continuation, _) = await this.EvaluateWaitInputAsync(
                    visit.Tenant,
                    run,
                    snapshot.Revision.Value,
                    snapshot.Node,
                    snapshot.StateJson ?? "{}",
                    snapshot.LoopsJson,
                    BindingEvaluateKindV1.ApprovalDecided,
                    [JsonSerializer.SerializeToElement(new { outcome = outcomeText, actor = appliedActor, decisionId = appliedDecision.ToString("N") }, WireOptions)],
                    cancellationToken);
            }

            if (continuation is null)
            {
                throw new InvalidOperationException(
                    "The worker did not evaluate the approval decision, so the decision is not stored. Send it again.");
            }

            var decisionInput = saved is null
                ? input
                : WorkflowKernel.WaitInput.Approval(
                    key,
                    WorkflowKernel.VisitId.From(approvalId),
                    WorkflowKernel.DecisionId.From(appliedDecision),
                    Enum.Parse<WorkflowKernel.ApprovalOutcome>(outcomeText),
                    appliedActor,
                    expectedGeneration: null,
                    held);
            var (second, decidedAt, nextWaitsForSignal) = await this.ApplyDecidedInputAsync(
                visit.Tenant, run, snapshot.Revision.Value, decisionInput, continuation, cancellationToken);
            if (second == WorkflowKernel.WaitInputCode.Applied)
            {
                await OfferApprovedRunSignalsAsync(visit, cancellationToken, nextWaitsForSignal);

                return new VisitDecision(visit.Decided(outcomeText, appliedDecision, appliedActor, decidedAt), CommittedHere: saved is null);
            }

            if (second is WorkflowKernel.WaitInputCode.Forbidden)
            {
                throw new UnauthorizedAccessException("The actor does not have the declared approval grant.");
            }

            if (second is WorkflowKernel.WaitInputCode.Conflict or WorkflowKernel.WaitInputCode.Duplicate)
            {
                return new VisitDecision((await this.ReadApprovalVisitAsync(approvalId, cancellationToken))?.Saved(), CommittedHere: false);
            }

            if (second is WorkflowKernel.WaitInputCode.Expired or WorkflowKernel.WaitInputCode.Superseded
                or WorkflowKernel.WaitInputCode.NotFound or WorkflowKernel.WaitInputCode.Terminal)
            {
                return new VisitDecision(null, CommittedHere: false);
            }
        }

        throw new InvalidOperationException("The approval decision lost each race for the run and is not stored. Send it again.");

        async ValueTask OfferApprovedRunSignalsAsync(
            ApprovalVisit visit,
            CancellationToken cancellationToken,
            bool nextWaitsForSignal)
        {
            if (nextWaitsForSignal)
            {
                await this.OfferStoredSignalsAsync(visit.Tenant, visit.WorkflowName, visit.WorkflowVersion, visit.Scope, cancellationToken);
            }
        }
    }

    /// <summary>The approval after a decision call, and whether that call stored the decision.</summary>
    private readonly record struct VisitDecision(WorkflowInspectedApproval? Approval, bool CommittedHere);

    private ValueTask<ApprovalVisit?> ReadApprovalVisitAsync(Guid approvalId, CancellationToken cancellationToken) =>
        ServerWorkflowStore.ReadApprovalVisitAsync(this.dataSource, approvalId, cancellationToken);

    /// <summary>
    /// Serves one claimed page of wakes of waiting runs: sleeps, signal timeouts, approval timeouts and run-ready rows.
    /// The claim committed before this call, so the workers decide with no lock held. The timer inputs of one successor
    /// pool then commit in one call, each with the successor of its run.
    /// </summary>
    /// <remarks>
    /// The granted steps of a call start when that call commits, and a busy run gets its next call after the other runs of the call. A timer
    /// that starts children, arms or a rollback needs its own transaction for the input and the start, so it commits alone,
    /// after the calls of the pools. The run-ready rows come last, in pages: one read gives the snapshots of a page, and the
    /// parents that go on after their children or their join share one commit. Each other row is served alone, and so is a
    /// parent that another session holds: it gives back its reserved place, and <see cref="TryWakeParentAsync"/> waits for it.
    /// </remarks>
    private sealed class DueWaitPage(ServerWorkflowRuntime owner, CancellationToken cancellationToken)
    {
        private readonly List<DecidedSuccessor> offers = [];

        internal Exception? Unserved { get; private set; }

        internal async Task ServeAsync(IReadOnlyList<WorkflowKernel.DueSleepCursor> page)
        {
            var timers = page.Where(static due => due.QueueKind != WorkflowKernel.QueueKindRunReady).ToArray();
            var transitions = await new TimerEvaluation(owner, timers).EvaluateAsync(this.RecordFailure, cancellationToken);
            await this.ApplyTimersAsync(timers, transitions);
            await this.OfferDecidedAsync();
            await this.ApplyCompositionsAsync(timers, transitions);

            var parents = page.Where(static due => due.QueueKind == WorkflowKernel.QueueKindRunReady);
            foreach (var ready in parents.Chunk(EmbeddedWorkflowKernelStore.ParentWakePageSize))
            {
                var alone = ready.Length > 1 ? await this.ApplyParentWakesAsync(ready) : ready;
                foreach (var due in alone)
                {
                    await this.ServeParentAsync(due);
                }
            }
        }

        private void RecordFailure(Exception failure) => this.Unserved ??= failure;

        private bool IsItemFailure(Exception error) => error is not OperationCanceledException || !cancellationToken.IsCancellationRequested;

        private async Task ApplyTimersAsync(WorkflowKernel.DueSleepCursor[] timers, ServerTransition?[] transitions)
        {
            using var batch = new DueDecisions(timers.Length);
            for (int index = 0; index < timers.Length; index++)
            {
                if (transitions[index] is not { FollowsInput: false } transition)
                {
                    continue;
                }

                var due = timers[index];
                try
                {
                    var decided = await owner.DecideSuccessorAsync(due.Tenant, due.Run, due.Revision, transition, cancellationToken);
                    batch.Items.Add(new DueDecision(due, TimerInputOf(due).WithProposal(decided.Proposal), decided));
                }
                catch (Exception error) when (this.IsItemFailure(error))
                {
                    this.RecordFailure(error);
                    await owner.TryRecordDueWaitNoProgressFaultAsync(due, error, cancellationToken);
                }
            }

            await this.ApplyGroupsAsync(batch, leaveBusy: null);
        }

        private async Task ApplyCompositionsAsync(WorkflowKernel.DueSleepCursor[] timers, ServerTransition?[] transitions)
        {
            for (int index = 0; index < timers.Length; index++)
            {
                if (transitions[index] is not { FollowsInput: true } transition)
                {
                    continue;
                }

                var due = timers[index];
                try
                {
                    _ = await owner.ApplyDecidedInputAsync(
                        due.Tenant, due.Run, due.Revision, TimerInputOf(due), transition, cancellationToken);
                }
                catch (Exception error) when (this.IsItemFailure(error))
                {
                    this.RecordFailure(error);
                    await owner.TryRecordDueWaitNoProgressFaultAsync(due, error, cancellationToken);
                }
            }
        }

        private async Task ServeParentAsync(WorkflowKernel.DueSleepCursor due)
        {
            try
            {
                owner.BeforeDueWaitItemProbe?.Invoke(due);
                if (await owner.TryWakeParentAsync(due, cancellationToken))
                {
                    return;
                }

                await owner.ContinueSavedDecisionAsync(due, cancellationToken);
                await this.OfferAsync(due.Tenant, due.Run);
            }
            catch (Exception error) when (this.IsItemFailure(error))
            {
                this.RecordFailure(error);
                await owner.TryRecordDueWaitNoProgressFaultAsync(due, error, cancellationToken);
            }
        }

        private async Task<IReadOnlyList<WorkflowKernel.DueSleepCursor>> ApplyParentWakesAsync(WorkflowKernel.DueSleepCursor[] ready)
        {
            WorkflowKernel.RunSnapshot?[] views;
            try
            {
                views = await owner.kernel.ReadRunSnapshotsAsync(
                    [.. ready.Select(static due => KeyOf(due.Tenant, due.Run.WorkflowName, due.Run.WorkflowVersion, due.Run.Scope))], callerTransaction: null, cancellationToken);
            }
            catch (Exception error) when (this.IsItemFailure(error))
            {
                return ready;
            }

            var alone = new List<WorkflowKernel.DueSleepCursor>(ready.Length);
            await this.ApplyParentsAsync(ready, views, alone);
            await this.OfferDecidedAsync();
            return alone;
        }

        private async Task ApplyParentsAsync(
            WorkflowKernel.DueSleepCursor[] ready,
            WorkflowKernel.RunSnapshot?[] views,
            List<WorkflowKernel.DueSleepCursor> alone)
        {
            using var batch = new DueDecisions(ready.Length);
            for (int index = 0; index < ready.Length; index++)
            {
                var due = ready[index];
                var decision = await this.PlanParentAsync(due, views[index]);
                if (decision is null)
                {
                    alone.Add(due);
                    continue;
                }

                batch.Items.Add(decision);
            }

            await this.ApplyGroupsAsync(batch, alone);
        }

        private async ValueTask<DueDecision?> PlanParentAsync(WorkflowKernel.DueSleepCursor due, WorkflowKernel.RunSnapshot? view)
        {
            try
            {
                return view is not null && await owner.DecidePageableParentWakeAsync(due, view, cancellationToken) is { } wake
                    ? new DueDecision(due, wake.Input, wake.Decided)
                    : null;
            }
            catch (Exception error) when (this.IsItemFailure(error))
            {
                return null;
            }
        }

        private async Task OfferDecidedAsync()
        {
            foreach (var decided in this.offers)
            {
                try
                {
                    await this.OfferAsync(decided.Tenant, decided.Run);
                }
                catch (Exception error) when (this.IsItemFailure(error))
                {
                    this.RecordFailure(error);
                }
            }

            this.offers.Clear();
        }

        private ValueTask OfferAsync(string tenant, WorkflowKernel.Run run) =>
            owner.OfferStoredSignalsAsync(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, cancellationToken);

        private async Task ApplyGroupsAsync(DueDecisions batch, List<WorkflowKernel.DueSleepCursor>? leaveBusy)
        {
            foreach (var group in batch.Items.GroupBy(static item => item.Decided.Lane))
            {
                await this.ApplyGroupAsync([.. group], group.Key, leaveBusy);
                cancellationToken.ThrowIfCancellationRequested();
            }
        }

        private async Task ApplyGroupAsync(List<DueDecision> group, ServerPoolLane lane, List<WorkflowKernel.DueSleepCursor>? leaveBusy)
        {
            var callback = new GrantedSteps(owner, group, this.RecordFailure);
            var results = await owner.kernel.ApplyWaitInputPageAsync(
                group.ConvertAll(static item => item.Input), lane.WaitInputOptions(), callback.RecordFault, cancellationToken, callback.StartGranted);
            foreach (var (item, result) in group.Zip(results).OrderBy(static pair =>
                         pair.Second is null or { Code: WorkflowKernel.WaitInputCode.Busy } ? 2 : pair.First.Started ? 0 : 1))
            {
                if (result is null)
                {
                    this.Unserved ??= callback.Fault;
                    continue;
                }

                await this.CompleteItemAsync(item, result, leaveBusy);
            }
        }

        private async Task CompleteItemAsync(DueDecision item, WorkflowKernel.WaitInputResult answer, List<WorkflowKernel.DueSleepCursor>? leaveBusy)
        {
            try
            {
                if (item.Started)
                {
                    var run = item.Decided.Run;
                    await owner.EvictObservedSnapshotAsync(item.Decided.Tenant, run.WorkflowName, run.WorkflowVersion, run.Scope);
                    await item.ReleaseUnusedLeaseAsync();
                    return;
                }

                bool busy = answer.Code == WorkflowKernel.WaitInputCode.Busy;
                if (busy)
                {
                    leaveBusy?.Add(item.Due);
                }

                bool offer = busy && leaveBusy is null
                    ? (await owner.ApplyDecidedInputAsync(item.Decided, item.Input, cancellationToken)).NextWaitsForSignal
                    : await owner.CompleteDecisionAsync(item.Decided, AppliedOrNull(answer), cancellationToken);
                if (offer)
                {
                    this.offers.Add(item.Decided);
                }
            }
            catch (Exception error) when (this.IsItemFailure(error))
            {
                this.RecordFailure(error);
            }
        }
    }

    [ResourcePrimitive]
    private readonly struct DueDecisions(int capacity) : IDisposable
    {
        internal List<DueDecision> Items { get; } = new(capacity);

        public void Dispose()
        {
            foreach (var item in this.Items)
            {
                item.Decided.ReleaseReservation();
            }
        }
    }

    private sealed class DueDecision(WorkflowKernel.DueSleepCursor due, WorkflowKernel.WaitInput input, DecidedSuccessor decided)
    {
        internal WorkflowKernel.DueSleepCursor Due { get; } = due;

        internal WorkflowKernel.WaitInput Input { get; } = input;

        internal DecidedSuccessor Decided { get; } = decided;

        internal bool Started { get; set; }

        internal AllocatedWorkGrant? UnusedLease { get; set; }

        internal async ValueTask ReleaseUnusedLeaseAsync()
        {
            if (this.UnusedLease is { } unused)
            {
                await this.Decided.Lane.Kernel.ReleaseUnusedKernelLeaseAsync(unused);
            }
        }
    }

    /// <summary>
    /// A committed lease must start before the kernel sends the next part of a page. Only a lease declined
    /// during drain needs work after the callback. Keep that lease with its decision until the page can release it.
    /// </summary>
    private sealed class GrantedSteps(ServerWorkflowRuntime owner, List<DueDecision> group, Action<Exception> reportFailure)
    {
        internal Exception? Fault { get; private set; }

        internal void RecordFault(Exception error) => this.Fault = error;

        internal void StartGranted(int index, WorkflowKernel.WaitInputResult result)
        {
            if (AppliedOrNull(result) is not { Lease: { } granted })
            {
                return;
            }

            var item = group[index];
            item.Started = true;
            using var reservation = item.Decided.TakeReservation();
            try
            {
                item.UnusedLease = owner.StartGrantedStep(item.Decided, granted, reservation);
            }
            catch (Exception error)
            {
                reportFailure(error);
            }
        }
    }

    /// <summary>
    /// Evaluates the timers of a page with at most <see cref="DueEvaluationConcurrency"/> at the same time.
    /// </summary>
    /// <remarks>
    /// Evaluations that run at the same time can share one request to their worker, so one fault can fail its neighbours.
    /// Each failed timer is therefore evaluated again alone. Two failures in a row of one deployment mean that its worker
    /// is the cause, so the rest of that deployment stays for a later sweep.
    /// </remarks>
    private sealed class TimerEvaluation(ServerWorkflowRuntime owner, WorkflowKernel.DueSleepCursor[] timers)
    {
        private readonly ServerTransition?[] transitions = new ServerTransition?[timers.Length];
        private readonly Exception?[] failures = new Exception?[timers.Length];

        internal async Task<ServerTransition?[]> EvaluateAsync(Action<Exception> reportUnserved, CancellationToken cancellationToken)
        {
            await Parallel.ForAsync(
                0,
                timers.Length,
                new ParallelOptions { MaxDegreeOfParallelism = DueEvaluationConcurrency, CancellationToken = cancellationToken },
                this.EvaluateOneAsync);

            var failuresInARow = new Dictionary<string, int>(StringComparer.Ordinal);
            for (int index = 0; index < timers.Length; index++)
            {
                if (this.failures[index] is not { } failure)
                {
                    continue;
                }

                string deployment = timers[index].Run.DeploymentId;
                int row = failuresInARow.GetValueOrDefault(deployment);
                if (row < 2)
                {
                    failure = await this.TryEvaluateAsync(index, cancellationToken);
                    failuresInARow[deployment] = failure is null ? 0 : row + 1;
                }

                if (failure is null)
                {
                    continue;
                }

                reportUnserved(failure);
                await owner.TryRecordDueWaitNoProgressFaultAsync(timers[index], failure, cancellationToken);
            }

            return this.transitions;
        }

        private async ValueTask EvaluateOneAsync(int index, CancellationToken token) =>
            this.failures[index] = await this.TryEvaluateAsync(index, token);

        private async Task<Exception?> TryEvaluateAsync(int index, CancellationToken token)
        {
            var due = timers[index];
            var (kind, arguments) = due.QueueKind switch
            {
                WorkflowKernel.QueueKindSignalTimeout => (BindingEvaluateKindV1.SignalTimedOut, Array.Empty<object>()),
                WorkflowKernel.QueueKindApprovalTimeout => (
                    BindingEvaluateKindV1.ApprovalDecided,
                    new object[] { JsonSerializer.SerializeToElement(new { outcome = "TimedOut" }, WireOptions) }),
                _ => (BindingEvaluateKindV1.SleepWake, Array.Empty<object>()),
            };
            try
            {
                owner.BeforeDueWaitItemProbe?.Invoke(due);
                (this.transitions[index], _) = await owner.EvaluateWaitInputAsync(
                    due.Tenant, due.Run, due.Revision, due.CurrentNode, due.StateJson, due.LoopsJson, kind, arguments, token, due.CursorId.ToString("D"));
                return null;
            }
            catch (Exception error) when (error is not OperationCanceledException || !token.IsCancellationRequested)
            {
                return error;
            }
        }
    }

    private async ValueTask TryRecordDueWaitNoProgressFaultAsync(
        WorkflowKernel.DueSleepCursor due,
        Exception error,
        CancellationToken cancellationToken)
    {
        if (!WorkflowHostFaultClassifier.ShouldCountAsNoProgressFault(error, cancellationToken))
        {
            return;
        }

        var claimKind = due.QueueKind == WorkflowKernel.QueueKindRunReady
            ? WorkflowKernel.NoProgressClaimKind.ParentWake
            : WorkflowKernel.NoProgressClaimKind.DueTimer;
        try
        {
            var recorded = await this.kernel.RecordNoProgressFaultAsync(
                due.Tenant,
                due.Run,
                due.Revision,
                claimKind,
                workId: null,
                leaseId: null,
                queueKind: due.QueueKind,
                WorkflowHostFaultClassifier.FormatError(error),
                due.CurrentNode,
                due.CursorId.ToString("D"),
                this.MaxNoProgressTurns,
                CancellationToken.None);
            if (recorded.MovedToReview)
            {
                this.PulseAttachWaiters(due.Tenant, due.Run.WorkflowName, due.Run.WorkflowVersion, due.Run.Scope);
            }
        }
        catch (Exception recordError) when (recordError is not OperationCanceledException)
        {
            StepFaulted(this.Logger, due.CursorId, recordError);
        }
    }

    private static WorkflowKernel.WaitInput TimerInputOf(WorkflowKernel.DueSleepCursor due) =>
        WorkflowKernel.WaitInput.Timer(
            KeyOf(due.Tenant, due.Run.WorkflowName, due.Run.WorkflowVersion, due.Run.Scope),
            due.QueueKind switch
            {
                WorkflowKernel.QueueKindSignalTimeout => WorkflowKernel.TimerInput.SignalTimeout,
                WorkflowKernel.QueueKindApprovalTimeout => WorkflowKernel.TimerInput.ApprovalTimeout,
                _ => WorkflowKernel.TimerInput.Sleep,
            },
            WorkflowKernel.VisitId.From(due.CursorId),
            wakeToken: null);

    /// <summary>
    /// Advances a run whose approval has a decision that an earlier host version saved without the successor. It
    /// evaluates the saved outcome and applies it with the saved decision id and the grant that the visit requires.
    /// </summary>
    private async ValueTask ContinueSavedDecisionAsync(WorkflowKernel.DueSleepCursor due, CancellationToken cancellationToken)
    {
        if (await ServerWorkflowStore.ReadSavedApprovalDecisionAsync(
                this.dataSource,
                due.CursorId,
                due.Run.Generation,
                due.Revision,
                cancellationToken) is not { } saved)
        {
            return;
        }

        Guid decisionId = saved.DecisionId;
        string outcome = saved.Outcome;
        string? actor = saved.Actor;
        string requiredGrant = saved.RequiredGrant;

        var (continuation, _) = await this.EvaluateWaitInputAsync(
            due.Tenant,
            due.Run,
            due.Revision,
            due.CurrentNode,
            due.StateJson,
            due.LoopsJson,
            BindingEvaluateKindV1.ApprovalDecided,
            [JsonSerializer.SerializeToElement(new { outcome, actor, decisionId = decisionId.ToString("N") }, WireOptions)],
            cancellationToken);
        if (continuation is null)
        {
            return;
        }

        var input = WorkflowKernel.WaitInput.Approval(
            KeyOf(due.Tenant, due.Run.WorkflowName, due.Run.WorkflowVersion, due.Run.Scope),
            WorkflowKernel.VisitId.From(due.CursorId),
            WorkflowKernel.DecisionId.From(decisionId),
            Enum.Parse<WorkflowKernel.ApprovalOutcome>(outcome),
            actor,
            expectedGeneration: null,
            requiredGrant.Length == 0 ? [] : [requiredGrant]);
        _ = await this.ApplyDecidedInputAsync(due.Tenant, due.Run, due.Revision, input, continuation, cancellationToken);
    }

    /// <summary>One legacy evaluation of a wait input, as the probe of a test sees it.</summary>
    /// <param name="Tenant">The tenant of the run.</param>
    /// <param name="WorkflowName">The workflow name.</param>
    /// <param name="WorkflowVersion">The workflow version.</param>
    /// <param name="Scope">The scope of the run.</param>
    /// <param name="Kind">The kind of the evaluation.</param>
    internal readonly record struct ServerWaitEvaluation(
        string Tenant, string WorkflowName, int WorkflowVersion, string Scope, BindingEvaluateKindV1 Kind);

    private enum ApprovalStep
    {
        Done,
        Saved,
        Gone,
        Again,
        Decide,
        ContinueSaved,
    }

    internal sealed record StoredSignal(string DeliveryId, string Name, string PayloadJson, string PayloadSha256, long? AwakeableGeneration, long Sequence);

    internal sealed record SignalWait(
        long Generation,
        int Revision,
        string Node,
        string DeploymentId,
        string GraphDigest,
        string StateJson,
        string LoopsJson,
        string VisitSignalName,
        List<StoredSignal> Signals);

    internal sealed record ApprovalVisit(
        Guid ApprovalId,
        string Tenant,
        string WorkflowName,
        int WorkflowVersion,
        string Scope,
        long Generation,
        Guid RunId,
        string NodeKey,
        DateTimeOffset OpenedAt,
        string Status,
        Guid? SavedDecisionId,
        string? SavedActor,
        DateTimeOffset? SavedAt)
    {
        internal WorkflowInspectedApproval Saved() =>
            new(
                CursorId: this.ApprovalId,
                RunId: this.RunId,
                Workflow: new VersionedKey(this.WorkflowName, this.WorkflowVersion),
                NodeKey: this.NodeKey,
                Tenant: this.Tenant,
                Scope: this.Scope,
                Generation: this.Generation,
                OpenedAt: this.OpenedAt,
                Status: this.Status,
                DecisionId: this.SavedDecisionId,
                Actor: this.SavedActor,
                DecidedAt: this.SavedAt);

        internal WorkflowInspectedApproval Decided(string status, Guid decisionId, string actor, DateTimeOffset decidedAt) =>
            new(
                CursorId: this.ApprovalId,
                RunId: this.RunId,
                Workflow: new VersionedKey(this.WorkflowName, this.WorkflowVersion),
                NodeKey: this.NodeKey,
                Tenant: this.Tenant,
                Scope: this.Scope,
                Generation: this.Generation,
                OpenedAt: this.OpenedAt,
                Status: status,
                DecisionId: decisionId,
                Actor: actor,
                DecidedAt: decidedAt);
    }

    private sealed class DecidedSuccessor(
        string tenant,
        WorkflowKernel.Run run,
        int expectedRevision,
        SpeculativeContinuationV1 continuation,
        ServerTransition transition,
        ServerPoolLane lane)
    {
        internal string Tenant { get; } = tenant;

        /// <summary>Gets the lane of the pool of the next dispatch: its dispatcher takes a reserved place, and its limits admit the step.</summary>
        internal ServerPoolLane Lane { get; } = lane;

        internal WorkflowKernel.Run Run { get; } = run;

        internal int ExpectedRevision { get; } = expectedRevision;

        internal SpeculativeContinuationV1 Continuation { get; } = continuation;

        internal ServerTransition Transition { get; } = transition;

        internal Guid WorkId { get; } = Guid.CreateVersion7();

        internal Guid LeaseId { get; } = Guid.CreateVersion7();

        internal Guid InvocationId { get; } = Guid.CreateVersion7();

        internal Guid EffectId { get; } = Guid.CreateVersion7();

        internal string EffectScope => this.EffectId.ToString("N");

        internal bool CanUseKernelQueue { get; set; }

        private object? reservedToken;

        internal void AcceptReservation(SlotReservation reservation) => this.reservedToken = reservation.TransferAll();

        internal SlotReservation TakeReservation() =>
            Interlocked.Exchange(ref this.reservedToken, null) is { } token ? new SlotReservation(this.Lane.Dispatcher, token, 1) : default;

        internal void ReleaseReservation()
        {
            using var unused = this.TakeReservation();
        }

        internal WorkflowKernel.WaitTarget? NextWait { get; set; }

        internal WorkflowKernel.WaitProposal Proposal { get; set; } = null!;
    }
}

/// <summary>
/// The outcome of a decision on the approval route (DR-12, U-17). A closed type: decide with <see cref="Match{T}"/>
/// (U-19). Each case carries only the data that its answer needs.
/// </summary>
internal abstract class ServerApprovalDecision
{
    private ServerApprovalDecision()
    {
    }

    /// <summary>Makes the case for a decision that this call committed.</summary>
    /// <param name="approval">The decided approval.</param>
    /// <returns>The case.</returns>
    internal static ServerApprovalDecision Committed(WorkflowInspectedApproval approval) => new CommittedCase(approval);

    /// <summary>Makes the case for the exact repeat of a decision that is already committed.</summary>
    /// <param name="approval">The approval with the first decision.</param>
    /// <returns>The case.</returns>
    internal static ServerApprovalDecision Replayed(WorkflowInspectedApproval approval) => new ReplayedCase(approval);

    /// <summary>Makes the case for a decision that another decision, a timeout or a pause already replaced.</summary>
    /// <param name="approval">The approval as it is stored, or null when the visit is gone.</param>
    /// <returns>The case.</returns>
    internal static ServerApprovalDecision Conflict(WorkflowInspectedApproval? approval) => new ConflictCase(approval);

    /// <summary>Makes the case for an approval that does not exist for the tenant of the caller.</summary>
    /// <returns>The case.</returns>
    internal static ServerApprovalDecision NotFound() => new NotFoundCase();

    /// <summary>Makes the case for a caller that does not hold the approval grant of the node.</summary>
    /// <returns>The case.</returns>
    internal static ServerApprovalDecision Forbidden() => new ForbiddenCase();

    /// <summary>Calls the function of the case. Each case has one function, and none is optional.</summary>
    /// <typeparam name="T">The type of the answer.</typeparam>
    /// <param name="committed">The function for a decision that this call committed.</param>
    /// <param name="replayed">The function for the exact repeat of a committed decision.</param>
    /// <param name="conflict">The function for a decision that something else replaced.</param>
    /// <param name="notFound">The function for an approval that the tenant does not have.</param>
    /// <param name="forbidden">The function for a caller without the grant.</param>
    /// <returns>The answer of the function of the case.</returns>
    internal abstract T Match<T>(
        Func<WorkflowInspectedApproval, T> committed,
        Func<WorkflowInspectedApproval, T> replayed,
        Func<WorkflowInspectedApproval?, T> conflict,
        Func<T> notFound,
        Func<T> forbidden);

    private sealed class CommittedCase(WorkflowInspectedApproval approval) : ServerApprovalDecision
    {
        internal override T Match<T>(
            Func<WorkflowInspectedApproval, T> committed,
            Func<WorkflowInspectedApproval, T> replayed,
            Func<WorkflowInspectedApproval?, T> conflict,
            Func<T> notFound,
            Func<T> forbidden) => committed(approval);
    }

    private sealed class ReplayedCase(WorkflowInspectedApproval approval) : ServerApprovalDecision
    {
        internal override T Match<T>(
            Func<WorkflowInspectedApproval, T> committed,
            Func<WorkflowInspectedApproval, T> replayed,
            Func<WorkflowInspectedApproval?, T> conflict,
            Func<T> notFound,
            Func<T> forbidden) => replayed(approval);
    }

    private sealed class ConflictCase(WorkflowInspectedApproval? approval) : ServerApprovalDecision
    {
        internal override T Match<T>(
            Func<WorkflowInspectedApproval, T> committed,
            Func<WorkflowInspectedApproval, T> replayed,
            Func<WorkflowInspectedApproval?, T> conflict,
            Func<T> notFound,
            Func<T> forbidden) => conflict(approval);
    }

    private sealed class NotFoundCase : ServerApprovalDecision
    {
        internal override T Match<T>(
            Func<WorkflowInspectedApproval, T> committed,
            Func<WorkflowInspectedApproval, T> replayed,
            Func<WorkflowInspectedApproval?, T> conflict,
            Func<T> notFound,
            Func<T> forbidden) => notFound();
    }

    private sealed class ForbiddenCase : ServerApprovalDecision
    {
        internal override T Match<T>(
            Func<WorkflowInspectedApproval, T> committed,
            Func<WorkflowInspectedApproval, T> replayed,
            Func<WorkflowInspectedApproval?, T> conflict,
            Func<T> notFound,
            Func<T> forbidden) => forbidden();
    }
}
