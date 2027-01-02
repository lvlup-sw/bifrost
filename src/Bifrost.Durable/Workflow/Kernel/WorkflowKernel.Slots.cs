// =============================================================================
// <copyright file="WorkflowKernel.Slots.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

internal abstract partial class WorkflowKernel<TPayload, TSnapshot> : WorkflowKernel
    where TPayload : class
    where TSnapshot : class
{
    private enum SlotDequeueResult
    {
        Flushing,
        RetryLoop,
        Deactivated,
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct SlotRoundCompletionScope(WorkflowKernel<TPayload, TSnapshot> owner) : IDisposable
    {
        public void Dispose() => owner.CompleteSlotRound();
    }

    private int maxObservedDirectSlots;
    private StartBatchWait? startBatchWait;

    internal string? OrdinaryTenantCursor { get; set; }

    private int ObserveDirectSlotCapacity(int availableDirectSlots)
    {
        int observed = Volatile.Read(ref this.maxObservedDirectSlots);
        while (availableDirectSlots > observed)
        {
            int previous = Interlocked.CompareExchange(ref this.maxObservedDirectSlots, availableDirectSlots, observed);
            if (previous == observed)
            {
                return availableDirectSlots;
            }

            observed = previous;
        }

        return observed;
    }

    internal bool IsActiveAndQueuedBelowRoundMinimum() =>
        this.IsActiveAndQueuedBelowThreshold(this.EffectiveLowDepthBypassThreshold, out _);

    internal bool IsActiveAndQueuedBelowRoundMinimum(out int activeLeases) =>
        this.IsActiveAndQueuedBelowThreshold(this.EffectiveLowDepthBypassThreshold, out activeLeases);

    internal bool IsActiveAndQueuedBelowRoundCoupling() =>
        this.IsActiveAndQueuedBelowThreshold(this.EffectiveRoundCouplingMinimumStarts, out _);

    /// <summary>
    /// The depth test of lane pacing: true when the host has free direct places, and its active leases plus the items
    /// that wait in the four lanes are fewer than <paramref name="roundMin"/>.
    /// </summary>
    /// <remarks>
    /// The test reads the one atomic counter <see cref="laneDepth"/> and takes no lane lock, so a lane that holds its
    /// lock for a flush selection never delays the depth test of another lane.
    /// </remarks>
    private bool IsActiveAndQueuedBelowThreshold(int roundMin, out int activeLeases)
    {
        activeLeases = 0;
        if (roundMin <= 0)
        {
            return false;
        }

        int freeSlots = this.WorkerPool.AvailableDirectSlots;
        var allocLimits = this.AllocationLimits;
        if (freeSlots <= 0 ||
            allocLimits.Pool <= roundMin ||
            allocLimits.PerTenant <= roundMin ||
            this.WorkerPool.HasOverflowPendingWork ||
            this.HasPotentialQueuedWaiters)
        {
            return false;
        }

        int capacity = this.ObserveDirectSlotCapacity(freeSlots);
        activeLeases = Math.Max(0, capacity - freeSlots);
        if (activeLeases >= roundMin)
        {
            return false;
        }

        return activeLeases + Volatile.Read(ref this.laneDepth) < roundMin;
    }

    /// <summary>
    /// Holds a lane back under <see cref="AdaptiveLanePolicy"/> while its queue is still filling below the adaptive
    /// fill target <c>min(128, max(4, 2 * previous))</c>, bounded by quiet period, horizon, and per-class head age cutoffs.
    /// </summary>
    private async ValueTask PaceAdaptiveLaneAsync(
        int previousBatchCount,
        Func<WorkflowKernel<TPayload, TSnapshot>, (int Depth, long OldestOrdinaryTicks, long OldestRecoveryTicks)> sampleState)
    {
        int quietUs = LanePaceQuietMicroseconds;
        int horizonUs = LanePaceCapMicroseconds;
        if (quietUs <= 0 || horizonUs <= 0)
        {
            return;
        }

        int lowTarget = Math.Min(8, MaxGroupCommitBatchSize);
        int ordinaryCutoffUs = Math.Max(horizonUs * 12, 12_000);
        int recoveryCutoffUs = Math.Max(horizonUs * 3, 3_000);
        var policy = new AdaptiveLanePolicy(
            HardCap: MaxGroupCommitBatchSize,
            LowTarget: lowTarget,
            QuietMicroseconds: quietUs,
            HorizonMicroseconds: horizonUs,
            OrdinaryAgeCutoffMicroseconds: ordinaryCutoffUs,
            RecoveryAgeCutoffMicroseconds: recoveryCutoffUs,
            TotalAdmissionCapacity: MaxGroupCommitBatchSize * 2,
            RecoveryAdmissionReserve: LaneRecoveryAdmissionReserve,
            RecoverySelectionFloor: LaneRecoverySelectionFloor);

        var (seen, oldestOrdTicks, oldestRecTicks) = sampleState(this);
        if (seen == 0 ||
            seen >= MaxGroupCommitBatchSize ||
            (this.IsActiveAndQueuedBelowRoundMinimum(out int initialActive) && initialActive > 0))
        {
            return;
        }

        int dynamicPrevious = previousBatchCount;
        long started = Stopwatch.GetTimestamp();
        long changed = started;
        while (true)
        {
            await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
            long now = Stopwatch.GetTimestamp();
            var (count, nextOrdTicks, nextRecTicks) = sampleState(this);
            oldestOrdTicks = nextOrdTicks;
            oldestRecTicks = nextRecTicks;
            if (count >= MaxGroupCommitBatchSize ||
                (this.IsActiveAndQueuedBelowRoundMinimum(out int loopActive) && loopActive > 0))
            {
                return;
            }

            if (count != seen)
            {
                dynamicPrevious = count > seen ? Math.Max(dynamicPrevious, count) : dynamicPrevious;
                seen = count;
                changed = now;
            }

            long elapsedUs = (long)Stopwatch.GetElapsedTime(started, now).TotalMicroseconds;
            long quietElapsedUs = (long)Stopwatch.GetElapsedTime(changed, now).TotalMicroseconds;
            long ordAgeUs = oldestOrdTicks > 0 ? (long)Stopwatch.GetElapsedTime(oldestOrdTicks, now).TotalMicroseconds : 0;
            long recAgeUs = oldestRecTicks > 0 ? (long)Stopwatch.GetElapsedTime(oldestRecTicks, now).TotalMicroseconds : 0;
            var sample = new AdaptiveLaneSample(seen, elapsedUs, quietElapsedUs, ordAgeUs, recAgeUs);
            if (!policy.ShouldWait(dynamicPrevious, in sample))
            {
                return;
            }
        }
    }

    internal static bool LaneIsDue(int depth, int quiet, long started, long changed, long now) =>
        depth >= MaxGroupCommitBatchSize ||
        Stopwatch.GetElapsedTime(changed, now).TotalMicroseconds >= quiet ||
        Stopwatch.GetElapsedTime(started, now).TotalMicroseconds >= LanePaceCapMicroseconds;

    internal static int StartTarget(int previous) => Math.Min(MaxGroupCommitBatchSize, previous);

    /// <summary>
    /// A busy round can complete its last step before the callers of the previous batch get to submit again.
    /// Let their starts share the terminal commit. A recovery, a full terminal batch or the deadline ends the wait.
    /// Only the slot drainer registers a waiter. The slot gate covers registration and every queue change.
    /// </summary>
    internal sealed class StartBatchWait(int target)
    {
        private readonly TaskCompletionSource<bool> ready = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal static bool IsDue(int targetCount, int starts, int terminals, bool recovery) =>
            starts >= targetCount || terminals >= MaxGroupCommitBatchSize || recovery;

        internal void Observe(int starts, int terminals, bool recovery)
        {
            if (IsDue(target, starts, terminals, recovery))
            {
                this.ready.TrySetResult(true);
            }
        }

        internal ValueTask WaitAsync(TimeProvider? clock = null) =>
            WaitForRoundAsync(this.ready, 1, clock);
    }

    private static async ValueTask WaitForRoundAsync(TaskCompletionSource<bool> ready, int capMilliseconds, TimeProvider? clock = null)
    {
        Task round = ready.Task;
        if (round.IsCompleted || capMilliseconds <= 0)
        {
            return;
        }

        using var delay = new CancellationTokenSource();
        Task timeout = Task.Delay(TimeSpan.FromMilliseconds(capMilliseconds), clock ?? TimeProvider.System, delay.Token);
        if (ReferenceEquals(await Task.WhenAny(round, timeout), round))
        {
            await delay.CancelAsync();
        }
    }

    private void ObserveStartBatchLocked() =>
        this.startBatchWait?.Observe(this.workflowStartQueue.Count, this.ordinaryTerminalQueue.Count, this.recoveryTerminalQueue.Count > 0);

    private async ValueTask AwaitStartBatchAsync(int target)
    {
        StartBatchWait batch;
        lock (this.workflowPoolSlotGate)
        {
            if (StartBatchWait.IsDue(
                target,
                this.workflowStartQueue.Count,
                this.ordinaryTerminalQueue.Count,
                this.recoveryTerminalQueue.Count > 0))
            {
                return;
            }

            batch = new StartBatchWait(target);
            this.startBatchWait = batch;
        }

        await batch.WaitAsync();
        lock (this.workflowPoolSlotGate)
        {
            this.startBatchWait = null;
        }
    }

    private async ValueTask PaceInProcessStartTargetAsync()
    {
        int waitCapUs = this.InProcessStartTargetWaitMicroseconds;
        int target = StartTarget(Volatile.Read(ref this.lastStartBatchCount));
        if (waitCapUs <= 0 || target <= 1 || this.IsActiveAndQueuedBelowRoundMinimum())
        {
            return;
        }

        int minimum = this.EffectiveRoundCouplingMinimumStarts;
        if (this.SignalLoadedStartBatches && minimum > 0 && target >= minimum)
        {
            await this.AwaitStartBatchAsync(target);
            return;
        }

        int current;
        lock (this.workflowPoolSlotGate)
        {
            if (this.recoveryTerminalQueue.Count > 0)
            {
                return;
            }

            current = this.workflowStartQueue.Count;
        }

        if (current == 0 || current >= target)
        {
            return;
        }

        long started = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(started).TotalMicroseconds < waitCapUs)
        {
            await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
            lock (this.workflowPoolSlotGate)
            {
                if (this.recoveryTerminalQueue.Count > 0)
                {
                    return;
                }

                current = this.workflowStartQueue.Count;
            }

            if (current >= target || this.IsActiveAndQueuedBelowRoundMinimum())
            {
                return;
            }
        }
    }

    private static (int OrdinaryTaken, int RecoveryTaken) SelectDualClassBatch<TItem>(
        Queue<TItem> ordinaryQueue,
        Queue<TItem> recoveryQueue,
        List<TItem> batch,
        List<TItem> deferredOrdinary,
        List<TItem> deferredRecovery,
        HashSet<(string Tenant, string Name, int Version, string Scope)> seenKeys,
        Func<TItem, (string Tenant, string Name, int Version, string Scope)> keySelector)
    {
        var (ordinaryTarget, recoveryTarget) = AdaptiveLanePolicy.ComputeSelectionSplit(
            MaxGroupCommitBatchSize,
            LaneRecoverySelectionFloor,
            ordinaryQueue.Count,
            recoveryQueue.Count);

        int recoveryTaken = 0;
        while (recoveryTaken < recoveryTarget && recoveryQueue.TryDequeue(out var recItem))
        {
            if (seenKeys.Add(keySelector(recItem)))
            {
                batch.Add(recItem);
                recoveryTaken++;
            }
            else
            {
                deferredRecovery.Add(recItem);
            }
        }

        int ordinaryLimit = MaxGroupCommitBatchSize - batch.Count;
        int ordinaryGoal = Math.Min(ordinaryLimit, Math.Max(ordinaryTarget, MaxGroupCommitBatchSize - recoveryTaken - recoveryQueue.Count));
        int ordinaryTaken = 0;
        while (ordinaryTaken < ordinaryGoal && ordinaryQueue.TryDequeue(out var ordItem))
        {
            if (seenKeys.Add(keySelector(ordItem)))
            {
                batch.Add(ordItem);
                ordinaryTaken++;
            }
            else
            {
                deferredOrdinary.Add(ordItem);
            }
        }

        while (batch.Count < MaxGroupCommitBatchSize && recoveryQueue.TryDequeue(out var extraRec))
        {
            if (seenKeys.Add(keySelector(extraRec)))
            {
                batch.Add(extraRec);
                recoveryTaken++;
            }
            else
            {
                deferredRecovery.Add(extraRec);
            }
        }

        while (batch.Count < MaxGroupCommitBatchSize && ordinaryQueue.TryDequeue(out var extraOrd))
        {
            if (seenKeys.Add(keySelector(extraOrd)))
            {
                batch.Add(extraOrd);
                ordinaryTaken++;
            }
            else
            {
                deferredOrdinary.Add(extraOrd);
            }
        }

        for (int i = 0; i < deferredRecovery.Count; i++)
        {
            recoveryQueue.Enqueue(deferredRecovery[i]);
        }

        for (int i = 0; i < deferredOrdinary.Count; i++)
        {
            ordinaryQueue.Enqueue(deferredOrdinary[i]);
        }

        return (ordinaryTaken, recoveryTaken);
    }

    private (int Depth, long OldestOrdinaryTicks, long OldestRecoveryTicks) SampleSlotLaneLocked()
    {
        int freeSlots = this.WorkerPool.AvailableDirectSlots;
        int terminalCount = this.ordinaryTerminalQueue.Count + this.recoveryTerminalQueue.Count;
        int startCount = this.workflowStartQueue.Count;
        int actionableStarts = (this.QueueDeniedStarts || freeSlots < 0 || this.WorkerPool.HasOverflowPendingWork)
            ? startCount
            : Math.Min(startCount, freeSlots + terminalCount);
        long oldestOrd = 0;
        if (this.ordinaryTerminalQueue.TryPeek(out var ordTerm))
        {
            oldestOrd = ordTerm.EnqueuedTicks;
        }

        if (actionableStarts > 0 && this.workflowStartQueue.TryPeek(out var headStart))
        {
            oldestOrd = oldestOrd == 0 || headStart.EnqueuedTicks < oldestOrd
                ? headStart.EnqueuedTicks
                : oldestOrd;
        }

        long oldestRec = this.recoveryTerminalQueue.TryPeek(out var recTerm) ? recTerm.EnqueuedTicks : 0;
        return (terminalCount + actionableStarts, oldestOrd, oldestRec);
    }

    private bool HasQueuedHandoffs(out bool hasRecovery)
    {
        lock (this.fusedHandoffGate)
        {
            hasRecovery = this.recoveryHandoffQueue.Count != 0;
            int queued = this.ordinaryHandoffQueue.Count + this.recoveryHandoffQueue.Count;
            return queued > 0 && queued < MaxGroupCommitBatchSize;
        }
    }

    private void EnsureSlotRoundLocked()
    {
        int roundMinimum = this.EffectiveRoundCouplingMinimumStarts;
        if (roundMinimum <= 0 || this.workflowStartQueue.Count < roundMinimum)
        {
            return;
        }

        var current = Volatile.Read(ref this.slotRound);
        if (current is null || current.Task.IsCompleted)
        {
            Volatile.Write(ref this.slotRound, new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously));
        }
    }

    private void CompleteSlotRound() =>
        Interlocked.Exchange(ref this.slotRound, null)?.TrySetResult(true);

    private bool HasSlotRoomForHandoffRound()
    {
        lock (this.workflowPoolSlotGate)
        {
            if (this.recoveryTerminalQueue.Count > 0)
            {
                return false;
            }

            int terminals = this.ordinaryTerminalQueue.Count;
            int starts = this.workflowStartQueue.Count;
            return (terminals + starts) > 0 &&
                terminals < MaxGroupCommitBatchSize &&
                starts < MaxGroupCommitBatchSize;
        }
    }

    private static (int Depth, long OldestOrdinaryTicks, long OldestRecoveryTicks) SampleSlotLane(
        WorkflowKernel<TPayload, TSnapshot> runtime)
    {
        lock (runtime.workflowPoolSlotGate)
        {
            return runtime.SampleSlotLaneLocked();
        }
    }

    private static bool NeedsDirectPoolSlot(Transition continuation) =>
        continuation.NextNode is { Length: > 0 } && continuation.CanDirect;

    internal Task<TSnapshot> EnqueueNewWorkflowRunCommitAsync(
        string tenant,
        Run run,
        string? operationKey,
        Transition continuation,
        CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled<TSnapshot>(cancellationToken);
        }

        long nowTicks = Stopwatch.GetTimestamp();
        var tcs = new TaskCompletionSource<TSnapshot>(TaskCreationOptions.RunContinuationsAsynchronously);
        var item = new PendingWorkflowStart(
            tenant,
            run,
            operationKey,
            continuation,
            tcs,
            cancellationToken,
            nowTicks);
        bool spawnWorker = false;
        TaskCompletionSource<bool>? wake = null;
        Interlocked.Increment(ref this.laneDepth);
        lock (this.workflowPoolSlotGate)
        {
            this.workflowStartQueue.Enqueue(item);
            this.ObserveStartBatchLocked();
            this.EnsureSlotRoundLocked();
            if (!this.workflowPoolSlotActive)
            {
                this.workflowPoolSlotActive = true;
                spawnWorker = true;
            }
            else if (!NeedsDirectPoolSlot(continuation))
            {
                wake = this.workflowPoolSlotWake;
                this.workflowPoolSlotWake = null;
            }
        }

        wake?.TrySetResult(true);
        if (spawnWorker)
        {
            this.TrackDetached(this.DrainWorkflowPoolSlotCommitsAsync());
        }

        return tcs.Task.WaitAsync(cancellationToken);
    }

    private const string StartCarriedCallSql =
        "SELECT o_code, o_started_at FROM bifrost_server.start_carried_v1($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)";

    /// <summary>
    /// Starts a run whose first step runs in this pool and needs a carrier (DR-8): one call of <c>start_carried_v1</c>, one
    /// exchange. The commit writes the run, its checkpoint, the allocator intent of the first step and its pending row,
    /// and never a slot, a queue row or a kernel lease. The allocator grants the carrier after the commit, and the intake
    /// of the pool takes it. The start does not go through the slot lane, so it is not a queued start and adds nothing
    /// to the lane counts of DR-15.
    /// </summary>
    /// <remarks>
    /// The carrier intent must name the tenant, the generation and this pool, must be bound to the pending limits and the
    /// dispatch policy of this pool, and must carry the prepared invocation of <paramref name="continuation"/>. A
    /// disagreement is a defect of the caller and throws before anything is sent. A run that already exists gives the
    /// state of that run, and a refusal of the pool configuration or of a pending ceiling gives
    /// <see cref="WorkflowKernel.QueueFullException"/>. Each refusal writes nothing.
    /// </remarks>
    /// <param name="tenant">The tenant of the run.</param>
    /// <param name="run">The run key.</param>
    /// <param name="operationKey">The operation key of the start, or null.</param>
    /// <param name="continuation">The first transition of the run. It has a dispatch.</param>
    /// <param name="carrier">The allocator intent of the first step.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The outcome of the start.</returns>
    internal async Task<TSnapshot> StartCarriedRunAsync(
        string tenant,
        Run run,
        string? operationKey,
        Transition continuation,
        CarrierIntent carrier,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(tenant);
        ArgumentNullException.ThrowIfNull(continuation);
        ArgumentNullException.ThrowIfNull(carrier);
        if (!continuation.HasDispatch || continuation.NextNode is null ||
            continuation.PreparedInvocationId != carrier.Request.InvocationId ||
            carrier.Request.InvocationId == Guid.Empty ||
            carrier.Request.Tenant != tenant ||
            carrier.Request.Generation != run.Generation ||
            carrier.Request.Pool != this.DefaultPool ||
            carrier.Pending != this.PendingLimits ||
            !carrier.Limits.Equals(this.AllocationLimits))
        {
            throw new ArgumentException("The carrier intent must carry the prepared first step of the run, its tenant and generation, and the pool and limits of this kernel.", nameof(carrier));
        }

        Guid runId = continuation.DeterministicRunId ?? Guid.CreateVersion7();
        var (code, startedAt) = await this.ExecuteStartCarriedCommandAsync(
            tenant,
            run,
            runId,
            operationKey,
            continuation,
            carrier,
            cancellationToken);
        if (startedAt is { } at)
        {
            this.ObserveDatabaseTime(at);
            this.RememberStart(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, started: true);
            return continuation.Started(tenant, run, runId, at);
        }

        return code switch
        {
            ResultCarrierPoolMismatch or ResultCarrierPendingOverloaded => throw new QueueFullException(this.DefaultPool, tenant),
            (short)WaitInputCode.Conflict => await this.QueryWorkflowStateAsync(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, cancellationToken)
                ?? throw new InvalidOperationException("start_carried_v1 reported a conflict, but the existing workflow run was not found."),
            _ => throw new InvalidOperationException($"start_carried_v1 refused the start with code {code}."),
        };
    }

    private async Task<(int Code, DateTimeOffset? StartedAt)> ExecuteStartCarriedCommandAsync(
        string tenant,
        Run run,
        Guid runId,
        string? operationKey,
        Transition continuation,
        CarrierIntent carrier,
        CancellationToken cancellationToken)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(StartCarriedCallSql, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(tenant)
            .Text(run.WorkflowName)
            .Int(run.WorkflowVersion)
            .Text(run.Scope)
            .Uuid(runId)
            .Text(run.DeploymentId)
            .Text(run.GraphDigest)
            .Text(continuation.NextNode)
            .Text(continuation.StateJson)
            .Text(continuation.LoopsJson)
            .Text(operationKey ?? string.Empty)
            .Text(Guid.CreateVersion7().ToString("N"))
            .Text(continuation.StagedDispatch.ToStoredJson())
            .Text(this.PrefixGenerationScope ? string.Empty : continuation.RunOriginJson ?? string.Empty)
            .Text(this.ServiceSchema)
            .Text(this.DefaultPool)
            .Int(this.PendingLimits.Pool)
            .Int(this.PendingLimits.PerTenant)
            .Uuid(carrier.Request.InvocationId)
            .Jsonb(carrier.Json);
        await using var call = await this.EnterFenceAsync(cancellationToken, tenant, run.Scope);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        if (!await fenced.Reader.ReadAsync(cancellationToken))
        {
            throw new InvalidOperationException("start_carried_v1 returned no row.");
        }

        var row = PgRowReader.Over(fenced.Reader);
        int code = row.Int32(0);
        DateTimeOffset? startedAt = code == ResultApplied ? row.DateTimeOffset(1) : null;
        return (code, startedAt);
    }

    internal Task<bool> EnqueueFusedTerminalStepAsync(
        AllocatedWorkGrant rootGrant,
        AllocatedWorkGrant currentGrant,
        AllocationLease currentLease,
        Run run,
        string previousResultReference,
        Transition continuation,
        bool fromDispatcherWorker,
        CancellationToken cancellationToken,
        int settledAttempt = 0)
    {
        long nowTicks = Stopwatch.GetTimestamp();
        var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var item = new PendingFusedTerminalStep(
            rootGrant,
            currentGrant,
            currentLease,
            run,
            previousResultReference,
            continuation,
            fromDispatcherWorker,
            tcs,
            nowTicks,
            settledAttempt);
        bool isRecovery = currentGrant.RecoveredAttempt > 0;
        bool spawnWorker = false;
        TaskCompletionSource<bool>? wake = null;
        Interlocked.Increment(ref this.laneDepth);
        lock (this.workflowPoolSlotGate)
        {
            if (isRecovery)
            {
                this.recoveryTerminalQueue.Enqueue(item);
            }
            else
            {
                this.ordinaryTerminalQueue.Enqueue(item);
            }

            this.ObserveStartBatchLocked();

            if (!this.workflowPoolSlotActive)
            {
                this.workflowPoolSlotActive = true;
                spawnWorker = true;
            }
            else
            {
                wake = this.workflowPoolSlotWake;
                this.workflowPoolSlotWake = null;
            }
        }

        wake?.TrySetResult(true);
        if (spawnWorker)
        {
            this.TrackDetached(this.DrainWorkflowPoolSlotCommitsAsync());
        }

        return tcs.Task.WaitAsync(cancellationToken);
    }

    private void SelectWorkflowStartsLocked(
        List<PendingWorkflowStart> startBatch,
        List<PendingWorkflowStart> deferredStarts,
        HashSet<(string Tenant, string Name, int Version, string Scope)> seenKeys,
        int terminalBatchCount,
        int directBudget,
        bool prefixGenScope)
    {
        this.workflowStartQueue.RotatePast(this.OrdinaryTenantCursor);
        int directChosen = 0;

        while (startBatch.Count < MaxGroupCommitBatchSize && this.workflowStartQueue.TryPeek(out var candidateStart))
        {
            if (candidateStart.CancellationToken.IsCancellationRequested)
            {
                _ = this.workflowStartQueue.Dequeue();
                Interlocked.Decrement(ref this.laneDepth);
                candidateStart.Tcs.TrySetCanceled(candidateStart.CancellationToken);
                continue;
            }

            if ((candidateStart.Continuation.AdmissionDeadline.HasValue && (terminalBatchCount > 0 || startBatch.Count > 0)) ||
                (startBatch.Count > 0 && startBatch[0].Continuation.AdmissionDeadline.HasValue))
            {
                break;
            }

            bool needsDirect = NeedsDirectPoolSlot(candidateStart.Continuation);
            if (needsDirect && directChosen >= directBudget)
            {
                break;
            }

            _ = this.workflowStartQueue.Dequeue();
            directChosen += TryAcceptStartCandidateLocked(candidateStart, startBatch, deferredStarts, seenKeys, prefixGenScope, needsDirect) ? 1 : 0;
        }

        for (int i = 0; i < deferredStarts.Count; i++)
        {
            this.workflowStartQueue.Enqueue(deferredStarts[i]);
        }
    }

    /// <summary>
    /// O(1) per-tenant round-robin ring preventing noisy-tenant starts from head-of-line blocking quiet tenants
    /// in memory without scanning the full start backlog (#770 PR 1.2).
    /// </summary>
    private sealed class TenantRoundRobinStartQueue
    {
        private readonly Dictionary<string, Queue<PendingWorkflowStart>> byTenant = new(StringComparer.Ordinal);
        private readonly Queue<string> tenantRing = new();
        private int count;

        internal int Count => this.count;

        internal void Enqueue(PendingWorkflowStart item)
        {
            if (!this.byTenant.TryGetValue(item.Tenant, out var queue))
            {
                queue = new Queue<PendingWorkflowStart>();
                this.byTenant[item.Tenant] = queue;
                this.tenantRing.Enqueue(item.Tenant);
            }

            queue.Enqueue(item);
            this.count++;
        }

        internal bool TryPeek([System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out PendingWorkflowStart? item)
        {
            if (this.count == 0 || !this.tenantRing.TryPeek(out string? tenant))
            {
                item = null;
                return false;
            }

            item = this.byTenant[tenant].Peek();
            return true;
        }

        internal PendingWorkflowStart Dequeue()
        {
            string tenant = this.tenantRing.Dequeue();
            var queue = this.byTenant[tenant];
            var item = queue.Dequeue();
            this.count--;
            if (queue.Count == 0)
            {
                this.byTenant.Remove(tenant);
            }
            else
            {
                this.tenantRing.Enqueue(tenant);
            }

            return item;
        }

        internal void RotatePast(string? cursor)
        {
            if (string.IsNullOrEmpty(cursor) || this.tenantRing.Count <= 1)
            {
                return;
            }

            if (this.byTenant.ContainsKey(cursor))
            {
                this.RotateRingPastPresentCursor(cursor);
                return;
            }

            int limit = this.tenantRing.Count;
            for (int i = 0; i < limit; i++)
            {
                string head = this.tenantRing.Peek();
                if (string.CompareOrdinal(head, cursor) > 0)
                {
                    return;
                }

                this.tenantRing.Enqueue(this.tenantRing.Dequeue());
            }
        }

        private void RotateRingPastPresentCursor(string cursor)
        {
            int limit = this.tenantRing.Count;
            for (int i = 0; i < limit; i++)
            {
                string head = this.tenantRing.Dequeue();
                this.tenantRing.Enqueue(head);
                if (string.Equals(head, cursor, StringComparison.Ordinal))
                {
                    return;
                }
            }
        }
    }

    private static bool TryAcceptStartCandidateLocked(
        PendingWorkflowStart candidate,
        List<PendingWorkflowStart> startBatch,
        List<PendingWorkflowStart> deferredStarts,
        HashSet<(string Tenant, string Name, int Version, string Scope)> seenKeys,
        bool prefixGenScope,
        bool needsDirect)
    {
        var key = (
            candidate.Tenant,
            prefixGenScope ? candidate.Run.WorkflowName : string.Empty,
            prefixGenScope ? candidate.Run.WorkflowVersion : 0,
            candidate.Run.Scope);
        if (!seenKeys.Add(key))
        {
            deferredStarts.Add(candidate);
            return false;
        }

        startBatch.Add(candidate);
        return needsDirect;
    }

    /// <summary>
    /// Drains the slot lane under adaptive filling and dual-class recovery selection floor.
    /// An expiring admission owns its transaction and is flushed alone so its rollback never undoes unrelated starts or finishes.
    /// </summary>
    private async Task DrainWorkflowPoolSlotCommitsAsync()
    {
        var terminalBatch = new List<PendingFusedTerminalStep>(MaxGroupCommitBatchSize);
        var deferredOrdTerminals = new List<PendingFusedTerminalStep>();
        var deferredRecTerminals = new List<PendingFusedTerminalStep>();
        var startBatch = new List<PendingWorkflowStart>(MaxGroupCommitBatchSize);
        var deferredStarts = new List<PendingWorkflowStart>();
        var seenKeys = new HashSet<(string, string, int, string)>();
        using var drainRoundScope = new SlotRoundCompletionScope(this);

        while (true)
        {
            if (this.InspectSlotLaneBeforeWait(out bool waitForPoolSlot))
            {
                return;
            }

            bool allowOverflowFallback = waitForPoolSlot && await this.WaitForDirectPoolSlotOrStallAsync();
            await this.PaceSlotLaneBeforeDequeueAsync();

            var dequeueResult = this.DequeueSlotLaneBatch(
                terminalBatch,
                deferredOrdTerminals,
                deferredRecTerminals,
                startBatch,
                deferredStarts,
                seenKeys,
                allowOverflowFallback);
            if (dequeueResult == SlotDequeueResult.Deactivated)
            {
                return;
            }

            if (dequeueResult == SlotDequeueResult.RetryLoop)
            {
                continue;
            }

            Volatile.Write(ref this.lastSlotLaneBatchCount, terminalBatch.Count + startBatch.Count);
            if (startBatch.Count > 0)
            {
                Volatile.Write(ref this.lastStartBatchCount, startBatch.Count);
            }

            await this.FlushSlotLaneBatchSafeAsync(terminalBatch, startBatch);
        }
    }

    private void CancelDequeuedWorkflowStartHeadsLocked()
    {
        while (this.workflowStartQueue.TryPeek(out var canceledHead) && canceledHead.CancellationToken.IsCancellationRequested)
        {
            _ = this.workflowStartQueue.Dequeue();
            Interlocked.Decrement(ref this.laneDepth);
            canceledHead.Tcs.TrySetCanceled(canceledHead.CancellationToken);
        }
    }

    private bool InspectSlotLaneBeforeWait(out bool waitForPoolSlot)
    {
        waitForPoolSlot = false;
        lock (this.workflowPoolSlotGate)
        {
            this.CancelDequeuedWorkflowStartHeadsLocked();
            if (this.ordinaryTerminalQueue.Count == 0 &&
                this.recoveryTerminalQueue.Count == 0 &&
                this.workflowStartQueue.Count == 0)
            {
                this.workflowPoolSlotActive = false;
                return true;
            }

            if (!this.QueueDeniedStarts &&
                this.ordinaryTerminalQueue.Count == 0 &&
                this.recoveryTerminalQueue.Count == 0 &&
                this.workflowStartQueue.TryPeek(out var peekStart) &&
                NeedsDirectPoolSlot(peekStart.Continuation) &&
                this.WorkerPool.AvailableDirectSlots == 0 &&
                !this.WorkerPool.HasOverflowPendingWork)
            {
                waitForPoolSlot = true;
            }
            else
            {
                this.EnsureSlotRoundLocked();
            }

            return false;
        }
    }

    private bool TryPrepareSlotWaitWakeTask(out Task wakeTask)
    {
        lock (this.workflowPoolSlotGate)
        {
            this.CancelDequeuedWorkflowStartHeadsLocked();
            if (this.ordinaryTerminalQueue.Count > 0 ||
                this.recoveryTerminalQueue.Count > 0 ||
                this.workflowStartQueue.Count == 0 ||
                (this.workflowStartQueue.TryPeek(out var head) && !NeedsDirectPoolSlot(head.Continuation)))
            {
                wakeTask = Task.CompletedTask;
                return false;
            }

            if (this.workflowPoolSlotWake is null || this.workflowPoolSlotWake.Task.IsCompleted)
            {
                this.workflowPoolSlotWake = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            wakeTask = this.workflowPoolSlotWake.Task;
            return true;
        }
    }

    private async ValueTask<bool> WaitForDirectPoolSlotOrStallAsync()
    {
        this.CompleteSlotRound();
        long baselineCompleted = this.WorkerPool.CompletedCount;
        long stallSinceTicks = Stopwatch.GetTimestamp();
        while (this.WorkerPool.AvailableDirectSlots == 0 && !this.WorkerPool.HasOverflowPendingWork)
        {
            if (!this.TryPrepareSlotWaitWakeTask(out Task wakeTask))
            {
                return false;
            }

            await Task.WhenAny(
                wakeTask,
                this.WorkerPool.WaitForDirectSlotReleaseAsync(TimeSpan.FromMilliseconds(3), CancellationToken.None));

            long nowCompleted = this.WorkerPool.CompletedCount;
            if (nowCompleted != baselineCompleted)
            {
                baselineCompleted = nowCompleted;
                stallSinceTicks = Stopwatch.GetTimestamp();
            }
            else if (Stopwatch.GetElapsedTime(stallSinceTicks) >= TimeSpan.FromMilliseconds(250))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Give a full in-process round time to complete its commit. Keep the short cap for recovery.</summary>
    private int CoupledRoundCap(bool hasRecovery)
    {
        int minimum = this.EffectiveRoundCouplingMinimumStarts;
        return minimum > 0 && LaneRoundCapMilliseconds > 0 &&
            Volatile.Read(ref this.lastStartBatchCount) >= minimum && !hasRecovery
                ? this.InProcessRoundCapMilliseconds
                : LaneRoundCapMilliseconds;
    }

    private async ValueTask PaceSlotLaneBeforeDequeueAsync()
    {
        await this.PaceAdaptiveLaneAsync(
            Volatile.Read(ref this.lastSlotLaneBatchCount),
            SampleSlotLane);
        await this.PaceInProcessStartTargetAsync();

        if (this.IsActiveAndQueuedBelowRoundCoupling() || !this.HasSlotRoomForHandoffRound())
        {
            return;
        }

        var inFlightHandoff = Volatile.Read(ref this.handoffRound);
        if (inFlightHandoff is not { Task.IsCompleted: false })
        {
            return;
        }

        await WaitForRoundAsync(inFlightHandoff, this.CoupledRoundCap(hasRecovery: false));

        if (!this.IsActiveAndQueuedBelowRoundMinimum() && this.HasSlotRoomForHandoffRound())
        {
            await this.PaceAdaptiveLaneAsync(
                Volatile.Read(ref this.lastSlotLaneBatchCount),
                SampleSlotLane);
        }
    }

    private static (string Tenant, string Name, int Version, string Scope) GetPrefixScopedTerminalRunKey(PendingFusedTerminalStep nextTerm) =>
        (nextTerm.CurrentGrant.Tenant, nextTerm.Run.WorkflowName, nextTerm.Run.WorkflowVersion, nextTerm.Run.Scope);

    private static (string Tenant, string Name, int Version, string Scope) GetUnprefixedTerminalRunKey(PendingFusedTerminalStep nextTerm) =>
        (nextTerm.CurrentGrant.Tenant, string.Empty, 0, nextTerm.Run.Scope);

    private static int CountTransferableTerminals(List<PendingFusedTerminalStep> terminalBatch)
    {
        int transferableSlots = 0;
        for (int i = 0; i < terminalBatch.Count; i++)
        {
            if (terminalBatch[i].RootGrant.DirectSingleSlotRunToken is not null)
            {
                transferableSlots++;
            }
        }

        return transferableSlots;
    }

    private SlotDequeueResult DequeueSlotLaneBatch(
        List<PendingFusedTerminalStep> terminalBatch,
        List<PendingFusedTerminalStep> deferredOrdTerminals,
        List<PendingFusedTerminalStep> deferredRecTerminals,
        List<PendingWorkflowStart> startBatch,
        List<PendingWorkflowStart> deferredStarts,
        HashSet<(string Tenant, string Name, int Version, string Scope)> seenKeys,
        bool allowOverflowFallback)
    {
        terminalBatch.Clear();
        deferredOrdTerminals.Clear();
        deferredRecTerminals.Clear();
        startBatch.Clear();
        deferredStarts.Clear();
        seenKeys.Clear();

        bool prefixGenScope = this.PrefixGenerationScope;
        Func<PendingFusedTerminalStep, (string, string, int, string)> keySelector = prefixGenScope
            ? GetPrefixScopedTerminalRunKey
            : GetUnprefixedTerminalRunKey;
        lock (this.workflowPoolSlotGate)
        {
            var (ordTermTaken, _) = SelectDualClassBatch(
                this.ordinaryTerminalQueue,
                this.recoveryTerminalQueue,
                terminalBatch,
                deferredOrdTerminals,
                deferredRecTerminals,
                seenKeys,
                keySelector);

            int transferableSlots = CountTransferableTerminals(terminalBatch);
            int freeSlots = this.WorkerPool.AvailableDirectSlots;
            if (freeSlots > 0)
            {
                _ = this.ObserveDirectSlotCapacity(freeSlots);
            }

            int directBudget = (this.QueueDeniedStarts || freeSlots < 0 || this.WorkerPool.HasOverflowPendingWork || allowOverflowFallback)
                ? MaxGroupCommitBatchSize
                : Math.Min(MaxGroupCommitBatchSize, freeSlots + transferableSlots);

            this.SelectWorkflowStartsLocked(
                startBatch,
                deferredStarts,
                seenKeys,
                terminalBatch.Count,
                directBudget,
                prefixGenScope);

            this.UpdateSlotLaneTenantCursorLocked(terminalBatch, startBatch, ordTermTaken);

            int remainingTotal = this.ordinaryTerminalQueue.Count + this.recoveryTerminalQueue.Count + this.workflowStartQueue.Count;
            int totalTaken = terminalBatch.Count + startBatch.Count;
            Interlocked.Add(ref this.laneDepth, -totalTaken);

            if (totalTaken == 0)
            {
                this.workflowPoolSlotActive = remainingTotal > 0;
                return remainingTotal == 0 ? SlotDequeueResult.Deactivated : SlotDequeueResult.RetryLoop;
            }

            this.UpdateSlotRoundAfterDequeueLocked(startBatch.Count);
            return SlotDequeueResult.Flushing;
        }
    }

    private void UpdateSlotLaneTenantCursorLocked(
        List<PendingFusedTerminalStep> terminalBatch,
        List<PendingWorkflowStart> startBatch,
        int ordTermTaken)
    {
        if (startBatch.Count > 0)
        {
            this.OrdinaryTenantCursor = startBatch[startBatch.Count - 1].Tenant;
            return;
        }

        if (ordTermTaken <= 0)
        {
            return;
        }

        for (int i = terminalBatch.Count - 1; i >= 0; i--)
        {
            if (terminalBatch[i].CurrentGrant.RecoveredAttempt != 0)
            {
                continue;
            }

            this.OrdinaryTenantCursor = terminalBatch[i].CurrentGrant.Tenant;
            return;
        }
    }

    private void UpdateSlotRoundAfterDequeueLocked(int startBatchCount)
    {
        int roundMinimum = this.EffectiveRoundCouplingMinimumStarts;
        if (roundMinimum <= 0 || startBatchCount < roundMinimum)
        {
            this.CompleteSlotRound();
            return;
        }

        var current = Volatile.Read(ref this.slotRound);
        if (current is null || current.Task.IsCompleted)
        {
            Volatile.Write(ref this.slotRound, new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously));
        }
    }

    private async Task FlushSlotLaneBatchSafeAsync(
        List<PendingFusedTerminalStep> terminalBatch,
        List<PendingWorkflowStart> startBatch)
    {
        using var roundScope = new SlotRoundCompletionScope(this);
        try
        {
            await this.FlushWorkflowPoolSlotBatchAsync(terminalBatch, startBatch);
        }
        catch (Exception error)
        {
            FaultSlotLaneBatch(terminalBatch, startBatch, error);
        }
    }

    private static void FaultSlotLaneBatch(
        List<PendingFusedTerminalStep> terminalBatch,
        List<PendingWorkflowStart> startBatch,
        Exception error)
    {
        for (int i = 0; i < terminalBatch.Count; i++)
        {
            if (!terminalBatch[i].BusyPending)
            {
                terminalBatch[i].Tcs.TrySetException(error);
            }
        }

        for (int i = 0; i < startBatch.Count; i++)
        {
            startBatch[i].Tcs.TrySetException(error);
        }
    }

    private static T[] Pick<T>(T[] source, List<int> indexes)
    {
        var picked = new T[indexes.Count];
        for (int i = 0; i < picked.Length; i++)
        {
            picked[i] = source[indexes[i]];
        }

        return picked;
    }

    private static int CompareRunKeys(
        string tenantA,
        string nameA,
        int versionA,
        string scopeA,
        string tenantB,
        string nameB,
        int versionB,
        string scopeB)
    {
        int order = string.CompareOrdinal(tenantA, tenantB);
        if (order == 0)
        {
            order = string.CompareOrdinal(nameA, nameB);
        }

        if (order == 0)
        {
            order = versionA.CompareTo(versionB);
        }

        return order != 0 ? order : string.CompareOrdinal(scopeA, scopeB);
    }

    /// <summary>Adds the finishes of a slot-lane flush. A carrier finish also carries the result of its last step.</summary>
    private static void PopulateTerminalBatchParameters(
        NpgsqlParameterCollection parameters,
        int[] ords,
        string[] tenants,
        string[] wfNames,
        int[] wfVers,
        string[] scopes,
        long[] expectedGens,
        int[] expectedRevs,
        Guid[] workIds,
        Guid[] prevLeaseIds,
        string[]? prevResults,
        string[] statusTexts,
        string[] stateJsons,
        string[] loopsJsons)
    {
        PgParamBuilder.For(parameters)
            .Array(NpgsqlDbType.Integer, PooledUnnestColumn<int>.WrapBorrowed(ords))
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(tenants))
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(wfNames))
            .Array(NpgsqlDbType.Integer, PooledUnnestColumn<int>.WrapBorrowed(wfVers))
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(scopes))
            .Array(NpgsqlDbType.Bigint, PooledUnnestColumn<long>.WrapBorrowed(expectedGens))
            .Array(NpgsqlDbType.Integer, PooledUnnestColumn<int>.WrapBorrowed(expectedRevs))
            .Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(workIds))
            .Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(prevLeaseIds));
        if (prevResults is not null)
        {
            PgParamBuilder.For(parameters).Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(prevResults));
        }

        PgParamBuilder.For(parameters)
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(statusTexts))
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(stateJsons))
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(loopsJsons));
    }

    private void PopulateStartBatchParameters(
        NpgsqlParameterCollection parameters,
        int[] ords,
        string[] tenants,
        string[] wfNames,
        int[] wfVers,
        string[] scopes,
        Guid[] runIds,
        string[] depIds,
        string[] digests,
        string[] statusTexts,
        string[] nextNodes,
        string[] stateJsons,
        string[] loopsJsons,
        string[] opKeys,
        string[] effectScopes,
        string[] stagedJsons,
        bool[] canDirect,
        Guid[] step1InvIds,
        Guid[] step1WorkIds,
        Guid[] step1LeaseIds,
        int maxDirectLeaseCount,
        string[]? originJsons)
    {
        using var origins = PooledUnnestColumn<string>.WrapBorrowed(originJsons ?? []);
        PgParamBuilder.For(parameters)
            .Array(NpgsqlDbType.Integer, PooledUnnestColumn<int>.WrapBorrowed(ords))
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(tenants))
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(wfNames))
            .Array(NpgsqlDbType.Integer, PooledUnnestColumn<int>.WrapBorrowed(wfVers))
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(scopes))
            .Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(runIds))
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(depIds))
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(digests))
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(statusTexts))
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(nextNodes))
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(stateJsons))
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(loopsJsons))
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(opKeys))
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(effectScopes))
            .Array(NpgsqlDbType.Text, PooledUnnestColumn<string>.WrapBorrowed(stagedJsons))
            .Array(NpgsqlDbType.Boolean, PooledUnnestColumn<bool>.WrapBorrowed(canDirect))
            .Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(step1InvIds))
            .Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(step1WorkIds))
            .Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(step1LeaseIds))
            .Text(this.DefaultPool)
            .Int(this.PendingLimits.Pool)
            .Int(this.PendingLimits.PerTenant)
            .Int(this.AllocationLimits.Pool)
            .Int(this.AllocationLimits.PerTenant)
            .Interval(this.StepLeaseDuration)
            .Int(maxDirectLeaseCount)
            .Bool(this.QueueDeniedStarts)
            .Text(this.ServiceSchema)
            .OptionalArray(NpgsqlDbType.Text, origins, originJsons is not null)
            .Text(this.VirtualPolicy)
            .Bool(this.PrefixGenerationScope);
    }

    private readonly System.Collections.Concurrent.ConcurrentDictionary<(string WorkflowName, int WorkflowVersion), string> cachedCarrierStubs = new();

    private string GetCachedCarrierStubPayload(string workflowName, int workflowVersion)
    {
        var key = (workflowName, workflowVersion);
        if (this.cachedCarrierStubs.TryGetValue(key, out string? cached))
        {
            return cached;
        }

        return this.cachedCarrierStubs.GetOrAdd(
            key,
            static (k, self) => self.SerializeCarrierStubPayload(k.WorkflowName, k.WorkflowVersion),
            this);
    }

    private sealed class SlotBatchFlushState
    {
        public required int TermCount { get; init; }

        public required int StartCount { get; init; }

        public required int[] TermOrds { get; init; }

        public required string[] TermTenants { get; init; }

        public required string[] TermWfNames { get; init; }

        public required int[] TermWfVers { get; init; }

        public required string[] TermScopes { get; init; }

        public required long[] TermExpectedGens { get; init; }

        public required int[] TermExpectedRevs { get; init; }

        public required Guid[] TermCarrierWorkIds { get; init; }

        public required Guid[] TermPrevLeaseIds { get; init; }

        public required string[] TermPrevResults { get; init; }

        public required string[] TermStatusTexts { get; init; }

        public required string[] TermStateJsons { get; init; }

        public required string[] TermLoopsJsons { get; init; }

        public required bool[] TermApplied { get; init; }

        public required bool[] TermEvaluated { get; init; }

        public required bool[] TermBusy { get; init; }

        public KernelSideArrays? SideRecords { get; set; }

        public List<int>? CarrierTerminals { get; set; }

        public List<int>? KernelTerminals { get; set; }

        public int TransferableTerminalCount { get; set; }

        public required int[] Ords { get; init; }

        public required string[] Tenants { get; init; }

        public required string[] WfNames { get; init; }

        public required int[] WfVers { get; init; }

        public required string[] Scopes { get; init; }

        public required Guid[] RunIds { get; init; }

        public required string[] DepIds { get; init; }

        public required string[] Digests { get; init; }

        public required string[] StatusTexts { get; init; }

        public required string[] NextNodes { get; init; }

        public required string[] StateJsons { get; init; }

        public required string[] LoopsJsons { get; init; }

        public required string[] OpKeys { get; init; }

        public required string[] EffectScopes { get; init; }

        public required string[] StagedJsons { get; init; }

        public required bool[] CanDirect { get; init; }

        public required Guid[] Step1InvIds { get; init; }

        public required Guid[] Step1WorkIds { get; init; }

        public required Guid[] Step1LeaseIds { get; init; }

        public required TPayload?[] Step1HydratedPayloads { get; init; }

        public required DateTimeOffset?[] StartedTimes { get; init; }

        public required DateTimeOffset?[] LeasedTimes { get; init; }

        public required bool[] RejectedFull { get; init; }

        public string[]? OriginJsons { get; init; }

        public DateTimeOffset?[]? WakeAts { get; set; }

        public int DirectCandidateCount { get; set; }

        public object? PreReservedRunToken { get; set; }

        public int PreReservedSlots { get; set; }

        public int MaxDirectLeaseCount { get; set; }

        public int PreReservedUsed { get; set; }

        public bool StartsCommitted { get; set; }

        public List<RecoveredStep>? ClaimedFromQueue { get; set; }

        public object? ExtraQueuedRunToken { get; set; }

        public int ExtraQueuedReserved { get; set; }

        public int ExtraQueuedUsed { get; set; }

        public bool CommittedDelivered { get; set; }

        public bool[]? IsSpilled { get; set; }

        public int SpilledCount { get; set; }

        public Exception? Phase3Error { get; set; }

        public int KernelTermApplied { get; set; }

        public int DirectAdmittedStarts { get; set; }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private sealed class CommittedSlotTransitionDeliveryScope(
        WorkflowKernel<TPayload, TSnapshot> owner,
        List<PendingFusedTerminalStep> terminalBatch,
        List<PendingWorkflowStart> startBatch,
        SlotBatchFlushState state) : IAsyncDisposable
    {
        public ValueTask DisposeAsync() =>
            owner.DeliverCommittedSlotTransitionsAsync(terminalBatch, startBatch, state);
    }

    /// <summary>Runs the carrier finishes that <paramref name="indexes"/> names and marks the applied ones.</summary>
    private async Task FinishCarriersAsync(
        NpgsqlConnection connection,
        List<PendingFusedTerminalStep> terminalBatch,
        List<int> indexes,
        string[] tenants,
        string[] wfNames,
        int[] wfVers,
        string[] scopes,
        long[] expectedGens,
        int[] expectedRevs,
        Guid[] workIds,
        Guid[] prevLeaseIds,
        string[] prevResults,
        string[] statusTexts,
        string[] stateJsons,
        string[] loopsJsons,
        bool[] applied,
        bool[] busy,
        KernelSideArrays? sideRecords,
        bool skipHeld)
    {
        var invocationIds = new Guid[indexes.Count];
        for (int i = 0; i < indexes.Count; i++)
        {
            invocationIds[i] = terminalBatch[indexes[i]].CurrentGrant.InvocationId;
        }

        string[] pickedTenants = Pick(tenants, indexes);
        string[] pickedScopes = Pick(scopes, indexes);
        using var columns = PooledUnnestBatch.Open();
        await using var cmd = new NpgsqlCommand { Connection = connection };
        PopulateTerminalBatchParameters(
            cmd.Parameters,
            [.. indexes],
            pickedTenants,
            Pick(wfNames, indexes),
            Pick(wfVers, indexes),
            pickedScopes,
            Pick(expectedGens, indexes),
            Pick(expectedRevs, indexes),
            Pick(workIds, indexes),
            Pick(prevLeaseIds, indexes),
            Pick(prevResults, indexes),
            Pick(statusTexts, indexes),
            Pick(stateJsons, indexes),
            Pick(loopsJsons, indexes));
        PgParamBuilder.For(cmd.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(invocationIds));
        cmd.CommandText = sideRecords is not null && sideRecords.TryAddParameters(cmd.Parameters, columns, indexes)
            ? FinishCarriersWithSideRecordsCallSql
            : FinishCarriersCallSql;
        await using var call = await this.EnterFenceAsync(CancellationToken.None, pickedTenants, pickedScopes);
        var (tx, held) = await LockCarriersAsync(cmd, FinishCarriersInvocationsIndex, skipHeld);
        await using var carrierTransaction = tx;
        if (held.Count > 0)
        {
            await tx.RollbackAsync();
            await call.NoMutationAsync();
            List<int> free = PartitionHeldCarrierTerminals(indexes, held, busy);
            if (free.Count > 0)
            {
                await this.FinishCarriersAsync(
                    connection, terminalBatch, free, tenants, wfNames, wfVers, scopes, expectedGens, expectedRevs, workIds, prevLeaseIds,
                    prevResults, statusTexts, stateJsons, loopsJsons, applied, busy, sideRecords, skipHeld);
            }

            return;
        }

        var stagedApplied = new List<int>(indexes.Count);
        await ReadStagedAppliedOrdsAsync(call, cmd, stagedApplied);
        await ApplySettledKernelAttemptsAsync(connection, tx, terminalBatch, stagedApplied);
        await FencedCommit.CommitOnceAsync(tx);
        await call.CommittedAsync();
        for (int i = 0; i < stagedApplied.Count; i++)
        {
            applied[stagedApplied[i]] = true;
        }
    }

    private static List<int> PartitionHeldCarrierTerminals(List<int> indexes, List<int> held, bool[] busy)
    {
        List<int> free = [];
        for (int i = 0; i < indexes.Count; i++)
        {
            int index = indexes[i];
            if (held.Contains(index))
            {
                busy[index] = true;
            }
            else
            {
                free.Add(index);
            }
        }

        return free;
    }

    private static async Task ReadStagedAppliedOrdsAsync(FencedCall call, NpgsqlCommand cmd, List<int> stagedApplied)
    {
        await using var fenced = await call.ReadFunctionAsync(cmd, CancellationToken.None);
        var reader = fenced.Reader;
        while (await reader.ReadAsync(CancellationToken.None))
        {
            stagedApplied.Add(PgRowReader.Over(reader).Int32(0));
        }
    }

    private Task FinishCarriersForSlotStateAsync(
        NpgsqlConnection connection,
        List<PendingFusedTerminalStep> terminalBatch,
        SlotBatchFlushState state,
        List<int> indexes) =>
        this.FinishCarriersAsync(
            connection,
            terminalBatch,
            indexes,
            state.TermTenants,
            state.TermWfNames,
            state.TermWfVers,
            state.TermScopes,
            state.TermExpectedGens,
            state.TermExpectedRevs,
            state.TermCarrierWorkIds,
            state.TermPrevLeaseIds,
            state.TermPrevResults,
            state.TermStatusTexts,
            state.TermStateJsons,
            state.TermLoopsJsons,
            state.TermApplied,
            state.TermBusy,
            state.SideRecords,
            this.LanesSkipHeldRuns);

    private const string RecordBatchSettledKernelAttemptsSql = """
        WITH input AS (
            SELECT tenant, wf_name, wf_ver, scope, expected_gen, settled_rev, work_id, attempt_val
            FROM unnest($1::text[], $2::text[], $3::int[], $4::text[], $5::bigint[], $6::int[], $7::uuid[], $8::int[])
                AS u(tenant, wf_name, wf_ver, scope, expected_gen, settled_rev, work_id, attempt_val)
        )
        UPDATE bifrost_server.workflow_run AS wr
        SET active_work_id = COALESCE(wr.active_work_id, inp.work_id),
            attempt = inp.attempt_val
        FROM input AS inp
        WHERE wr.tenant = inp.tenant
          AND wr.workflow_name = inp.wf_name
          AND wr.workflow_version = inp.wf_ver
          AND wr.scope = inp.scope
          AND wr.generation = inp.expected_gen
          AND wr.revision = inp.settled_rev
          AND (wr.active_work_id IS NULL OR wr.active_work_id = inp.work_id)
          AND wr.status NOT IN ('Running', 'Waiting', 'Paused')
        """;

    private static async Task ApplySettledKernelAttemptsAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        List<PendingFusedTerminalStep> terminalBatch,
        List<int> appliedOrds)
    {
        int count = 0;
        for (int i = 0; i < appliedOrds.Count; i++)
        {
            if (terminalBatch[appliedOrds[i]].SettledAttempt > 0)
            {
                count++;
            }
        }

        if (count == 0)
        {
            return;
        }

        using var tenants = PooledUnnestColumn<string>.Rent(count);
        using var wfNames = PooledUnnestColumn<string>.Rent(count);
        using var wfVers = PooledUnnestColumn<int>.Rent(count);
        using var scopes = PooledUnnestColumn<string>.Rent(count);
        using var expectedGens = PooledUnnestColumn<long>.Rent(count);
        using var settledRevs = PooledUnnestColumn<int>.Rent(count);
        using var workIds = PooledUnnestColumn<Guid>.Rent(count);
        using var attempts = PooledUnnestColumn<int>.Rent(count);
        int k = 0;
        for (int i = 0; i < appliedOrds.Count; i++)
        {
            var entry = terminalBatch[appliedOrds[i]];
            if (entry.SettledAttempt <= 0)
            {
                continue;
            }

            tenants[k] = entry.CurrentGrant.Tenant;
            wfNames[k] = entry.Run.WorkflowName;
            wfVers[k] = entry.Run.WorkflowVersion;
            scopes[k] = entry.Run.Scope;
            expectedGens[k] = entry.Run.Generation;
            settledRevs[k] = checked(entry.Continuation.ExpectedRunRevision + 1);
            workIds[k] = entry.CurrentGrant.WorkId;
            attempts[k] = entry.SettledAttempt;
            k++;
        }

        await using var cmd = new NpgsqlCommand(RecordBatchSettledKernelAttemptsSql, connection, transaction);
        PgParamBuilder.For(cmd.Parameters)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Text, wfNames)
            .Array(NpgsqlDbType.Integer, wfVers)
            .Array(NpgsqlDbType.Text, scopes)
            .Array(NpgsqlDbType.Bigint, expectedGens)
            .Array(NpgsqlDbType.Integer, settledRevs)
            .Array(NpgsqlDbType.Uuid, workIds)
            .Array(NpgsqlDbType.Integer, attempts);
        await cmd.ExecuteNonQueryAsync(CancellationToken.None);
    }

    private static int CompareTerminalSteps(PendingFusedTerminalStep a, PendingFusedTerminalStep b) =>
        CompareRunKeys(
            a.CurrentGrant.Tenant,
            a.Run.WorkflowName,
            a.Run.WorkflowVersion,
            a.Run.Scope,
            b.CurrentGrant.Tenant,
            b.Run.WorkflowName,
            b.Run.WorkflowVersion,
            b.Run.Scope);

    /// <summary>Commits one slot-lane flush: the finishes of the batch, then its starts (#533 DR-5, DR-10).</summary>
    /// <remarks>
    /// <para>
    /// The finishes are sorted by run key first. Every host does so, and the step lane does the same, so two flushes
    /// that hold the same runs (a host and the host that took over its leases) lock them in one order.
    /// </para>
    /// <para>
    /// Finishes of carrier leases go to <see cref="FinishCarriersCallSql"/> in a call of their own before the rest: a
    /// start in the next call sees the places they freed. Finishes of kernel leases and all starts are one call of
    /// <see cref="AdvanceLeasesCallSql"/>. A start that is admitted takes a kernel lease: it has no intent row, and
    /// the stub payload is what its grant carries when the payload is not resident.
    /// </para>
    /// <para>
    /// A kernel finish that is not applied is sent once more as a carrier finish with the same ids. An effect permit
    /// gives a run a carrier lease, and another host can answer the permit, so only the store knows the form.
    /// </para>
    /// <para>
    /// The call does not wait for a run that another session holds. Such a finish is busy: nothing is written for it,
    /// it is not sent as a carrier finish, and its waiter gets no result. The lane sends it again alone
    /// (<see cref="RetryBusyTerminal"/>), so one held run does not delay the other finishes and the starts of the flush.
    /// </para>
    /// <para>
    /// The side records of a finish (<see cref="Transition.SideRecords"/>: the settlement of a child or a fork arm, a
    /// ledger entry) go with the call that applies it. The store writes them in the commit of the finish, and it counts
    /// the arms of one barrier that settle in one flush one time. A flush that has no record sends the call without the
    /// side arrays, with the 43 parameters of the plain call.
    /// </para>
    /// </remarks>
    private async Task FlushWorkflowPoolSlotBatchAsync(
        List<PendingFusedTerminalStep> terminalBatch,
        List<PendingWorkflowStart> startBatch)
    {
        if (terminalBatch.Count > 1)
        {
            terminalBatch.Sort(CompareTerminalSteps);
        }

        var state = this.BuildSlotBatchFlushState(terminalBatch, startBatch);
        await using var deliveryScope = new CommittedSlotTransitionDeliveryScope(this, terminalBatch, startBatch, state);
        await this.ExecuteSlotBatchDatabasePhasesAsync(terminalBatch, startBatch, state);
        await this.DeliverCommittedSlotTransitionsAsync(terminalBatch, startBatch, state);
        await this.DispatchSpilledSlotStartsAsync(startBatch, state);
        await this.ResolveConflictingExistingStartsAsync(startBatch, state);
        PropagatePhase3TerminalError(terminalBatch, state);
    }

    private SlotBatchFlushState BuildSlotBatchFlushState(
        List<PendingFusedTerminalStep> terminalBatch,
        List<PendingWorkflowStart> startBatch)
    {
        int termCount = terminalBatch.Count;
        int startCount = startBatch.Count;
        var state = new SlotBatchFlushState
        {
            TermCount = termCount,
            StartCount = startCount,
            TermOrds = termCount > 0 ? new int[termCount] : [],
            TermTenants = termCount > 0 ? new string[termCount] : [],
            TermWfNames = termCount > 0 ? new string[termCount] : [],
            TermWfVers = termCount > 0 ? new int[termCount] : [],
            TermScopes = termCount > 0 ? new string[termCount] : [],
            TermExpectedGens = termCount > 0 ? new long[termCount] : [],
            TermExpectedRevs = termCount > 0 ? new int[termCount] : [],
            TermCarrierWorkIds = termCount > 0 ? new Guid[termCount] : [],
            TermPrevLeaseIds = termCount > 0 ? new Guid[termCount] : [],
            TermPrevResults = termCount > 0 ? new string[termCount] : [],
            TermStatusTexts = termCount > 0 ? new string[termCount] : [],
            TermStateJsons = termCount > 0 ? new string[termCount] : [],
            TermLoopsJsons = termCount > 0 ? new string[termCount] : [],
            TermApplied = termCount > 0 ? new bool[termCount] : [],
            TermEvaluated = termCount > 0 ? new bool[termCount] : [],
            TermBusy = termCount > 0 ? new bool[termCount] : [],
            Ords = startCount > 0 ? new int[startCount] : [],
            Tenants = startCount > 0 ? new string[startCount] : [],
            WfNames = startCount > 0 ? new string[startCount] : [],
            WfVers = startCount > 0 ? new int[startCount] : [],
            Scopes = startCount > 0 ? new string[startCount] : [],
            RunIds = startCount > 0 ? new Guid[startCount] : [],
            DepIds = startCount > 0 ? new string[startCount] : [],
            Digests = startCount > 0 ? new string[startCount] : [],
            StatusTexts = startCount > 0 ? new string[startCount] : [],
            NextNodes = startCount > 0 ? new string[startCount] : [],
            StateJsons = startCount > 0 ? new string[startCount] : [],
            LoopsJsons = startCount > 0 ? new string[startCount] : [],
            OpKeys = startCount > 0 ? new string[startCount] : [],
            EffectScopes = startCount > 0 ? new string[startCount] : [],
            StagedJsons = startCount > 0 ? new string[startCount] : [],
            CanDirect = startCount > 0 ? new bool[startCount] : [],
            Step1InvIds = startCount > 0 ? new Guid[startCount] : [],
            Step1WorkIds = startCount > 0 ? new Guid[startCount] : [],
            Step1LeaseIds = startCount > 0 ? new Guid[startCount] : [],
            Step1HydratedPayloads = startCount > 0 ? new TPayload?[startCount] : [],
            StartedTimes = startCount > 0 ? new DateTimeOffset?[startCount] : [],
            LeasedTimes = startCount > 0 ? new DateTimeOffset?[startCount] : [],
            RejectedFull = startCount > 0 ? new bool[startCount] : [],
            OriginJsons = !this.PrefixGenerationScope && startCount > 0 ? new string[startCount] : null,
        };

        for (int j = 0; j < termCount; j++)
        {
            PopulateSlotTerminalEntry(terminalBatch[j], j, state);
        }

        for (int i = 0; i < startCount; i++)
        {
            this.PopulateSlotStartEntry(startBatch[i], i, state);
        }

        object? preReservedRunToken = null;
        int preReservedSlots = state.DirectCandidateCount > 0
            ? this.WorkerPool.TryReserveDirectSlots(state.DirectCandidateCount, out preReservedRunToken)
            : 0;
        state.PreReservedRunToken = preReservedRunToken;
        state.PreReservedSlots = preReservedSlots;
        state.MaxDirectLeaseCount = this.AdmitThroughAllocatorOnly || this.WorkerPool.AvailableDirectSlots < 0
            ? 0
            : Math.Min(state.DirectCandidateCount, preReservedSlots + state.TransferableTerminalCount);
        return state;
    }

    private static void PopulateSlotTerminalEntry(
        PendingFusedTerminalStep entry,
        int j,
        SlotBatchFlushState state)
    {
        entry.BusyPending = false;
        if (entry.Continuation.SideRecords is { Count: > 0 } entrySideRecords)
        {
            (state.SideRecords ??= new KernelSideArrays()).Add(j, entrySideRecords);
        }

        state.TermOrds[j] = j;
        state.TermTenants[j] = entry.CurrentGrant.Tenant;
        state.TermWfNames[j] = entry.Run.WorkflowName;
        state.TermWfVers[j] = entry.Run.WorkflowVersion;
        state.TermScopes[j] = entry.Run.Scope;
        state.TermExpectedGens[j] = entry.Run.Generation;
        state.TermExpectedRevs[j] = entry.Continuation.ExpectedRunRevision;
        state.TermCarrierWorkIds[j] = entry.CurrentGrant.WorkId;
        state.TermPrevLeaseIds[j] = entry.CurrentLease.LeaseId;
        state.TermPrevResults[j] = entry.PreviousResultReference;
        state.TermStatusTexts[j] = entry.Continuation.Status;
        state.TermStateJsons[j] = entry.Continuation.StateJson;
        state.TermLoopsJsons[j] = entry.Continuation.LoopsJson;
        if (entry.RootGrant.DirectSingleSlotRunToken is not null)
        {
            state.TransferableTerminalCount++;
        }

        RecordSlotTerminalKind(j, entry.CurrentGrant.KernelLease, state);
    }

    private static void RecordSlotTerminalKind(int index, bool isKernelLease, SlotBatchFlushState state)
    {
        if (isKernelLease)
        {
            state.KernelTerminals?.Add(index);
            return;
        }

        if (state.CarrierTerminals is null)
        {
            state.CarrierTerminals = new List<int>(state.TermCount);
            state.KernelTerminals = new List<int>(state.TermCount);
            for (int earlier = 0; earlier < index; earlier++)
            {
                state.KernelTerminals.Add(earlier);
            }
        }

        state.CarrierTerminals.Add(index);
    }

    private void PopulateSlotStartEntry(PendingWorkflowStart entry, int i, SlotBatchFlushState state)
    {
        state.Ords[i] = i;
        state.Tenants[i] = entry.Tenant;
        state.WfNames[i] = entry.Run.WorkflowName;
        state.WfVers[i] = entry.Run.WorkflowVersion;
        state.Scopes[i] = entry.Run.Scope;
        state.RunIds[i] = entry.Continuation.DeterministicRunId ?? FastUuidV7.Create();
        state.DepIds[i] = entry.Run.DeploymentId;
        state.Digests[i] = entry.Run.GraphDigest;
        state.StatusTexts[i] = entry.Continuation.Status;
        state.NextNodes[i] = entry.Continuation.NextNode ?? string.Empty;
        state.StateJsons[i] = entry.Continuation.StateJson;
        state.LoopsJsons[i] = entry.Continuation.LoopsJson;
        state.OpKeys[i] = entry.OperationKey ?? string.Empty;
        if (state.OriginJsons is not null)
        {
            state.OriginJsons[i] = entry.Continuation.RunOriginJson ?? string.Empty;
        }

        if (entry.Continuation.WakeAtUtc is { } wakeAtUtc)
        {
            state.WakeAts ??= new DateTimeOffset?[state.StartCount];
            state.WakeAts[i] = wakeAtUtc.ToUniversalTime();
        }

        Guid invId = entry.Continuation.PreparedInvocationId ?? FastUuidV7.Create();
        state.Step1InvIds[i] = invId;
        Guid effectId = FastUuidV7.CreateWithHex(out string effectScope);
        state.EffectScopes[i] = effectScope;
        state.StagedJsons[i] = entry.Continuation.StagedDispatch.ToStoredJson();
        if (entry.Continuation.HasDispatch &&
            entry.Continuation.NextNode is not null &&
            !this.AdmitThroughAllocatorOnly &&
            entry.Continuation.CanDirect)
        {
            state.CanDirect[i] = true;
            state.DirectCandidateCount++;
            state.Step1WorkIds[i] = FastUuidV7.Create();
            state.Step1LeaseIds[i] = Guid.CreateVersion7();
            state.Step1HydratedPayloads[i] = entry.Continuation.CreatePayload(entry.Run, 1, invId, effectId, effectScope);
            return;
        }

        state.CanDirect[i] = false;
        state.Step1WorkIds[i] = Guid.Empty;
        state.Step1LeaseIds[i] = Guid.Empty;
    }

    private async Task ExecuteSlotBatchDatabasePhasesAsync(
        List<PendingFusedTerminalStep> terminalBatch,
        List<PendingWorkflowStart> startBatch,
        SlotBatchFlushState state)
    {
        await using var session = new BatchConnectionScope(this, await this.OpenWorkflowBatchConnectionAsync());
        var connection = session.Connection;
        await this.ExecuteInitialCarrierTerminalsPhaseAsync(connection, terminalBatch, state);
        await this.ExecuteAdvanceLeasesPhaseAsync(connection, terminalBatch, startBatch, state);
        await this.RetryUnappliedKernelTerminalsPhaseAsync(connection, terminalBatch, state);
        if (state.Phase3Error is not null)
        {
            return;
        }

        if (await this.TryClaimFollowUpQueuedLeasesAsync(connection, terminalBatch, state))
        {
            session.MarkReusable();
        }
    }

    private async Task ExecuteInitialCarrierTerminalsPhaseAsync(
        NpgsqlConnection connection,
        List<PendingFusedTerminalStep> terminalBatch,
        SlotBatchFlushState state)
    {
        if (state.CarrierTerminals is not { Count: > 0 } carrierTerminals)
        {
            return;
        }

        await this.FinishCarriersForSlotStateAsync(connection, terminalBatch, state, carrierTerminals);
        for (int c = 0; c < carrierTerminals.Count; c++)
        {
            state.TermEvaluated[carrierTerminals[c]] = true;
        }
    }

    private async Task ExecuteAdvanceLeasesPhaseAsync(
        NpgsqlConnection connection,
        List<PendingFusedTerminalStep> terminalBatch,
        List<PendingWorkflowStart> startBatch,
        SlotBatchFlushState state)
    {
        int kernelCount = state.KernelTerminals is { } kernelTerminals ? kernelTerminals.Count : state.TermCount;
        if (kernelCount == 0 && state.StartCount == 0)
        {
            return;
        }

        bool needsSettledAttemptTx = HasKernelTerminalSettledAttempt(terminalBatch);
        HashSet<string>? targetBuckets = this.BuildAdvanceLeasesTargetBuckets(state, kernelCount);
        DateTimeOffset? deadline = state.StartCount == 1 ? startBatch[0].Continuation.AdmissionDeadline : null;
        await using var call = await this.EnterFenceAsync(CancellationToken.None, targetBuckets);
        await using NpgsqlTransaction? advanceTx = needsSettledAttemptTx || deadline.HasValue
            ? await connection.BeginTransactionAsync(CancellationToken.None)
            : null;
        using var columns = PooledUnnestBatch.Open();
        await using var cmd = this.CreateAdvanceLeasesCommand(connection, advanceTx, state, columns);

        var accepted = new List<int>(kernelCount);
        var held = new List<int>();
        List<int>? appliedWithAttempts = needsSettledAttemptTx ? new List<int>(kernelCount) : null;
        int queuedStarts = await this.ReadAdvanceLeasesResponseAsync(
            call,
            cmd,
            terminalBatch,
            state,
            deadline,
            accepted,
            held,
            appliedWithAttempts);

        if (advanceTx is not null)
        {
            await this.CommitAdvanceLeasesTransactionAsync(
                connection,
                advanceTx,
                call,
                terminalBatch,
                startBatch,
                state,
                deadline,
                appliedWithAttempts);
        }

        this.FinalizeAdvanceLeasesResults(terminalBatch, state, kernelCount, accepted, held, queuedStarts);
    }

    private static bool HasKernelTerminalSettledAttempt(List<PendingFusedTerminalStep> terminalBatch)
    {
        for (int j = 0; j < terminalBatch.Count; j++)
        {
            if (terminalBatch[j].CurrentGrant.KernelLease && terminalBatch[j].SettledAttempt > 0)
            {
                return true;
            }
        }

        return false;
    }

    private HashSet<string>? BuildAdvanceLeasesTargetBuckets(SlotBatchFlushState state, int kernelCount)
    {
        if (!this.IsBucketFencingActive)
        {
            return null;
        }

        var targetBuckets = new HashSet<string>(kernelCount + state.StartCount, StringComparer.Ordinal);
        this.AddAdvanceLeasesKernelTerminalBuckets(state, targetBuckets);
        for (int i = 0; i < state.StartCount; i++)
        {
            targetBuckets.Add(this.BucketIdFor(state.Tenants[i], state.Scopes[i]));
        }

        return targetBuckets;
    }

    private void AddAdvanceLeasesKernelTerminalBuckets(SlotBatchFlushState state, HashSet<string> targetBuckets)
    {
        if (state.KernelTerminals is { } kernelTerminals)
        {
            for (int j = 0; j < kernelTerminals.Count; j++)
            {
                int idx = kernelTerminals[j];
                targetBuckets.Add(this.BucketIdFor(state.TermTenants[idx], state.TermScopes[idx]));
            }

            return;
        }

        for (int j = 0; j < state.TermCount; j++)
        {
            targetBuckets.Add(this.BucketIdFor(state.TermTenants[j], state.TermScopes[j]));
        }
    }

    private NpgsqlCommand CreateAdvanceLeasesCommand(
        NpgsqlConnection connection,
        NpgsqlTransaction? advanceTx,
        SlotBatchFlushState state,
        PooledUnnestBatch columns)
    {
        using var setup = ResourceAcquisition.Own(advanceTx is null
            ? new NpgsqlCommand { Connection = connection }
            : new NpgsqlCommand { Connection = connection, Transaction = advanceTx });
        var cmd = setup.Value;
        List<int>? kernelTerminals = state.KernelTerminals;
        PopulateTerminalBatchParameters(
            cmd.Parameters,
            kernelTerminals is null ? state.TermOrds : [.. kernelTerminals],
            kernelTerminals is null ? state.TermTenants : Pick(state.TermTenants, kernelTerminals),
            kernelTerminals is null ? state.TermWfNames : Pick(state.TermWfNames, kernelTerminals),
            kernelTerminals is null ? state.TermWfVers : Pick(state.TermWfVers, kernelTerminals),
            kernelTerminals is null ? state.TermScopes : Pick(state.TermScopes, kernelTerminals),
            kernelTerminals is null ? state.TermExpectedGens : Pick(state.TermExpectedGens, kernelTerminals),
            kernelTerminals is null ? state.TermExpectedRevs : Pick(state.TermExpectedRevs, kernelTerminals),
            kernelTerminals is null ? state.TermCarrierWorkIds : Pick(state.TermCarrierWorkIds, kernelTerminals),
            kernelTerminals is null ? state.TermPrevLeaseIds : Pick(state.TermPrevLeaseIds, kernelTerminals),
            prevResults: null,
            kernelTerminals is null ? state.TermStatusTexts : Pick(state.TermStatusTexts, kernelTerminals),
            kernelTerminals is null ? state.TermStateJsons : Pick(state.TermStateJsons, kernelTerminals),
            kernelTerminals is null ? state.TermLoopsJsons : Pick(state.TermLoopsJsons, kernelTerminals));
        this.PopulateStartBatchParameters(
            cmd.Parameters,
            state.Ords,
            state.Tenants,
            state.WfNames,
            state.WfVers,
            state.Scopes,
            state.RunIds,
            state.DepIds,
            state.Digests,
            state.StatusTexts,
            state.NextNodes,
            state.StateJsons,
            state.LoopsJsons,
            state.OpKeys,
            state.EffectScopes,
            state.StagedJsons,
            state.CanDirect,
            state.Step1InvIds,
            state.Step1WorkIds,
            state.Step1LeaseIds,
            state.MaxDirectLeaseCount,
            state.OriginJsons);
        bool hasSides = state.SideRecords is not null && state.SideRecords.TryAddParameters(cmd.Parameters, columns, kernelTerminals);
        bool hasWakeAt = state.WakeAts is not null;
        if (state.WakeAts is { } wakeAts)
        {
            PgParamBuilder.For(cmd.Parameters).Array(
                NpgsqlDbType.TimestampTz,
                PooledUnnestColumn<DateTimeOffset?>.WrapBorrowed(wakeAts));
        }

        cmd.CommandText = AdvanceLeasesCallSqlFor(hasSides, hasWakeAt, hasSides && state.SideRecords is { HasSettledArm: true });
        return setup.Transfer();
    }

    private async Task<int> ReadAdvanceLeasesResponseAsync(
        FencedCall call,
        NpgsqlCommand cmd,
        List<PendingFusedTerminalStep> terminalBatch,
        SlotBatchFlushState state,
        DateTimeOffset? deadline,
        List<int> accepted,
        List<int> held,
        List<int>? appliedWithAttempts)
    {
        int queuedStarts = 0;
        await using var fenced = await call.ReadFunctionAsync(cmd, CancellationToken.None);
        var reader = fenced.Reader;
        while (await reader.ReadAsync(CancellationToken.None))
        {
            var row = PgRowReader.Over(reader);
            short resultKind = row.Int16(0);
            int ord = row.Int32(1);
            if (resultKind == SlotResultFinish)
            {
                terminalBatch[ord].Continuation.CommittedJoin = reader.FieldCount > 4 ? InlineJoin.Read(row) : null;
                RecordAcceptedKernelFinish(ord, terminalBatch, state, accepted, appliedWithAttempts);
                continue;
            }

            if (resultKind == SlotResultFinishBusy)
            {
                held.Add(ord);
                continue;
            }

            if (resultKind == SlotResultQueueFull)
            {
                state.RejectedFull[ord] = true;
                continue;
            }

            queuedStarts += this.RecordAdvanceLeaseStartRow(
                ord,
                row.DateTimeOffsetOrNull(2),
                row.DateTimeOffsetOrNull(3),
                deadline.HasValue,
                state);
        }

        return queuedStarts;
    }

    private static void RecordAcceptedKernelFinish(
        int ord,
        List<PendingFusedTerminalStep> terminalBatch,
        SlotBatchFlushState state,
        List<int> accepted,
        List<int>? appliedWithAttempts)
    {
        accepted.Add(ord);
        state.KernelTermApplied++;
        if (appliedWithAttempts is not null && terminalBatch[ord].SettledAttempt > 0)
        {
            appliedWithAttempts.Add(ord);
        }
    }

    private int RecordAdvanceLeaseStartRow(
        int ord,
        DateTimeOffset? startedAt,
        DateTimeOffset? leasedAt,
        bool hasDeadline,
        SlotBatchFlushState state)
    {
        if (startedAt is { } committedAt)
        {
            state.StartedTimes[ord] = committedAt;
            this.ObserveDatabaseTime(committedAt);
        }

        if (leasedAt is { } admittedAt)
        {
            state.LeasedTimes[ord] = admittedAt;
            state.DirectAdmittedStarts++;
            return 0;
        }

        return this.QueueDeniedStarts && state.CanDirect[ord] && state.StartedTimes[ord].HasValue && !hasDeadline ? 1 : 0;
    }

    private async Task CommitAdvanceLeasesTransactionAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction advanceTx,
        FencedCall call,
        List<PendingFusedTerminalStep> terminalBatch,
        List<PendingWorkflowStart> startBatch,
        SlotBatchFlushState state,
        DateTimeOffset? deadline,
        List<int>? appliedWithAttempts)
    {
        if (appliedWithAttempts is { Count: > 0 })
        {
            await ApplySettledKernelAttemptsAsync(connection, advanceTx, terminalBatch, appliedWithAttempts);
        }

        if (deadline is { } admissionDeadline)
        {
            await VerifyAdmissionDeadlineBeforeCommitAsync(connection, advanceTx, admissionDeadline, startBatch[0].CancellationToken);
        }

        await FencedCommit.CommitOnceAsync(advanceTx, CancellationToken.None);
        await call.CommittedAsync();
        if (deadline.HasValue &&
            this.QueueDeniedStarts &&
            state.CanDirect[0] &&
            state.StartedTimes[0].HasValue &&
            !state.LeasedTimes[0].HasValue)
        {
            Interlocked.Increment(ref this.pendingQueuedStarts);
        }
    }

    private static async Task VerifyAdmissionDeadlineBeforeCommitAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction advanceTx,
        DateTimeOffset admissionDeadline,
        CancellationToken cancellationToken)
    {
        await using var check = new NpgsqlCommand("SELECT clock_timestamp() < $1", connection, advanceTx);
        PgParamBuilder.For(check.Parameters).TimestampTz(admissionDeadline);
        if (await check.ExecuteScalarAsync(CancellationToken.None) is not true)
        {
            throw new TimeoutException("Workflow admission deadline elapsed before commit.");
        }

        cancellationToken.ThrowIfCancellationRequested();
    }

    private void FinalizeAdvanceLeasesResults(
        List<PendingFusedTerminalStep> terminalBatch,
        SlotBatchFlushState state,
        int kernelCount,
        List<int> accepted,
        List<int> held,
        int queuedStarts)
    {
        for (int i = 0; i < accepted.Count; i++)
        {
            int ord = accepted[i];
            state.TermApplied[ord] = true;
            state.TermEvaluated[ord] = true;
        }

        for (int i = 0; i < held.Count; i++)
        {
            state.TermBusy[held[i]] = true;
        }

        Interlocked.Add(ref this.pendingQueuedStarts, queuedStarts);
        if (state.StartCount > 0)
        {
            state.StartsCommitted = true;
        }

        if (state.KernelTermApplied == kernelCount)
        {
            MarkAllKernelTerminalsEvaluated(terminalBatch, state.TermEvaluated);
        }
    }

    private static void MarkAllKernelTerminalsEvaluated(
        List<PendingFusedTerminalStep> terminalBatch,
        bool[] termEvaluated)
    {
        for (int j = 0; j < terminalBatch.Count; j++)
        {
            if (terminalBatch[j].CurrentGrant.KernelLease)
            {
                termEvaluated[j] = true;
            }
        }
    }

    private async Task RetryUnappliedKernelTerminalsPhaseAsync(
        NpgsqlConnection connection,
        List<PendingFusedTerminalStep> terminalBatch,
        SlotBatchFlushState state)
    {
        int kernelCount = state.KernelTerminals is { } kernelTerminals ? kernelTerminals.Count : state.TermCount;
        if (state.KernelTermApplied >= kernelCount)
        {
            return;
        }

        List<int>? retry = CollectUnappliedKernelTerminals(terminalBatch, state);
        if (retry is null)
        {
            return;
        }

        try
        {
            await this.FinishCarriersForSlotStateAsync(connection, terminalBatch, state, retry);
            for (int r = 0; r < retry.Count; r++)
            {
                state.TermEvaluated[retry[r]] = true;
            }
        }
        catch (Exception error)
        {
            state.Phase3Error = error;
        }
    }

    private static List<int>? CollectUnappliedKernelTerminals(
        List<PendingFusedTerminalStep> terminalBatch,
        SlotBatchFlushState state)
    {
        List<int>? retry = null;
        for (int j = 0; j < state.TermCount; j++)
        {
            if (!state.TermApplied[j] && !state.TermBusy[j] && terminalBatch[j].CurrentGrant.KernelLease)
            {
                (retry ??= []).Add(j);
            }
        }

        return retry;
    }

    private async Task<bool> TryClaimFollowUpQueuedLeasesAsync(
        NpgsqlConnection connection,
        List<PendingFusedTerminalStep> terminalBatch,
        SlotBatchFlushState state)
    {
        if (!this.QueueDeniedStarts ||
            this.AdmitThroughAllocatorOnly ||
            !this.HasPotentialQueuedWaiters ||
            this.WorkerPool.AvailableDirectSlots < 0)
        {
            return true;
        }

        int appliedTransferable = CountAppliedTransferableTerminals(terminalBatch, state.TermApplied);
        int unusedHeld = Math.Max(0, (state.PreReservedSlots + appliedTransferable) - state.DirectAdmittedStarts);
        int additionalWanted = Math.Min(MaxGroupCommitBatchSize - unusedHeld, Math.Max(0, this.WorkerPool.AvailableDirectSlots));
        if (additionalWanted > 0)
        {
            state.ExtraQueuedReserved = this.WorkerPool.TryReserveDirectSlots(additionalWanted, out object? extraToken);
            state.ExtraQueuedRunToken = extraToken;
        }

        int claimBudget = unusedHeld + state.ExtraQueuedReserved;
        if (claimBudget <= 0)
        {
            return true;
        }

        try
        {
            state.ClaimedFromQueue = await this.ClaimQueuedLeasesOnConnectionAsync(
                connection,
                this.DefaultPool,
                this.PendingLimits,
                this.AllocationLimits,
                claimBudget,
                CancellationToken.None);
            this.RecordQueuedStartsClaimed(CountInitialAttemptSteps(state.ClaimedFromQueue));
            return true;
        }
        catch (Exception)
        {
            if (state.ExtraQueuedReserved > 0 && state.ExtraQueuedRunToken is not null)
            {
                this.WorkerPool.ReleaseReservedDirectSlots(state.ExtraQueuedRunToken, state.ExtraQueuedReserved);
            }

            state.ExtraQueuedReserved = 0;
            state.ClaimedFromQueue = null;
            return false;
        }
    }

    private static int CountAppliedTransferableTerminals(
        List<PendingFusedTerminalStep> terminalBatch,
        bool[] termApplied)
    {
        int count = 0;
        for (int j = 0; j < terminalBatch.Count; j++)
        {
            if (termApplied[j] && terminalBatch[j].RootGrant.DirectSingleSlotRunToken is not null)
            {
                count++;
            }
        }

        return count;
    }

    private static int CountInitialAttemptSteps(List<RecoveredStep>? claimedFromQueue)
    {
        if (claimedFromQueue is null)
        {
            return 0;
        }

        int count = 0;
        for (int i = 0; i < claimedFromQueue.Count; i++)
        {
            if (claimedFromQueue[i].Attempt == 0)
            {
                count++;
            }
        }

        return count;
    }

    private async ValueTask DeliverCommittedSlotTransitionsAsync(
        List<PendingFusedTerminalStep> terminalBatch,
        List<PendingWorkflowStart> startBatch,
        SlotBatchFlushState state)
    {
        if (state.CommittedDelivered)
        {
            return;
        }

        state.CommittedDelivered = true;

        int transferCursor = 0;
        var terminalSlotTransferred = state.TermCount > 0 ? new bool[state.TermCount] : [];
        int totalDirectToDispatch = (state.StartsCommitted ? state.DirectCandidateCount : 0) + (state.ClaimedFromQueue?.Count ?? 0);
        var directGrants = totalDirectToDispatch > 0 ? new (object Token, AllocatedWorkGrant Grant)[totalDirectToDispatch] : [];
        int directGrantCount = 0;

        this.CollectStartedDirectGrantsAndSpills(
            terminalBatch,
            startBatch,
            state,
            terminalSlotTransferred,
            ref transferCursor,
            directGrants,
            ref directGrantCount);
        this.CollectQueuedDirectGrants(
            terminalBatch,
            state,
            terminalSlotTransferred,
            ref transferCursor,
            directGrants,
            ref directGrantCount);
        this.DeliverSlotTerminalWaiters(terminalBatch, state, terminalSlotTransferred);
        this.DeliverImmediateSlotStartWaiters(startBatch, state);
        this.ReleaseUnusedDirectSlotReservations(state);
        await this.DispatchDirectSlotGrantsAsync(directGrants, directGrantCount);
    }

    private object? AcquireSlotDispatchToken(
        List<PendingFusedTerminalStep> terminalBatch,
        SlotBatchFlushState state,
        bool[] terminalSlotTransferred,
        ref int transferCursor)
    {
        if (state.PreReservedUsed < state.PreReservedSlots && state.PreReservedRunToken is not null)
        {
            state.PreReservedUsed++;
            return state.PreReservedRunToken;
        }

        while (transferCursor < state.TermCount)
        {
            int idx = transferCursor++;
            if (!(state.TermApplied[idx] &&
                terminalBatch[idx].RootGrant.DirectSingleSlotRunToken is { } candToken))
            {
                continue;
            }

            terminalSlotTransferred[idx] = true;
            this.WorkerPool.RecordDirectCompletionTransferringSlot(candToken);
            return candToken;
        }

        if (state.ExtraQueuedUsed < state.ExtraQueuedReserved && state.ExtraQueuedRunToken is not null)
        {
            state.ExtraQueuedUsed++;
            return state.ExtraQueuedRunToken;
        }

        return this.WorkerPool.TryAcquireAlreadyLeasedDirectSlot(out var extraToken) ? extraToken : null;
    }

    private void CollectStartedDirectGrantsAndSpills(
        List<PendingFusedTerminalStep> terminalBatch,
        List<PendingWorkflowStart> startBatch,
        SlotBatchFlushState state,
        bool[] terminalSlotTransferred,
        ref int transferCursor,
        (object Token, AllocatedWorkGrant Grant)[] directGrants,
        ref int directGrantCount)
    {
        if (!state.StartsCommitted)
        {
            return;
        }

        DateTimeOffset? earliestPureFusedStart = null;
        for (int i = 0; i < state.StartCount; i++)
        {
            var entry = startBatch[i];
            if (state.RejectedFull[i])
            {
                continue;
            }

            this.RememberStart(entry.Tenant, entry.Run.WorkflowName, entry.Run.WorkflowVersion, entry.Run.Scope, state.StartedTimes[i].HasValue);
            if (state.StartedTimes[i] is not { } startedAt)
            {
                continue;
            }

            if (!earliestPureFusedStart.HasValue || startedAt < earliestPureFusedStart.Value)
            {
                earliestPureFusedStart = startedAt;
            }

            this.ClassifyCommittedStartDispatch(
                terminalBatch,
                entry,
                i,
                state,
                terminalSlotTransferred,
                ref transferCursor,
                directGrants,
                ref directGrantCount);
        }

        if (state.SpilledCount > 0)
        {
            this.RecordNonFusedCheckpointWrite();
        }
        else if (earliestPureFusedStart is { } firstFused)
        {
            this.RecordPureFusedStartTimestamp(firstFused);
        }
    }

    private void ClassifyCommittedStartDispatch(
        List<PendingFusedTerminalStep> terminalBatch,
        PendingWorkflowStart entry,
        int i,
        SlotBatchFlushState state,
        bool[] terminalSlotTransferred,
        ref int transferCursor,
        (object Token, AllocatedWorkGrant Grant)[] directGrants,
        ref int directGrantCount)
    {
        if (state.LeasedTimes[i] is { } admittedAt)
        {
            object? dispatchToken = this.AcquireSlotDispatchToken(terminalBatch, state, terminalSlotTransferred, ref transferCursor);
            if (dispatchToken is null)
            {
                return;
            }

            var lease = new AllocationLease(
                state.Step1WorkIds[i],
                state.Step1LeaseIds[i],
                admittedAt + this.StepLeaseDuration,
                this.GetCachedCarrierStubPayload(state.WfNames[i], state.WfVers[i]));
            var grant = new AllocatedWorkGrant(
                state.Tenants[i],
                state.Step1InvIds[i],
                state.Step1WorkIds[i],
                admittedAt,
                lease)
            {
                ResidentPayload = state.Step1HydratedPayloads[i],
                KernelLease = true,
            };
            directGrants[directGrantCount++] = (dispatchToken, grant);
            return;
        }

        if ((this.QueueDeniedStarts && state.CanDirect[i]) ||
            !entry.Continuation.HasDispatch ||
            entry.Continuation.NextNode is null)
        {
            return;
        }

        (state.IsSpilled ??= new bool[state.StartCount])[i] = true;
        state.SpilledCount++;
    }

    private void CollectQueuedDirectGrants(
        List<PendingFusedTerminalStep> terminalBatch,
        SlotBatchFlushState state,
        bool[] terminalSlotTransferred,
        ref int transferCursor,
        (object Token, AllocatedWorkGrant Grant)[] directGrants,
        ref int directGrantCount)
    {
        if (state.ClaimedFromQueue is not { Count: > 0 } claimedFromQueue)
        {
            return;
        }

        for (int q = 0; q < claimedFromQueue.Count; q++)
        {
            var qStep = claimedFromQueue[q];
            object? dispatchToken = this.AcquireSlotDispatchToken(terminalBatch, state, terminalSlotTransferred, ref transferCursor);
            if (dispatchToken is null)
            {
                continue;
            }

            qStep.Grant.ResidentPayload = this.HydrateQueuedGrant(qStep);
            directGrants[directGrantCount++] = (dispatchToken, qStep.Grant);
        }
    }

    private void DeliverSlotTerminalWaiters(
        List<PendingFusedTerminalStep> terminalBatch,
        SlotBatchFlushState state,
        bool[] terminalSlotTransferred)
    {
        for (int j = 0; j < state.TermCount; j++)
        {
            this.DeliverSingleSlotTerminalWaiter(
                terminalBatch[j],
                state.TermApplied[j],
                state.TermBusy[j],
                state.TermEvaluated[j],
                terminalSlotTransferred[j]);
        }
    }

    private void DeliverSingleSlotTerminalWaiter(
        PendingFusedTerminalStep termEntry,
        bool applied,
        bool busy,
        bool evaluated,
        bool slotTransferred)
    {
        if (applied)
        {
            if (!slotTransferred)
            {
                this.WorkerPool.RecordInlineDispatcherCompletion(
                    termEntry.RootGrant.DirectSingleSlotRunToken,
                    termEntry.FromDispatcherWorker);
            }

            this.PulseAttachWaiters(
                termEntry.CurrentGrant.Tenant,
                termEntry.Run.WorkflowName,
                termEntry.Run.WorkflowVersion,
                termEntry.Run.Scope);
            termEntry.Tcs.TrySetResult(true);
            return;
        }

        if (busy)
        {
            this.RetryBusyTerminal(termEntry);
            return;
        }

        if (evaluated)
        {
            termEntry.Tcs.TrySetResult(false);
        }
    }

    private void DeliverImmediateSlotStartWaiters(
        List<PendingWorkflowStart> startBatch,
        SlotBatchFlushState state)
    {
        if (!state.StartsCommitted)
        {
            return;
        }

        for (int i = 0; i < state.StartCount; i++)
        {
            var entry = startBatch[i];
            if (state.RejectedFull[i])
            {
                entry.Tcs.TrySetException(new QueueFullException(this.DefaultPool, entry.Tenant));
                continue;
            }

            if (state.StartedTimes[i] is not { } committedAt || (state.IsSpilled is not null && state.IsSpilled[i]))
            {
                continue;
            }

            if (!entry.Continuation.HasDispatch && entry.Continuation.IsSettled)
            {
                this.PulseAttachWaiters(entry.Tenant, entry.Run.WorkflowName, entry.Run.WorkflowVersion, entry.Run.Scope);
            }
            else if (entry.Continuation.WakeAtUtc is { } wakeAt)
            {
                this.RecordTimedWaitParked();
                this.OnTimedWaitScheduled(this.DefaultPool, wakeAt);
            }

            CompleteStartedWaiter(entry, state.RunIds[i], committedAt);
        }
    }

    private void ReleaseUnusedDirectSlotReservations(SlotBatchFlushState state)
    {
        int unusedExtra = state.ExtraQueuedReserved - state.ExtraQueuedUsed;
        state.ExtraQueuedUsed = state.ExtraQueuedReserved;
        if (unusedExtra > 0 && state.ExtraQueuedRunToken is not null)
        {
            this.WorkerPool.ReleaseReservedDirectSlots(state.ExtraQueuedRunToken, unusedExtra);
        }

        int unusedPreReserved = state.PreReservedSlots - state.PreReservedUsed;
        state.PreReservedUsed = state.PreReservedSlots;
        if (unusedPreReserved > 0 && state.PreReservedRunToken is not null)
        {
            this.WorkerPool.ReleaseReservedDirectSlots(state.PreReservedRunToken, unusedPreReserved);
        }
    }

    private async ValueTask DispatchDirectSlotGrantsAsync(
        (object Token, AllocatedWorkGrant Grant)[] directGrants,
        int directGrantCount)
    {
        for (int g = 0; g < directGrantCount; g++)
        {
            var (dispatchToken, grant) = directGrants[g];
            if (!this.WorkerPool.TryDispatchReservedDirectGrant(dispatchToken, grant) && grant.KernelLease)
            {
                await this.ReleaseUnusedKernelLeaseAsync(grant);
            }
        }
    }

    private async Task DispatchSpilledSlotStartsAsync(
        List<PendingWorkflowStart> startBatch,
        SlotBatchFlushState state)
    {
        if (state.SpilledCount <= 0 || state.IsSpilled is not { } isSpilled)
        {
            return;
        }

        var spillDispatches = new List<AllocationRequest>(state.SpilledCount);
        var spillIndices = new int[state.SpilledCount];
        try
        {
            PopulateSpillDispatches(startBatch, state.EffectScopes, isSpilled, spillDispatches, spillIndices);
            await this.WorkerPool.StartAndClaimOverflowAsync(spillDispatches, this.PendingLimits, CancellationToken.None);
            CompleteSpilledStartWaiters(startBatch, state, spillIndices);
        }
        catch (Exception spillError)
        {
            this.FaultSpilledStartWaiters(startBatch, isSpilled, spillDispatches, spillError);
        }
    }

    private static void PopulateSpillDispatches(
        List<PendingWorkflowStart> startBatch,
        string[] effectScopes,
        bool[] isSpilled,
        List<AllocationRequest> spillDispatches,
        int[] spillIndices)
    {
        int s = 0;
        for (int i = 0; i < startBatch.Count; i++)
        {
            if (!isSpilled[i])
            {
                continue;
            }

            var entry = startBatch[i];
            spillIndices[s++] = i;
            spillDispatches.Add(entry.Continuation.BuildAllocation(entry.Tenant, entry.Run, 1, effectScopes[i]));
        }
    }

    private static void CompleteSpilledStartWaiters(
        List<PendingWorkflowStart> startBatch,
        SlotBatchFlushState state,
        int[] spillIndices)
    {
        for (int k = 0; k < spillIndices.Length; k++)
        {
            int idx = spillIndices[k];
            if (state.StartedTimes[idx] is { } startedAt)
            {
                CompleteStartedWaiter(startBatch[idx], state.RunIds[idx], startedAt);
            }
        }
    }

    private void FaultSpilledStartWaiters(
        List<PendingWorkflowStart> startBatch,
        bool[] isSpilled,
        List<AllocationRequest> spillDispatches,
        Exception spillError)
    {
        for (int k = 0; k < spillDispatches.Count; k++)
        {
            this.EvictResidentGrantPayload(spillDispatches[k].InvocationId);
        }

        for (int i = 0; i < startBatch.Count; i++)
        {
            if (isSpilled[i])
            {
                startBatch[i].Tcs.TrySetException(spillError);
            }
        }
    }

    private async Task ResolveConflictingExistingStartsAsync(
        List<PendingWorkflowStart> startBatch,
        SlotBatchFlushState state)
    {
        if (!state.StartsCommitted)
        {
            return;
        }

        for (int i = 0; i < state.StartCount; i++)
        {
            if (state.StartedTimes[i].HasValue || state.RejectedFull[i])
            {
                continue;
            }

            await this.CompleteExistingStartWaiterAsync(startBatch[i]);
        }
    }

    private async Task CompleteExistingStartWaiterAsync(PendingWorkflowStart entry)
    {
        try
        {
            var existing = await this.QueryExistingStartAsync(
                entry.Tenant,
                entry.Run,
                entry.OperationKey,
                CancellationToken.None)
                ?? throw new InvalidOperationException("advance_leases_v1 reported an existing start, but the workflow run was not found.");
            entry.Tcs.TrySetResult(existing);
        }
        catch (Exception queryError)
        {
            entry.Tcs.TrySetException(queryError);
        }
    }

    private static void PropagatePhase3TerminalError(
        List<PendingFusedTerminalStep> terminalBatch,
        SlotBatchFlushState state)
    {
        if (state.Phase3Error is not { } phase3Error)
        {
            return;
        }

        for (int j = 0; j < state.TermCount; j++)
        {
            if (!state.TermEvaluated[j] && !state.TermBusy[j])
            {
                terminalBatch[j].Tcs.TrySetException(phase3Error);
            }
        }
    }

    /// <summary>
    /// Sends a finish again, alone, after another session held its run. The finish keeps its decision, its state and its
    /// direct place, and its waiter gets a result only when the store applies it or finds its claim stale.
    /// </summary>
    private void RetryBusyTerminal(PendingFusedTerminalStep item)
    {
        item.BusyPending = true;
        item.BusyAttempts++;
        Interlocked.Increment(ref this.busyRetryCount);
        this.TrackDetached(this.RetryBusyTerminalCoreAsync(item));
    }

    private async Task RetryBusyTerminalCoreAsync(PendingFusedTerminalStep item)
    {
        if (!await this.AwaitBusyRetryAsync(item.BusyAttempts))
        {
            item.BusyPending = false;
            item.Tcs.TrySetCanceled(this.LifetimeToken);
            return;
        }

        try
        {
            await this.FlushWorkflowPoolSlotBatchAsync([item], []);
        }
        catch (Exception error)
        {
            if (!item.BusyPending)
            {
                item.Tcs.TrySetException(error);
            }
        }
    }

    private static void CompleteStartedWaiter(PendingWorkflowStart entry, Guid runId, DateTimeOffset startedAt) =>
        entry.Tcs.TrySetResult(entry.Continuation.Started(entry.Tenant, entry.Run, runId, startedAt));
}
