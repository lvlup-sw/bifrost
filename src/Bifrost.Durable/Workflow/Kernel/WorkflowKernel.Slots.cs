// =============================================================================
// <copyright file="WorkflowKernel.Slots.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

internal abstract partial class WorkflowKernel<TPayload, TSnapshot> : WorkflowKernel
    where TPayload : class
    where TSnapshot : class
{
    private int maxObservedDirectSlots;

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
            await Task.Yield();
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
                if (count > seen)
                {
                    dynamicPrevious = Math.Max(dynamicPrevious, count);
                }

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

    private async ValueTask PaceInProcessStartTargetAsync()
    {
        int waitCapUs = this.InProcessStartTargetWaitMicroseconds;
        int target = StartTarget(Volatile.Read(ref this.lastStartBatchCount));
        if (waitCapUs <= 0 || target <= 1 || this.IsActiveAndQueuedBelowRoundMinimum())
        {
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
            await Task.Yield();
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

    private bool HasQueuedHandoffs()
    {
        lock (this.fusedHandoffGate)
        {
            int queued = this.ordinaryHandoffQueue.Count + this.recoveryHandoffQueue.Count;
            return queued > 0 && queued < MaxGroupCommitBatchSize;
        }
    }

    private void EnsureSlotRoundLocked()
    {
        int roundMinimum = this.EffectiveRoundCouplingMinimumStarts;
        if (roundMinimum > 0 && this.workflowStartQueue.Count >= roundMinimum)
        {
            var current = Volatile.Read(ref this.slotRound);
            if (current is null || current.Task.IsCompleted)
            {
                Volatile.Write(ref this.slotRound, new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously));
            }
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
        await using var conn = await this.DataSource.OpenConnectionAsync(cancellationToken);
        await using var cmd = new NpgsqlCommand(StartCarriedCallSql, conn);
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = tenant });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = run.WorkflowName });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = run.WorkflowVersion });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = run.Scope });
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = runId });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = run.DeploymentId });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = run.GraphDigest });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = continuation.NextNode });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = continuation.StateJson });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = continuation.LoopsJson });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = operationKey ?? string.Empty });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = Guid.CreateVersion7().ToString("N") });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = continuation.StagedJson });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = this.PrefixGenerationScope ? string.Empty : continuation.RunOriginJson ?? string.Empty });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = this.ServiceSchema });
        cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = this.DefaultPool });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.PendingLimits.Pool });
        cmd.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.PendingLimits.PerTenant });
        cmd.Parameters.Add(new NpgsqlParameter<Guid> { NpgsqlDbType = NpgsqlDbType.Uuid, TypedValue = carrier.Request.InvocationId });
        cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Jsonb, Value = carrier.Json });
        int code;
        DateTimeOffset? startedAt = null;
        await using (var call = await this.EnterFenceAsync(cancellationToken, tenant, run.Scope))
        await using (var fenced = await call.ReadFunctionAsync(cmd, cancellationToken))
        {
            if (!await fenced.Reader.ReadAsync(cancellationToken))
            {
                throw new InvalidOperationException("start_carried_v1 returned no row.");
            }

            code = fenced.Reader.GetInt32(0);
            if (code == ResultApplied)
            {
                startedAt = await fenced.Reader.GetFieldValueAsync<DateTimeOffset>(1, cancellationToken);
            }
        }

        if (startedAt is { } at)
        {
            this.ObserveDatabaseTime(at);
            this.RememberStart(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, started: true);
            return continuation.Started(tenant, run, runId, at);
        }

        return code switch
        {
            ResultCarrierPoolMismatch or ResultCarrierPendingOverloaded => throw new QueueFullException(this.DefaultPool, tenant),
            (short)WaitInputCode.Conflict => (await this.QueryWorkflowStateAsync(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, cancellationToken))!,
            _ => throw new InvalidOperationException($"start_carried_v1 refused the start with code {code}."),
        };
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
        string? cursor = this.OrdinaryTenantCursor;
        bool useCursorPass = cursor is not null && this.workflowStartQueue.Count > directBudget && directBudget > 0;
        if (useCursorPass)
        {
            bool hasOtherTenant = false;
            foreach (var queued in this.workflowStartQueue)
            {
                if (queued.Continuation.AdmissionDeadline.HasValue)
                {
                    useCursorPass = false;
                    break;
                }

                if (!hasOtherTenant && !string.Equals(queued.Tenant, cursor, StringComparison.Ordinal))
                {
                    hasOtherTenant = true;
                }
            }

            if (!hasOtherTenant)
            {
                useCursorPass = false;
            }
        }

        int directChosen = 0;
        if (useCursorPass)
        {
            int count = this.workflowStartQueue.Count;
            for (int idx = 0; idx < count; idx++)
            {
                var candidate = this.workflowStartQueue.Dequeue();
                if (candidate.CancellationToken.IsCancellationRequested)
                {
                    Interlocked.Decrement(ref this.laneDepth);
                    candidate.Tcs.TrySetCanceled(candidate.CancellationToken);
                    continue;
                }

                if (startBatch.Count >= MaxGroupCommitBatchSize || string.CompareOrdinal(candidate.Tenant, cursor) <= 0)
                {
                    deferredStarts.Add(candidate);
                    continue;
                }

                bool needsDirect = NeedsDirectPoolSlot(candidate.Continuation);
                if (needsDirect && directChosen >= directBudget)
                {
                    deferredStarts.Add(candidate);
                    continue;
                }

                var key = (
                    candidate.Tenant,
                    prefixGenScope ? candidate.Run.WorkflowName : string.Empty,
                    prefixGenScope ? candidate.Run.WorkflowVersion : 0,
                    candidate.Run.Scope);
                if (seenKeys.Add(key))
                {
                    startBatch.Add(candidate);
                    if (needsDirect)
                    {
                        directChosen++;
                    }
                }
                else
                {
                    deferredStarts.Add(candidate);
                }
            }

            for (int i = 0; i < deferredStarts.Count; i++)
            {
                this.workflowStartQueue.Enqueue(deferredStarts[i]);
            }

            deferredStarts.Clear();
        }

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
            var key = (
                candidateStart.Tenant,
                prefixGenScope ? candidateStart.Run.WorkflowName : string.Empty,
                prefixGenScope ? candidateStart.Run.WorkflowVersion : 0,
                candidateStart.Run.Scope);
            if (seenKeys.Add(key))
            {
                startBatch.Add(candidateStart);
                if (needsDirect)
                {
                    directChosen++;
                }
            }
            else
            {
                deferredStarts.Add(candidateStart);
            }
        }

        for (int i = 0; i < deferredStarts.Count; i++)
        {
            this.workflowStartQueue.Enqueue(deferredStarts[i]);
        }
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

        try
        {
            while (true)
            {
                bool allowOverflowFallback = false;
                bool waitForPoolSlot = false;
                lock (this.workflowPoolSlotGate)
                {
                    while (this.workflowStartQueue.TryPeek(out var canceledHead) && canceledHead.CancellationToken.IsCancellationRequested)
                    {
                        _ = this.workflowStartQueue.Dequeue();
                        Interlocked.Decrement(ref this.laneDepth);
                        canceledHead.Tcs.TrySetCanceled(canceledHead.CancellationToken);
                    }

                    if (this.ordinaryTerminalQueue.Count == 0 &&
                        this.recoveryTerminalQueue.Count == 0 &&
                        this.workflowStartQueue.Count == 0)
                    {
                        this.workflowPoolSlotActive = false;
                        return;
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
                }

                if (waitForPoolSlot)
                {
                    this.CompleteSlotRound();
                    long baselineCompleted = this.WorkerPool.CompletedCount;
                    long stallSinceTicks = Stopwatch.GetTimestamp();
                    while (this.WorkerPool.AvailableDirectSlots == 0 && !this.WorkerPool.HasOverflowPendingWork)
                    {
                        Task wakeTask;
                        lock (this.workflowPoolSlotGate)
                        {
                            while (this.workflowStartQueue.TryPeek(out var canceledHead) && canceledHead.CancellationToken.IsCancellationRequested)
                            {
                                _ = this.workflowStartQueue.Dequeue();
                                Interlocked.Decrement(ref this.laneDepth);
                                canceledHead.Tcs.TrySetCanceled(canceledHead.CancellationToken);
                            }

                            if (this.ordinaryTerminalQueue.Count > 0 ||
                                this.recoveryTerminalQueue.Count > 0 ||
                                this.workflowStartQueue.Count == 0 ||
                                (this.workflowStartQueue.TryPeek(out var head) && !NeedsDirectPoolSlot(head.Continuation)))
                            {
                                break;
                            }

                            if (this.workflowPoolSlotWake is null || this.workflowPoolSlotWake.Task.IsCompleted)
                            {
                                this.workflowPoolSlotWake = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                            }

                            wakeTask = this.workflowPoolSlotWake.Task;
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
                            allowOverflowFallback = true;
                            break;
                        }
                    }
                }

                await this.PaceAdaptiveLaneAsync(
                    Volatile.Read(ref this.lastSlotLaneBatchCount),
                    SampleSlotLane);
                await this.PaceInProcessStartTargetAsync();

                if (!this.IsActiveAndQueuedBelowRoundCoupling() && this.HasSlotRoomForHandoffRound())
                {
                    Task? inFlightHandoff = Volatile.Read(ref this.handoffRound)?.Task;
                    if (inFlightHandoff is { IsCompleted: false })
                    {
                        using (var handoffDelayCts = new CancellationTokenSource())
                        {
                            Task completedHandoff = await Task.WhenAny(inFlightHandoff, Task.Delay(LaneRoundCapMilliseconds, handoffDelayCts.Token));
                            if (ReferenceEquals(completedHandoff, inFlightHandoff))
                            {
                                await handoffDelayCts.CancelAsync();
                            }
                        }

                        if (!this.IsActiveAndQueuedBelowRoundMinimum() && this.HasSlotRoomForHandoffRound())
                        {
                            await this.PaceAdaptiveLaneAsync(
                                Volatile.Read(ref this.lastSlotLaneBatchCount),
                                SampleSlotLane);
                        }
                    }
                }

                terminalBatch.Clear();
                deferredOrdTerminals.Clear();
                deferredRecTerminals.Clear();
                startBatch.Clear();
                deferredStarts.Clear();
                seenKeys.Clear();

                bool prefixGenScope = this.PrefixGenerationScope;
                lock (this.workflowPoolSlotGate)
                {
                    var (ordTermTaken, _) = SelectDualClassBatch(
                        this.ordinaryTerminalQueue,
                        this.recoveryTerminalQueue,
                        terminalBatch,
                        deferredOrdTerminals,
                        deferredRecTerminals,
                        seenKeys,
                        nextTerm => (
                            nextTerm.CurrentGrant.Tenant,
                            prefixGenScope ? nextTerm.Run.WorkflowName : string.Empty,
                            prefixGenScope ? nextTerm.Run.WorkflowVersion : 0,
                            nextTerm.Run.Scope));

                    int transferableSlots = 0;
                    for (int i = 0; i < terminalBatch.Count; i++)
                    {
                        if (terminalBatch[i].RootGrant.DirectSingleSlotRunToken is not null)
                        {
                            transferableSlots++;
                        }
                    }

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

                    if (startBatch.Count > 0)
                    {
                        this.OrdinaryTenantCursor = startBatch[startBatch.Count - 1].Tenant;
                    }
                    else if (ordTermTaken > 0)
                    {
                        for (int i = terminalBatch.Count - 1; i >= 0; i--)
                        {
                            if (terminalBatch[i].CurrentGrant.RecoveredAttempt == 0)
                            {
                                this.OrdinaryTenantCursor = terminalBatch[i].CurrentGrant.Tenant;
                                break;
                            }
                        }
                    }

                    int remainingTotal = this.ordinaryTerminalQueue.Count + this.recoveryTerminalQueue.Count + this.workflowStartQueue.Count;
                    int totalTaken = terminalBatch.Count + startBatch.Count;
                    Interlocked.Add(ref this.laneDepth, -totalTaken);

                    if (totalTaken == 0)
                    {
                        if (remainingTotal == 0)
                        {
                            this.workflowPoolSlotActive = false;
                            return;
                        }

                        continue;
                    }

                    int roundMinimum = this.EffectiveRoundCouplingMinimumStarts;
                    if (roundMinimum > 0 && startBatch.Count >= roundMinimum)
                    {
                        var current = Volatile.Read(ref this.slotRound);
                        if (current is null || current.Task.IsCompleted)
                        {
                            Volatile.Write(ref this.slotRound, new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously));
                        }
                    }
                    else
                    {
                        this.CompleteSlotRound();
                    }
                }

                Volatile.Write(ref this.lastSlotLaneBatchCount, terminalBatch.Count + startBatch.Count);
                if (startBatch.Count > 0)
                {
                    Volatile.Write(ref this.lastStartBatchCount, startBatch.Count);
                }

                try
                {
                    await this.FlushWorkflowPoolSlotBatchAsync(terminalBatch, startBatch);
                }
                catch (Exception error)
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
                finally
                {
                    this.CompleteSlotRound();
                }
            }
        }
        finally
        {
            this.CompleteSlotRound();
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
        parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ords });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = wfNames });
        parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = wfVers });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
        parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = expectedGens });
        parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = expectedRevs });
        parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = workIds });
        parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = prevLeaseIds });
        if (prevResults is not null)
        {
            parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = prevResults });
        }

        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = statusTexts });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = stateJsons });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = loopsJsons });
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
        parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = ords });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = wfNames });
        parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = wfVers });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
        parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = runIds });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = depIds });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = digests });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = statusTexts });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = nextNodes });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = stateJsons });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = loopsJsons });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = opKeys });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = effectScopes });
        parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = stagedJsons });
        parameters.Add(new NpgsqlParameter<bool[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Boolean, TypedValue = canDirect });
        parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = step1InvIds });
        parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = step1WorkIds });
        parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = step1LeaseIds });
        parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = this.DefaultPool });
        parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.PendingLimits.Pool });
        parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.PendingLimits.PerTenant });
        parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.AllocationLimits.Pool });
        parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.AllocationLimits.PerTenant });
        parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = this.StepLeaseDuration });
        parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = maxDirectLeaseCount });
        parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = this.QueueDeniedStarts });
        parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = this.ServiceSchema });
        parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = (object?)originJsons ?? DBNull.Value });
        parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = this.VirtualPolicy });
        parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = this.PrefixGenerationScope });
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
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = invocationIds });
        cmd.CommandText = sideRecords is not null && sideRecords.TryAddParameters(cmd.Parameters, indexes)
            ? FinishCarriersWithSideRecordsCallSql
            : FinishCarriersCallSql;
        await using var call = await this.EnterFenceAsync(CancellationToken.None, pickedTenants, pickedScopes);
        var (tx, held) = await LockCarriersAsync(cmd, FinishCarriersInvocationsIndex, skipHeld);
        await using var carrierTransaction = tx;
        if (held.Count > 0)
        {
            await tx.RollbackAsync();
            await call.NoMutationAsync();
            List<int> free = [];
            foreach (int index in indexes)
            {
                if (held.Contains(index))
                {
                    busy[index] = true;
                }
                else
                {
                    free.Add(index);
                }
            }

            if (free.Count > 0)
            {
                await this.FinishCarriersAsync(
                    connection, terminalBatch, free, tenants, wfNames, wfVers, scopes, expectedGens, expectedRevs, workIds, prevLeaseIds,
                    prevResults, statusTexts, stateJsons, loopsJsons, applied, busy, sideRecords, skipHeld);
            }

            return;
        }

        var stagedApplied = new List<int>(indexes.Count);
        await using (var fenced = await call.ReadFunctionAsync(cmd, CancellationToken.None))
        {
            while (await fenced.Reader.ReadAsync(CancellationToken.None))
            {
                stagedApplied.Add(fenced.Reader.GetInt32(0));
            }
        }

        await ApplySettledKernelAttemptsAsync(connection, tx, terminalBatch, stagedApplied);
        await tx.CommitAsync();
        await call.CommittedAsync();
        for (int i = 0; i < stagedApplied.Count; i++)
        {
            applied[stagedApplied[i]] = true;
        }
    }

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

        var tenants = new string[count];
        var wfNames = new string[count];
        var wfVers = new int[count];
        var scopes = new string[count];
        var expectedGens = new long[count];
        var settledRevs = new int[count];
        var workIds = new Guid[count];
        var attempts = new int[count];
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
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = wfNames });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = wfVers });
        cmd.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
        cmd.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = expectedGens });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = settledRevs });
        cmd.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = workIds });
        cmd.Parameters.Add(new NpgsqlParameter<int[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, TypedValue = attempts });
        await cmd.ExecuteNonQueryAsync(CancellationToken.None);
    }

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
        int termCount = terminalBatch.Count;
        int startCount = startBatch.Count;

        if (termCount > 1)
        {
            terminalBatch.Sort(static (a, b) => CompareRunKeys(
                a.CurrentGrant.Tenant,
                a.Run.WorkflowName,
                a.Run.WorkflowVersion,
                a.Run.Scope,
                b.CurrentGrant.Tenant,
                b.Run.WorkflowName,
                b.Run.WorkflowVersion,
                b.Run.Scope));
        }

        var termOrds = termCount > 0 ? new int[termCount] : [];
        var termTenants = termCount > 0 ? new string[termCount] : [];
        var termWfNames = termCount > 0 ? new string[termCount] : [];
        var termWfVers = termCount > 0 ? new int[termCount] : [];
        var termScopes = termCount > 0 ? new string[termCount] : [];
        var termExpectedGens = termCount > 0 ? new long[termCount] : [];
        var termExpectedRevs = termCount > 0 ? new int[termCount] : [];
        var termCarrierWorkIds = termCount > 0 ? new Guid[termCount] : [];
        var termPrevLeaseIds = termCount > 0 ? new Guid[termCount] : [];
        var termPrevResults = termCount > 0 ? new string[termCount] : [];
        var termStatusTexts = termCount > 0 ? new string[termCount] : [];
        var termStateJsons = termCount > 0 ? new string[termCount] : [];
        var termLoopsJsons = termCount > 0 ? new string[termCount] : [];
        var termApplied = termCount > 0 ? new bool[termCount] : [];
        var termEvaluated = termCount > 0 ? new bool[termCount] : [];
        var termBusy = termCount > 0 ? new bool[termCount] : [];
        KernelSideArrays? sideRecords = null;
        List<int>? carrierTerminals = null;
        List<int>? kernelTerminals = null;
        int transferableTerminalCount = 0;

        for (int j = 0; j < termCount; j++)
        {
            var entry = terminalBatch[j];
            entry.BusyPending = false;
            if (entry.Continuation.SideRecords is { Count: > 0 } entrySideRecords)
            {
                (sideRecords ??= new KernelSideArrays()).Add(j, entrySideRecords);
            }

            termOrds[j] = j;
            termTenants[j] = entry.CurrentGrant.Tenant;
            termWfNames[j] = entry.Run.WorkflowName;
            termWfVers[j] = entry.Run.WorkflowVersion;
            termScopes[j] = entry.Run.Scope;
            termExpectedGens[j] = entry.Run.Generation;
            termExpectedRevs[j] = entry.Continuation.ExpectedRunRevision;
            termCarrierWorkIds[j] = entry.CurrentGrant.WorkId;
            termPrevLeaseIds[j] = entry.CurrentLease.LeaseId;
            termPrevResults[j] = entry.PreviousResultReference;
            termStatusTexts[j] = entry.Continuation.Status;
            termStateJsons[j] = entry.Continuation.StateJson;
            termLoopsJsons[j] = entry.Continuation.LoopsJson;
            if (entry.RootGrant.DirectSingleSlotRunToken is not null)
            {
                transferableTerminalCount++;
            }

            if (entry.CurrentGrant.KernelLease)
            {
                kernelTerminals?.Add(j);
            }
            else
            {
                if (carrierTerminals is null)
                {
                    carrierTerminals = new List<int>(termCount);
                    kernelTerminals = new List<int>(termCount);
                    for (int earlier = 0; earlier < j; earlier++)
                    {
                        kernelTerminals.Add(earlier);
                    }
                }

                carrierTerminals.Add(j);
            }
        }

        var ords = startCount > 0 ? new int[startCount] : [];
        var tenants = startCount > 0 ? new string[startCount] : [];
        var wfNames = startCount > 0 ? new string[startCount] : [];
        var wfVers = startCount > 0 ? new int[startCount] : [];
        var scopes = startCount > 0 ? new string[startCount] : [];
        var runIds = startCount > 0 ? new Guid[startCount] : [];
        var depIds = startCount > 0 ? new string[startCount] : [];
        var digests = startCount > 0 ? new string[startCount] : [];
        var statusTexts = startCount > 0 ? new string[startCount] : [];
        var nextNodes = startCount > 0 ? new string[startCount] : [];
        var stateJsons = startCount > 0 ? new string[startCount] : [];
        var loopsJsons = startCount > 0 ? new string[startCount] : [];
        var opKeys = startCount > 0 ? new string[startCount] : [];
        var effectScopes = startCount > 0 ? new string[startCount] : [];
        var stagedJsons = startCount > 0 ? new string[startCount] : [];
        var canDirect = startCount > 0 ? new bool[startCount] : [];
        var step1InvIds = startCount > 0 ? new Guid[startCount] : [];
        var step1WorkIds = startCount > 0 ? new Guid[startCount] : [];
        var step1LeaseIds = startCount > 0 ? new Guid[startCount] : [];
        var step1HydratedPayloads = startCount > 0 ? new TPayload?[startCount] : [];
        var startedTimes = startCount > 0 ? new DateTimeOffset?[startCount] : [];
        var leasedTimes = startCount > 0 ? new DateTimeOffset?[startCount] : [];
        var rejectedFull = startCount > 0 ? new bool[startCount] : [];
        var originJsons = !this.PrefixGenerationScope && startCount > 0 ? new string[startCount] : null;

        int directCandidateCount = 0;

        for (int i = 0; i < startCount; i++)
        {
            var entry = startBatch[i];
            ords[i] = i;
            tenants[i] = entry.Tenant;
            wfNames[i] = entry.Run.WorkflowName;
            wfVers[i] = entry.Run.WorkflowVersion;
            scopes[i] = entry.Run.Scope;
            runIds[i] = entry.Continuation.DeterministicRunId ?? FastUuidV7.Create();
            depIds[i] = entry.Run.DeploymentId;
            digests[i] = entry.Run.GraphDigest;
            statusTexts[i] = entry.Continuation.Status;
            nextNodes[i] = entry.Continuation.NextNode ?? string.Empty;
            stateJsons[i] = entry.Continuation.StateJson;
            loopsJsons[i] = entry.Continuation.LoopsJson;
            opKeys[i] = entry.OperationKey ?? string.Empty;
            if (originJsons is not null)
            {
                originJsons[i] = entry.Continuation.RunOriginJson ?? string.Empty;
            }

            Guid invId = entry.Continuation.PreparedInvocationId ?? FastUuidV7.Create();
            step1InvIds[i] = invId;
            Guid effectId = FastUuidV7.CreateWithHex(out string effectScope);
            effectScopes[i] = effectScope;
            if (entry.Continuation.HasDispatch && entry.Continuation.NextNode is not null)
            {
                stagedJsons[i] = entry.Continuation.StagedJson;
                if (!this.AdmitThroughAllocatorOnly && entry.Continuation.CanDirect)
                {
                    canDirect[i] = true;
                    directCandidateCount++;
                    step1WorkIds[i] = FastUuidV7.Create();
                    step1LeaseIds[i] = Guid.CreateVersion7();
                    step1HydratedPayloads[i] = entry.Continuation.CreatePayload(entry.Run, 1, invId, effectId, effectScope);
                    continue;
                }
            }
            else
            {
                stagedJsons[i] = entry.Continuation.StagedJson;
            }

            canDirect[i] = false;
            step1WorkIds[i] = Guid.Empty;
            step1LeaseIds[i] = Guid.Empty;
        }

        object? preReservedRunToken = null;
        int preReservedSlots = directCandidateCount > 0
            ? this.WorkerPool.TryReserveDirectSlots(directCandidateCount, out preReservedRunToken)
            : 0;
        int maxDirectLeaseCount = this.AdmitThroughAllocatorOnly || this.WorkerPool.AvailableDirectSlots < 0
            ? 0
            : Math.Min(directCandidateCount, preReservedSlots + transferableTerminalCount);

        int preReservedUsed = 0;
        bool startsCommitted = false;
        List<RecoveredStep>? claimedFromQueue = null;
        object? extraQueuedRunToken = null;
        int extraQueuedReserved = 0;
        int extraQueuedUsed = 0;
        bool committedDelivered = false;
        bool[]? isSpilled = null;
        int spilledCount = 0;
        Exception? phase3Error = null;

        async ValueTask DeliverCommittedTransitionsAsync()
        {
            if (committedDelivered)
            {
                return;
            }

            committedDelivered = true;

            int transferCursor = 0;
            var terminalSlotTransferred = termCount > 0 ? new bool[termCount] : [];
            int totalDirectToDispatch = (startsCommitted ? directCandidateCount : 0) + (claimedFromQueue?.Count ?? 0);
            var directGrants = totalDirectToDispatch > 0 ? new (object Token, AllocatedWorkGrant Grant)[totalDirectToDispatch] : [];
            int directGrantCount = 0;

            object? AcquireDispatchToken()
            {
                if (preReservedUsed < preReservedSlots && preReservedRunToken is not null)
                {
                    preReservedUsed++;
                    return preReservedRunToken;
                }

                while (transferCursor < termCount)
                {
                    if (termApplied[transferCursor] &&
                        terminalBatch[transferCursor].RootGrant.DirectSingleSlotRunToken is { } candToken)
                    {
                        terminalSlotTransferred[transferCursor] = true;
                        transferCursor++;
                        this.WorkerPool.RecordDirectCompletionTransferringSlot(candToken);
                        return candToken;
                    }

                    transferCursor++;
                }

                if (extraQueuedUsed < extraQueuedReserved && extraQueuedRunToken is not null)
                {
                    extraQueuedUsed++;
                    return extraQueuedRunToken;
                }

                return this.WorkerPool.TryAcquireAlreadyLeasedDirectSlot(out var extraToken) ? extraToken : null;
            }

            if (startsCommitted)
            {
                DateTimeOffset? earliestPureFusedStart = null;
                for (int i = 0; i < startCount; i++)
                {
                    var entry = startBatch[i];
                    if (rejectedFull[i])
                    {
                        continue;
                    }

                    this.RememberStart(entry.Tenant, entry.Run.WorkflowName, entry.Run.WorkflowVersion, entry.Run.Scope, startedTimes[i].HasValue);
                    if (!startedTimes[i].HasValue)
                    {
                        continue;
                    }

                    DateTimeOffset startedAt = startedTimes[i]!.Value;
                    if (!earliestPureFusedStart.HasValue || startedAt < earliestPureFusedStart.Value)
                    {
                        earliestPureFusedStart = startedAt;
                    }

                    if (leasedTimes[i] is { } admittedAt)
                    {
                        object? dispatchToken = AcquireDispatchToken();
                        if (dispatchToken is not null)
                        {
                            var lease = new AllocationLease(
                                step1WorkIds[i],
                                step1LeaseIds[i],
                                admittedAt + this.StepLeaseDuration,
                                this.GetCachedCarrierStubPayload(wfNames[i], wfVers[i]));
                            var grant = new AllocatedWorkGrant(
                                tenants[i],
                                step1InvIds[i],
                                step1WorkIds[i],
                                admittedAt,
                                lease)
                            {
                                ResidentPayload = step1HydratedPayloads[i],
                                KernelLease = true,
                            };
                            directGrants[directGrantCount++] = (dispatchToken, grant);
                        }
                    }
                    else if ((!this.QueueDeniedStarts || !canDirect[i]) && entry.Continuation.HasDispatch && entry.Continuation.NextNode is not null)
                    {
                        (isSpilled ??= new bool[startCount])[i] = true;
                        spilledCount++;
                    }
                }

                if (spilledCount > 0)
                {
                    this.RecordNonFusedCheckpointWrite();
                }
                else if (earliestPureFusedStart is { } firstFused)
                {
                    this.RecordPureFusedStartTimestamp(firstFused);
                }
            }

            if (claimedFromQueue is { Count: > 0 })
            {
                for (int q = 0; q < claimedFromQueue.Count; q++)
                {
                    var qStep = claimedFromQueue[q];
                    object? dispatchToken = AcquireDispatchToken();
                    if (dispatchToken is not null)
                    {
                        qStep.Grant.ResidentPayload = this.HydrateQueuedGrant(qStep);
                        directGrants[directGrantCount++] = (dispatchToken, qStep.Grant);
                    }
                }
            }

            for (int j = 0; j < termCount; j++)
            {
                var termEntry = terminalBatch[j];
                if (termApplied[j])
                {
                    if (!terminalSlotTransferred[j])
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
                }
                else if (termBusy[j])
                {
                    this.RetryBusyTerminal(termEntry);
                }
                else if (termEvaluated[j])
                {
                    termEntry.Tcs.TrySetResult(false);
                }
            }

            if (startsCommitted)
            {
                for (int i = 0; i < startCount; i++)
                {
                    var entry = startBatch[i];
                    if (rejectedFull[i])
                    {
                        entry.Tcs.TrySetException(new QueueFullException(this.DefaultPool, entry.Tenant));
                        continue;
                    }

                    if (startedTimes[i] is { } committedAt && !(isSpilled is not null && isSpilled[i]))
                    {
                        if (!entry.Continuation.HasDispatch && entry.Continuation.IsSettled)
                        {
                            this.PulseAttachWaiters(entry.Tenant, entry.Run.WorkflowName, entry.Run.WorkflowVersion, entry.Run.Scope);
                        }
                        else if (entry.Continuation.WakeAtUtc is { } wakeAt)
                        {
                            this.RecordTimedWaitParked();
                            this.OnTimedWaitScheduled(this.DefaultPool, wakeAt);
                        }

                        CompleteStartedWaiter(entry, runIds[i], committedAt);
                    }
                }
            }

            int unusedExtra = extraQueuedReserved - extraQueuedUsed;
            extraQueuedUsed = extraQueuedReserved;
            if (unusedExtra > 0 && extraQueuedRunToken is not null)
            {
                this.WorkerPool.ReleaseReservedDirectSlots(extraQueuedRunToken, unusedExtra);
            }

            int unusedPreReserved = preReservedSlots - preReservedUsed;
            preReservedUsed = preReservedSlots;
            if (unusedPreReserved > 0 && preReservedRunToken is not null)
            {
                this.WorkerPool.ReleaseReservedDirectSlots(preReservedRunToken, unusedPreReserved);
            }

            for (int g = 0; g < directGrantCount; g++)
            {
                var (dispatchToken, grant) = directGrants[g];
                if (!this.WorkerPool.TryDispatchReservedDirectGrant(dispatchToken, grant) && grant.KernelLease)
                {
                    await this.ReleaseUnusedKernelLeaseAsync(grant);
                }
            }
        }

        try
        {
            var (connection, rented) = await this.OpenWorkflowBatchConnectionAsync();
            bool connectionReturned = false;
            try
            {
                if (carrierTerminals is { Count: > 0 })
                {
                    await this.FinishCarriersAsync(
                        connection,
                        terminalBatch,
                        carrierTerminals,
                        termTenants,
                        termWfNames,
                        termWfVers,
                        termScopes,
                        termExpectedGens,
                        termExpectedRevs,
                        termCarrierWorkIds,
                        termPrevLeaseIds,
                        termPrevResults,
                        termStatusTexts,
                        termStateJsons,
                        termLoopsJsons,
                        termApplied,
                        termBusy,
                        sideRecords,
                        this.LanesSkipHeldRuns);
                    for (int c = 0; c < carrierTerminals.Count; c++)
                    {
                        termEvaluated[carrierTerminals[c]] = true;
                    }
                }

                bool allKernel = kernelTerminals is null;
                int kernelCount = allKernel ? termCount : kernelTerminals!.Count;
                int kernelTermApplied = 0;
                int directAdmittedStarts = 0;

                if (kernelCount > 0 || startCount > 0)
                {
                    bool needsSettledAttemptTx = false;
                    for (int j = 0; j < termCount; j++)
                    {
                        if (terminalBatch[j].CurrentGrant.KernelLease && terminalBatch[j].SettledAttempt > 0)
                        {
                            needsSettledAttemptTx = true;
                            break;
                        }
                    }

                    HashSet<string>? targetBuckets = null;
                    if (this.IsBucketFencingActive)
                    {
                        targetBuckets = new HashSet<string>(kernelCount + startCount, StringComparer.Ordinal);
                        if (allKernel)
                        {
                            for (int j = 0; j < termCount; j++)
                            {
                                targetBuckets.Add(this.BucketIdFor(termTenants[j], termScopes[j]));
                            }
                        }
                        else
                        {
                            for (int j = 0; j < kernelTerminals!.Count; j++)
                            {
                                int idx = kernelTerminals[j];
                                targetBuckets.Add(this.BucketIdFor(termTenants[idx], termScopes[idx]));
                            }
                        }

                        for (int i = 0; i < startCount; i++)
                        {
                            targetBuckets.Add(this.BucketIdFor(tenants[i], scopes[i]));
                        }
                    }

                    var deadline = startCount == 1 ? startBatch[0].Continuation.AdmissionDeadline : null;
                    await using var call = await this.EnterFenceAsync(CancellationToken.None, targetBuckets);
                    await using NpgsqlTransaction? advanceTx = needsSettledAttemptTx || deadline.HasValue
                        ? await connection.BeginTransactionAsync(CancellationToken.None)
                        : null;

                    var accepted = new List<int>(kernelCount);
                    List<int>? held = null;
                    int queuedStarts = 0;
                    List<int>? appliedWithAttempts = needsSettledAttemptTx ? new List<int>(kernelCount) : null;
                    async Task ReadAdvanceLeasesAsync(NpgsqlDataReader reader)
                    {
                        while (await reader.ReadAsync(CancellationToken.None))
                        {
                            int ord = reader.GetInt32(1);
                            short resultKind = reader.GetInt16(0);
                            if (resultKind == SlotResultFinish)
                            {
                                accepted.Add(ord);
                                kernelTermApplied++;
                                if (appliedWithAttempts is not null && terminalBatch[ord].SettledAttempt > 0)
                                {
                                    appliedWithAttempts.Add(ord);
                                }

                                continue;
                            }

                            if (resultKind == SlotResultFinishBusy)
                            {
                                (held ??= []).Add(ord);
                                continue;
                            }

                            if (resultKind == SlotResultQueueFull)
                            {
                                rejectedFull[ord] = true;
                                continue;
                            }

                            if (!await reader.IsDBNullAsync(2, CancellationToken.None))
                            {
                                startedTimes[ord] = await reader.GetFieldValueAsync<DateTimeOffset>(2, CancellationToken.None);
                                this.ObserveDatabaseTime(startedTimes[ord]!.Value);
                            }

                            if (!await reader.IsDBNullAsync(3, CancellationToken.None))
                            {
                                leasedTimes[ord] = await reader.GetFieldValueAsync<DateTimeOffset>(3, CancellationToken.None);
                                directAdmittedStarts++;
                            }
                            else if (this.QueueDeniedStarts && canDirect[ord] && startedTimes[ord].HasValue && !deadline.HasValue)
                            {
                                queuedStarts++;
                            }
                        }
                    }

                    await using var cmd = advanceTx is null
                        ? new NpgsqlCommand { Connection = connection }
                        : new NpgsqlCommand { Connection = connection, Transaction = advanceTx };
                    PopulateTerminalBatchParameters(
                        cmd.Parameters,
                        allKernel ? termOrds : [.. kernelTerminals!],
                        allKernel ? termTenants : Pick(termTenants, kernelTerminals!),
                        allKernel ? termWfNames : Pick(termWfNames, kernelTerminals!),
                        allKernel ? termWfVers : Pick(termWfVers, kernelTerminals!),
                        allKernel ? termScopes : Pick(termScopes, kernelTerminals!),
                        allKernel ? termExpectedGens : Pick(termExpectedGens, kernelTerminals!),
                        allKernel ? termExpectedRevs : Pick(termExpectedRevs, kernelTerminals!),
                        allKernel ? termCarrierWorkIds : Pick(termCarrierWorkIds, kernelTerminals!),
                        allKernel ? termPrevLeaseIds : Pick(termPrevLeaseIds, kernelTerminals!),
                        prevResults: null,
                        allKernel ? termStatusTexts : Pick(termStatusTexts, kernelTerminals!),
                        allKernel ? termStateJsons : Pick(termStateJsons, kernelTerminals!),
                        allKernel ? termLoopsJsons : Pick(termLoopsJsons, kernelTerminals!));
                    this.PopulateStartBatchParameters(
                        cmd.Parameters,
                        ords,
                        tenants,
                        wfNames,
                        wfVers,
                        scopes,
                        runIds,
                        depIds,
                        digests,
                        statusTexts,
                        nextNodes,
                        stateJsons,
                        loopsJsons,
                        opKeys,
                        effectScopes,
                        stagedJsons,
                        canDirect,
                        step1InvIds,
                        step1WorkIds,
                        step1LeaseIds,
                        maxDirectLeaseCount,
                        originJsons);
                    cmd.CommandText = sideRecords is not null && sideRecords.TryAddParameters(cmd.Parameters, kernelTerminals)
                        ? AdvanceLeasesWithSideRecordsCallSql
                        : AdvanceLeasesCallSql;

                    await using (var fenced = await call.ReadFunctionAsync(cmd, CancellationToken.None))
                    {
                        await ReadAdvanceLeasesAsync(fenced.Reader);
                    }

                    if (advanceTx is not null)
                    {
                        if (appliedWithAttempts is { Count: > 0 })
                        {
                            await ApplySettledKernelAttemptsAsync(connection, advanceTx, terminalBatch, appliedWithAttempts);
                        }

                        if (deadline is { } admissionDeadline)
                        {
                            await using var check = new NpgsqlCommand("SELECT clock_timestamp() < $1", connection, advanceTx);
                            check.Parameters.AddWithValue(admissionDeadline.UtcDateTime);
                            if (await check.ExecuteScalarAsync() is not true)
                            {
                                throw new TimeoutException("Workflow admission deadline elapsed before commit.");
                            }

                            startBatch[0].CancellationToken.ThrowIfCancellationRequested();
                        }

                        await advanceTx.CommitAsync(CancellationToken.None);
                        await call.CommittedAsync();
                        if (deadline.HasValue && this.QueueDeniedStarts && canDirect[0] && startedTimes[0].HasValue && !leasedTimes[0].HasValue)
                        {
                            Interlocked.Increment(ref this.pendingQueuedStarts);
                        }
                    }

                    foreach (int ord in accepted)
                    {
                        termApplied[ord] = true;
                        termEvaluated[ord] = true;
                    }

                    if (held is not null)
                    {
                        foreach (int ord in held)
                        {
                            termBusy[ord] = true;
                        }
                    }

                    Interlocked.Add(ref this.pendingQueuedStarts, queuedStarts);

                    if (startCount > 0)
                    {
                        startsCommitted = true;
                    }

                    if (kernelTermApplied == kernelCount)
                    {
                        for (int j = 0; j < termCount; j++)
                        {
                            if (terminalBatch[j].CurrentGrant.KernelLease)
                            {
                                termEvaluated[j] = true;
                            }
                        }
                    }
                }

                if (kernelTermApplied < kernelCount)
                {
                    List<int>? retry = null;
                    for (int j = 0; j < termCount; j++)
                    {
                        if (!termApplied[j] && !termBusy[j] && terminalBatch[j].CurrentGrant.KernelLease)
                        {
                            (retry ??= []).Add(j);
                        }
                    }

                    if (retry is not null)
                    {
                        try
                        {
                            await this.FinishCarriersAsync(
                                connection,
                                terminalBatch,
                                retry,
                                termTenants,
                                termWfNames,
                                termWfVers,
                                termScopes,
                                termExpectedGens,
                                termExpectedRevs,
                                termCarrierWorkIds,
                                termPrevLeaseIds,
                                termPrevResults,
                                termStatusTexts,
                                termStateJsons,
                                termLoopsJsons,
                                termApplied,
                                termBusy,
                                sideRecords,
                                this.LanesSkipHeldRuns);
                            for (int r = 0; r < retry.Count; r++)
                            {
                                termEvaluated[retry[r]] = true;
                            }
                        }
                        catch (Exception error)
                        {
                            phase3Error = error;
                            connectionReturned = true;
                            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: true);
                        }
                    }
                }

                if (phase3Error is null &&
                    this.QueueDeniedStarts &&
                    !this.AdmitThroughAllocatorOnly &&
                    this.HasPotentialQueuedWaiters &&
                    this.WorkerPool.AvailableDirectSlots >= 0)
                {
                    int appliedTransferable = 0;
                    for (int j = 0; j < termCount; j++)
                    {
                        if (termApplied[j] && terminalBatch[j].RootGrant.DirectSingleSlotRunToken is not null)
                        {
                            appliedTransferable++;
                        }
                    }

                    int unusedHeld = Math.Max(0, (preReservedSlots + appliedTransferable) - directAdmittedStarts);
                    int additionalWanted = Math.Min(MaxGroupCommitBatchSize - unusedHeld, Math.Max(0, this.WorkerPool.AvailableDirectSlots));
                    if (additionalWanted > 0)
                    {
                        extraQueuedReserved = this.WorkerPool.TryReserveDirectSlots(additionalWanted, out extraQueuedRunToken);
                    }

                    int claimBudget = unusedHeld + extraQueuedReserved;
                    if (claimBudget > 0)
                    {
                        try
                        {
                            claimedFromQueue = await this.ClaimQueuedLeasesOnConnectionAsync(
                                connection,
                                this.DefaultPool,
                                this.PendingLimits,
                                this.AllocationLimits,
                                claimBudget,
                                CancellationToken.None);
                            this.RecordQueuedStartsClaimed(claimedFromQueue?.Count(static step => step.Attempt == 0) ?? 0);
                        }
                        catch (Exception)
                        {
                            if (extraQueuedReserved > 0 && extraQueuedRunToken is not null)
                            {
                                this.WorkerPool.ReleaseReservedDirectSlots(extraQueuedRunToken, extraQueuedReserved);
                            }

                            extraQueuedReserved = 0;
                            claimedFromQueue = null;
                            connectionReturned = true;
                            await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: true);
                        }
                    }
                }

                if (!connectionReturned)
                {
                    connectionReturned = true;
                    await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: false);
                }
            }
            catch (Exception)
            {
                if (!connectionReturned)
                {
                    connectionReturned = true;
                    await this.ReturnWorkflowBatchConnectionAsync(connection, rented, faulted: true);
                }

                throw;
            }

            await DeliverCommittedTransitionsAsync();

            if (spilledCount > 0 && isSpilled is not null)
            {
                var spillDispatches = new List<AllocationRequest>(spilledCount);
                var spillIndices = new int[spilledCount];
                int s = 0;
                try
                {
                    for (int i = 0; i < startCount; i++)
                    {
                        if (!isSpilled[i])
                        {
                            continue;
                        }

                        var entry = startBatch[i];
                        spillIndices[s++] = i;
                        spillDispatches.Add(entry.Continuation.BuildAllocation(entry.Tenant, entry.Run, 1, effectScopes[i]));
                    }

                    await this.WorkerPool.StartAndClaimOverflowAsync(spillDispatches, this.PendingLimits, CancellationToken.None);
                    for (int k = 0; k < spillIndices.Length; k++)
                    {
                        int idx = spillIndices[k];
                        CompleteStartedWaiter(startBatch[idx], runIds[idx], startedTimes[idx]!.Value);
                    }
                }
                catch (Exception spillError)
                {
                    for (int k = 0; k < spillDispatches.Count; k++)
                    {
                        this.EvictResidentGrantPayload(spillDispatches[k].InvocationId);
                    }

                    for (int i = 0; i < startCount; i++)
                    {
                        if (isSpilled[i])
                        {
                            startBatch[i].Tcs.TrySetException(spillError);
                        }
                    }
                }
            }

            if (startsCommitted)
            {
                for (int i = 0; i < startCount; i++)
                {
                    if (!startedTimes[i].HasValue && !rejectedFull[i])
                    {
                        var entry = startBatch[i];
                        try
                        {
                            var existing = await this.QueryExistingStartAsync(
                                entry.Tenant,
                                entry.Run,
                                entry.OperationKey,
                                CancellationToken.None);
                            entry.Tcs.TrySetResult(existing!);
                        }
                        catch (Exception queryError)
                        {
                            entry.Tcs.TrySetException(queryError);
                        }
                    }
                }
            }

            if (phase3Error is not null)
            {
                for (int j = 0; j < termCount; j++)
                {
                    if (!termEvaluated[j] && !termBusy[j])
                    {
                        terminalBatch[j].Tcs.TrySetException(phase3Error);
                    }
                }
            }
        }
        finally
        {
            await DeliverCommittedTransitionsAsync();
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
        this.TrackDetached(RetryAsync());

        async Task RetryAsync()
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
    }

    private static void CompleteStartedWaiter(PendingWorkflowStart entry, Guid runId, DateTimeOffset startedAt) =>
        entry.Tcs.TrySetResult(entry.Continuation.Started(entry.Tenant, entry.Run, runId, startedAt));
}
