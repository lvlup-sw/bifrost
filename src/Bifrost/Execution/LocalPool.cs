using System.Numerics;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading.Tasks.Sources;

using Bifrost.Buffers;
using Bifrost.Collections;
using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Services;
using Bifrost.Transport;

namespace Bifrost.Execution;

/// <summary>
/// Lock-protected local execution pool using mode-discriminated backing buffers (FIFO ring, min-heap,
/// small-stripe, bucketed stripe, concurrent page tables, and live worker-reuse windows) whose active
/// fields are non-null whenever their governing mode/count invariant holds under the pool gate.
/// </summary>
internal sealed partial class LocalPool(int perTenantConcurrency, LocalPoolLimits limits, TimeProvider clock, RelaxedDispatchTopology? topology, PoolOrdering ordering,
    Lock sharedGate, IReadOnlyDictionary<VersionedKey, LocalDependency> dependencies, IAttemptStepMemoizer? stepMemoizer = null) : IAsyncDisposable
{
    private const int MaxRecycledWaiters = 256;

    private readonly LocalWorkHistory? history = limits.TerminalHistoryCapacity > 0 ? new(limits.TerminalHistoryCapacity) : null;
    private readonly Dictionary<Guid, Action>? queuedStops = limits.TerminalHistoryCapacity > 0 ? [] : null;
    private readonly Lock gate = sharedGate;
    private readonly Dictionary<string, TenantQueue> tenants = new(StringComparer.Ordinal);
    private readonly LinkedList<TenantQueue> turns = new();
    private readonly TaskCompletionSource drained = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly long clockOrigin = clock.GetTimestamp();

    private TaskCompletionSource? idle;
    private CapacityWaiter? waiterHead;
    private CapacityWaiter? waiterTail;
    private CapacityWaiter? recycledWaiters;
    private int recycledWaiterCount;
    private long capacityEpoch;
    private int waitingProducers;
    private long admissionSequence;
    private readonly int batchCeiling = (int)((limits.PriorityAdmission?.Batch ?? 1) * limits.Pending);
    private readonly int defaultCeiling = (int)((limits.PriorityAdmission?.Default ?? 1) * limits.Pending);
    private readonly int interactiveCeiling = (int)((limits.PriorityAdmission?.Interactive ?? 1) * limits.Pending);
    private readonly int projectedRelaxedStripes = topology is null ? 0 :
        topology.StripeCount == 1 ? 1 :
        Math.Min(
            topology.StripeCount,
            (int)BitOperations.RoundUpToPowerOf2(4u * (uint)Math.Clamp(Math.Min(limits.Concurrency, limits.FairnessKey?.Concurrency ?? perTenantConcurrency), 1, 256)));
    private int pending;
    private int blocked;
    private int active;
    private int concurrencyTarget = limits.Autoscaling?.MinimumConcurrency ?? limits.Concurrency;
    private long? lastTargetChange;
    private readonly CancellationTokenSource abortSignal = new();
    private TaskCompletionSource? abortCompletion;
    private bool aborting;
    private bool stopped;
    private readonly bool hasDependencies = dependencies.Count != 0;
    private TenantQueue? lastTenant;
    private TenantQueue? recycledTenant;
    private OrderedWorkerStart? recycledOrderedStart;
    private ConcurrentWorkerStart? recycledConcurrentStart;
    private readonly int maxPooledArenaLanes = Math.Clamp(Math.Max(limits.Concurrency * 2, 16), 16, 64);
    private DequeueLane?[]? recycledNullLanes;
    private int recycledNullLaneCount;
    private int liveArenaNullLanes;
    private readonly bool fastEligible =
        ordering is PoolOrdering.FirstInFirstOut or PoolOrdering.TenantRotationRelaxedPriority &&
        dependencies.Count == 0 && limits.OperationQuotas is not { Count: > 0 } &&
        limits.Capacity is null && limits.Observation is null &&
        limits.TerminalHistoryCapacity == 0 &&
        limits.FairnessKey is null &&
        limits.Autoscaling is null &&
        (topology is null || topology.StripeCount > 1);
    private FastPoolEngine? fastEngine;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private FastPoolEngine? GetFast() => !this.fastEligible ? null : (Volatile.Read(ref this.fastEngine) ?? this.InitFastEngine());

    [MethodImpl(MethodImplOptions.NoInlining)]
    private FastPoolEngine InitFastEngine()
    {
        var created = new FastPoolEngine(this, perTenantConcurrency, limits, ordering, topology);
        return Interlocked.CompareExchange(ref this.fastEngine, created, null) ?? created;
    }

    private int TotalPending => this.pending + (this.fastEngine?.ReservedPending ?? 0);

    private int TotalActive => this.active + (this.fastEngine?.Active ?? 0);

    private int TotalPendingVolatile => Volatile.Read(ref this.pending) + (Volatile.Read(ref this.fastEngine)?.ReservedPending ?? 0);

    internal LocalPoolObserver? Observer { get; } = limits.Observation is { } options ? new(options, limits.Autoscaling?.MinimumConcurrency ?? limits.Concurrency) : null;

    internal bool HasHistory => this.history is not null;

    internal bool HasTerminalTransitions => this.history is not null || this.Observer is not null;

    internal TimeProvider Clock => clock;

    internal IAttemptStepMemoizer StepMemoizer { get; } = stepMemoizer ?? new InMemoryAttemptStepMemoizer();

    internal RelaxedDispatchTopology? Topology => topology;

    // Long deadlines may exceed a single platform timer's range.
    // The host clock can advance between reading the deadline and arming the timer.
    // Admission uses this pool's clock to resolve the exclusive deadline.
    // Re-enter admission to record the terminal disposition once.
    internal ValueTask<LocalAdmission<TResult>> AdmitAsync<TRequest, TResult>(VersionedKey job, LocalDispatchRequest<TRequest> request,
        string fairnessKey, Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler, CancellationToken cancellationToken,
        LocalObservedPayload payload)
    {
        if (this.Observer is null && limits.PriorityAdmission is not null &&
            this.TryFastReject(request, cancellationToken, out var shedOutcome))
        {
            return new(new LocalAdmission<TResult>(shedOutcome));
        }

        if (this.GetFast() is { } fast && Volatile.Read(ref this.waitingProducers) == 0)
        {
            var fastAdmission = fast.Admit(request, handler, cancellationToken);
            if (limits.PriorityAdmission is not null || !IsFull(fastAdmission.Outcome))
            {
                return new(fastAdmission);
            }
        }
        else if (this.IsLiveAdmissionOpen() &&
            this.TryAdmitThroughLiveWindow(request, fairnessKey, handler, cancellationToken, out LocalAdmission<TResult> liveAdmission))
        {
            return new(liveAdmission);
        }

        CapacityWaiter waiter;
        TimeSpan remaining;
        using (this.EnterPool())
        {
            bool canWait = limits.PriorityAdmission is null && this.waitingProducers < limits.Pending;
            var admission = this.GetFast() is { } fastUnderGate
                ? fastUnderGate.Admit(request, handler, cancellationToken)
                : this.AdmitLocked(job, request, fairnessKey, handler, cancellationToken, null, null, payload, canWait);
            if (!canWait || !IsFull(admission.Outcome))
            {
                return new(admission);
            }

            ++this.waitingProducers;
            waiter = this.EnqueueCapacityWaiter(this.capacityEpoch, head: false);
            remaining = request.Deadline - clock.GetUtcNow();
        }

        return this.AdmitSlowAsync(job, request, fairnessKey, handler, cancellationToken, payload, waiter, remaining);
    }

    internal ValueTask<LocalValueAdmission<TResult>> AdmitValueAsync<TRequest, TResult>(VersionedKey job, LocalDispatchRequest<TRequest> request,
        string fairnessKey, Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler,
        object slabObject, CancellationToken cancellationToken = default)
    {
        var slab = (ValueAttemptSlab<TRequest, TResult>)slabObject;
        if (this.Observer is null && limits.PriorityAdmission is not null &&
            this.TryFastReject(request, cancellationToken, out var shedOutcome))
        {
            return new(new LocalValueAdmission<TResult>(shedOutcome));
        }

        if (this.GetFast() is { } fast && Volatile.Read(ref this.waitingProducers) == 0)
        {
            var fastAdmission = fast.AdmitValue(request, handler, slab, cancellationToken);
            if (limits.PriorityAdmission is not null || !IsFull(fastAdmission.Outcome))
            {
                return new(fastAdmission);
            }
        }
        else if (this.IsLiveAdmissionOpen() &&
            this.TryAdmitValueThroughLiveWindow(request, fairnessKey, handler, slab, cancellationToken, out LocalValueAdmission<TResult> liveValueAdmission))
        {
            return new(liveValueAdmission);
        }

        CapacityWaiter waiter;
        TimeSpan remaining;
        using (this.EnterPool())
        {
            bool canWait = limits.PriorityAdmission is null && this.waitingProducers < limits.Pending;
            var admission = this.GetFast() is { } fastUnderGate
                ? fastUnderGate.AdmitValue(request, handler, slab, cancellationToken)
                : this.AdmitValueLocked(job, request, fairnessKey, handler, slab, cancellationToken);
            if (!canWait || !IsFull(admission.Outcome))
            {
                return new(admission);
            }

            ++this.waitingProducers;
            waiter = this.EnqueueCapacityWaiter(this.capacityEpoch, head: false);
            remaining = request.Deadline - clock.GetUtcNow();
        }

        return this.AdmitValueSlowAsync(job, request, fairnessKey, handler, slab, cancellationToken, waiter, remaining);
    }

    private async ValueTask<LocalValueAdmission<TResult>> AdmitValueSlowAsync<TRequest, TResult>(VersionedKey job, LocalDispatchRequest<TRequest> request,
        string fairnessKey, Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler,
        ValueAttemptSlab<TRequest, TResult> slab, CancellationToken cancellationToken, CapacityWaiter waiter, TimeSpan remaining)
    {
        using var waiterLease = CapacityWaiterLease.Attach(this, waiter);
        while (true)
        {
            await this.WaitForCapacityWaiterAsync(waiter, waiter.Token, remaining, request.Deadline, cancellationToken);
            if (this.TryCompleteValueWaitTurn(job, request, fairnessKey, handler, slab, cancellationToken, waiter, out var admission, out remaining))
            {
                return admission;
            }
        }
    }

    private bool TryCompleteValueWaitTurn<TRequest, TResult>(
        VersionedKey job,
        LocalDispatchRequest<TRequest> request,
        string fairnessKey,
        Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler,
        ValueAttemptSlab<TRequest, TResult> slab,
        CancellationToken cancellationToken,
        CapacityWaiter activeWaiter,
        out LocalValueAdmission<TResult> admission,
        out TimeSpan remaining)
    {
        using var poolScope = this.EnterPool();
        bool wasWoken = activeWaiter.Woken;
        this.RemoveCapacityWaiter(activeWaiter);
        activeWaiter.TrySignal();
        admission = this.GetFast() is { } fastUnderGate
            ? fastUnderGate.AdmitValue(request, handler, slab, cancellationToken)
            : this.AdmitValueLocked(job, request, fairnessKey, handler, slab, cancellationToken);
        if (!IsFull(admission.Outcome))
        {
            if (wasWoken && admission.Outcome != LocalAdmissionOutcome.Accepted && !this.stopped && this.TotalPending < limits.Pending)
            {
                this.WakeNextForEpoch(this.capacityEpoch);
            }

            --this.waitingProducers;
            activeWaiter.CompletedWait = true;
            remaining = TimeSpan.Zero;
            return true;
        }

        if (wasWoken && !this.stopped && this.TotalPending < limits.Pending)
        {
            this.WakeNextForEpoch(this.capacityEpoch);
        }

        bool stolePoolSlot = wasWoken && admission.Outcome == LocalAdmissionOutcome.PoolFull;
        this.ReenqueueCapacityWaiter(activeWaiter, this.capacityEpoch, head: stolePoolSlot);
        remaining = request.Deadline - clock.GetUtcNow();
        return false;
    }

    private async ValueTask<LocalAdmission<TResult>> AdmitSlowAsync<TRequest, TResult>(VersionedKey job, LocalDispatchRequest<TRequest> request,
        string fairnessKey, Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler, CancellationToken cancellationToken,
        LocalObservedPayload payload, CapacityWaiter waiter, TimeSpan remaining)
    {
        using var waiterLease = CapacityWaiterLease.Attach(this, waiter);
        while (true)
        {
            await this.WaitForCapacityWaiterAsync(waiter, waiter.Token, remaining, request.Deadline, cancellationToken);
            if (this.TryCompleteAdmissionWaitTurn(job, request, fairnessKey, handler, cancellationToken, payload, waiter, out var admission, out remaining))
            {
                return admission;
            }
        }
    }

    private bool TryCompleteAdmissionWaitTurn<TRequest, TResult>(
        VersionedKey job,
        LocalDispatchRequest<TRequest> request,
        string fairnessKey,
        Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler,
        CancellationToken cancellationToken,
        LocalObservedPayload payload,
        CapacityWaiter activeWaiter,
        out LocalAdmission<TResult> admission,
        out TimeSpan remaining)
    {
        using var poolScope = this.EnterPool();
        bool wasWoken = activeWaiter.Woken;
        this.RemoveCapacityWaiter(activeWaiter);
        activeWaiter.TrySignal();
        admission = this.GetFast() is { } fastUnderGate
            ? fastUnderGate.Admit(request, handler, cancellationToken)
            : this.AdmitLocked(job, request, fairnessKey, handler, cancellationToken, null, null, payload, waitOnFull: true);
        if (!IsFull(admission.Outcome))
        {
            if (wasWoken && admission.Outcome != LocalAdmissionOutcome.Accepted && !this.stopped && this.TotalPending < limits.Pending)
            {
                this.WakeNextForEpoch(this.capacityEpoch);
            }

            --this.waitingProducers;
            activeWaiter.CompletedWait = true;
            remaining = TimeSpan.Zero;
            return true;
        }

        if (wasWoken && !this.stopped && this.TotalPending < limits.Pending)
        {
            this.WakeNextForEpoch(this.capacityEpoch);
        }

        bool stolePoolSlot = wasWoken && admission.Outcome == LocalAdmissionOutcome.PoolFull;
        this.ReenqueueCapacityWaiter(activeWaiter, this.capacityEpoch, head: stolePoolSlot);
        remaining = request.Deadline - clock.GetUtcNow();
        return false;
    }

    private async ValueTask WaitForCapacityWaiterAsync(
        CapacityWaiter waiter,
        short token,
        TimeSpan remaining,
        DateTimeOffset deadline,
        CancellationToken cancellationToken)
    {
        if (remaining <= TimeSpan.Zero || cancellationToken.IsCancellationRequested)
        {
            return;
        }

        var maximum = TimeSpan.FromMilliseconds(uint.MaxValue - 1);
        var delay = TimeSpan.FromMilliseconds(Math.Clamp(Math.Ceiling(remaining.TotalMilliseconds), 1, maximum.TotalMilliseconds));
        using var deadlineScope = DeadlineScope.Start(cancellationToken, delay, clock, reuseSource: true);
        using var registration = deadlineScope.RegisterCallback(static state => ((CapacityWaiter)state!).TrySignal(), waiter);
        if (clock.GetUtcNow() >= deadline)
        {
            return;
        }

        await waiter.WaitAsync(token);
    }

    private void ReleaseCapacityWaiter(CapacityWaiter waiter)
    {
        using var poolScope = this.EnterPool();
        if (!waiter.CompletedWait)
        {
            bool wasWoken = waiter.Woken;
            this.RemoveCapacityWaiter(waiter);
            waiter.TrySignal();
            if (wasWoken && !this.stopped && this.TotalPending < limits.Pending)
            {
                this.WakeNextForEpoch(this.capacityEpoch);
            }

            --this.waitingProducers;
        }

        this.RecycleCapacityWaiterLocked(waiter);
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct CapacityWaiterLease : IDisposable
    {
        private readonly LocalPool pool;
        private readonly CapacityWaiter waiter;

        private CapacityWaiterLease(LocalPool pool, CapacityWaiter waiter)
        {
            this.pool = pool;
            this.waiter = waiter;
        }

        public static CapacityWaiterLease Attach(LocalPool pool, CapacityWaiter waiter) => new(pool, waiter);

        public void Dispose() => this.pool.ReleaseCapacityWaiter(this.waiter);
    }

    private static bool IsFull(LocalAdmissionOutcome outcome) =>
        outcome is LocalAdmissionOutcome.PoolFull or LocalAdmissionOutcome.TenantFull or LocalAdmissionOutcome.FairnessKeyFull or LocalAdmissionOutcome.WatermarkExceeded;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsUntouchedWindow(WorkerWindow win) =>
        Volatile.Read(ref win.AddedGrants) == 0 &&
        (win.SoleLane is not null
            ? Volatile.Read(ref win.Remaining) == win.InitialGrants
            : Volatile.Read(ref win.NextTurn) == 0);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryReadAuthoritativePending(out int currentPending)
    {
        if (this.workerReuse is not { } reuse)
        {
            currentPending = this.TotalPendingVolatile;
            return true;
        }

        uint e1 = Volatile.Read(ref reuse.Epoch);
        if ((e1 & 1u) != 0)
        {
            currentPending = 0;
            return false;
        }

        var win = Volatile.Read(ref reuse.Window);
        if (win is not null && !IsUntouchedWindow(win))
        {
            currentPending = 0;
            return false;
        }

        int pendingSnapshot = this.TotalPendingVolatile;
        if (win is not null && !IsUntouchedWindow(win))
        {
            currentPending = 0;
            return false;
        }

        if (Volatile.Read(ref reuse.Epoch) != e1)
        {
            currentPending = 0;
            return false;
        }

        currentPending = pendingSnapshot;
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryFastReject<TRequest>(LocalDispatchRequest<TRequest> request, CancellationToken cancellationToken, out LocalAdmissionOutcome outcome)
    {
        if (Volatile.Read(ref this.stopped))
        {
            outcome = LocalAdmissionOutcome.Stopped;
            return true;
        }

        if (cancellationToken.IsCancellationRequested)
        {
            outcome = Volatile.Read(ref this.stopped) ? LocalAdmissionOutcome.Stopped : LocalAdmissionOutcome.Cancelled;
            return true;
        }

        if (clock.GetUtcNow() >= request.Deadline)
        {
            outcome = Volatile.Read(ref this.stopped) ? LocalAdmissionOutcome.Stopped : LocalAdmissionOutcome.DeadlineElapsed;
            return true;
        }

        if (this.TryReadAuthoritativePending(out int currentPending))
        {
            if (currentPending >= limits.Pending)
            {
                outcome = Volatile.Read(ref this.stopped) ? LocalAdmissionOutcome.Stopped : LocalAdmissionOutcome.PoolFull;
                return true;
            }

            if (limits.PriorityAdmission is not null && currentPending >= request.Class switch
                {
                    PoolWorkClass.Batch => this.batchCeiling,
                    PoolWorkClass.Interactive => this.interactiveCeiling,
                    _ => this.defaultCeiling,
                })
            {
                outcome = Volatile.Read(ref this.stopped) ? LocalAdmissionOutcome.Stopped : LocalAdmissionOutcome.WatermarkExceeded;
                return true;
            }
        }

        outcome = default;
        return false;
    }

    internal LocalValueAdmission<TResult> AdmitValue<TRequest, TResult>(VersionedKey job, LocalDispatchRequest<TRequest> request,
        string fairnessKey, Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler,
        object slabObject, CancellationToken cancellationToken = default)
    {
        var slab = (ValueAttemptSlab<TRequest, TResult>)slabObject;
        if (this.Observer is null && this.TryFastReject(request, cancellationToken, out var fastRejected))
        {
            return new(fastRejected);
        }

        if (this.GetFast() is { } fast)
        {
            return fast.AdmitValue(request, handler, slab, cancellationToken);
        }

        if (this.IsLiveAdmissionOpen() &&
            this.TryAdmitValueThroughLiveWindow(request, fairnessKey, handler, slab, cancellationToken, out LocalValueAdmission<TResult> liveAdmission))
        {
            return liveAdmission;
        }

        using (this.EnterPool())
        {
            return this.AdmitValueLocked(job, request, fairnessKey, handler, slab, cancellationToken);
        }
    }

    private LocalValueAdmission<TResult> AdmitValueLocked<TRequest, TResult>(VersionedKey job, LocalDispatchRequest<TRequest> request,
        string fairnessKey, Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler,
        ValueAttemptSlab<TRequest, TResult> slab, CancellationToken cancellationToken)
    {
        if (this.stopped)
        {
            return new(LocalAdmissionOutcome.Stopped);
        }

        if (cancellationToken.IsCancellationRequested)
        {
            return new(LocalAdmissionOutcome.Cancelled);
        }

        if (clock.GetUtcNow() >= request.Deadline)
        {
            return new(LocalAdmissionOutcome.DeadlineElapsed);
        }

        if (this.pending + this.parkingReserve >= limits.Pending)
        {
            return new(LocalAdmissionOutcome.PoolFull);
        }

        if (limits.PriorityAdmission is not null && this.pending >= request.Class switch
            {
                PoolWorkClass.Batch => this.batchCeiling,
                PoolWorkClass.Interactive => this.interactiveCeiling,
                _ => this.defaultCeiling,
            })
        {
            return new(LocalAdmissionOutcome.WatermarkExceeded);
        }

        int ceiling = request.Class == PoolWorkClass.Batch ? limits.BatchPendingPerTenant ?? limits.PendingPerTenant : limits.PendingPerTenant;
        if (!this.TryResolveTenantLocked(request.Tenant, out var tenant))
        {
            tenant = this.RentTenantQueue(request.Tenant);
            tenant.Attached = true;
            this.tenants.Add(request.Tenant, tenant);
            this.lastTenant = tenant;
        }
        else if (tenant.Pending + tenant.ParkingReserve >= ceiling)
        {
            return new(LocalAdmissionOutcome.TenantFull);
        }

        if (!tenant.TryResolveKeyLocked(fairnessKey, out var key))
        {
            key = tenant.RentKeyQueue(this, fairnessKey, topology, limits.FairnessKey is not null, this.projectedRelaxedStripes);
            key.Attached = true;
            tenant.Keys.Add(fairnessKey, key);
            tenant.LastKey = key;
        }
        else if (limits.FairnessKey is { } keyLimit && key.Count + key.Parked >= keyLimit.Pending)
        {
            return new(LocalAdmissionOutcome.FairnessKeyFull);
        }

        long timestamp = ordering != PoolOrdering.FirstInFirstOut || ExecutionTelemetry.QueueWaitEnabled || ExecutionTelemetry.HandlerDurationEnabled
            ? clock.GetTimestamp()
            : 0;
        long admittedAt = this.ComputeAdmittedAtMicroseconds(timestamp);

        long sequence = Interlocked.Increment(ref this.admissionSequence);
        var rank = ordering == PoolOrdering.FirstInFirstOut
            ? new DispatchRank(0, sequence)
            : DispatchRank.Create(admittedAt, sequence, request.Class, limits.InteractiveBoost, limits.BatchPenalty);
        var attempt = slab.Rent(this, tenant, key, null, rank, request, handler, timestamp, cancellationToken);
        if (this.hasDependencies)
        {
            attempt.Dependency = dependencies.GetValueOrDefault(job);
        }

        CallerRelay? relay = null;
        if (cancellationToken.CanBeCanceled)
        {
            relay = this.RentCallerRelay(cancellationToken, sequence, out byte relayShard);
            attempt.CallerRelay = relay;
            attempt.RelayShard = relayShard;
        }

        var ticket = attempt.ValueTicket;
        key.Add(attempt);
        ++tenant.Pending;
        ++this.pending;
        ExecutionTelemetry.ChangePending(1);
        this.UpdateTurnAfterAdmit(tenant, key);
        if (cancellationToken.CanBeCanceled)
        {
            attempt.Watch(cancellationToken);
        }

        if (this.active < (this.stopped ? Math.Max(1, this.concurrencyTarget) : this.concurrencyTarget) || this.parkedOperations is { Count: > 0 })
        {
            this.SelectWork();
        }

        if (relay is not null && relay.IsCallerCancelled)
        {
            this.CancelQueued(tenant, key, attempt);
        }

        return new(LocalAdmissionOutcome.Accepted, ticket);
    }

    internal LocalAdmission<TResult> Admit<TRequest, TResult>(VersionedKey job, LocalDispatchRequest<TRequest> request, string fairnessKey,
        Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler, CancellationToken cancellationToken,
        Func<LocalDispatchRequest<TRequest>>? restore, LocalWorkLineage? lineage, LocalObservedPayload payload, bool waitOnFull = false)
    {
        if (restore is not null)
        {
            this.RequireHistory();
        }

        if (!waitOnFull && restore is null && lineage is null && this.Observer is null &&
            this.TryFastReject(request, cancellationToken, out var fastRejected))
        {
            return new(fastRejected);
        }

        if (restore is null && lineage is null && this.GetFast() is { } fast)
        {
            return fast.Admit(request, handler, cancellationToken);
        }

        if (restore is null && lineage is null && this.IsLiveAdmissionOpen() &&
            this.TryAdmitThroughLiveWindow(request, fairnessKey, handler, cancellationToken, out LocalAdmission<TResult> liveAdmission))
        {
            return liveAdmission;
        }

        using (this.EnterPool())
        {
            return this.AdmitLocked(job, request, fairnessKey, handler, cancellationToken, restore, lineage, payload, waitOnFull);
        }
    }

    private LocalAdmission<TResult> AdmitLocked<TRequest, TResult>(VersionedKey job, LocalDispatchRequest<TRequest> request, string fairnessKey,
        Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler, CancellationToken cancellationToken,
        Func<LocalDispatchRequest<TRequest>>? restore, LocalWorkLineage? lineage, LocalObservedPayload payload, bool waitOnFull)
    {
        if (this.stopped)
        {
            return this.Reject<TRequest, TResult>(job, request, payload, waitOnFull, LocalAdmissionOutcome.Stopped);
        }

        if (cancellationToken.IsCancellationRequested)
        {
            return this.Reject<TRequest, TResult>(job, request, payload, waitOnFull, LocalAdmissionOutcome.Cancelled);
        }

        var now = clock.GetUtcNow();
        if (now >= request.Deadline)
        {
            return this.Reject<TRequest, TResult>(job, request, payload, waitOnFull, LocalAdmissionOutcome.DeadlineElapsed);
        }

        if (this.pending + this.parkingReserve >= limits.Pending)
        {
            return this.Reject<TRequest, TResult>(job, request, payload, waitOnFull, LocalAdmissionOutcome.PoolFull);
        }

        if (limits.PriorityAdmission is not null && this.pending >= request.Class switch
            {
                PoolWorkClass.Batch => this.batchCeiling,
                PoolWorkClass.Interactive => this.interactiveCeiling,
                _ => this.defaultCeiling,
            })
        {
            return this.Reject<TRequest, TResult>(job, request, payload, waitOnFull, LocalAdmissionOutcome.WatermarkExceeded);
        }

        int ceiling = request.Class == PoolWorkClass.Batch ? limits.BatchPendingPerTenant ?? limits.PendingPerTenant : limits.PendingPerTenant;
        if (!this.TryResolveTenantLocked(request.Tenant, out var tenant))
        {
            tenant = this.RentTenantQueue(request.Tenant);
            tenant.Attached = true;
            this.tenants.Add(request.Tenant, tenant);
            this.lastTenant = tenant;
        }
        else if (tenant.Pending + tenant.ParkingReserve >= ceiling)
        {
            return this.Reject<TRequest, TResult>(job, request, payload, waitOnFull, LocalAdmissionOutcome.TenantFull);
        }

        if (!tenant.TryResolveKeyLocked(fairnessKey, out var key))
        {
            key = tenant.RentKeyQueue(this, fairnessKey, topology, limits.FairnessKey is not null, this.projectedRelaxedStripes);
            key.Attached = true;
            tenant.Keys.Add(fairnessKey, key);
            tenant.LastKey = key;
        }
        else if (limits.FairnessKey is { } keyLimit && key.Count + key.Parked >= keyLimit.Pending)
        {
            return this.Reject<TRequest, TResult>(job, request, payload, waitOnFull, LocalAdmissionOutcome.FairnessKeyFull);
        }

        var timestamp = clock.GetTimestamp();
        long admittedAt = this.ComputeAdmittedAtMicroseconds(timestamp);

        long sequence = Interlocked.Increment(ref this.admissionSequence);
        var rank = ordering == PoolOrdering.FirstInFirstOut ? new DispatchRank(0, sequence) : DispatchRank.Create(admittedAt, sequence, request.Class, limits.InteractiveBoost, limits.BatchPenalty);
        var attempt = new TypedAttempt<TRequest, TResult>(this, tenant, key, rank, request, handler, timestamp, cancellationToken)
        {
            Dependency = this.hasDependencies ? dependencies.GetValueOrDefault(job) : null,
        };
        if (restore is not null)
        {
            this.KeepRerunCommand(attempt.WorkId, job, request, fairnessKey, handler, restore, payload);
        }

        if (this.Observer is { } observer)
        {
            var notice = new LocalWorkNotification(now, request.Tenant, job, request.InvocationId, attempt.WorkId,
                LocalAdmissionOutcome.Accepted, LocalWorkState.Pending, payload.Value)
            {
                PayloadCaptureFailed = payload.Failed,
            };
            attempt.Observed = new(notice);
            observer.Record(notice);
        }

        this.history?.Admit(attempt.WorkId, job, request, rank.AdmissionSequence, now, lineage);
        var relay = this.RentCallerRelay(cancellationToken, sequence, out byte relayShard);
        attempt.CallerRelay = relay;
        attempt.RelayShard = relayShard;
        key.Add(attempt);
        ++tenant.Pending;
        ++this.pending;
        ExecutionTelemetry.ChangePending(1);
        this.UpdateTurnAfterAdmit(tenant, key);
        this.queuedStops?.Add(attempt.WorkId, attempt.CancelIfQueued);
        attempt.Watch(cancellationToken);
        if (this.active < (this.stopped ? Math.Max(1, this.concurrencyTarget) : this.concurrencyTarget) || this.parkedOperations is { Count: > 0 })
        {
            this.SelectWork();
        }

        if (relay is not null && relay.IsCallerCancelled)
        {
            this.CancelQueued(tenant, key, attempt);
        }

        return new(LocalAdmissionOutcome.Accepted, attempt.Ticket);
    }

    private LocalAdmission<TResult> Reject<TRequest, TResult>(
        VersionedKey job, LocalDispatchRequest<TRequest> request, LocalObservedPayload payload,
        bool waitOnFull, LocalAdmissionOutcome outcome)
    {
        if ((!waitOnFull || !IsFull(outcome)) && this.Observer is { } observer)
        {
            observer.Record(new LocalWorkNotification(clock.GetUtcNow(), request.Tenant, job, request.InvocationId,
                null, outcome, null, payload.Value)
            {
                PayloadCaptureFailed = payload.Failed,
            });
        }

        return new(outcome);
    }

    private void KeepRerunCommand<TRequest, TResult>(Guid workId, VersionedKey job, LocalDispatchRequest<TRequest> request,
        string fairnessKey, Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler,
        Func<LocalDispatchRequest<TRequest>> restore, LocalObservedPayload payload)
    {
        var command = new RerunCommand<TRequest, TResult>(this, job, request, fairnessKey, handler, restore, payload);
        this.RequireHistory().KeepCommand(workId, command.Prepare);
    }

    /// <summary>Restores a fresh typed request outside the pool gate for each operator decision.</summary>
    private sealed class RerunCommand<TRequest, TResult>(
        LocalPool pool,
        VersionedKey job,
        LocalDispatchRequest<TRequest> request,
        string fairnessKey,
        Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler,
        Func<LocalDispatchRequest<TRequest>> restore,
        LocalObservedPayload payload)
    {
        internal Func<LocalWorkLineage, (LocalAdmissionOutcome Outcome, Guid? WorkId)> Prepare()
        {
            var replacement = restore() with { HandlerRetry = request.HandlerRetry, AttemptTimeout = request.AttemptTimeout };
            return new PreparedRerun(this, replacement).Admit;
        }

        private (LocalAdmissionOutcome Outcome, Guid? WorkId) Admit(LocalDispatchRequest<TRequest> replacement, LocalWorkLineage ancestry)
        {
            var admitted = pool.Admit(job, replacement, fairnessKey, handler, CancellationToken.None, restore, ancestry, payload);
            return (admitted.Outcome, admitted.Ticket?.WorkId);
        }

        private sealed class PreparedRerun(RerunCommand<TRequest, TResult> command, LocalDispatchRequest<TRequest> replacement)
        {
            internal (LocalAdmissionOutcome Outcome, Guid? WorkId) Admit(LocalWorkLineage lineage) => command.Admit(replacement, lineage);
        }
    }

    internal LocalWorkSnapshot? FindWork(string tenant, Guid id)
    {
        using (this.EnterPool())
        {
            return this.RequireHistory().Find(tenant, id);
        }
    }

    internal LocalWorkSnapshot? StopQueuedWork(string tenant, Guid workId, LocalWorkDecision decision)
    {
        ValidateDecision(decision);
        using (this.EnterPool())
        {
            var journal = this.RequireHistory();
            var item = journal.Find(tenant, workId);
            if (item is null || item.Decision == decision)
            {
                return item;
            }

            if (item.Current.Revision != decision.ExpectedRevision || this.queuedStops is null || !this.queuedStops.TryGetValue(workId, out var stop))
            {
                return null;
            }

            journal.RecordDecision(workId, decision);
            stop();
            return journal.Find(tenant, workId);
        }
    }

    internal LocalWorkRerunResult RerunStoppedWork(string tenant, Guid id, LocalWorkDecision decision)
    {
        ValidateDecision(decision);
        var journal = this.RequireHistory();
        Func<Func<LocalWorkLineage, (LocalAdmissionOutcome Outcome, Guid? WorkId)>> prepare;
        using (this.EnterPool())
        {
            var item = journal.Find(tenant, id);
            if (item is null || item.Replacement is not null)
            {
                return ResolveExistingRerun(item, decision);
            }

            if (item.Current.Revision != decision.ExpectedRevision || item.Decision?.ActionId == decision.ActionId)
            {
                return new(LocalWorkRerunStatus.Conflict);
            }

            if (item.Current.State != LocalWorkState.Cancelled || item.History.Any(change => change.State == LocalWorkState.Running) ||
                journal.Command(id) is not { } command)
            {
                return new(LocalWorkRerunStatus.Ineligible);
            }

            prepare = command;
        }

        var issue = prepare();
        using (this.EnterPool())
        {
            var item = journal.Find(tenant, id);
            if (item is null || item.Replacement is not null)
            {
                return ResolveExistingRerun(item, decision);
            }

            var admission = issue(new(id, item.Lineage?.Root ?? id));
            if (admission.WorkId is not { } child)
            {
                return new(admission.Outcome switch
                {
                    LocalAdmissionOutcome.PoolFull or LocalAdmissionOutcome.TenantFull or LocalAdmissionOutcome.FairnessKeyFull or LocalAdmissionOutcome.WatermarkExceeded => LocalWorkRerunStatus.Full,
                    LocalAdmissionOutcome.DeadlineElapsed => LocalWorkRerunStatus.DeadlineElapsed,
                    _ => LocalWorkRerunStatus.Ineligible,
                });
            }

            journal.RecordReplacement(item, decision, child, clock.GetUtcNow());
            return new(LocalWorkRerunStatus.Issued, new(decision, child));
        }
    }

    private static LocalWorkRerunResult ResolveExistingRerun(LocalWorkSnapshot? item, LocalWorkDecision decision)
    {
        if (item is null)
        {
            return new(LocalWorkRerunStatus.NotFound);
        }

        return item.Replacement?.Decision == decision
            ? new(LocalWorkRerunStatus.Issued, item.Replacement)
            : new(LocalWorkRerunStatus.Conflict);
    }

    private static void ValidateDecision(LocalWorkDecision decision)
    {
        ArgumentNullException.ThrowIfNull(decision);
        ArgumentException.ThrowIfNullOrWhiteSpace(decision.Actor);
        ArgumentException.ThrowIfNullOrWhiteSpace(decision.Reason);
        if (decision.ActionId == Guid.Empty || decision.ExpectedRevision < 1 || decision.Actor.Contains('\0') || decision.Reason.Contains('\0') ||
            Encoding.UTF8.GetByteCount(decision.Actor) > 512 || Encoding.UTF8.GetByteCount(decision.Reason) > 1024)
        {
            throw new ArgumentException("A work decision needs an action ID, a positive revision and a bounded actor and reason.", nameof(decision));
        }
    }

    internal LocalWorkPage SearchWork(string tenant, LocalWorkQuery query, int limit, LocalWorkCursor? cursor)
    {
        using (this.EnterPool())
        {
            return this.RequireHistory().Search(tenant, query, limit, cursor);
        }
    }

    internal LocalWorkCounts TenantCounts(string tenant)
    {
        using (this.EnterPool())
        {
            return this.RequireHistory().Count(tenant);
        }
    }

    internal IReadOnlyList<LocalWorkSnapshot>? SearchAdmissions(string tenant, LocalWorkQuery query, string? scope, long generation,
        Guid? after, int limit, bool descending)
    {
        using (this.EnterPool())
        {
            return this.RequireHistory().SearchAdmissions(tenant, query, scope, generation, after, limit, descending);
        }
    }

    private LocalWorkHistory RequireHistory() => this.history ?? throw new InvalidOperationException("Enable terminal history on this pool.");

    internal LocalWorkerSnapshot? ReadWorkers()
    {
        using (this.EnterPool())
        {
            return this.Observer?.Snapshot(clock.GetUtcNow(), this.concurrencyTarget, !this.stopped);
        }
    }

    internal LocalPoolConcurrency ReadConcurrency()
    {
        using (this.EnterPool())
        {
            return new(this.concurrencyTarget, this.TotalActive, limits.Concurrency);
        }
    }

    internal int ReadTenantPending(string tenant)
    {
        using (this.EnterPool())
        {
            int slowPending = this.tenants.TryGetValue(tenant, out var queue) ? queue.Pending : 0;
            return slowPending + (this.fastEngine?.ReadTenantPendingQuiesced(tenant) ?? 0);
        }
    }

    internal int ReadRetainedTenantCount()
    {
        using (this.EnterPool())
        {
            return this.tenants.Count + (this.fastEngine?.RetainedTenantCount ?? 0);
        }
    }

    internal LocalPoolHealthSnapshot ReadHealth()
    {
        using (this.EnterPool())
        {
            return new(!this.stopped, this.TotalPending, limits.Pending, new(this.concurrencyTarget, this.TotalActive, limits.Concurrency))
            {
                AutoscalingMinimum = limits.Autoscaling?.MinimumConcurrency,
            };
        }
    }

    internal void PrepareBatchDrain()
    {
        using (this.EnterPool())
        {
            if (!this.stopped && this.concurrencyTarget == 0)
            {
                this.ChangeTarget(1, clock.GetTimestamp(), automatic: false);
            }
        }
    }

    internal void SetConcurrencyTarget(int target)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(target);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(target, limits.Concurrency);
        ArgumentOutOfRangeException.ThrowIfLessThan(target, this.guarantees?.Minimum ?? 0);
        using (this.EnterPool())
        {
            if (this.stopped)
            {
                throw new InvalidOperationException("The local pool has stopped accepting concurrency changes.");
            }

            this.ChangeTarget(target, clock.GetTimestamp(), automatic: false);
        }
    }

    internal bool TryRetireWorker(Guid workerId)
    {
        using (this.EnterPool())
        {
            if (this.stopped || this.concurrencyTarget <= (this.guarantees?.Minimum ?? 0) || this.Observer?.TryRetireWorker(workerId) != true)
            {
                return false;
            }

            this.ChangeTarget(this.concurrencyTarget - 1, clock.GetTimestamp(), automatic: false);
            return true;
        }
    }

    internal void EvaluateAutoscaling()
    {
        using (this.EnterPool())
        {
            if (this.stopped || this.concurrencyTarget == 0 || limits.Autoscaling is not { } policy)
            {
                return;
            }

            long now = clock.GetTimestamp();
            if (this.lastTargetChange is { } last && clock.GetElapsedTime(last, now) < policy.Cooldown)
            {
                return;
            }

            int target = this.concurrencyTarget;
            double total = (double)this.pending / limits.Pending;
            double eligible = (double)(this.pending - this.blocked) / limits.Pending;
            if (eligible > policy.HighWatermark)
            {
                target += Math.Min(policy.ScaleUpStep, limits.Concurrency - target);
            }
            else if (total < policy.LowWatermark && target > policy.MinimumConcurrency)
            {
                target -= Math.Min(policy.ScaleDownStep, target - policy.MinimumConcurrency);
            }

            this.ChangeTarget(target, now, automatic: true);
        }
    }

    private void ChangeTarget(int target, long now, bool automatic)
    {
        if (target == this.concurrencyTarget)
        {
            return;
        }

        this.Observer?.Record(new LocalScalingNotification(clock.GetUtcNow(), this.concurrencyTarget, target, this.TotalActive, automatic));
        this.concurrencyTarget = target;
        this.lastTargetChange = now;
        this.SelectWork();
        this.fastEngine?.EnsureWorkersRunningFromControl();
    }

    internal Task WaitForIdleAsync(CancellationToken cancellationToken)
    {
        using var poolScope = this.EnterPool();
        cancellationToken.ThrowIfCancellationRequested();
        this.fastEngine?.MarkDrainObserver();
        if (this.TotalPending == 0 && this.parkingReserve == 0 && this.TotalActive == 0)
        {
            this.fastEngine?.SweepDrainedTenants(clearAll: this.stopped);
            if (!this.stopped)
            {
                this.fastEngine?.ClearDrainObserver();
            }

            return Task.CompletedTask;
        }

        this.idle ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
        return this.idle.Task.WaitAsync(cancellationToken);
    }

    public ValueTask DisposeAsync() => this.Stop();

    internal ValueTask Stop()
    {
        using (this.EnterPool())
        {
            if (this.abortCompletion is not null)
            {
                return new(this.abortCompletion.Task);
            }

            this.stopped = true;
            this.fastEngine?.MarkDrainObserver();
            this.WakeAllCapacityWaiters();
            this.SelectWork();
            this.fastEngine?.EnsureWorkersRunningFromControl();
            this.SignalDrained();
            return new(this.drained.Task);
        }
    }

    internal Task AbortAsync()
    {
        using (this.EnterPool())
        {
            if (this.abortCompletion is not null)
            {
                return this.JoinAbortAsync();
            }

            if (this.drained.Task.IsCompleted)
            {
                return Task.CompletedTask;
            }

            this.aborting = true;
            this.stopped = true;
            this.fastEngine?.MarkDrainObserver();
            this.WakeAllCapacityWaiters();
            var stopping = this.JoinAbortAsync();
            this.CancelMatchingQueued(null);
            this.SignalDrained();
            return stopping;
        }
    }

    private Task JoinAbortAsync() =>
        TrackedLoopOwner.StopOnceAsync(ref this.abortCompletion, this, static pool => pool.FinishAbortAsync());

    private async Task FinishAbortAsync()
    {
        using var signalScope = new AbortSignalDisposeScope(this.abortSignal);
#pragma warning disable VSTHRD003
        await Task.WhenAll(this.abortSignal.CancelAsync(), this.drained.Task);
#pragma warning restore VSTHRD003
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct AbortSignalDisposeScope(CancellationTokenSource signal) : IDisposable
    {
        public void Dispose() => signal.Dispose();
    }

    private void CancelQueued(TenantQueue tenant, KeyQueue key, QueuedAttempt attempt)
    {
        using (this.EnterPool())
        {
            if (!key.Remove(attempt))
            {
                return;
            }

            --tenant.Pending;
            --this.pending;
            this.SignalCapacity();
            ExecutionTelemetry.ChangePending(-1);
            this.UpdateTurn(tenant, key);
            this.FinalizeCancelledAttempt(attempt);
            this.SignalDrained();
        }
    }

    private void FinalizeCancelledAttempt(QueuedAttempt attempt)
    {
        var relay = attempt.CallerRelay;
        byte relayShard = attempt.RelayShard;
        attempt.CallerRelay = null;
        attempt.RelayShard = 0;
        this.queuedStops?.Remove(attempt.WorkId);
        attempt.LeaveQueue();
        bool isAborting = Volatile.Read(ref this.aborting);
        ExecutionTelemetry.Finish(isAborting ? ExecutionTelemetry.Terminal.Abandoned : ExecutionTelemetry.Terminal.Canceled);
        this.Transition(attempt, isAborting ? LocalWorkState.Abandoned : LocalWorkState.Cancelled);
        relay?.Release(relayShard);
        attempt.Cancel();
    }

    // Give other thread-pool work a chance to run after a burst of immediate handlers.
    private const int MaximumOrderedHandoffs = 64;

    private enum Handoff
    {
        None,
        Ordered,
        Concurrent,
        Any,
    }

    private readonly record struct OrderedTurn(TenantQueue Tenant, KeyQueue Key, QueuedAttempt Attempt);

#if NET11_0_OR_GREATER
    private readonly record struct NoWorkTurn;

    [Union]
    private readonly struct WorkTurn
    {
        private readonly byte kind;
        private readonly OrderedTurn ordered;
        private readonly DequeueTurn concurrent;

        public WorkTurn(NoWorkTurn value)
        {
            this.kind = 0;
            this.ordered = default;
            this.concurrent = default;
        }

        public WorkTurn(OrderedTurn value)
        {
            this.kind = 1;
            this.ordered = value;
            this.concurrent = default;
        }

        public WorkTurn(DequeueTurn value)
        {
            this.kind = 2;
            this.ordered = default;
            this.concurrent = value;
        }

        public object Value => this.kind switch
        {
            1 => this.ordered,
            2 => this.concurrent,
            _ => default(NoWorkTurn),
        };

        public bool HasValue => true;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out NoWorkTurn value)
        {
            value = default;
            return this.kind == 0;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out OrderedTurn value)
        {
            if (this.kind == 1)
            {
                value = this.ordered;
                return true;
            }

            value = default;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryGetValue(out DequeueTurn value)
        {
            if (this.kind == 2)
            {
                value = this.concurrent;
                return true;
            }

            value = default;
            return false;
        }
    }

    internal void SelectWork() => _ = this.SelectWork(Handoff.None);

    private WorkTurn SelectWork(Handoff handoff)
    {
        if (this.aborting)
        {
            return default(NoWorkTurn);
        }

        WorkTurn next = default(NoWorkTurn);
        bool hasSelected = false;
        int available = this.stopped ? Math.Max(1, this.concurrencyTarget) : this.concurrencyTarget;
        if (this.parkedOperations is { Count: > 0 })
        {
            this.ResumeOperations();
        }

        while (this.active < available)
        {
            if (!this.TrySelectNextTurnScope(available, out var tenant, out var key))
            {
                break;
            }

            this.ActivateTurnScope(tenant, key);
            if (key.Concurrent is { } concurrent)
            {
                this.DispatchOrHandoffConcurrentTurn(tenant, key, concurrent, handoff, ref next, ref hasSelected);
                continue;
            }

            var attempt = this.PrepareOrderedTurnAttempt(tenant, key);
            if (handoff is Handoff.Ordered or Handoff.Any && !hasSelected)
            {
                next = new OrderedTurn(tenant, key, attempt);
                hasSelected = true;
            }
            else
            {
                this.SpawnOrdered(tenant, key, attempt);
            }
        }

        return next;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void DispatchOrHandoffConcurrentTurn(
        TenantQueue tenant,
        KeyQueue key,
        ConcurrentKeyQueue concurrent,
        Handoff handoff,
        ref WorkTurn next,
        ref bool hasSelected)
    {
        var turn = this.ReserveConcurrentDequeueTurn(tenant, key, concurrent);
        if (handoff is Handoff.Concurrent or Handoff.Any && !hasSelected)
        {
            next = turn;
            hasSelected = true;
            return;
        }

        this.SpawnConcurrent(turn);
    }
#else
    internal void SelectWork() => this.SelectWork(Handoff.None, out _);

    private DequeueTurn? SelectWork(Handoff handoff, out OrderedTurn? ordered)
    {
        ordered = null;
        if (this.aborting)
        {
            return null;
        }

        DequeueTurn? next = null;
        int available = this.stopped ? Math.Max(1, this.concurrencyTarget) : this.concurrencyTarget;
        if (this.parkedOperations is { Count: > 0 })
        {
            this.ResumeOperations();
        }

        while (this.active < available)
        {
            if (!this.TrySelectNextTurnScope(available, out var tenant, out var key))
            {
                break;
            }

            this.ActivateTurnScope(tenant, key);
            if (key.Concurrent is { } concurrent)
            {
                this.DispatchOrHandoffConcurrentTurn(tenant, key, concurrent, handoff, ordered, ref next);
                continue;
            }

            var attempt = this.PrepareOrderedTurnAttempt(tenant, key);
            if (handoff is Handoff.Ordered or Handoff.Any && ordered is null && next is null)
            {
                ordered = new(tenant, key, attempt);
            }
            else
            {
                this.SpawnOrdered(tenant, key, attempt);
            }
        }

        return next;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void DispatchOrHandoffConcurrentTurn(
        TenantQueue tenant,
        KeyQueue key,
        ConcurrentKeyQueue concurrent,
        Handoff handoff,
        OrderedTurn? ordered,
        ref DequeueTurn? next)
    {
        var turn = this.ReserveConcurrentDequeueTurn(tenant, key, concurrent);
        if (handoff is Handoff.Concurrent or Handoff.Any && next is null && ordered is null)
        {
            next = turn;
            return;
        }

        this.SpawnConcurrent(turn);
    }
#endif

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TrySelectNextTurnScope(
        int available,
        [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out TenantQueue? tenant,
        [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out KeyQueue? key)
    {
        if (this.guarantees is not null)
        {
            if (!this.TryCapacityTurn(available, out tenant, out key))
            {
                return false;
            }
        }
        else
        {
            if (this.turns.First is not { } first)
            {
                tenant = null;
                key = null;
                return false;
            }

            tenant = first.Value;
            key = tenant.ReadyKeys.First!.Value;
        }

        if (ordering is PoolOrdering.FirstInFirstOut or PoolOrdering.PoolWidePriority &&
            (this.turns.Count > 1 || tenant.ReadyKeys.Count > 1))
        {
            this.SelectEarliestPoolWideScope(ref tenant, ref key);
        }

        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void SelectEarliestPoolWideScope(ref TenantQueue tenant, ref KeyQueue key)
    {
        var earliest = this.SelectReady(key).Rank;
        for (var tNode = this.turns.First; tNode is not null; tNode = tNode.Next)
        {
            for (var kNode = tNode.Value.ReadyKeys.First; kNode is not null; kNode = kNode.Next)
            {
                var candidateKey = kNode.Value;
                if (ReferenceEquals(candidateKey, key))
                {
                    continue;
                }

                var rank = this.SelectReady(candidateKey).Rank;
                if (rank >= earliest)
                {
                    continue;
                }

                tenant = tNode.Value;
                key = candidateKey;
                earliest = rank;
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ActivateTurnScope(TenantQueue tenant, KeyQueue key)
    {
        this.turns.Remove(tenant.Turn);
        tenant.ReadyKeys.Remove(key.Turn);
        ++this.active;
        ++tenant.Active;
        ++key.Active;
        ExecutionTelemetry.ChangeActive(1);
        key.PromoteForDispatch();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private DequeueTurn ReserveConcurrentDequeueTurn(TenantQueue tenant, KeyQueue key, ConcurrentKeyQueue concurrent)
    {
        var lane = concurrent.Reserve();
        var queue = lane.Queue;
        this.UpdateTurn(tenant, key);
        lane.Dependency?.Acquire();
        return new DequeueTurn(tenant, key, lane, queue);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private QueuedAttempt PrepareOrderedTurnAttempt(TenantQueue tenant, KeyQueue key)
    {
        var attempt = this.SelectReady(key);
        key.Remove(attempt);
        this.CommitStart(tenant, key, attempt);
        attempt.Dependency?.Acquire();
        this.Transition(attempt, LocalWorkState.Running);
        return attempt;
    }

    private void SpawnConcurrent(DequeueTurn turn)
    {
        var starter = Interlocked.Exchange(ref this.recycledConcurrentStart, null) ?? new ConcurrentWorkerStart(this);
        starter.Turn = turn;
        starter.Context.Capture();
        ThreadPool.UnsafeQueueUserWorkItem(starter, preferLocal: false);
    }

    private void SpawnOrdered(TenantQueue tenant, KeyQueue key, QueuedAttempt attempt)
    {
        var starter = Interlocked.Exchange(ref this.recycledOrderedStart, null) ?? new OrderedWorkerStart(this);
        starter.Prepare(tenant, key, attempt);
        starter.Context.Capture();
        ThreadPool.UnsafeQueueUserWorkItem(starter, preferLocal: false);
    }

    /// <summary>Moves captured execution state off a recycled starter before publishing it for reuse.</summary>
    [ResourcePrimitive]
    private struct WorkerContext : IDisposable
    {
        internal ExecutionContext? Value { get; private set; }

        internal void Capture() => this.Value = ExecutionContext.Capture();

        public readonly void Dispose() => this.Value?.Dispose();
    }

    private sealed class ConcurrentWorkerStart(LocalPool pool) : IThreadPoolWorkItem
    {
        internal DequeueTurn Turn;
        internal WorkerContext Context;

        public void Execute()
        {
            var turn = this.Turn;
            using var context = this.Context;
            this.Turn = default;
            this.Context = default;
            Interlocked.CompareExchange(ref pool.recycledConcurrentStart, this, null);
            if (context.Value is { } ctx)
            {
                ExecutionContext.Run(ctx, static state =>
                {
                    var (p, t) = ((LocalPool, DequeueTurn))state!;
                    _ = p.DequeueAndRunAsync(t.Tenant, t.Key, t.Lane, t.Queue);
                }, (pool, turn));
                return;
            }

            _ = pool.DequeueAndRunAsync(turn.Tenant, turn.Key, turn.Lane, turn.Queue);
        }
    }

    private sealed class OrderedWorkerStart(LocalPool pool) : IThreadPoolWorkItem
    {
        private TenantQueue? tenant;
        private KeyQueue? key;
        private QueuedAttempt? attempt;
        internal WorkerContext Context;

        internal void Prepare(TenantQueue targetTenant, KeyQueue targetKey, QueuedAttempt targetAttempt)
        {
            this.tenant = targetTenant;
            this.key = targetKey;
            this.attempt = targetAttempt;
        }

        public void Execute()
        {
            var t = this.tenant!;
            var k = this.key!;
            var a = this.attempt!;
            using var context = this.Context;
            this.tenant = null;
            this.key = null;
            this.attempt = null;
            this.Context = default;
            Interlocked.CompareExchange(ref pool.recycledOrderedStart, this, null);
            if (context.Value is { } ctx)
            {
                ExecutionContext.Run(ctx, static state =>
                {
                    var (p, tenantQueue, keyQueue, queuedAttempt) = ((LocalPool, TenantQueue, KeyQueue, QueuedAttempt))state!;
                    _ = p.RunAsync(tenantQueue, keyQueue, queuedAttempt);
                }, (pool, t, k, a));
                return;
            }

            _ = pool.RunAsync(t, k, a);
        }
    }

    private void CommitStart(TenantQueue tenant, KeyQueue key, QueuedAttempt attempt)
    {
        --tenant.Pending;
        --this.pending;
        this.SignalCapacity();
        ExecutionTelemetry.ChangePending(-1);
        this.queuedStops?.Remove(attempt.WorkId);
        attempt.LeaveQueue();
        this.UpdateTurn(tenant, key);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ValueTask InvokeAndClearOrderedAttempt(ref QueuedAttempt attempt, CancellationToken abort)
    {
        var current = attempt;
        attempt = null!;
        return current.RunAsync(abort);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private Handoff ResolveOrderedHandoffMode(int handoffs)
    {
        if (handoffs >= MaximumOrderedHandoffs)
        {
            return Handoff.None;
        }

        return this.workerReuse is not null ? Handoff.Any : Handoff.Ordered;
    }

    private void ReleaseFaultedOrderedSlot(TenantQueue tenant, KeyQueue key, LocalDependency? dependency)
    {
        using var poolScope = this.EnterPool();
#if NET11_0_OR_GREATER
        _ = this.ReleaseSlot(tenant, key, dependency, Handoff.None);
#else
        _ = this.ReleaseSlot(tenant, key, dependency, Handoff.None, out _);
#endif
    }

    private async Task RunAsync(TenantQueue tenant, KeyQueue key, QueuedAttempt attempt, int handoffs = 0)
    {
        var abort = this.abortSignal.Token;
        while (true)
        {
            var dependency = attempt.Dependency;
            try
            {
                await InvokeAndClearOrderedAttempt(ref attempt, abort);
            }
            catch
            {
                this.ReleaseFaultedOrderedSlot(tenant, key, dependency);
                throw;
            }

            var mode = this.ResolveOrderedHandoffMode(handoffs);
#if NET11_0_OR_GREATER
            var nextTurn = this.ReleaseCompletedOrderedSlot(tenant, key, dependency, mode);
            switch (nextTurn)
            {
                case DequeueTurn concurrentTurn:
                    await this.DequeueAndRunAsync(concurrentTurn.Tenant, concurrentTurn.Key, concurrentTurn.Lane, concurrentTurn.Queue, handoffs + 1);
                    return;
                case OrderedTurn turn:
                    (tenant, key, attempt) = turn;
                    ++handoffs;
                    break;
                case NoWorkTurn:
                    return;
            }
#else
            var nextConcurrent = this.ReleaseCompletedOrderedSlot(tenant, key, dependency, mode, out var nextOrdered);
            if (nextConcurrent is { } concurrentTurn)
            {
                await this.DequeueAndRunAsync(concurrentTurn.Tenant, concurrentTurn.Key, concurrentTurn.Lane, concurrentTurn.Queue, handoffs + 1);
                return;
            }

            if (nextOrdered is not { } turn)
            {
                return;
            }

            (tenant, key, attempt) = turn;
            ++handoffs;
#endif
        }
    }

#if NET11_0_OR_GREATER
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private WorkTurn ReleaseCompletedOrderedSlot(TenantQueue tenant, KeyQueue key, LocalDependency? dependency, Handoff mode)
    {
        using var poolScope = this.EnterPool();
        return this.ReleaseSlot(tenant, key, dependency, mode);
    }

    private WorkTurn ReleaseSlot(TenantQueue tenant, KeyQueue key, LocalDependency? dependency, bool handoff = false) =>
        this.ReleaseSlot(tenant, key, dependency, handoff ? Handoff.Concurrent : Handoff.None);

    private WorkTurn ReleaseSlot(TenantQueue tenant, KeyQueue key, LocalDependency? dependency, Handoff handoff)
    {
        --tenant.Active;
        --key.Active;
        --this.active;
        ExecutionTelemetry.ChangeActive(-1);
        this.UpdateTurn(tenant, key);
        dependency?.Release(this);
        var next = this.SelectWork(handoff);
        this.SignalDrained();
        return next;
    }
#else
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private DequeueTurn? ReleaseCompletedOrderedSlot(
        TenantQueue tenant,
        KeyQueue key,
        LocalDependency? dependency,
        Handoff mode,
        out OrderedTurn? nextOrdered)
    {
        using var poolScope = this.EnterPool();
        return this.ReleaseSlot(tenant, key, dependency, mode, out nextOrdered);
    }

    private DequeueTurn? ReleaseSlot(TenantQueue tenant, KeyQueue key, LocalDependency? dependency, bool handoff = false) =>
        this.ReleaseSlot(tenant, key, dependency, handoff ? Handoff.Concurrent : Handoff.None, out _);

    private DequeueTurn? ReleaseSlot(TenantQueue tenant, KeyQueue key, LocalDependency? dependency, Handoff handoff,
        out OrderedTurn? ordered)
    {
        --tenant.Active;
        --key.Active;
        --this.active;
        ExecutionTelemetry.ChangeActive(-1);
        this.UpdateTurn(tenant, key);
        dependency?.Release(this);
        var next = this.SelectWork(handoff, out ordered);
        this.SignalDrained();
        return next;
    }
#endif

    private QueuedAttempt SelectReady(KeyQueue key) => dependencies.Count == 0 ? key.Ordered!.Select() : key.Ordered!.SelectEligible();

    internal void RefreshDependencyEligibility()
    {
        foreach (var tenant in this.tenants.Values)
        {
            foreach (var key in tenant.Keys.Values)
            {
                this.UpdateTurn(tenant, key);
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryResolveTenantLocked(string tenantName, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out TenantQueue? tenant)
    {
        if (this.lastTenant is { Attached: true } cached && StringComparer.Ordinal.Equals(cached.Name, tenantName))
        {
            tenant = cached;
            return true;
        }

        if (!this.tenants.TryGetValue(tenantName, out tenant))
        {
            return false;
        }

        this.lastTenant = tenant;
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void UpdateTurnAfterAdmit(TenantQueue tenant, KeyQueue key)
    {
        if (!this.hasDependencies && key.Turn.List is not null && tenant.Turn.List is not null)
        {
            ++key.ReadyPending;
            ++tenant.ReadyPending;
            return;
        }

        this.UpdateTurnCore(tenant, key, removeEmpty: false);
    }

    private void UpdateTurn(TenantQueue tenant, KeyQueue key) => this.UpdateTurnCore(tenant, key, removeEmpty: true);

    private void UpdateTurnCore(TenantQueue tenant, KeyQueue key, bool removeEmpty)
    {
        int available = key.CountAvailable(this.hasDependencies);
        bool keyEligible = available > 0 && key.Active < (limits.FairnessKey?.Concurrency ?? perTenantConcurrency);
        UpdateQueue(tenant.ReadyKeys, key.Turn, keyEligible);
        bool tenantHasSlot = tenant.Active < perTenantConcurrency;
        UpdateQueue(this.turns, tenant.Turn, tenant.ReadyKeys.Count != 0 && tenantHasSlot);

        var keyReady = keyEligible ? available : 0;
        tenant.ReadyPending += keyReady - key.ReadyPending;
        key.ReadyPending = keyReady;
        var blocked = tenantHasSlot ? tenant.Pending - tenant.ReadyPending : tenant.Pending;
        if (blocked != tenant.Blocked)
        {
            int difference = blocked - tenant.Blocked;
            this.blocked += difference;
            ExecutionTelemetry.ChangeBlocked(difference);
            tenant.Blocked = blocked;
        }

        if (!removeEmpty)
        {
            return;
        }

        if (key.Active == 0 && key.Count == 0 && key.Parked == 0)
        {
            key.Attached = false;
            tenant.Keys.Remove(key.Name);
            tenant.RecycleKeyQueue(this, key);
        }

        if (tenant.Active != 0 || tenant.Pending != 0 || tenant.ParkingReserve != 0)
        {
            return;
        }

        tenant.Attached = false;
        this.tenants.Remove(tenant.Name);
        if (this.recycledTenant is { } previousTenant && !ReferenceEquals(previousTenant, tenant))
        {
            previousTenant.ReleaseRecycledKeyLanes(this);
        }

        this.recycledTenant = tenant;
    }

    internal int RecycledNullLaneCountForTest => this.recycledNullLaneCount;

    internal int MaxPooledArenaLanesForTest => this.maxPooledArenaLanes;

    internal bool HasFastPriorityTopArenaForTest(string tenant) =>
        this.fastEngine?.HasTenantPriorityTopArenaForTest(tenant) ?? false;

    private DequeueLane RentNullLane(int stripes)
    {
        if (this.recycledNullLanes is { } cache)
        {
            for (int i = this.recycledNullLaneCount - 1; i >= 0; i--)
            {
                var candidate = cache[i]!;
                if (candidate.Stripes != stripes)
                {
                    continue;
                }

                int last = --this.recycledNullLaneCount;
                cache[i] = cache[last];
                cache[last] = null;
                return candidate;
            }
        }

        if (this.liveArenaNullLanes < this.maxPooledArenaLanes)
        {
            ++this.liveArenaNullLanes;
            return new DequeueLane(null, stripes, PriorityQueueStripeAllocation.Eager, arenaPooled: true);
        }

        return new DequeueLane(null, stripes, PriorityQueueStripeAllocation.Lazy, arenaPooled: false);
    }

    private void ReturnNullLane(DequeueLane lane)
    {
        if (lane.Dependency is not null || !lane.IsArenaPooled)
        {
            return;
        }

        lane.ResetIdle(retainSinglePage: true);
        if (this.stopped)
        {
            --this.liveArenaNullLanes;
            return;
        }

        if (this.recycledNullLaneCount < this.maxPooledArenaLanes)
        {
            (this.recycledNullLanes ??= new DequeueLane?[this.maxPooledArenaLanes])[this.recycledNullLaneCount++] = lane;
        }
        else
        {
            --this.liveArenaNullLanes;
        }
    }

    private void ClearRecycledNullLanes()
    {
        if (this.recycledNullLanes is { } cache && this.recycledNullLaneCount > 0)
        {
            Array.Clear(cache, 0, this.recycledNullLaneCount);
            this.recycledNullLaneCount = 0;
        }

        this.liveArenaNullLanes = 0;
    }

    private TenantQueue RentTenantQueue(string tenantName)
    {
        if (this.recycledTenant is { } cached && StringComparer.Ordinal.Equals(cached.Name, tenantName))
        {
            this.recycledTenant = null;
            return cached;
        }

        return new TenantQueue(tenantName);
    }

    private static void UpdateQueue<T>(LinkedList<T> turns, LinkedListNode<T> turn, bool eligible)
    {
        if (eligible && turn.List is null)
        {
            turns.AddLast(turn);
        }
        else if (!eligible && turn.List is not null)
        {
            turns.Remove(turn);
        }
    }

    private void Transition(QueuedAttempt attempt, LocalWorkState state)
    {
        var observed = attempt.Observed;
        if (this.history is null && observed is null)
        {
            return;
        }

        var now = clock.GetUtcNow();
        this.history?.Transition(attempt.WorkId, state, now);
        if (observed is not null)
        {
            this.Observer!.Record(observed.Notice with
            {
                At = now,
                State = state,
                AttemptCount = attempt.AttemptCount,
                Duration = observed.Duration,
                FailureType = observed.FailureType,
            });
        }
    }

    private void RecordTerminalTransition(QueuedAttempt attempt, LocalWorkState state)
    {
        using (this.EnterPool())
        {
            this.Transition(attempt, state);
        }
    }

    private void SignalCapacity()
    {
        if (this.waiterHead is null)
        {
            return;
        }

        ++this.capacityEpoch;
        this.WakeOneCapacityWaiter();
    }

    private void SignalCapacityFromFast()
    {
        using (this.EnterPool())
        {
            this.SignalCapacity();
        }
    }

    private void SignalDrainedFromFast()
    {
        using (this.EnterPool())
        {
            this.SignalDrained();
        }
    }

    private CapacityWaiter EnqueueCapacityWaiter(long epoch, bool head)
    {
        CapacityWaiter waiter;
        if (this.recycledWaiters is { } pooled)
        {
            this.recycledWaiters = pooled.Next;
            pooled.Next = null;
            --this.recycledWaiterCount;
            waiter = pooled;
        }
        else
        {
            waiter = new CapacityWaiter();
        }

        waiter.Arm(epoch);
        this.LinkCapacityWaiter(waiter, head);
        return waiter;
    }

    private void ReenqueueCapacityWaiter(CapacityWaiter waiter, long epoch, bool head)
    {
        waiter.Arm(epoch);
        this.LinkCapacityWaiter(waiter, head);
    }

    private void LinkCapacityWaiter(CapacityWaiter waiter, bool head)
    {
        waiter.InList = true;
        if (this.waiterHead is null)
        {
            this.waiterHead = this.waiterTail = waiter;
            return;
        }

        if (head)
        {
            waiter.Next = this.waiterHead;
            this.waiterHead.Prev = waiter;
            this.waiterHead = waiter;
            return;
        }

        waiter.Prev = this.waiterTail;
        this.waiterTail!.Next = waiter;
        this.waiterTail = waiter;
    }

    private void RecycleCapacityWaiterLocked(CapacityWaiter waiter)
    {
        if (this.stopped || this.recycledWaiterCount >= MaxRecycledWaiters)
        {
            return;
        }

        waiter.ResetForPool();
        waiter.Next = this.recycledWaiters;
        this.recycledWaiters = waiter;
        ++this.recycledWaiterCount;
    }

    private void RemoveCapacityWaiter(CapacityWaiter waiter)
    {
        if (!waiter.InList)
        {
            return;
        }

        if (waiter.Prev is not null)
        {
            waiter.Prev.Next = waiter.Next;
        }
        else
        {
            this.waiterHead = waiter.Next;
        }

        if (waiter.Next is not null)
        {
            waiter.Next.Prev = waiter.Prev;
        }
        else
        {
            this.waiterTail = waiter.Prev;
        }

        waiter.Prev = null;
        waiter.Next = null;
        waiter.InList = false;
    }

    private void WakeOneCapacityWaiter()
    {
        if (this.waiterHead is not { } head)
        {
            return;
        }

        this.RemoveCapacityWaiter(head);
        head.Woken = true;
        head.TrySignal();
    }

    private void WakeNextForEpoch(long epoch)
    {
        if (this.waiterHead is { } head && head.EnqueuedEpoch < epoch)
        {
            this.WakeOneCapacityWaiter();
        }
    }

    private void WakeAllCapacityWaiters()
    {
        ++this.capacityEpoch;
        while (this.waiterHead is not null)
        {
            this.WakeOneCapacityWaiter();
        }
    }

    [ResourcePrimitive]
    private sealed class CapacityWaiter : IValueTaskSource
    {
        private ManualResetValueTaskSourceCore<bool> core = new() { RunContinuationsAsynchronously = true };
        private int signaled;

        internal long EnqueuedEpoch;
        internal bool InList;
        internal bool Woken;
        internal bool CompletedWait;
        internal short Token;
        internal CapacityWaiter? Prev;
        internal CapacityWaiter? Next;

        internal void Arm(long epoch)
        {
            this.core.Reset();
            Volatile.Write(ref this.signaled, 0);
            this.EnqueuedEpoch = epoch;
            this.InList = false;
            this.Woken = false;
            this.CompletedWait = false;
            this.Prev = null;
            this.Next = null;
            this.Token = this.core.Version;
        }

        internal void ResetForPool()
        {
            this.core.Reset();
            Volatile.Write(ref this.signaled, 1);
            this.EnqueuedEpoch = 0;
            this.InList = false;
            this.Woken = false;
            this.CompletedWait = false;
            this.Prev = null;
            this.Next = null;
        }

        internal void TrySignal()
        {
            if (Interlocked.Exchange(ref this.signaled, 1) == 0)
            {
                this.core.SetResult(true);
            }
        }

        internal ValueTask WaitAsync(short token) => new(this, token);

        void IValueTaskSource.GetResult(short token) => this.core.GetResult(token);

        ValueTaskSourceStatus IValueTaskSource.GetStatus(short token) => this.core.GetStatus(token);

        void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
            this.core.OnCompleted(continuation, state, token, flags);
    }

    private void SignalDrained()
    {
        if (this.TotalActive != 0 || this.TotalPending != 0 || this.parkingReserve != 0)
        {
            return;
        }

        this.ClearCallerRelays();
        this.fastEngine?.SweepDrainedTenants(clearAll: this.stopped);
        this.idle?.TrySetResult();
        this.idle = null;
        if (!this.stopped)
        {
            this.fastEngine?.ClearDrainObserver();
            return;
        }

        this.recycledWaiters = null;
        this.recycledWaiterCount = 0;
        this.recycledTenant?.ReleaseRecycledKeyLanes(this);
        this.recycledTenant = null;
        this.ClearRecycledNullLanes();
        this.Observer?.Complete();
        if (!this.aborting && !this.drained.Task.IsCompleted)
        {
            this.abortSignal.Dispose();
        }

        this.drained.TrySetResult();
    }

    private sealed class TenantQueue(string name)
    {
        private KeyQueue? recycledKey;

        internal string Name { get; } = name;

        internal bool Attached { get; set; }

        internal KeyQueue? LastKey { get; set; }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool TryResolveKeyLocked(string keyName, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out KeyQueue? key)
        {
            if (this.LastKey is { Attached: true } cached && StringComparer.Ordinal.Equals(cached.Name, keyName))
            {
                key = cached;
                return true;
            }

            if (!this.Keys.TryGetValue(keyName, out key))
            {
                return false;
            }

            this.LastKey = key;
            return true;
        }

        internal int Active { get; set; }

        internal int Pending { get; set; }

        internal int ParkingReserve { get; set; }

        internal int ReadyPending { get; set; }

        internal int Blocked { get; set; }

        private LinkedListNode<TenantQueue>? turn;

        internal LinkedListNode<TenantQueue> Turn => this.turn ??= new(this);

        internal Dictionary<string, KeyQueue> Keys { get; } = new(StringComparer.Ordinal);

        internal LinkedList<KeyQueue> ReadyKeys { get; } = new();

        internal void RecycleKeyQueue(LocalPool pool, KeyQueue key)
        {
            if (key.CanRecycleIdle)
            {
                if (this.recycledKey is { } evicted && !ReferenceEquals(evicted, key))
                {
                    evicted.ReleaseIdleLanes(pool);
                }

                this.recycledKey = key;
            }
            else
            {
                key.ReleaseIdleLanes(pool);
            }
        }

        internal void ReleaseRecycledKeyLanes(LocalPool pool)
        {
            if (this.recycledKey is not { } cached)
            {
                return;
            }

            cached.ReleaseIdleLanes(pool);
            this.recycledKey = null;
        }

        internal KeyQueue RentKeyQueue(LocalPool pool, string keyName, RelaxedDispatchTopology? topology, bool projected, int projectedStripes)
        {
            if (this.recycledKey is { } cached && StringComparer.Ordinal.Equals(cached.Name, keyName))
            {
                this.recycledKey = null;
                return cached;
            }

            return new KeyQueue(pool, keyName, topology, projected, projectedStripes);
        }
    }

    private sealed class KeyQueue
    {
        private readonly LocalPool ownerPool;
        private readonly RelaxedDispatchTopology? shallowTopology;
        private readonly int cpqStripes;
        private ConcurrentKeyQueue? growing;
        private int copiedStripes;

        internal KeyQueue(LocalPool ownerPool, string name, RelaxedDispatchTopology? topology, bool projected, int projectedStripes)
        {
            this.ownerPool = ownerPool;
            this.Name = name;
            if (topology is null)
            {
                this.Ordered = new(null);
            }
            else if (projected && topology.StripeCount > 1)
            {
                this.shallowTopology = topology;
                this.cpqStripes = projectedStripes;
                this.Ordered = new(topology);
            }
            else
            {
                this.cpqStripes = projected ? projectedStripes : topology.StripeCount;
                this.Concurrent = new(ownerPool, this.cpqStripes);
            }
        }

        internal string Name { get; }

        internal bool Attached { get; set; }

        internal int Parked { get; set; }

        internal int Active { get; set; }

        internal int ReadyPending { get; set; }

        private LinkedListNode<KeyQueue>? turn;

        internal LinkedListNode<KeyQueue> Turn => this.turn ??= new(this);

        internal PendingAttempts? Ordered { get; private set; }

        internal ConcurrentKeyQueue? Concurrent { get; private set; }

        internal bool CanRecycleIdle => this.shallowTopology is null && this.growing is null;

        internal void ReleaseIdleLanes(LocalPool pool)
        {
            this.Concurrent?.ReleaseIdleLanes(pool);
            this.growing?.ReleaseIdleLanes(pool);
        }

        internal int Count => this.Concurrent is { } concurrent ? concurrent.Count : this.Ordered!.Count + (this.growing?.Count ?? 0);

        internal int CountAvailable(bool hasDependencies)
        {
            if (this.Concurrent is { } concurrent)
            {
                return concurrent.Available;
            }

            if (!hasDependencies)
            {
                return this.Ordered!.Count + (this.growing?.Count ?? 0);
            }

            return this.Ordered!.CountEligible() + (this.growing?.Available ?? 0);
        }

        internal void PromoteForDispatch()
        {
            if (this.growing is null)
            {
                return;
            }

            this.Ordered!.MoveAllTo(this.growing);
            this.Concurrent = this.growing;
            this.Ordered = null;
            this.growing = null;
            this.copiedStripes = 0;
        }

        internal void Add(QueuedAttempt attempt)
        {
            if (this.Concurrent is { } queue)
            {
                queue.Add(attempt);
                return;
            }

            var ordered = this.Ordered!;
            if (this.shallowTopology is null || (this.growing is null && ordered.Count < this.shallowTopology.StripeCount))
            {
                ordered.Add(attempt);
                return;
            }

            this.growing ??= new(this.ownerPool, this.cpqStripes);
            int stripe = this.shallowTopology.GetStripe(attempt.Rank.AdmissionSequence);
            if (stripe < this.copiedStripes)
            {
                this.growing.Add(attempt);
            }
            else
            {
                ordered.Add(attempt);
            }

            ordered.MoveStripeTo(this.copiedStripes++, this.growing);
            if (this.copiedStripes != this.shallowTopology.StripeCount)
            {
                return;
            }

            this.Concurrent = this.growing;
            this.Ordered = null;
            this.growing = null;
            this.copiedStripes = 0;
        }

        internal bool Remove(QueuedAttempt attempt)
        {
            if (this.Concurrent is { } concurrent)
            {
                return concurrent.Cancel(attempt);
            }

            if (this.growing is null)
            {
                return this.Ordered!.Remove(attempt);
            }

            int stripe = this.shallowTopology!.GetStripe(attempt.Rank.AdmissionSequence);
            bool removed = stripe < this.copiedStripes ? this.growing.Cancel(attempt) : this.Ordered!.Remove(attempt);
            if (!removed)
            {
                return false;
            }

            if (this.Ordered!.Count + this.growing.Count != 0)
            {
                return true;
            }

            this.growing.ReleaseIdleLanes(this.ownerPool);
            this.growing = null;
            this.copiedStripes = 0;
            return true;
        }

        internal QueuedAttempt Any() =>
            this.Concurrent?.Any() ?? (this.Ordered!.Count > 0 ? this.Ordered.Select() : this.growing!.Any());

        internal int CancelMatching(CallerRelay? relay, LocalPool pool)
        {
            if (this.Concurrent is { } concurrent)
            {
                return concurrent.CancelMatching(relay, pool);
            }

            int cancelled = this.Ordered!.CancelMatching(relay, pool);
            if (this.growing is { } growing)
            {
                cancelled += growing.CancelMatching(relay, pool);
                if (this.Ordered.Count + growing.Count == 0)
                {
                    growing.ReleaseIdleLanes(this.ownerPool);
                    this.growing = null;
                    this.copiedStripes = 0;
                }
            }

            return cancelled;
        }
    }

    private sealed class PendingAttempts
    {
        private const int SmallStripeThreshold = 8;

        private readonly RelaxedDispatchTopology? topology;
        private readonly ulong[]? occupied;
        private QueuedAttempt?[]? fifoRing;
        private int fifoHead;
        private int fifoTail;
        private int fifoOccupied;
        private DispatchRank lastFifoRank = new(long.MinValue, long.MinValue);
        private (DispatchRank Rank, QueuedAttempt Attempt)[]? minHeap;
        private QueuedAttempt?[]? smallStripes;
        private int smallStripeUsed;
        private object?[]? stripeBuckets;

        internal PendingAttempts(RelaxedDispatchTopology? topology)
        {
            this.topology = topology;
            if (topology is null)
            {
                this.fifoRing = new QueuedAttempt?[8];
                return;
            }

            this.occupied = new ulong[(topology.StripeCount + 63) / 64];
        }

        internal int Count { get; private set; }

        internal void MoveStripeTo(int index, ConcurrentKeyQueue target)
        {
            var words = this.occupied!;
            ulong mask = 1UL << (index & 63);
            if ((words[index >> 6] & mask) == 0)
            {
                return;
            }

            words[index >> 6] &= ~mask;

            if (this.stripeBuckets is { } buckets)
            {
                this.MoveBucketStripeTo(buckets, index, target);
                return;
            }

            var small = this.smallStripes!;
            int iPos = 0;
            while (iPos < this.smallStripeUsed)
            {
                var candidate = small[iPos]!;
                if (candidate.LaneSlot == index)
                {
                    small[iPos] = small[--this.smallStripeUsed];
                    small[this.smallStripeUsed] = null;
                    --this.Count;
                    target.Add(candidate);
                }
                else
                {
                    ++iPos;
                }
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void MoveBucketStripeTo(object?[] buckets, int index, ConcurrentKeyQueue target)
        {
            var existing = buckets[index];
            buckets[index] = null;
            if (existing is QueuedAttempt single)
            {
                --this.Count;
                target.Add(single);
                return;
            }

            if (existing is not StripeBucket bucket)
            {
                return;
            }

            int bucketCount = bucket.Count;
            this.Count -= bucketCount;
            var firstDep = bucket.Items[0]!.Dependency;
            if (HasUniformDependency(bucket.Items, bucketCount, firstDep))
            {
                target.AddRange(firstDep, bucket.Items.AsSpan(0, bucketCount)!);
                return;
            }

            for (int i = 0; i < bucketCount; i++)
            {
                target.Add(bucket.Items[i]!);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool HasUniformDependency(QueuedAttempt?[] items, int count, LocalDependency? firstDep)
        {
            for (int i = 1; i < count; i++)
            {
                if (!ReferenceEquals(items[i]!.Dependency, firstDep))
                {
                    return false;
                }
            }

            return true;
        }

        internal void MoveAllTo(ConcurrentKeyQueue target)
        {
            int remaining = this.Count;
            if (remaining <= 0)
            {
                return;
            }

            if (remaining == 1 || this.stripeBuckets is null)
            {
                foreach (int stripe in BitMask64.SetBits(this.occupied.AsSpan()))
                {
                    this.MoveStripeTo(stripe, target);
                }

                return;
            }

            using var lease = PooledArrayLease<QueuedAttempt>.Rent(remaining);
            int gathered = this.GatherAllStripeBuckets(lease.Span, out var commonDep, out bool uniform);
            this.Count -= gathered;
            var span = lease.Span[..gathered];
            if (uniform)
            {
                target.AddRange(commonDep, span);
                return;
            }

            for (int i = 0; i < span.Length; i++)
            {
                target.Add(span[i]);
            }
        }

        private int GatherAllStripeBuckets(
            Span<QueuedAttempt> destination,
            out LocalDependency? commonDep,
            out bool uniform)
        {
            int gathered = 0;
            commonDep = null;
            uniform = true;
            var words = this.occupied!;
            var buckets = this.stripeBuckets!;
            foreach (int stripe in BitMask64.SetBits(words.AsSpan()))
            {
                var existing = buckets[stripe];
                buckets[stripe] = null;
                AppendGatheredStripeEntry(existing, destination, ref gathered, ref commonDep, ref uniform);
            }

            Array.Clear(words);
            return gathered;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void AppendGatheredStripeEntry(
            object? existing,
            Span<QueuedAttempt> destination,
            ref int gathered,
            ref LocalDependency? commonDep,
            ref bool uniform)
        {
            if (existing is QueuedAttempt single)
            {
                RecordGatheredAttempt(single, destination, ref gathered, ref commonDep, ref uniform);
                return;
            }

            if (existing is not StripeBucket bucket)
            {
                return;
            }

            for (int i = 0; i < bucket.Count; i++)
            {
                RecordGatheredAttempt(bucket.Items[i]!, destination, ref gathered, ref commonDep, ref uniform);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void RecordGatheredAttempt(
            QueuedAttempt item,
            Span<QueuedAttempt> destination,
            ref int gathered,
            ref LocalDependency? commonDep,
            ref bool uniform)
        {
            if (gathered == 0)
            {
                commonDep = item.Dependency;
            }
            else if (!ReferenceEquals(item.Dependency, commonDep))
            {
                uniform = false;
            }

            destination[gathered++] = item;
        }

        internal void Add(QueuedAttempt attempt)
        {
            if (this.topology is null)
            {
                if (this.minHeap is not null)
                {
                    this.HeapAdd(attempt);
                    return;
                }

                if (this.Count > 0 && attempt.Rank < this.lastFifoRank)
                {
                    this.PromoteFifoToHeap();
                    this.HeapAdd(attempt);
                    return;
                }

                this.lastFifoRank = attempt.Rank;
                this.FifoAdd(attempt);
                return;
            }

            int stripe = this.topology.GetStripe(attempt.Rank.AdmissionSequence);
            this.occupied![stripe >> 6] |= 1UL << (stripe & 63);
            if (this.stripeBuckets is null)
            {
                if (this.Count < SmallStripeThreshold && this.topology.StripeCount > SmallStripeThreshold)
                {
                    var small = this.smallStripes ??= new QueuedAttempt?[SmallStripeThreshold];
                    attempt.LaneSlot = stripe;
                    small[this.smallStripeUsed++] = attempt;
                    ++this.Count;
                    return;
                }

                this.SpillSmallStripesToBuckets();
            }

            this.BucketAdd(stripe, attempt);
            ++this.Count;
        }

        internal bool Remove(QueuedAttempt attempt)
        {
            if (this.Count == 0)
            {
                return false;
            }

            if (this.topology is null)
            {
                return this.minHeap is not null ? this.HeapRemove(attempt) : this.FifoRemove(attempt);
            }

            int stripe = this.topology.GetStripe(attempt.Rank.AdmissionSequence);
            ulong mask = 1UL << (stripe & 63);
            if ((this.occupied![stripe >> 6] & mask) == 0)
            {
                return false;
            }

            if (this.stripeBuckets is { } buckets)
            {
                return this.TryRemoveFromBucketSlot(buckets, stripe, mask, attempt);
            }

            var small = this.smallStripes!;
            int foundIndex = -1;
            bool anotherInStripe = false;
            for (int i = 0; i < this.smallStripeUsed; i++)
            {
                var entry = small[i]!;
                if (ReferenceEquals(entry, attempt))
                {
                    foundIndex = i;
                }
                else if (entry.LaneSlot == stripe)
                {
                    anotherInStripe = true;
                }
            }

            if (foundIndex < 0)
            {
                return false;
            }

            small[foundIndex] = small[--this.smallStripeUsed];
            small[this.smallStripeUsed] = null;
            if (!anotherInStripe)
            {
                this.occupied[stripe >> 6] &= ~mask;
            }

            --this.Count;
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryRemoveFromBucketSlot(object?[] buckets, int stripe, ulong mask, QueuedAttempt attempt)
        {
            var existing = buckets[stripe];
            if (existing is null)
            {
                return false;
            }

            if (existing is QueuedAttempt single)
            {
                if (!ReferenceEquals(single, attempt))
                {
                    return false;
                }

                buckets[stripe] = null;
                this.occupied![stripe >> 6] &= ~mask;
                --this.Count;
                return true;
            }

            var bucket = (StripeBucket)existing;
            if (!bucket.Remove(attempt))
            {
                return false;
            }

            if (bucket.Count == 1)
            {
                buckets[stripe] = bucket.Items[0];
            }
            else if (bucket.Count == 0)
            {
                buckets[stripe] = null;
                this.occupied![stripe >> 6] &= ~mask;
            }

            --this.Count;
            return true;
        }

        internal QueuedAttempt Select()
        {
            if (this.topology is null)
            {
                if (this.minHeap is { } heap)
                {
                    return this.Count > 0 ? heap[0].Attempt : throw new InvalidOperationException("An eligible local queue was empty.");
                }

                var ring = this.fifoRing!;
                int mask = ring.Length - 1;
                while (this.fifoOccupied > 0 && ring[this.fifoHead] is null)
                {
                    this.fifoHead = (this.fifoHead + 1) & mask;
                    --this.fifoOccupied;
                }

                return this.fifoOccupied > 0 && ring[this.fifoHead] is { } front
                    ? front
                    : throw new InvalidOperationException("An eligible local queue was empty.");
            }

            int stripeCount = this.topology.StripeCount;
            if (stripeCount == 1)
            {
                return this.Head(0) ?? throw new InvalidOperationException("An eligible local queue was empty.");
            }

            var rng = Random.Shared;
            int firstStripe = rng.Next(stripeCount);
            int secondStripe = rng.Next(stripeCount);
            var first = this.Head(firstStripe);
            var second = firstStripe == secondStripe ? first : this.Head(secondStripe);
            if (first is not null)
            {
                return second is not null && second.Rank < first.Rank ? second : first;
            }

            if (second is not null)
            {
                return second;
            }

            return this.FirstOccupiedFrom(rng.Next(stripeCount))
                ?? throw new InvalidOperationException("An eligible local queue was empty.");
        }

        internal int CountEligible()
        {
            if (this.topology is null)
            {
                return this.minHeap is { } heap
                    ? CountHeapEligible(heap, this.Count)
                    : this.CountRingEligible();
            }

            if (this.stripeBuckets is null)
            {
                return this.CountSmallStripesEligible();
            }

            int eligible = 0;
            var buckets = this.stripeBuckets;
            foreach (int stripe in BitMask64.SetBits(this.occupied.AsSpan()))
            {
                eligible += CountBucketEntryEligible(buckets[stripe]);
            }

            return eligible;
        }

        private static int CountHeapEligible((DispatchRank Rank, QueuedAttempt Attempt)[] heap, int count)
        {
            int eligible = 0;
            for (int i = 0; i < count; i++)
            {
                if (heap[i].Attempt.Eligible)
                {
                    ++eligible;
                }
            }

            return eligible;
        }

        private int CountRingEligible()
        {
            int eligible = 0;
            var ring = this.fifoRing!;
            int mask = ring.Length - 1;
            int pos = this.fifoHead;
            for (int step = 0; step < this.fifoOccupied; step++, pos = (pos + 1) & mask)
            {
                if (ring[pos] is { Eligible: true })
                {
                    ++eligible;
                }
            }

            return eligible;
        }

        private int CountSmallStripesEligible()
        {
            int eligible = 0;
            var small = this.smallStripes;
            for (int i = 0; i < this.smallStripeUsed; i++)
            {
                if (small![i]!.Eligible)
                {
                    ++eligible;
                }
            }

            return eligible;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int CountBucketEntryEligible(object? entry)
        {
            if (entry is QueuedAttempt single)
            {
                return single.Eligible ? 1 : 0;
            }

            if (entry is not StripeBucket bucket)
            {
                return 0;
            }

            int eligible = 0;
            for (int i = 0; i < bucket.Count; i++)
            {
                if (bucket.Items[i]!.Eligible)
                {
                    ++eligible;
                }
            }

            return eligible;
        }

        internal QueuedAttempt SelectEligible()
        {
            if (this.topology is null)
            {
                return this.minHeap is { } heap
                    ? SelectHeapEligible(heap, this.Count)
                    : this.SelectRingEligible();
            }

            return this.topology.SelectEligible(this.EligibleHead, static item => item.Rank, Random.Shared)
                ?? throw new InvalidOperationException("A ready key had no eligible attempt.");
        }

        private static QueuedAttempt SelectHeapEligible((DispatchRank Rank, QueuedAttempt Attempt)[] heap, int count)
        {
            QueuedAttempt? best = null;
            for (int i = 0; i < count; i++)
            {
                var candidate = heap[i].Attempt;
                if (candidate.Eligible && (best is null || candidate.Rank < best.Rank))
                {
                    best = candidate;
                }
            }

            return best ?? throw new InvalidOperationException("A ready key had no eligible attempt.");
        }

        private QueuedAttempt SelectRingEligible()
        {
            var ring = this.fifoRing!;
            int mask = ring.Length - 1;
            int pos = this.fifoHead;
            for (int step = 0; step < this.fifoOccupied; step++, pos = (pos + 1) & mask)
            {
                if (ring[pos] is { Eligible: true } candidate)
                {
                    return candidate;
                }
            }

            throw new InvalidOperationException("A ready key had no eligible attempt.");
        }

        internal int CancelMatching(CallerRelay? relay, LocalPool pool)
        {
            if (this.Count == 0)
            {
                return 0;
            }

            if (this.topology is null)
            {
                return this.minHeap is { } heap
                    ? this.CancelMatchingHeap(heap, relay, pool)
                    : this.CancelMatchingRing(relay, pool);
            }

            if (this.stripeBuckets is null)
            {
                return this.CancelMatchingSmallStripes(relay, pool);
            }

            return this.CancelMatchingBuckets(relay, pool);
        }

        private int CancelMatchingHeap((DispatchRank Rank, QueuedAttempt Attempt)[] heap, CallerRelay? relay, LocalPool pool)
        {
            int cancelled = 0;
            int write = 0;
            int total = this.Count;
            for (int i = 0; i < total; i++)
            {
                var entry = heap[i];
                if (relay is null || entry.Attempt.CallerRelay == relay)
                {
                    entry.Attempt.LaneSlot = -1;
                    ++cancelled;
                    pool.FinalizeCancelledAttempt(entry.Attempt);
                }
                else
                {
                    entry.Attempt.LaneSlot = write;
                    heap[write++] = entry;
                }
            }

            if (cancelled == 0)
            {
                return 0;
            }

            Array.Clear(heap, write, total - write);
            this.Count = write;
            for (int i = (write - 2) >> 2; i >= 0; i--)
            {
                var current = heap[i];
                SiftDown(heap, write, i, current.Rank, current.Attempt);
            }

            return cancelled;
        }

        private int CancelMatchingRing(CallerRelay? relay, LocalPool pool)
        {
            int cancelled = 0;
            var ring = this.fifoRing!;
            int mask = ring.Length - 1;
            int pos = this.fifoHead;
            for (int step = 0; step < this.fifoOccupied; step++, pos = (pos + 1) & mask)
            {
                if (ring[pos] is not { } item || (relay is not null && item.CallerRelay != relay))
                {
                    continue;
                }

                ring[pos] = null;
                item.LaneSlot = -1;
                --this.Count;
                ++cancelled;
                pool.FinalizeCancelledAttempt(item);
            }

            if (this.Count == 0)
            {
                this.fifoHead = 0;
                this.fifoTail = 0;
                this.fifoOccupied = 0;
                this.lastFifoRank = new(long.MinValue, long.MinValue);
                return cancelled;
            }

            while (this.fifoOccupied > 0 && ring[this.fifoHead] is null)
            {
                this.fifoHead = (this.fifoHead + 1) & mask;
                --this.fifoOccupied;
            }

            return cancelled;
        }

        private int CancelMatchingSmallStripes(CallerRelay? relay, LocalPool pool)
        {
            int cancelled = 0;
            var small = this.smallStripes!;
            Array.Clear(this.occupied!);
            int iPos = 0;
            while (iPos < this.smallStripeUsed)
            {
                var item = small[iPos]!;
                if (relay is null || item.CallerRelay == relay)
                {
                    small[iPos] = small[--this.smallStripeUsed];
                    small[this.smallStripeUsed] = null;
                    --this.Count;
                    ++cancelled;
                    pool.FinalizeCancelledAttempt(item);
                }
                else
                {
                    int s = item.LaneSlot;
                    this.occupied![s >> 6] |= 1UL << (s & 63);
                    ++iPos;
                }
            }

            return cancelled;
        }

        private int CancelMatchingBuckets(CallerRelay? relay, LocalPool pool)
        {
            int cancelled = 0;
            var words = this.occupied!;
            var buckets = this.stripeBuckets!;
            foreach (int stripe in BitMask64.SetBits(words.AsSpan()))
            {
                cancelled += this.CancelMatchingBucketSlot(words, buckets, stripe, relay, pool);
            }

            return cancelled;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int CancelMatchingBucketSlot(
            ulong[] words,
            object?[] buckets,
            int stripe,
            CallerRelay? relay,
            LocalPool pool)
        {
            var existing = buckets[stripe];
            if (existing is QueuedAttempt single)
            {
                if (relay is not null && single.CallerRelay != relay)
                {
                    return 0;
                }

                buckets[stripe] = null;
                words[stripe >> 6] &= ~(1UL << (stripe & 63));
                --this.Count;
                pool.FinalizeCancelledAttempt(single);
                return 1;
            }

            if (existing is not StripeBucket bucket)
            {
                return 0;
            }

            int bucketCancelled = bucket.CancelMatching(relay, pool);
            if (bucketCancelled == 0)
            {
                return 0;
            }

            this.Count -= bucketCancelled;
            if (bucket.Count == 1)
            {
                buckets[stripe] = bucket.Items[0];
            }
            else if (bucket.Count == 0)
            {
                buckets[stripe] = null;
                words[stripe >> 6] &= ~(1UL << (stripe & 63));
            }

            return bucketCancelled;
        }

        private void FifoAdd(QueuedAttempt attempt)
        {
            var ring = this.fifoRing!;
            if (this.fifoOccupied == ring.Length)
            {
                int nextCapacity = this.Count <= ring.Length / 2 ? ring.Length : ring.Length * 2;
                var target = nextCapacity == ring.Length ? new QueuedAttempt?[ring.Length] : new QueuedAttempt?[nextCapacity];
                int mask = ring.Length - 1;
                int pos = this.fifoHead;
                int write = 0;
                for (int step = 0; step < this.fifoOccupied; step++, pos = (pos + 1) & mask)
                {
                    if (ring[pos] is not { } live)
                    {
                        continue;
                    }

                    live.LaneSlot = write;
                    target[write++] = live;
                }

                this.fifoRing = ring = target;
                this.fifoHead = 0;
                this.fifoTail = write;
                this.fifoOccupied = write;
            }

            int slot = this.fifoTail;
            ring[slot] = attempt;
            attempt.LaneSlot = slot;
            this.fifoTail = (slot + 1) & (ring.Length - 1);
            ++this.fifoOccupied;
            ++this.Count;
        }

        private bool FifoRemove(QueuedAttempt attempt)
        {
            var ring = this.fifoRing!;
            int slot = attempt.LaneSlot;
            if ((uint)slot >= (uint)ring.Length || !ReferenceEquals(ring[slot], attempt))
            {
                return false;
            }

            ring[slot] = null;
            attempt.LaneSlot = -1;
            --this.Count;
            if (this.Count == 0)
            {
                this.fifoHead = 0;
                this.fifoTail = 0;
                this.fifoOccupied = 0;
                this.lastFifoRank = new(long.MinValue, long.MinValue);
            }
            else if (slot == this.fifoHead)
            {
                int mask = ring.Length - 1;
                do
                {
                    this.fifoHead = (this.fifoHead + 1) & mask;
                    --this.fifoOccupied;
                }
                while (this.fifoOccupied > 0 && ring[this.fifoHead] is null);
            }

            return true;
        }

        private void PromoteFifoToHeap()
        {
            int capacity = Math.Max(16, (int)BitOperations.RoundUpToPowerOf2((uint)(this.Count + 1)));
            var heap = new (DispatchRank Rank, QueuedAttempt Attempt)[capacity];
            var ring = this.fifoRing!;
            int mask = ring.Length - 1;
            int pos = this.fifoHead;
            int write = 0;
            for (int step = 0; step < this.fifoOccupied; step++, pos = (pos + 1) & mask)
            {
                if (ring[pos] is not { } live)
                {
                    continue;
                }

                live.LaneSlot = write;
                heap[write++] = (live.Rank, live);
            }

            this.fifoRing = null;
            this.fifoHead = 0;
            this.fifoTail = 0;
            this.fifoOccupied = 0;
            this.minHeap = heap;
        }

        private void HeapAdd(QueuedAttempt attempt)
        {
            var heap = this.minHeap!;
            if (this.Count == heap.Length)
            {
                Array.Resize(ref heap, heap.Length * 2);
                this.minHeap = heap;
            }

            int index = this.Count++;
            SiftUp(heap, index, attempt.Rank, attempt);
        }

        private bool HeapRemove(QueuedAttempt attempt)
        {
            var heap = this.minHeap!;
            int index = attempt.LaneSlot;
            if ((uint)index >= (uint)this.Count || !ReferenceEquals(heap[index].Attempt, attempt))
            {
                return false;
            }

            attempt.LaneSlot = -1;
            int last = --this.Count;
            if (index == last)
            {
                heap[last] = default;
                return true;
            }

            var moved = heap[last];
            heap[last] = default;
            if (index > 0 && moved.Rank < heap[(index - 1) >> 2].Rank)
            {
                SiftUp(heap, index, moved.Rank, moved.Attempt);
            }
            else
            {
                SiftDown(heap, last, index, moved.Rank, moved.Attempt);
            }

            return true;
        }

        private static void SiftUp((DispatchRank Rank, QueuedAttempt Attempt)[] heap, int index, DispatchRank rank, QueuedAttempt attempt)
        {
            while (index > 0)
            {
                int parentIndex = (index - 1) >> 2;
                var parent = heap[parentIndex];
                if (rank >= parent.Rank)
                {
                    break;
                }

                heap[index] = parent;
                parent.Attempt.LaneSlot = index;
                index = parentIndex;
            }

            heap[index] = (rank, attempt);
            attempt.LaneSlot = index;
        }

        private static void SiftDown((DispatchRank Rank, QueuedAttempt Attempt)[] heap, int count, int index, DispatchRank rank, QueuedAttempt attempt)
        {
            int firstChild;
            while ((firstChild = (index << 2) + 1) < count)
            {
                int minIndex = firstChild;
                var minChild = heap[firstChild];
                int limit = Math.Min(firstChild + 4, count);
                for (int c = firstChild + 1; c < limit; c++)
                {
                    var candidate = heap[c];
                    if (candidate.Rank >= minChild.Rank)
                    {
                        continue;
                    }

                    minIndex = c;
                    minChild = candidate;
                }

                if (rank <= minChild.Rank)
                {
                    break;
                }

                heap[index] = minChild;
                minChild.Attempt.LaneSlot = index;
                index = minIndex;
            }

            heap[index] = (rank, attempt);
            attempt.LaneSlot = index;
        }

        private void SpillSmallStripesToBuckets()
        {
            this.stripeBuckets = new object?[this.topology!.StripeCount];
            var small = this.smallStripes;
            if (small is null)
            {
                return;
            }

            for (int i = 0; i < this.smallStripeUsed; i++)
            {
                var entry = small[i]!;
                this.BucketAdd(entry.LaneSlot, entry);
            }

            this.smallStripes = null;
            this.smallStripeUsed = 0;
        }

        private void BucketAdd(int stripe, QueuedAttempt attempt)
        {
            var buckets = this.stripeBuckets!;
            var existing = buckets[stripe];
            if (existing is null)
            {
                buckets[stripe] = attempt;
            }
            else if (existing is QueuedAttempt single)
            {
                buckets[stripe] = new StripeBucket(single, attempt);
            }
            else
            {
                ((StripeBucket)existing).Add(attempt);
            }
        }

        private QueuedAttempt? EligibleHead(int stripe)
        {
            if ((this.occupied![stripe >> 6] & (1UL << (stripe & 63))) == 0)
            {
                return null;
            }

            if (this.stripeBuckets is { } buckets)
            {
                var entry = buckets[stripe];
                if (entry is QueuedAttempt single)
                {
                    return single.Eligible ? single : null;
                }

                return entry is StripeBucket bucket ? FindFirstEligibleInBucket(bucket) : null;
            }

            var small = this.smallStripes!;
            QueuedAttempt? best = null;
            for (int i = 0; i < this.smallStripeUsed; i++)
            {
                var candidate = small[i]!;
                if (candidate.LaneSlot == stripe && candidate.Eligible && (best is null || candidate.Rank < best.Rank))
                {
                    best = candidate;
                }
            }

            return best;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static QueuedAttempt? FindFirstEligibleInBucket(StripeBucket bucket)
        {
            for (int i = 0; i < bucket.Count; i++)
            {
                var candidate = bucket.Items[i]!;
                if (candidate.Eligible)
                {
                    return candidate;
                }
            }

            return null;
        }

        private QueuedAttempt? FirstOccupiedFrom(int origin)
        {
            var words = this.occupied!;
            int start = origin >> 6;
            ulong suffix = words[start] & (ulong.MaxValue << (origin & 63));
            if (suffix != 0)
            {
                return this.Head((start << 6) + BitOperations.TrailingZeroCount(suffix));
            }

            for (int offset = 1; offset <= words.Length; offset++)
            {
                int index = (start + offset) & (words.Length - 1);
                if (words[index] != 0)
                {
                    return this.Head((index << 6) + BitOperations.TrailingZeroCount(words[index]));
                }
            }

            return null;
        }

        private QueuedAttempt? Head(int stripe)
        {
            if ((this.occupied![stripe >> 6] & (1UL << (stripe & 63))) == 0)
            {
                return null;
            }

            if (this.stripeBuckets is { } buckets)
            {
                var existing = buckets[stripe];
                return existing as QueuedAttempt ?? ((StripeBucket)existing!).Items[0];
            }

            var small = this.smallStripes!;
            QueuedAttempt? best = null;
            for (int i = 0; i < this.smallStripeUsed; i++)
            {
                var candidate = small[i]!;
                if (candidate.LaneSlot == stripe && (best is null || candidate.Rank < best.Rank))
                {
                    best = candidate;
                }
            }

            return best;
        }

        private sealed class StripeBucket
        {
            internal QueuedAttempt?[] Items = new QueuedAttempt?[2];
            internal int Count = 2;

            internal StripeBucket(QueuedAttempt first, QueuedAttempt second)
            {
                if (first.Rank <= second.Rank)
                {
                    this.Items[0] = first;
                    this.Items[1] = second;
                }
                else
                {
                    this.Items[0] = second;
                    this.Items[1] = first;
                }
            }

            internal void Add(QueuedAttempt attempt)
            {
                if (this.Count == this.Items.Length)
                {
                    Array.Resize(ref this.Items, this.Items.Length * 2);
                }

                int pos = this.Count;
                var rank = attempt.Rank;
                while (pos > 0 && rank < this.Items[pos - 1]!.Rank)
                {
                    this.Items[pos] = this.Items[pos - 1];
                    --pos;
                }

                this.Items[pos] = attempt;
                ++this.Count;
            }

            internal bool Remove(QueuedAttempt attempt)
            {
                for (int i = 0; i < this.Count; i++)
                {
                    if (!ReferenceEquals(this.Items[i], attempt))
                    {
                        continue;
                    }

                    int tail = --this.Count;
                    if (i < tail)
                    {
                        Array.Copy(this.Items, i + 1, this.Items, i, tail - i);
                    }

                    this.Items[tail] = null;
                    return true;
                }

                return false;
            }

            internal int CancelMatching(CallerRelay? relay, LocalPool pool)
            {
                int cancelled = 0;
                int write = 0;
                int total = this.Count;
                for (int i = 0; i < total; i++)
                {
                    var item = this.Items[i]!;
                    if (relay is null || item.CallerRelay == relay)
                    {
                        ++cancelled;
                        pool.FinalizeCancelledAttempt(item);
                    }
                    else
                    {
                        this.Items[write++] = item;
                    }
                }

                if (cancelled > 0)
                {
                    Array.Clear(this.Items, write, total - write);
                    this.Count = write;
                }

                return cancelled;
            }
        }
    }

    private sealed class ObservedAttemptState(LocalWorkNotification notice)
    {
        internal LocalWorkNotification Notice { get; } = notice;

        internal TimeSpan? Duration { get; set; }

        internal string? FailureType { get; set; }
    }

    private abstract class QueuedAttempt(LocalPool pool, object? tenantScope, KeyQueue? key, DispatchRank rank)
    {
        private QueueRegistration cancellation;
        private int queueState;
        private LocalPool ownerPool = pool;
        private object? ownerTenantScope = tenantScope;
        private KeyQueue? ownerKey = key;

        private protected LocalPool Pool => this.ownerPool;

        internal abstract string QueuedTenant { get; }

        internal FastTenantQueue? FastTenant
        {
            get => this.ownerTenantScope as FastTenantQueue;
            set => this.ownerTenantScope = value;
        }

        internal short FastStripe { get; set; } = -1;

        internal void CancelIfQueued()
        {
            if (this.FastStripe >= 0)
            {
                this.ownerPool.fastEngine?.CancelQueued(this);
                return;
            }

            if (this.ownerTenantScope is TenantQueue t && this.ownerKey is { } k)
            {
                this.ownerPool.CancelQueued(t, k, this);
            }
        }

        internal int LaneSlot { get; set; } = -1;

        internal byte RelayShard { get; set; }

        internal CallerRelay? CallerRelay { get; set; }

        internal ObservedAttemptState? Observed { get; set; }

        internal LocalDependency? Dependency { get; set; }

        internal bool Eligible => this.Dependency?.IsAvailable != false;

        internal Guid WorkId { get; private set; } = FastEphemeralGuid.NewGuid();

        internal DispatchRank Rank { get; set; } = rank;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private protected void ResetForReuse(LocalPool nextPool, TenantQueue? nextTenant,
            KeyQueue? nextKey, FastTenantQueue? nextFastTenant, DispatchRank nextRank)
        {
            this.ownerPool = nextPool;
            this.ownerTenantScope = (object?)nextTenant ?? nextFastTenant;
            this.ownerKey = nextKey;
            this.FastStripe = -1;
            this.LaneSlot = -1;
            this.RelayShard = 0;
            this.CallerRelay = null;
            this.Observed = null;
            this.Dependency = null;
            this.AttemptCount = 0;
            this.cancellation = default;
            Volatile.Write(ref this.queueState, 0);
            this.WorkId = FastEphemeralGuid.NewGuid();
            this.Rank = nextRank;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private protected void ClearForSlabReturn()
        {
            this.ownerTenantScope = null;
            this.ownerKey = null;
            this.Dependency = null;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void MarkLeftQueueFast() => Volatile.Write(ref this.queueState, 2);

        /// <summary>
        /// Registers caller cancellation when no shared relay is attached, revalidating queue residence under the pool gate.
        /// </summary>
        internal void Watch(CancellationToken cancellationToken)
        {
            if (this.CallerRelay is not null || !cancellationToken.CanBeCanceled)
            {
                return;
            }

            this.cancellation.Attach(cancellationToken, this);
            if (Interlocked.CompareExchange(ref this.queueState, 1, 0) != 0)
            {
                this.cancellation.Dispose();
            }
        }

        /// <summary>Unregister without blocking a callback that may need the pool gate.</summary>
        [ResourcePrimitive]
        private struct QueueRegistration : IDisposable
        {
            private CancellationTokenRegistration value;

            internal void Attach(CancellationToken caller, QueuedAttempt attempt) =>
                this.value = caller.UnsafeRegister(OnQueuedAttemptCancellation, (attempt.ownerPool, attempt, attempt.WorkId));

            public void Dispose() => this.value.Unregister();
        }

        private static void OnQueuedAttemptCancellation(object? state)
        {
            var (pool, attempt, workId) = ((LocalPool, QueuedAttempt, Guid))state!;
            using var poolScope = pool.EnterPool();
            if (attempt.WorkId == workId && Volatile.Read(ref attempt.queueState) != 2)
            {
                attempt.CancelIfQueued();
            }
        }

        internal void LeaveQueue()
        {
            int prev = Interlocked.Exchange(ref this.queueState, 2);
            if (prev == 1 && this.CallerRelay is null)
            {
                this.cancellation.Dispose();
            }
        }

        private protected void SetDuration(TimeSpan? duration)
        {
            if (this.Observed is { } observed)
            {
                observed.Duration = duration;
            }
        }

        private protected void SetFailureType(string? failureType)
        {
            if (this.Observed is { } observed)
            {
                observed.FailureType = failureType;
            }
        }

        internal int AttemptCount { get; private protected set; }

        internal abstract void Cancel();

        internal abstract ValueTask RunAsync(CancellationToken abort, CancellationToken workerShutdown = default);
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct AttemptRelayReleaseScope(QueuedAttempt attempt) : IDisposable
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Dispose() => attempt.CallerRelay?.Release(attempt.RelayShard);
    }

    private sealed class TypedAttempt<TRequest, TResult>(LocalPool pool, object? tenantScope, KeyQueue? key, DispatchRank rank, LocalDispatchRequest<TRequest> request,
        Func<JobAttemptContext, TRequest, CancellationToken, ValueTask<TResult>> handler, long queuedAt,
        CancellationToken cancellationToken)
        : QueuedAttempt(pool, tenantScope, key, rank)
    {
        private readonly TaskCompletionSource<TResult> completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal override string QueuedTenant => request.Tenant;

        internal LocalDispatchTicket<TResult> Ticket => new(this.WorkId, this.completion.Task);

        internal override void Cancel() => this.completion.TrySetCanceled(cancellationToken);

        internal override ValueTask RunAsync(CancellationToken abort, CancellationToken workerShutdown = default)
        {
            if (request.AttemptTimeout is not null || request.HandlerRetry is not null ||
                abort.IsCancellationRequested || cancellationToken.IsCancellationRequested)
            {
                return this.RunSlowAsync(abort, workerShutdown);
            }

            var context = new JobAttemptContext(
                request.Tenant, request.InvocationId, FastEphemeralGuid.NewGuid(), request.EffectId ?? request.InvocationId, request.Operation)
            {
                WorkId = this.WorkId,
                ActivationId = request.ActivationId,
                Executable = request.Executable,
                ResultSnapshot = request.ResultSnapshot,
                StepMemoizer = this.Pool.StepMemoizer,
            };
            bool trackTransitions = this.Pool.HasTerminalTransitions;
            bool measureTime = trackTransitions || this.Observed is not null ||
                ExecutionTelemetry.QueueWaitEnabled || ExecutionTelemetry.HandlerDurationEnabled;
            long started = measureTime ? this.Pool.Clock.GetTimestamp() : 0;
            if (measureTime)
            {
                ExecutionTelemetry.StartHandler(request.Class, this.Pool.Clock.GetElapsedTime(queuedAt, started));
            }
            else
            {
                ExecutionTelemetry.StartAttemptFast();
            }

            this.AttemptCount = 1;
            if (this.CallerRelay is null && cancellationToken.CanBeCanceled)
            {
                return this.RunLinkedFastAsync(context, started, measureTime, trackTransitions, abort, workerShutdown);
            }

            var handlerToken = this.CallerRelay is { } relay ? relay.Token : abort;
            try
            {
                if (abort.IsCancellationRequested || cancellationToken.IsCancellationRequested)
                {
                    this.CompleteFastCancelled(started, measureTime);
                    return ValueTask.CompletedTask;
                }

                var pendingTask = handler(context, request.Input, handlerToken);
                if (!pendingTask.IsCompletedSuccessfully)
                {
                    return this.AwaitFastHandlerAsync(pendingTask, started, measureTime, abort);
                }

                TResult result = pendingTask.Result;
                if (abort.IsCancellationRequested || cancellationToken.IsCancellationRequested)
                {
                    this.CompleteFastCancelled(started, measureTime);
                    return ValueTask.CompletedTask;
                }

                this.RecordFastSuccessTelemetry(started, measureTime, trackTransitions);
                this.completion.TrySetResult(result);
                this.CallerRelay?.Release(this.RelayShard);
                return ValueTask.CompletedTask;
            }
            catch (Exception failure)
            {
                this.CompleteFastFailure(failure, started, measureTime, abort);
                return ValueTask.CompletedTask;
            }
        }

        private async ValueTask RunLinkedFastAsync(
            JobAttemptContext context,
            long started,
            bool measureTime,
            bool trackTransitions,
            CancellationToken abort,
            CancellationToken workerShutdown)
        {
            using var relayScope = new AttemptRelayReleaseScope(this);
            var shutdownSignal = workerShutdown.CanBeCanceled ? workerShutdown : abort;
            using var linked = DeadlineScope.Link(cancellationToken, shutdownSignal);
            try
            {
                if (abort.IsCancellationRequested || cancellationToken.IsCancellationRequested)
                {
                    this.CompleteFastCancelledCore(started, measureTime);
                    return;
                }

                var result = await handler(context, request.Input, linked.Token);
                if (abort.IsCancellationRequested || cancellationToken.IsCancellationRequested)
                {
                    this.CompleteFastCancelledCore(started, measureTime);
                    return;
                }

                this.RecordFastSuccessTelemetry(started, measureTime, trackTransitions);
                this.completion.TrySetResult(result);
            }
            catch (Exception failure)
            {
                this.CompleteFastFailureCore(failure, started, measureTime, abort);
            }
        }

        private async ValueTask AwaitFastHandlerAsync(
            ValueTask<TResult> pendingTask,
            long started,
            bool measureTime,
            CancellationToken abort)
        {
            using var relayScope = new AttemptRelayReleaseScope(this);
            try
            {
                var result = await pendingTask;
                if (abort.IsCancellationRequested || cancellationToken.IsCancellationRequested)
                {
                    this.CompleteFastCancelledCore(started, measureTime);
                    return;
                }

                this.RecordFastSuccessTelemetry(started, measureTime, this.Pool.HasTerminalTransitions);
                this.completion.TrySetResult(result);
            }
            catch (Exception failure)
            {
                this.CompleteFastFailureCore(failure, started, measureTime, abort);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void RecordFastSuccessTelemetry(long started, bool measureTime, bool trackTransitions)
        {
            if (!measureTime)
            {
                ExecutionTelemetry.FinishSucceededFast();
                return;
            }

            var duration = this.Pool.Clock.GetElapsedTime(started);
            this.SetDuration(duration);
            ExecutionTelemetry.Finish(ExecutionTelemetry.Terminal.Succeeded, duration);
            if (trackTransitions)
            {
                this.Pool.RecordTerminalTransition(this, LocalWorkState.Succeeded);
            }
        }

        private void CompleteFastCancelled(long started, bool measureTime)
        {
            using var relayScope = new AttemptRelayReleaseScope(this);
            this.CompleteFastCancelledCore(started, measureTime);
        }

        private void CompleteFastCancelledCore(long started, bool measureTime)
        {
            TimeSpan? duration = measureTime ? this.Pool.Clock.GetElapsedTime(started) : null;
            this.SetDuration(duration);
            ExecutionTelemetry.Finish(ExecutionTelemetry.Terminal.Canceled, duration);
            if (this.Pool.HasTerminalTransitions)
            {
                this.Pool.RecordTerminalTransition(this, LocalWorkState.Cancelled);
            }

            this.Cancel();
        }

        private void CompleteFastFailure(Exception failure, long started, bool measureTime, CancellationToken abort)
        {
            using var relayScope = new AttemptRelayReleaseScope(this);
            this.CompleteFastFailureCore(failure, started, measureTime, abort);
        }

        private void CompleteFastFailureCore(Exception failure, long started, bool measureTime, CancellationToken abort)
        {
            if (cancellationToken.IsCancellationRequested || abort.IsCancellationRequested)
            {
                this.CompleteFastCancelledCore(started, measureTime);
                return;
            }

            TimeSpan? duration = measureTime ? this.Pool.Clock.GetElapsedTime(started) : null;
            this.SetDuration(duration);
            this.SetFailureType(failure.GetType().FullName);
            ExecutionTelemetry.Finish(ExecutionTelemetry.Terminal.Failed, duration);
            if (this.Pool.HasTerminalTransitions)
            {
                this.Pool.RecordTerminalTransition(this, LocalWorkState.Failed);
            }

            this.completion.TrySetException(failure);
        }

        private async ValueTask RunSlowAsync(CancellationToken abort, CancellationToken workerShutdown)
        {
            using var relayScope = new AttemptRelayReleaseScope(this);
            var clock = this.Pool.Clock;
            long? started = null;
            try
            {
                abort.ThrowIfCancellationRequested();
                cancellationToken.ThrowIfCancellationRequested();
                var context = new JobAttemptContext(
                    request.Tenant, request.InvocationId, FastEphemeralGuid.NewGuid(), request.EffectId ?? request.InvocationId, request.Operation)
                {
                    WorkId = this.WorkId,
                    ActivationId = request.ActivationId,
                    Executable = request.Executable,
                    ResultSnapshot = request.ResultSnapshot,
                    StepMemoizer = this.Pool.StepMemoizer,
                };
                started = clock.GetTimestamp();
                ExecutionTelemetry.StartHandler(request.Class, clock.GetElapsedTime(queuedAt, started.Value));
                var callerSignal = this.CallerRelay?.Token ?? cancellationToken;
                var shutdownSignal = workerShutdown.CanBeCanceled ? workerShutdown : abort;
                using var upstream = DeadlineScope.Link(callerSignal, shutdownSignal);
                using var attemptDeadline = DeadlineScope.Start(upstream.Token, request.AttemptTimeout ?? Timeout.InfiniteTimeSpan, clock);
                TResult result;
                try
                {
                    var budgetToken = request.AttemptTimeout is not null ? attemptDeadline.Token : default;
                    result = await this.ExecuteAsync(context, attemptDeadline.Token, abort, budgetToken);
                    abort.ThrowIfCancellationRequested();
                    cancellationToken.ThrowIfCancellationRequested();
                    budgetToken.ThrowIfCancellationRequested();
                }
                catch (OperationCanceledException error) when (attemptDeadline.IsDeadlineExpired)
                {
                    throw attemptDeadline.Translate(error, "The local handler reached its attempt timeout.");
                }
                catch (Exception error) when (attemptDeadline.IsDeadlineExpired)
                {
                    throw new TimeoutException("The local handler reached its attempt timeout.", error);
                }

                var elapsed = clock.GetElapsedTime(started.Value);
                this.SetDuration(elapsed);
                ExecutionTelemetry.Finish(ExecutionTelemetry.Terminal.Succeeded, elapsed);
                if (this.Pool.HasTerminalTransitions)
                {
                    this.Pool.RecordTerminalTransition(this, LocalWorkState.Succeeded);
                }

                this.completion.TrySetResult(result);
            }
            catch (Exception) when (cancellationToken.IsCancellationRequested || abort.IsCancellationRequested)
            {
                bool abandoned = abort.IsCancellationRequested && !started.HasValue;
                TimeSpan? elapsed = started.HasValue ? clock.GetElapsedTime(started.Value) : null;
                this.SetDuration(elapsed);
                ExecutionTelemetry.Finish(abandoned ? ExecutionTelemetry.Terminal.Abandoned : ExecutionTelemetry.Terminal.Canceled, elapsed);
                if (this.Pool.HasTerminalTransitions)
                {
                    this.Pool.RecordTerminalTransition(this, abandoned ? LocalWorkState.Abandoned : LocalWorkState.Cancelled);
                }

                this.Cancel();
            }
            catch (Exception failure)
            {
                this.FailAttempt(failure, started);
            }
        }

        private void FailAttempt(Exception failure, long? started)
        {
            TimeSpan? elapsed = started.HasValue ? this.Pool.Clock.GetElapsedTime(started.Value) : null;
            this.SetDuration(elapsed);
            this.SetFailureType(failure.GetType().FullName);
            ExecutionTelemetry.Finish(ExecutionTelemetry.Terminal.Failed, elapsed);
            if (this.Pool.HasTerminalTransitions)
            {
                this.Pool.RecordTerminalTransition(this, LocalWorkState.Failed);
            }

            this.completion.TrySetException(failure);
        }

        /// <summary>
        /// Executes the handler under the configured per-attempt timeout and retry policy, rechecking upstream cancellation before each attempt.
        /// </summary>
        private async ValueTask<TResult> ExecuteAsync(JobAttemptContext context, CancellationToken signal,
            CancellationToken abort, CancellationToken budget)
        {
            var policy = request.HandlerRetry;
            var retry = StartRetry(policy, this.Pool.Clock);
            while (true)
            {
                abort.ThrowIfCancellationRequested();
                cancellationToken.ThrowIfCancellationRequested();
                budget.ThrowIfCancellationRequested();
                ++this.AttemptCount;
                if (this.AttemptCount > 1)
                {
                    ExecutionTelemetry.RetryHandler();
                    context = context with { AttemptId = FastEphemeralGuid.NewGuid() };
                }

                try
                {
                    return await this.InvokeSingleAttemptAsync(context, signal, policy?.PerAttemptTimeout);
                }
                catch (Exception error) when (policy is not null && retry.ShouldRetry(error) &&
                    !abort.IsCancellationRequested && !cancellationToken.IsCancellationRequested && !budget.IsCancellationRequested &&
                    error is not (OperationCanceledException or JobDeferredException) && policy.ShouldRetry(error))
                {
                    await retry.DelayNextAsync(signal);
                }
            }
        }

        private async ValueTask<TResult> InvokeSingleAttemptAsync(
            JobAttemptContext context,
            CancellationToken signal,
            TimeSpan? perAttemptTimeout)
        {
            if (perAttemptTimeout is not { } duration)
            {
                return await handler(context, request.Input, signal);
            }

            using var perAttemptDeadline = DeadlineScope.Start(signal, duration, this.Pool.Clock);
            try
            {
                var result = await handler(context, request.Input, perAttemptDeadline.Token);
                perAttemptDeadline.Token.ThrowIfCancellationRequested();
                return result;
            }
            catch (OperationCanceledException error) when (perAttemptDeadline.IsDeadlineExpired)
            {
                throw perAttemptDeadline.Translate(error, "The local handler reached its per-attempt timeout.");
            }
            catch (Exception error) when (perAttemptDeadline.IsDeadlineExpired)
            {
                throw new TimeoutException("The local handler reached its per-attempt timeout.", error);
            }
        }

        private static BackoffRetry StartRetry(LocalHandlerRetry? policy, TimeProvider clock) =>
            policy is null
                ? BackoffRetry.Immediate(maxAttempts: 1)
                : BackoffRetry.Start(clock, policy.Delay, policy.ExponentialBackoff ? policy.Budget : policy.Delay, policy.MaximumAttempts);
    }
}
