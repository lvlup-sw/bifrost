using System.Data;
using System.Diagnostics;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading.Channels;

using Bifrost.Concurrency;
using Bifrost.Conventions;
using Bifrost.Execution;
using Bifrost.Postgres;

using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Allocation;

/// <summary>Execution and batching parameters for <see cref="PostgresWorkDispatcher"/>.</summary>
public sealed record PostgresWorkDispatcherOptions
{
    /// <summary>Number of concurrent in-process worker tasks executing leased allocations.</summary>
    public int WorkerCount { get; set; } = Math.Clamp(Environment.ProcessorCount, 1, 16);

    /// <summary>Additional prefetched leases buffered per worker when pool capacity allows.</summary>
    public int PrefetchPerWorker { get; set; } = 31;

    /// <summary>Maximum workflow allocations claimed in a single database grant or handoff statement.</summary>
    public int MaxGrantBatchSize { get; set; } = 128;

    /// <summary>Maximum completed leases flushed together in one database batch.</summary>
    public int CompletionBatchSize { get; set; } = 128;

    /// <summary>Maximum concurrent database shard sessions opened for relaxed priority pools.</summary>
    public int MaxShardSessions { get; set; } = 2;

    /// <summary>Maximum time a completed lease waits in memory while workers remain busy with prefetched work.</summary>
    public TimeSpan CompletionFlushInterval { get; set; } = TimeSpan.FromMilliseconds(2);

    /// <summary>Worker lease duration requested on each claimed allocation.</summary>
    public TimeSpan LeaseDuration { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>Idle backoff between empty grant polls when running continuously.</summary>
    public TimeSpan PollDelay { get; set; } = TimeSpan.FromMilliseconds(5);

    /// <summary>Enables multiplexed PostgreSQL <c>LISTEN</c>/<c>NOTIFY</c> wakeups before falling back to <see cref="PollDelay"/>.</summary>
    public bool EnableListenNotifyWake { get; set; } = true;

    /// <summary>Optional maximum polling interval while LISTEN is healthy. Jitter spreads quiet tenants across the interval.</summary>
    public TimeSpan? NotificationFallback { get; set; }

    /// <summary>Optional explicit <see cref="IPoolWakeNotifier"/> instance; defaults to <see cref="PostgresWakeNotifier.SharedFor"/> when enabled.</summary>
    public IPoolWakeNotifier? WakeNotifier { get; set; }

    /// <summary>
    /// Commits grant-only statements with <c>synchronous_commit = off</c>, so a claim does not wait for a WAL flush. Off by default.
    /// </summary>
    /// <remarks>
    /// Only the statement that claims work without completing any is affected. Completions and handoffs still commit
    /// synchronously, and their flush also makes every earlier claim durable, so no acknowledged outcome is lost. If
    /// PostgreSQL crashes, claims from roughly the last three <c>wal_writer_delay</c> intervals can be lost. Those
    /// reservations return to pending and run again, so a handler can run twice. Delivery stays at-least-once.
    /// </remarks>
    public bool AsynchronousGrantCommit { get; set; }

    /// <summary>
    /// Guaranteed per-batch recovery selection floor (<c>0 &lt; F &lt; B</c>) used when reclaiming expired leases
    /// alongside ordinary work under saturation. Set to <c>0</c> to disable mixed recovery-floor claiming.
    /// </summary>
    public int RecoverySelectionFloor { get; set; } = 8;

    // A remote continuation reads the active lease from a separate PostgreSQL connection.
    internal Hosting.DurableWorkerDrain? Drain { get; set; }

    internal bool RequireCommittedLease { get; set; }

    /// <summary>Leaves expired leases in this scope namespace to the host's checkpoint recovery loop.</summary>
    internal string? ExcludedRecoveryScopePrefix { get; set; }
}

/// <summary>High-throughput PostgreSQL workflow pool dispatcher using prepared set-based grant, completion and handoff batches.</summary>
/// <remarks>
/// When a continuous run wakes on an empty window, it can run handlers inline, inside the claim transaction and before
/// that transaction commits. An inline handler therefore cannot read its own lease or receipt from another connection.
/// Inline and worker handlers share <see cref="PostgresWorkDispatcherOptions.WorkerCount"/>. A result that an inline
/// handler returns after its lease time is refused: the lease is committed already expired, so lease recovery offers the
/// work again.
/// </remarks>
public sealed partial class PostgresWorkDispatcher : IAsyncDisposable, Workflow.ISlotReservationOwner
{
    private static readonly AllocationOutcome DefaultFailureOutcome = new(AllocationOutcomeKind.Failed, Reason: "UnhandledHandlerException");
    private readonly NpgsqlDataSource dataSource;
    private readonly string pool;
    private readonly AllocationLimits limits;
    private readonly RelaxedDispatchTopology? topology;
    private readonly Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler;
    private readonly Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> innerHandler;
    private readonly Hosting.DurableWorkerDrain? handlerDrain;
    private readonly TrackedLoopOwner maintenance = new();
    private bool operatorQueue;
    private readonly PostgresWorkDispatcherOptions options;
    private readonly IPoolWakeNotifier? wakeNotifier;
    private readonly int targetWindow;
    private readonly int flushThreshold;
    private readonly Lock completionWaitersGate = new();

    /// <summary>
    /// The interval between bounded idle key-turn sweeps on a busy keyed pool. Empty grants and quiet drains also sweep,
    /// but a pool that never runs dry needs this cadence so turns for finished keys do not accumulate.
    /// </summary>
    private static readonly long IdleTurnSweepTicks = Stopwatch.Frequency;
    private List<(long Target, TaskCompletionSource<long> Signal)>? completionWaiters;
    private long completedCount;
    private long lowDepthCollapses;
    private long lowDepthExpansions;
    private int analyzedFirstOverflow;
    private WarmSessions? warmSessions;
    private ActiveBatchRun? activeBatchRun;
    private TaskCompletionSource<bool>? directSlotReleasedSignal;

    /// <summary>Gets the wake notifier this dispatcher waits through, if any.</summary>
    internal IPoolWakeNotifier? ActiveWakeNotifier => this.wakeNotifier;

    internal int AvailableDirectSlots
    {
        get
        {
            var activeRun = Volatile.Read(ref this.activeBatchRun);
            if (activeRun is null ||
                Volatile.Read(ref activeRun.Accepting) == 0 ||
                this.topology is not null ||
                this.limits.FairnessKey is not null ||
                this.limits.MaximumAdmissionWindow is not null)
            {
                return -1;
            }

            int currentOut = Volatile.Read(ref activeRun.State.OutstandingLeases);
            int windowFree = Math.Max(0, this.targetWindow - currentOut);
            if (activeRun.State.CompletionBudget is { } cap)
            {
                long remainingCap = cap - Interlocked.Read(ref activeRun.State.BudgetClaimed);
                windowFree = (int)Math.Clamp(remainingCap, 0L, windowFree);
            }

            return windowFree;
        }
    }

    internal bool HasOverflowPendingWork
    {
        get
        {
            var activeRun = Volatile.Read(ref this.activeBatchRun);
            return activeRun is not null && Volatile.Read(ref activeRun.State.PendingOverflowSeen) != 0;
        }
    }

    internal async Task WaitForDirectSlotReleaseAsync(TimeSpan timeout, CancellationToken cancellationToken)
    {
        if (this.AvailableDirectSlots != 0 || timeout <= TimeSpan.Zero)
        {
            return;
        }

        TaskCompletionSource<bool> current;
        TaskCompletionSource<bool>? created = null;
        while (true)
        {
            var existing = Volatile.Read(ref this.directSlotReleasedSignal);
            if (existing is not null && !existing.Task.IsCompleted)
            {
                current = existing;
                break;
            }

            created ??= new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            if (Interlocked.CompareExchange(ref this.directSlotReleasedSignal, created, existing) != existing)
            {
                continue;
            }

            current = created;
            break;
        }

        if (this.AvailableDirectSlots != 0)
        {
            return;
        }

        using var deadline = DeadlineScope.Start(cancellationToken, timeout);
        try
        {
            await current.Task.WaitAsync(deadline.Token);
        }
        catch (OperationCanceledException ex) when (deadline.Translate(ex) is TimeoutException)
        {
        }
    }

    private void PulseDirectSlotWaiters()
    {
        var waiter = Interlocked.Exchange(ref this.directSlotReleasedSignal, null);
        waiter?.TrySetResult(true);
    }

    // The drain barrier needs a committed lease to return an unstarted grant safely.
    /// <summary>Initializes a dispatcher bound to one physical PostgreSQL pool and policy configuration.</summary>
    /// <param name="dataSource">Data source for the allocator PostgreSQL database.</param>
    /// <param name="pool">Execution pool identifier.</param>
    /// <param name="limits">Configured pool limits and dispatch policy.</param>
    /// <param name="handler">Worker callback returning the terminal outcome for a leased allocation.</param>
    /// <param name="options">Optional concurrency, prefetch, lease and batching settings. The dispatcher copies them, so later changes to this instance have no effect.</param>
    public PostgresWorkDispatcher(
        NpgsqlDataSource dataSource,
        string pool,
        AllocationLimits limits,
        Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler,
        PostgresWorkDispatcherOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(handler);
        var resolved = (options ?? new PostgresWorkDispatcherOptions()) with { };
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(resolved.WorkerCount);
        ArgumentOutOfRangeException.ThrowIfNegative(resolved.PrefetchPerWorker);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(resolved.MaxGrantBatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(resolved.CompletionBatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(resolved.MaxShardSessions);
        ArgumentOutOfRangeException.ThrowIfLessThan(resolved.CompletionFlushInterval, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThan(resolved.PollDelay, TimeSpan.Zero);
        if (resolved.NotificationFallback is { } fallback && (!resolved.EnableListenNotifyWake ||
            resolved.PollDelay <= TimeSpan.Zero || fallback < resolved.PollDelay || fallback.TotalMilliseconds is < 2 or > int.MaxValue))
            throw new ArgumentOutOfRangeException(nameof(options), "A notification fallback requires positive polling and must cover the poll delay.");

        PostgresAllocator.ValidateBatchGrantInputs(pool, 1, limits, resolved.LeaseDuration, out var boundTopology);

        this.dataSource = dataSource;
        this.pool = pool;
        this.limits = limits;
        this.topology = boundTopology;
        if (resolved.Drain is not null) resolved.RequireCommittedLease = true;
        this.innerHandler = handler;
        this.handlerDrain = resolved.Drain;
        this.handler = this.HandleAsync;
        this.options = resolved;
        this.wakeNotifier = resolved.EnableListenNotifyWake && resolved.PollDelay > TimeSpan.Zero
            ? (resolved.WakeNotifier ?? PostgresWakeNotifier.Shared(dataSource).Notifier)
            : null;
        long desiredWindow = (long)resolved.WorkerCount * (1L + resolved.PrefetchPerWorker);
        this.targetWindow = (int)Math.Clamp(limits.Capacity is null ? desiredWindow : resolved.WorkerCount, 1L, limits.Pool);
        this.flushThreshold = Math.Min(resolved.CompletionBatchSize, this.targetWindow);
    }

    private ValueTask<AllocationOutcome> HandleAsync(AllocatedWorkGrant grant, CancellationToken token)
    {
        if (this.operatorQueue)
        {
            return this.RunOperatorAsync(grant, this.innerHandler, token);
        }

        return this.handlerDrain is { } drain
            ? this.RunGuardedAsync(grant, this.innerHandler, drain)
            : this.innerHandler(grant, token);
    }

    /// <summary>Total number of outcomes durably applied by this dispatcher instance.</summary>
    public long CompletedCount => Volatile.Read(ref this.completedCount);

    internal AllocationLimits Limits => this.limits;

    internal Func<AllocatedWorkGrant, ValueTask>? ReleaseUnusedKernelLeaseAsync { get; set; }

    /// <summary>Gets how many times a live sharded Relaxed run collapsed to one shard pump after it fanned out.</summary>
    internal long LowDepthCollapses => Interlocked.Read(ref this.lowDepthCollapses);

    /// <summary>Gets how many times a collapsed sharded Relaxed run fanned out to every shard pump again.</summary>
    internal long LowDepthExpansions => Interlocked.Read(ref this.lowDepthExpansions);

    /// <summary>
    /// Returns whether a run can collapse to one shard pump at low depth: a live run with more than one shard on a pool
    /// without a tenant limit below the pool limit. Keyed pools pass full <c>FairnessKey.Concurrency</c> while collapsed on
    /// shard 0 and restore per-shard key capacities on expansion. A grant batch of one row cannot tell a low-depth grant
    /// from a full one, so that setting never collapses.
    /// </summary>
    internal bool CanCollapseLowDepth(bool stopWhenDrained, int shardCount) =>
        !stopWhenDrained && shardCount > 1 && this.limits.PerTenant >= this.limits.Pool &&
        (this.limits.FairnessKey is null || this.limits.FairnessKey.Concurrency >= shardCount) &&
        this.options.MaxGrantBatchSize >= 2;

    internal Task<long> WaitForCompletedCountAsync(long targetCount, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(targetCount);
        long current = Volatile.Read(ref this.completedCount);
        if (current >= targetCount)
        {
            return Task.FromResult(current);
        }

        var tcs = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (this.completionWaitersGate)
        {
            current = Volatile.Read(ref this.completedCount);
            if (current >= targetCount)
            {
                return Task.FromResult(current);
            }

            (this.completionWaiters ??= []).Add((targetCount, tcs));
        }

        if (!cancellationToken.CanBeCanceled)
        {
            return tcs.Task;
        }

        return this.WaitForCompletionSignalAsync((targetCount, tcs), cancellationToken);
    }

    private async Task<long> WaitForCompletionSignalAsync(
        (long Target, TaskCompletionSource<long> Signal) waiter,
        CancellationToken cancellationToken)
    {
        try
        {
            return await waiter.Signal.Task.WaitAsync(cancellationToken);
        }
        catch (OperationCanceledException)
        {
            lock (this.completionWaitersGate)
            {
                this.completionWaiters?.Remove(waiter);
            }

            throw;
        }
    }

    private static int ReserveCompletionBudget(PumpState state, int desired)
    {
        if (desired <= 0)
        {
            return 0;
        }

        if (state.CompletionBudget is not { } target)
        {
            return desired;
        }

        while (true)
        {
            long claimed = Interlocked.Read(ref state.BudgetClaimed);
            long remaining = target - claimed;
            if (remaining <= 0)
            {
                return 0;
            }

            int take = (int)Math.Min(desired, remaining);
            if (Interlocked.CompareExchange(ref state.BudgetClaimed, claimed + take, claimed) == claimed)
            {
                return take;
            }
        }
    }

    private static void RefundCompletionBudget(PumpState state, int count)
    {
        if (count > 0 && state.CompletionBudget is not null)
        {
            Interlocked.Add(ref state.BudgetClaimed, -count);
        }
    }

    internal void RecordFusedCompletions(long count)
    {
        if (count <= 0)
        {
            return;
        }

        if (Volatile.Read(ref this.activeBatchRun) is { } active)
        {
            if (active.State.CompletionBudget is not null)
            {
                Interlocked.Add(ref active.State.BudgetClaimed, count);
            }

            Interlocked.Add(ref active.State.RunApplied, count);
        }

        this.RecordCompletions(count);
    }

    void Workflow.ISlotReservationOwner.ReleaseReservedDirectSlots(object runToken, int count) =>
        this.ReleaseReservedDirectSlots(runToken, count);

    internal Workflow.SlotReservation ReserveDirectSlots(int requestedCount)
    {
        int granted = this.TryReserveDirectSlots(requestedCount, out var runToken);
        return granted > 0 && runToken is not null
            ? new Workflow.SlotReservation(this, runToken, granted)
            : default;
    }

    internal bool TryDispatchReservedDirectGrant(Workflow.SlotReservation reservation, AllocatedWorkGrant grant)
    {
        if (reservation.IsEmpty)
        {
            return false;
        }

        object token = reservation.Transfer(1);
        return this.TryDispatchReservedDirectGrant(token, grant);
    }

    internal bool TryReserveSingleDirectSlot([System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out object? runToken) =>
        this.TryReserveDirectSlots(1, out runToken) == 1;

    internal int TryReserveDirectSlots(int requestedCount, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out object? runToken)
    {
        runToken = null;
        if (requestedCount <= 0 || this.options.Drain is { IsAccepting: false })
        {
            return 0;
        }

        if (this.topology is not null || this.limits.FairnessKey is not null || this.limits.MaximumAdmissionWindow is not null)
        {
            return 0;
        }

        if (Volatile.Read(ref this.activeBatchRun) is not { } activeRun)
        {
            return 0;
        }

        using var gate = ReservationGateScope.TryEnter(activeRun);
        if (!gate.Entered)
        {
            return 0;
        }

        int granted = this.ReserveWindowUnderGate(activeRun, requestedCount);
        if (granted <= 0)
        {
            return 0;
        }

        runToken = activeRun;
        return granted;
    }

    private int ReserveWindowUnderGate(ActiveBatchRun activeRun, int requestedCount)
    {
        while (Volatile.Read(ref activeRun.Accepting) != 0)
        {
            int want = this.ComputeReservableWindow(activeRun.State, requestedCount, out int currentOut);
            if (want <= 0)
            {
                return 0;
            }

            if (Interlocked.CompareExchange(ref activeRun.State.OutstandingLeases, currentOut + want, currentOut) == currentOut)
            {
                return FinalizeWindowBudgetReservation(activeRun.State, want);
            }
        }

        return 0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int ComputeReservableWindow(PumpState state, int requestedCount, out int currentOut)
    {
        currentOut = Volatile.Read(ref state.OutstandingLeases);
        int windowFree = Math.Max(0, this.targetWindow - currentOut);
        if (state.CompletionBudget is { } cap)
        {
            long remainingCap = cap - Interlocked.Read(ref state.BudgetClaimed);
            windowFree = (int)Math.Clamp(remainingCap, 0L, windowFree);
        }

        return Math.Min(requestedCount, windowFree);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int FinalizeWindowBudgetReservation(PumpState state, int want)
    {
        int granted = ReserveCompletionBudget(state, want);
        if (granted < want)
        {
            Interlocked.Add(ref state.OutstandingLeases, -(want - granted));
        }

        return granted;
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct ReservationGateScope : IDisposable
    {
        private readonly ActiveBatchRun? activeRun;

        private ReservationGateScope(ActiveBatchRun? activeRun) => this.activeRun = activeRun;

        public bool Entered => this.activeRun is not null;

        public static ReservationGateScope TryEnter(ActiveBatchRun activeRun) =>
            activeRun.TryEnterReservation() ? new ReservationGateScope(activeRun) : default;

        public void Dispose() => this.activeRun?.ExitReservation();
    }

    internal void ReleaseReservedDirectSlot(object runToken) =>
        this.ReleaseReservedDirectSlots(runToken, 1);

    internal void ReleaseReservedDirectSlots(object runToken, int count)
    {
        if (count <= 0)
        {
            return;
        }

        var activeRun = (ActiveBatchRun)runToken;
        RefundCompletionBudget(activeRun.State, count);
        Interlocked.Add(ref activeRun.State.OutstandingLeases, -count);
        this.PulseDirectSlotWaiters();
        if (Volatile.Read(ref activeRun.State.PendingOverflowSeen) != 0 || activeRun.State.CompletionBudget is not null)
        {
            activeRun.State.PumpWake.Pulse();
        }
    }

    internal void RecordDirectCompletionTransferringSlot(object runToken)
    {
        var activeRun = (ActiveBatchRun)runToken;
        if (activeRun.State.CompletionBudget is not null)
        {
            Interlocked.Increment(ref activeRun.State.BudgetClaimed);
        }

        Interlocked.Increment(ref activeRun.State.RunApplied);
        this.RecordCompletions(1);
    }

    internal bool TryAcquireAlreadyLeasedDirectSlot([System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out object? runToken)
    {
        runToken = null;
        if (this.options.Drain is { IsAccepting: false } || this.topology is not null)
        {
            return false;
        }

        if (Volatile.Read(ref this.activeBatchRun) is not { } activeRun)
        {
            return false;
        }

        using var gate = ReservationGateScope.TryEnter(activeRun);
        if (!gate.Entered || Volatile.Read(ref activeRun.Accepting) == 0 || ReserveCompletionBudget(activeRun.State, 1) != 1)
        {
            return false;
        }

        Interlocked.Increment(ref activeRun.State.OutstandingLeases);
        runToken = activeRun;
        return true;
    }

    internal bool TryDispatchReservedDirectGrant(object runToken, AllocatedWorkGrant grant)
    {
        var activeRun = (ActiveBatchRun)runToken;
        grant.DirectSingleSlotRunToken = activeRun;
        Interlocked.Increment(ref activeRun.State.QueuedForWorkers);
        if (activeRun.WorkWriter.TryWrite(grant))
        {
            return true;
        }

        grant.DirectSingleSlotRunToken = null;
        Interlocked.Decrement(ref activeRun.State.QueuedForWorkers);
        RefundCompletionBudget(activeRun.State, 1);
        Interlocked.Decrement(ref activeRun.State.OutstandingLeases);
        this.PulseDirectSlotWaiters();
        if (Volatile.Read(ref activeRun.State.PendingOverflowSeen) != 0 || activeRun.State.CompletionBudget is not null)
        {
            activeRun.State.PumpWake.Pulse();
        }

        return false;
    }

    internal void RecordDirectSingleCompletion(object runToken) =>
        this.RecordDirectCompletions(runToken, 1);

    internal void RecordDirectCompletions(object runToken, int count)
    {
        if (count <= 0)
        {
            return;
        }

        var activeRun = (ActiveBatchRun)runToken;
        Interlocked.Add(ref activeRun.State.RunApplied, count);
        Interlocked.Add(ref activeRun.State.OutstandingLeases, -count);
        this.RecordCompletions(count);
        activeRun.State.PumpWake.Pulse();
    }

    internal void RecordInlineDispatcherCompletion(object? directRunToken, bool fromDispatcherWorker)
    {
        if (directRunToken is not null)
        {
            this.RecordDirectCompletions(directRunToken, 1);
            return;
        }

        if (!fromDispatcherWorker)
        {
            return;
        }

        if (Volatile.Read(ref this.activeBatchRun) is { } active)
        {
            Interlocked.Increment(ref active.State.RunApplied);
            Interlocked.Decrement(ref active.State.OutstandingLeases);
            this.RecordCompletions(1);
            active.State.PumpWake.Pulse();
        }
        else
        {
            this.RecordCompletions(1);
        }
    }

    /// <summary>Return unused slots first. Observers can submit new work as soon as this publishes progress.</summary>
    private void RecordCompletions(long count)
    {
        long total = Interlocked.Add(ref this.completedCount, count);
        this.PulseDirectSlotWaiters();
        if (this.TakeSatisfiedCompletionWaiters(total) is not { } ready)
        {
            return;
        }

        for (int i = 0; i < ready.Count; i++)
        {
            ready[i].TrySetResult(total);
        }
    }

    private List<TaskCompletionSource<long>>? TakeSatisfiedCompletionWaiters(long total)
    {
        lock (this.completionWaitersGate)
        {
            if (this.completionWaiters is not { Count: > 0 } waiters)
            {
                return null;
            }

            return DrainReadyWaiters(waiters, total);
        }
    }

    private static List<TaskCompletionSource<long>>? DrainReadyWaiters(
        List<(long Target, TaskCompletionSource<long> Signal)> waiters,
        long total)
    {
        List<TaskCompletionSource<long>>? ready = null;
        for (int i = waiters.Count - 1; i >= 0; i--)
        {
            if (total < waiters[i].Target)
            {
                continue;
            }

            (ready ??= []).Add(waiters[i].Signal);
            waiters.RemoveAt(i);
        }

        return ready;
    }

    /// <summary>Drains all currently eligible workflow reservations in the pool until empty and returns the applied outcome count.</summary>
    /// <param name="cancellationToken">Cancellation for the drain run.</param>
    /// <returns>The number of outcomes durably recorded during this drain.</returns>
    public Task<long> DrainAsync(CancellationToken cancellationToken = default) =>
        this.RunCoreAsync(stopWhenDrained: true, expectedCompletions: null, cancellationToken);

    /// <summary>Runs continuously until <paramref name="expectedCompletions"/> outcomes are durably recorded.</summary>
    /// <param name="expectedCompletions">Target number of durable completions before stopping.</param>
    /// <param name="cancellationToken">Cancellation for the run.</param>
    /// <returns>The number of outcomes durably recorded during this run.</returns>
    public Task<long> RunUntilCompletedAsync(long expectedCompletions, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(expectedCompletions);
        return this.RunCoreAsync(stopWhenDrained: false, expectedCompletions, cancellationToken);
    }

    /// <summary>Runs continuously until <paramref name="cancellationToken"/> is cancelled, then drains leased items cleanly.</summary>
    /// <param name="cancellationToken">Token that stops new claims and flushes in-flight work.</param>
    /// <returns>The number of outcomes durably recorded before shutdown.</returns>
    public Task<long> RunAsync(CancellationToken cancellationToken) =>
        this.options.Drain is { } drain ? this.RunHostedAsync(drain, cancellationToken) :
            this.RunCoreAsync(stopWhenDrained: false, expectedCompletions: null, cancellationToken);

    /// <summary>
    /// Admits co-located requests directly in leased state up to the running dispatcher's available local window and records
    /// any overflow to <c>workflow_pending</c> with an in-transaction wake notification in the same commit.
    /// </summary>
    /// <param name="requests">Requests targeting this dispatcher's physical pool.</param>
    /// <param name="pendingLimits">Pending queue capacity limits enforced on any request recorded to <c>workflow_pending</c>.</param>
    /// <param name="cancellationToken">Cancellation for the admission transaction.</param>
    /// <returns>The number of requests committed already leased and dispatched directly to local workers without a separate grant transaction.</returns>
    /// <exception cref="InvalidOperationException">
    /// A request was refused, for example because the pending capacity is full. The whole batch is rolled back, so no
    /// request is committed and no overflow is dropped silently.
    /// </exception>
    public async Task<int> StartAndClaimAsync(
        IReadOnlyList<AllocationRequest> requests,
        WorkflowPendingLimits pendingLimits,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
        var (dispatched, _, _) = await this.StartAndClaimCoreAsync(
            requests,
            pendingLimits,
            trackOutcomes: false,
            deferLocalDispatchMask: null,
            cancellationToken);
        return dispatched;
    }

    /// <summary>
    /// Admits <paramref name="requests"/> in one transaction (or autocommit for a single direct lease) and returns
    /// both the count of locally dispatched direct leases and the durable <see cref="IntentStatus"/> of every request.
    /// </summary>
    /// <param name="requests">Requests targeting this dispatcher's physical pool.</param>
    /// <param name="pendingLimits">Pending queue capacity limits enforced on any request recorded to <c>workflow_pending</c>.</param>
    /// <param name="cancellationToken">Cancellation for the admission transaction.</param>
    /// <returns>The locally dispatched direct-lease count and per-request durable outcomes.</returns>
    /// <remarks>
    /// A refused request does not roll back the batch. Its status in the outcomes says why, and the caller must act on every
    /// status other than <see cref="IntentStatus.Recorded"/> and <see cref="IntentStatus.Duplicate"/>.
    /// </remarks>
    public async Task<(int Dispatched, IReadOnlyList<IntentStatus> Outcomes)> StartAndClaimWithOutcomesAsync(
        IReadOnlyList<AllocationRequest> requests,
        WorkflowPendingLimits pendingLimits,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(requests);
        var (dispatched, outcomes, _) = await this.StartAndClaimCoreAsync(
            requests,
            pendingLimits,
            trackOutcomes: true,
            deferLocalDispatchMask: null,
            cancellationToken);
        return (dispatched, outcomes);
    }

    internal Task<(int Dispatched, IReadOnlyList<IntentStatus> Outcomes, Action?[]? DeferredDispatches)> StartAndClaimWithDeferredOutcomesAsync(
        IReadOnlyList<AllocationRequest> requests,
        WorkflowPendingLimits pendingLimits,
        bool[]? deferLocalDispatchMask,
        CancellationToken cancellationToken = default) =>
        this.StartAndClaimCoreAsync(
            requests,
            pendingLimits,
            trackOutcomes: true,
            deferLocalDispatchMask,
            cancellationToken,
            allowBatchAutocommit: !cancellationToken.CanBeCanceled);

    private static bool DispatchDirectGrantToActiveRun(ActiveBatchRun activeRun, AllocatedWorkGrant grant, bool pulsePump)
    {
        Interlocked.Increment(ref activeRun.State.QueuedForWorkers);
        if (activeRun.WorkWriter.TryWrite(grant))
        {
            if (pulsePump)
            {
                activeRun.State.PumpWake.Pulse();
            }

            return true;
        }

        Interlocked.Decrement(ref activeRun.State.QueuedForWorkers);
        RefundCompletionBudget(activeRun.State, 1);
        Interlocked.Decrement(ref activeRun.State.OutstandingLeases);
        activeRun.State.PumpWake.Pulse();
        return false;
    }

    /// <summary>
    /// Holds the operator queue's share lock through admission. A pause leaves requests pending even
    /// when the dispatcher has free slots, just as it does for the ordinary grant pump.
    /// </summary>
    private async Task<bool> OperatorQueueAllowsDirectLeaseAsync(NpgsqlTransaction transaction, CancellationToken cancellationToken)
    {
        await using var gate = new NpgsqlCommand("SELECT bifrost_allocation.allow_grant($1)", transaction.Connection, transaction);
        PgParamBuilder.For(gate.Parameters).Text(this.pool);
        return await gate.ExecuteScalarAsync(cancellationToken) is true;
    }

    private async Task<(int Dispatched, IReadOnlyList<IntentStatus> Outcomes, Action?[]? DeferredDispatches)> StartAndClaimCoreAsync(
        IReadOnlyList<AllocationRequest> requests,
        WorkflowPendingLimits pendingLimits,
        bool trackOutcomes,
        bool[]? deferLocalDispatchMask,
        CancellationToken cancellationToken,
        bool allowBatchAutocommit = false)
    {
        bool anyFirstGrantAfter = this.ValidateStartAndClaimRequests(requests, pendingLimits);
        if (requests.Count == 0)
        {
            return (0, [], null);
        }

        var activeRun = Volatile.Read(ref this.activeBatchRun);
        int reserved = this.TryReserveStartAndClaimSlots(activeRun, requests.Count);
        var context = new StartAndClaimContext(
            reserved,
            trackOutcomes ? new IntentStatus[requests.Count] : null);

        await this.ExecuteStartAndClaimDatabasePhaseAsync(
            requests,
            pendingLimits,
            anyFirstGrantAfter,
            allowBatchAutocommit,
            activeRun,
            context,
            cancellationToken);

        if (context.QueuedAnyOverflow && Interlocked.Exchange(ref this.analyzedFirstOverflow, 1) == 0)
        {
            this.ScheduleAnalyzeFirstOverflow();
        }

        Action?[]? deferredDispatches = deferLocalDispatchMask is not null ? new Action?[requests.Count] : null;
        int dispatched = DispatchCommittedDirectGrants(activeRun, context.DirectGrants, deferLocalDispatchMask, deferredDispatches);
        if (context.QueuedAnyOverflow)
        {
            this.PublishCommittedOverflowSignals(requests.Count, activeRun, context.Outcomes, deferLocalDispatchMask, deferredDispatches);
        }

        return (dispatched, context.Outcomes ?? [], deferredDispatches);
    }

    private bool ValidateStartAndClaimRequests(
        IReadOnlyList<AllocationRequest> requests,
        WorkflowPendingLimits pendingLimits)
    {
        ArgumentNullException.ThrowIfNull(requests);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pendingLimits.Pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pendingLimits.PerTenant);
        bool anyFirstGrantAfter = false;
        for (int i = 0; i < requests.Count; i++)
        {
            var request = requests[i];
            ArgumentNullException.ThrowIfNull(request);
            if (!string.Equals(request.Pool, this.pool, StringComparison.Ordinal))
            {
                throw new ArgumentException("Every co-located request must target this dispatcher's pool.", nameof(requests));
            }

            anyFirstGrantAfter |= request.FirstGrantAfter is not null;
        }

        return anyFirstGrantAfter;
    }

    private int TryReserveStartAndClaimSlots(ActiveBatchRun? activeRun, int requestCount)
    {
        if (activeRun is null || this.options.Drain is { IsAccepting: false })
        {
            return 0;
        }

        if (this.topology is not null || this.limits.FairnessKey is not null || this.limits.MaximumAdmissionWindow is not null)
        {
            return 0;
        }

        using var gate = ReservationGateScope.TryEnter(activeRun);
        return gate.Entered ? this.ReserveWindowUnderGate(activeRun, requestCount) : 0;
    }

    private async Task ExecuteStartAndClaimDatabasePhaseAsync(
        IReadOnlyList<AllocationRequest> requests,
        WorkflowPendingLimits pendingLimits,
        bool anyFirstGrantAfter,
        bool allowBatchAutocommit,
        ActiveBatchRun? activeRun,
        StartAndClaimContext context,
        CancellationToken cancellationToken)
    {
        using var settlement = new DirectClaimSettlementScope(this, activeRun, context);
        var allocator = new PostgresAllocator();
        await using var scope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);

        bool tryAutocommitDirect = !this.operatorQueue &&
            !anyFirstGrantAfter &&
            context.Reserved > 0 &&
            (requests.Count == 1 || (allowBatchAutocommit && context.Reserved >= requests.Count));
        if (tryAutocommitDirect)
        {
            await this.TryAutocommitDirectLeasesAsync(scope.Connection, requests, pendingLimits, context, cancellationToken);
        }

        if (!context.Committed)
        {
            await this.CommitStartAndClaimTransactionAsync(
                scope,
                allocator,
                requests,
                pendingLimits,
                tryAutocommitDirect,
                context,
                cancellationToken);
        }
    }

    [RetryPolicy]
    private async Task TryAutocommitDirectLeasesAsync(
        NpgsqlConnection connection,
        IReadOnlyList<AllocationRequest> requests,
        WorkflowPendingLimits pendingLimits,
        StartAndClaimContext context,
        CancellationToken cancellationToken)
    {
        var retry = PostgresTransientRetry.Start(maxAttempts: 4);
        while (true)
        {
            if (!BuildDirectLeaseCandidates(requests, context.Reserved, out var candidates, out var indices))
            {
                return;
            }

            try
            {
                var leased = await PostgresAllocator.TryRecordAndLeaseDirectBatchAsync(
                    connection,
                    transaction: null,
                    this.pool,
                    pendingLimits,
                    this.limits,
                    this.options.LeaseDuration,
                    candidates,
                    cancellationToken);
                this.ApplyAutocommitDirectLeases(leased, candidates, indices, requests.Count, context);
                return;
            }
            catch (PostgresException ex) when (retry.ShouldRetry(ex))
            {
                await retry.DelayNextAsync(cancellationToken);
            }
        }
    }

    private void ApplyAutocommitDirectLeases(
        Dictionary<int, DateTimeOffset> leased,
        List<DirectLeaseCandidate> candidates,
        List<int> indices,
        int totalRequests,
        StartAndClaimContext context)
    {
        if (leased.Count == 0)
        {
            return;
        }

        if (leased.Count < totalRequests)
        {
            context.PreLeasedIndices = new HashSet<int>(leased.Count);
        }

        this.AppendLeasedDirectGrants(leased, candidates, indices, context.PreLeasedIndices, context);
        context.AutocommittedGrants = context.DirectGrants.Count;
        if (leased.Count == totalRequests)
        {
            context.Committed = true;
        }
    }

    [RetryPolicy]
    private async Task CommitStartAndClaimTransactionAsync(
        WorkflowConnectionScope scope,
        PostgresAllocator allocator,
        IReadOnlyList<AllocationRequest> requests,
        WorkflowPendingLimits pendingLimits,
        bool tryAutocommitDirect,
        StartAndClaimContext context,
        CancellationToken cancellationToken)
    {
        int preCommittedGrants = context.DirectGrants.Count;
        var retry = PostgresTransientRetry.Start(maxAttempts: 4);
        while (true)
        {
            context.ResetTransactionalAttempt(preCommittedGrants, isRetry: retry.Attempt > 1);
            ScopedPgTransaction? activeTx = null;
            try
            {
                await using var tx = await scope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, cancellationToken);
                activeTx = tx;
                await this.ExecuteStartAndClaimTransactionBodyAsync(
                    tx,
                    allocator,
                    requests,
                    pendingLimits,
                    tryAutocommitDirect,
                    context,
                    cancellationToken);
                await FencedCommit.CommitAsync(tx, cancellationToken);
                context.Committed = true;
                return;
            }
            catch (PostgresException ex) when (retry.ShouldRetry(ex, activeTx))
            {
                await retry.DelayNextAsync(cancellationToken);
            }
        }
    }

    private async Task ExecuteStartAndClaimTransactionBodyAsync(
        ScopedPgTransaction tx,
        PostgresAllocator allocator,
        IReadOnlyList<AllocationRequest> requests,
        WorkflowPendingLimits pendingLimits,
        bool tryAutocommitDirect,
        StartAndClaimContext context,
        CancellationToken cancellationToken)
    {
        HashSet<int>? leasedIndices = context.PreLeasedIndices;
        if (!tryAutocommitDirect && context.Reserved > 0)
        {
            leasedIndices = await this.TryLeaseCandidatesInTransactionAsync(
                tx.Transaction,
                requests,
                pendingLimits,
                leasedIndices,
                context,
                cancellationToken);
        }

        CollectOverflowRequests(requests, leasedIndices, context.Outcomes is not null, out var overflowRequests, out var overflowIndices);
        bool anyQueuedPending = false;
        if (overflowRequests.Count > 0)
        {
            anyQueuedPending = await this.RecordOverflowPendingRequestsAsync(
                tx,
                allocator,
                overflowRequests,
                overflowIndices,
                pendingLimits,
                context.Outcomes,
                cancellationToken);
        }

        if (!anyQueuedPending)
        {
            return;
        }

        context.QueuedAnyOverflow = true;
        await PostgresWakeNotifier.NotifyInTransactionAsync(tx.Transaction, this.pool, cancellationToken);
    }

    private async Task<HashSet<int>?> TryLeaseCandidatesInTransactionAsync(
        NpgsqlTransaction transaction,
        IReadOnlyList<AllocationRequest> requests,
        WorkflowPendingLimits pendingLimits,
        HashSet<int>? existingLeasedIndices,
        StartAndClaimContext context,
        CancellationToken cancellationToken)
    {
        if (!BuildDirectLeaseCandidates(requests, context.Reserved, out var candidates, out var indices))
        {
            return existingLeasedIndices;
        }

        if (this.operatorQueue && !await this.OperatorQueueAllowsDirectLeaseAsync(transaction, cancellationToken))
        {
            return existingLeasedIndices;
        }

        var leasedByOrd = await PostgresAllocator.TryRecordAndLeaseDirectBatchAsync(
            transaction,
            this.pool,
            pendingLimits,
            this.limits,
            this.options.LeaseDuration,
            candidates,
            cancellationToken);
        if (leasedByOrd.Count == 0)
        {
            return existingLeasedIndices;
        }

        var leasedIndices = new HashSet<int>(leasedByOrd.Count);
        this.AppendLeasedDirectGrants(leasedByOrd, candidates, indices, leasedIndices, context);
        return leasedIndices;
    }

    private static bool BuildDirectLeaseCandidates(
        IReadOnlyList<AllocationRequest> requests,
        int maxCandidates,
        out List<DirectLeaseCandidate> candidates,
        out List<int> requestIndices)
    {
        candidates = new List<DirectLeaseCandidate>(maxCandidates);
        requestIndices = new List<int>(maxCandidates);
        for (int i = 0; i < requests.Count && candidates.Count < maxCandidates; i++)
        {
            var req = requests[i];
            if (req.FirstGrantAfter is not null)
            {
                continue;
            }

            candidates.Add(new DirectLeaseCandidate(req, Guid.CreateVersion7(), Guid.CreateVersion7()));
            requestIndices.Add(i);
        }

        return candidates.Count > 0;
    }

    private void AppendLeasedDirectGrants(
        Dictionary<int, DateTimeOffset> leased,
        List<DirectLeaseCandidate> candidates,
        List<int> requestIndices,
        HashSet<int>? leasedIndicesSet,
        StartAndClaimContext context)
    {
        foreach (var (ord, admittedAt) in leased)
        {
            int reqIndex = requestIndices[ord];
            leasedIndicesSet?.Add(reqIndex);
            if (context.Outcomes is not null)
            {
                context.Outcomes[reqIndex] = IntentStatus.Recorded;
            }

            var candidate = candidates[ord];
            var req = candidate.Request;
            var lease = new AllocationLease(
                candidate.WorkId,
                candidate.LeaseId,
                admittedAt + this.options.LeaseDuration,
                req.Payload);
            context.DirectGrants.Add((reqIndex, new AllocatedWorkGrant(
                req.Tenant,
                req.InvocationId,
                candidate.WorkId,
                admittedAt,
                lease)));
        }
    }

    private static void CollectOverflowRequests(
        IReadOnlyList<AllocationRequest> requests,
        HashSet<int>? leasedIndices,
        bool trackIndices,
        out List<AllocationRequest> overflowRequests,
        out List<int>? overflowIndices)
    {
        int overflowCapacity = requests.Count - (leasedIndices?.Count ?? 0);
        overflowRequests = new List<AllocationRequest>(overflowCapacity);
        overflowIndices = trackIndices ? new List<int>(overflowCapacity) : null;
        for (int i = 0; i < requests.Count; i++)
        {
            if (leasedIndices is not null && leasedIndices.Contains(i))
            {
                continue;
            }

            overflowRequests.Add(requests[i]);
            overflowIndices?.Add(i);
        }
    }

    private async Task<bool> RecordOverflowPendingRequestsAsync(
        ScopedPgTransaction tx,
        PostgresAllocator allocator,
        List<AllocationRequest> overflowRequests,
        List<int>? overflowIndices,
        WorkflowPendingLimits pendingLimits,
        IntentStatus[]? outcomes,
        CancellationToken cancellationToken)
    {
        bool canFastRecord = this.topology is null &&
            this.limits.FairnessKey is null &&
            this.limits.MaximumAdmissionWindow is null;
        if (canFastRecord &&
            await PostgresAllocator.TryRecordOverflowPendingBatchAsync(
                tx.Transaction,
                this.pool,
                pendingLimits,
                this.limits,
                overflowRequests,
                cancellationToken))
        {
            MarkFastRecordedOutcomes(outcomes, overflowIndices);
            return true;
        }

        return await this.RecordOverflowPendingOneByOneAsync(
            tx,
            allocator,
            overflowRequests,
            overflowIndices,
            pendingLimits,
            outcomes,
            cancellationToken);
    }

    private static void MarkFastRecordedOutcomes(IntentStatus[]? outcomes, List<int>? overflowIndices)
    {
        if (outcomes is null || overflowIndices is null)
        {
            return;
        }

        for (int i = 0; i < overflowIndices.Count; i++)
        {
            outcomes[overflowIndices[i]] = IntentStatus.Recorded;
        }
    }

    private async Task<bool> RecordOverflowPendingOneByOneAsync(
        ScopedPgTransaction tx,
        PostgresAllocator allocator,
        List<AllocationRequest> overflowRequests,
        List<int>? overflowIndices,
        WorkflowPendingLimits pendingLimits,
        IntentStatus[]? outcomes,
        CancellationToken cancellationToken)
    {
        bool anyQueuedPending = false;
        for (int i = 0; i < overflowRequests.Count; i++)
        {
            var recorded = await allocator.RecordWorkflowIntentAsync(
                tx.Transaction,
                overflowRequests[i],
                pendingLimits,
                priority: 0,
                this.limits,
                cancellationToken,
                adoptExisting: false,
                sharePool: true);
            if (outcomes is not null && overflowIndices is not null)
            {
                outcomes[overflowIndices[i]] = recorded;
            }

            if (recorded == IntentStatus.Recorded)
            {
                anyQueuedPending = true;
                continue;
            }

            if (outcomes is not null || recorded == IntentStatus.Duplicate)
            {
                continue;
            }

            await tx.RollbackAsync(CancellationToken.None);
            throw new InvalidOperationException(
                $"Request {i} was not admitted ({recorded}). No request in the batch was committed.");
        }

        return anyQueuedPending;
    }

    private static readonly Action NoOpDispatchAction = static () => { };

    private sealed class DeferredDirectDispatch(ActiveBatchRun activeRun, AllocatedWorkGrant grant)
    {
        public void Dispatch() => _ = DispatchDirectGrantToActiveRun(activeRun, grant, pulsePump: true);
    }

    private static int DispatchCommittedDirectGrants(
        ActiveBatchRun? activeRun,
        List<(int RequestIndex, AllocatedWorkGrant Grant)> directGrants,
        bool[]? deferLocalDispatchMask,
        Action?[]? deferredDispatches)
    {
        if (directGrants.Count == 0 || activeRun is null)
        {
            return 0;
        }

        int dispatched = 0;
        bool anyImmediateDirect = false;
        for (int i = 0; i < directGrants.Count; i++)
        {
            var (reqIndex, grant) = directGrants[i];
            if (IsDeferredIndex(deferLocalDispatchMask, reqIndex))
            {
                deferredDispatches![reqIndex] = new DeferredDirectDispatch(activeRun, grant).Dispatch;
                continue;
            }

            anyImmediateDirect = true;
            if (DispatchDirectGrantToActiveRun(activeRun, grant, pulsePump: false))
            {
                dispatched++;
            }
        }

        if (anyImmediateDirect)
        {
            activeRun.State.PumpWake.Pulse();
        }

        return dispatched;
    }

    private void PublishCommittedOverflowSignals(
        int requestCount,
        ActiveBatchRun? activeRun,
        IntentStatus[]? outcomes,
        bool[]? deferLocalDispatchMask,
        Action?[]? deferredDispatches)
    {
        if (HasImmediateOverflowRequest(requestCount, deferLocalDispatchMask, deferredDispatches))
        {
            this.SignalImmediateOverflow(activeRun);
            AssignDeferredOverflowCallbacks(requestCount, outcomes, deferLocalDispatchMask, deferredDispatches, NoOpDispatchAction);
            return;
        }

        if (deferredDispatches is null || deferLocalDispatchMask is null)
        {
            return;
        }

        Action pulseOnce = new DeferredOverflowPulser(this, activeRun).PulseOnce;
        AssignDeferredOverflowCallbacks(requestCount, outcomes, deferLocalDispatchMask, deferredDispatches, pulseOnce);
    }

    private static bool HasImmediateOverflowRequest(
        int requestCount,
        bool[]? deferLocalDispatchMask,
        Action?[]? deferredDispatches)
    {
        if (deferLocalDispatchMask is null)
        {
            return true;
        }

        for (int i = 0; i < requestCount; i++)
        {
            if (!IsDeferredIndex(deferLocalDispatchMask, i) && deferredDispatches![i] is null)
            {
                return true;
            }
        }

        return false;
    }

    private void SignalImmediateOverflow(ActiveBatchRun? activeRun)
    {
        if (activeRun is not null)
        {
            Interlocked.Exchange(ref activeRun.State.PendingOverflowSeen, 1);
            activeRun.State.PumpWake.Pulse();
        }

        this.wakeNotifier?.PulseLocal(this.pool);
    }

    private static void AssignDeferredOverflowCallbacks(
        int requestCount,
        IntentStatus[]? outcomes,
        bool[]? deferLocalDispatchMask,
        Action?[]? deferredDispatches,
        Action callback)
    {
        if (deferredDispatches is null || deferLocalDispatchMask is null)
        {
            return;
        }

        for (int i = 0; i < requestCount; i++)
        {
            if (IsDeferredIndex(deferLocalDispatchMask, i) &&
                deferredDispatches[i] is null &&
                (outcomes is null || outcomes[i] == IntentStatus.Recorded))
            {
                deferredDispatches[i] = callback;
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsDeferredIndex(bool[]? mask, int index) =>
        mask is not null && (uint)index < (uint)mask.Length && mask[index];

    private sealed class DeferredOverflowPulser(PostgresWorkDispatcher dispatcher, ActiveBatchRun? activeRun)
    {
        private int pulsed;

        public void PulseOnce()
        {
            if (Interlocked.Exchange(ref this.pulsed, 1) != 0)
            {
                return;
            }

            dispatcher.SignalImmediateOverflow(activeRun);
        }
    }

    private sealed class StartAndClaimContext(int reserved, IntentStatus[]? outcomes)
    {
        public int Reserved { get; } = reserved;

        public IntentStatus[]? Outcomes { get; } = outcomes;

        public List<(int RequestIndex, AllocatedWorkGrant Grant)> DirectGrants { get; } = new(reserved);

        public HashSet<int>? PreLeasedIndices { get; set; }

        public int AutocommittedGrants { get; set; }

        public bool Committed { get; set; }

        public bool QueuedAnyOverflow { get; set; }

        public void ResetTransactionalAttempt(int preCommittedGrants, bool isRetry)
        {
            if (this.DirectGrants.Count > preCommittedGrants)
            {
                this.DirectGrants.RemoveRange(preCommittedGrants, this.DirectGrants.Count - preCommittedGrants);
            }

            this.Committed = false;
            this.QueuedAnyOverflow = false;
            if (!isRetry || this.Outcomes is null)
            {
                return;
            }

            this.ClearNonPreLeasedOutcomes(this.Outcomes);
        }

        private void ClearNonPreLeasedOutcomes(IntentStatus[] outcomes)
        {
            for (int i = 0; i < outcomes.Length; i++)
            {
                if (this.PreLeasedIndices is null || !this.PreLeasedIndices.Contains(i))
                {
                    outcomes[i] = default;
                }
            }
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct DirectClaimSettlementScope(
        PostgresWorkDispatcher dispatcher,
        ActiveBatchRun? activeRun,
        StartAndClaimContext context) : IDisposable
    {
        public void Dispose()
        {
            if (!context.Committed && context.DirectGrants.Count > context.AutocommittedGrants)
            {
                context.DirectGrants.RemoveRange(context.AutocommittedGrants, context.DirectGrants.Count - context.AutocommittedGrants);
            }

            int unused = context.Reserved - context.DirectGrants.Count;
            if (unused > 0 && activeRun is not null)
            {
                RefundCompletionBudget(activeRun.State, unused);
                Interlocked.Add(ref activeRun.State.OutstandingLeases, -unused);
                dispatcher.PulseDirectSlotWaiters();
                activeRun.State.PumpWake.Pulse();
            }

            if (!context.Committed && context.DirectGrants.Count > 0 && activeRun is not null)
            {
                DispatchAutocommittedGrantsOnFailure(activeRun, context.DirectGrants);
            }
        }

        private static void DispatchAutocommittedGrantsOnFailure(
            ActiveBatchRun activeRun,
            List<(int RequestIndex, AllocatedWorkGrant Grant)> grants)
        {
            bool anyDispatched = false;
            for (int i = 0; i < grants.Count; i++)
            {
                anyDispatched |= DispatchDirectGrantToActiveRun(activeRun, grants[i].Grant, pulsePump: false);
            }

            if (anyDispatched)
            {
                activeRun.State.PumpWake.Pulse();
            }
        }
    }

    private void ScheduleAnalyzeFirstOverflow()
    {
        try
        {
            _ = this.maintenance.StartLoop(this.AnalyzeFirstOverflowAsync);
        }
        catch (ObjectDisposedException)
        {
            Interlocked.Exchange(ref this.analyzedFirstOverflow, 0);
        }
    }

    /// <summary>
    /// Refreshes planner statistics once after the first overflow. It runs apart from admission, so a failure
    /// here cannot hold back committed grants or change the admission result.
    /// </summary>
    private async Task AnalyzeFirstOverflowAsync(CancellationToken cancellationToken)
    {
        try
        {
            await using var scope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
            await using var analyzeCmd = new NpgsqlCommand(
                "ANALYZE bifrost_allocation.workflow_pending, bifrost_allocation.intent",
                scope.Connection);
            await analyzeCmd.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception ex) when (ex is NpgsqlException or InvalidOperationException or TimeoutException or ObjectDisposedException)
        {
            Interlocked.Exchange(ref this.analyzedFirstOverflow, 0);
        }
    }

    /// <summary>
    /// Opens and prepares the database sessions the next run uses, so that run starts without connection,
    /// shard-topology or statement-preparation round trips.
    /// </summary>
    /// <remarks>
    /// Optional. The next <see cref="DrainAsync"/>, <see cref="RunAsync"/> or <see cref="RunUntilCompletedAsync"/>
    /// call takes the warmed sessions; disposing the dispatcher releases them if no run took them. A call while
    /// sessions are already warm does nothing. For a relaxed-priority pool that has no pool row yet, nothing is
    /// warmed and the next run sets the pool up itself.
    /// </remarks>
    /// <param name="cancellationToken">Cancellation for opening and preparing the sessions.</param>
    /// <returns>A task that completes when the sessions are ready.</returns>
    public async Task WarmAsync(CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref this.warmSessions) is not null)
        {
            return;
        }

        await this.InstallWarmSessionsAsync(this.topology is null
            ? await this.OpenBatchSessionAsync(warmPlpgsqlPlans: true, cancellationToken)
            : await this.OpenShardSessionsAsync(cancellationToken));
    }

    private async ValueTask InstallWarmSessionsAsync(WarmSessions? warmed)
    {
        if (warmed is not null && Interlocked.CompareExchange(ref this.warmSessions, warmed, null) is not null)
        {
            await warmed.DisposeAsync();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        await using var lifetime = this.maintenance;
        if (Interlocked.Exchange(ref this.warmSessions, null) is { } unused)
        {
            await unused.DisposeAsync();
        }
    }

    private async Task<WarmSessions?> OpenBatchSessionAsync(bool warmPlpgsqlPlans, CancellationToken cancellationToken)
    {
        await using var openScope = new BatchSessionOpenScope(
            await WorkflowConnectionScope.OpenDedicatedAsync(this.dataSource, cancellationToken));
        var session = await PreparedBatchSession.CreateAsync(
            openScope.Connection,
            this.pool,
            this.limits,
            this.topology,
            this.options.LeaseDuration,
            this.options.CompletionBatchSize,
            this.options.AsynchronousGrantCommit,
            cancellationToken,
            warmPlpgsqlPlans,
            recoverySelectionFloor: this.options.RecoverySelectionFloor,
            excludedRecoveryScopePrefix: this.options.ExcludedRecoveryScopePrefix);
        return openScope.DetachToWarmSessions(session);
    }

    private async Task<WarmSessions?> OpenShardSessionsAsync(CancellationToken cancellationToken)
    {
        int desiredShards = Math.Min(this.options.MaxShardSessions, this.targetWindow);
        await using var primaryScope = new BatchSessionOpenScope(
            await WorkflowConnectionScope.OpenDedicatedAsync(this.dataSource, cancellationToken));
        int actualShards = await this.EnsurePoolShardsAsync(primaryScope.Connection, desiredShards, cancellationToken);
        if (actualShards <= 0)
        {
            await primaryScope.DisposeAsync();
            await this.PrewarmEmptyShardPoolConnectionsAsync(desiredShards, cancellationToken);
            return null;
        }

        await using var shardScope = new ShardSessionArrayScope(actualShards);
        shardScope.SetConnection(0, primaryScope.Detach());
        await this.PrepareShardSessionsAsync(shardScope, warmPlpgsqlPlans: true, cancellationToken);
        return shardScope.DetachToWarmSessions();
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private sealed class BatchSessionOpenScope(WorkflowConnectionScope connection) : IAsyncDisposable
    {
        private WorkflowConnectionScope connection = connection;
        private bool released;

        public NpgsqlConnection Connection => this.connection.Connection;

        public WorkflowConnectionScope Detach()
        {
            this.released = true;
            var taken = this.connection;
            this.connection = default;
            return taken;
        }

        public WarmSessions DetachToWarmSessions(PreparedBatchSession batchSession)
        {
            this.released = true;
            var taken = this.connection;
            this.connection = default;
            return new WarmSessions([taken], batchSession, shardSessions: null);
        }

        public async ValueTask DisposeAsync()
        {
            if (this.released)
            {
                return;
            }

            this.released = true;
            var toDispose = this.connection;
            this.connection = default;
            await toDispose.DisposeAsync();
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private sealed class ShardSessionArrayScope : IAsyncDisposable
    {
        private bool detached;

        public ShardSessionArrayScope(int count)
        {
            this.Connections = new WorkflowConnectionScope[count];
            this.Sessions = new PreparedShardSession?[count];
        }

        public ShardSessionArrayScope(int count, WorkflowConnectionScope primaryConnection)
            : this(count)
        {
            this.Connections[0] = primaryConnection;
        }

        private ShardSessionArrayScope(WorkflowConnectionScope[] connections, PreparedShardSession?[] sessions)
        {
            this.Connections = connections;
            this.Sessions = sessions;
        }

        public WorkflowConnectionScope[] Connections { get; }

        public PreparedShardSession?[] Sessions { get; }

        public void SetConnection(int index, WorkflowConnectionScope scope) => this.Connections[index] = scope;

        public void SetSession(int index, PreparedShardSession session) => this.Sessions[index] = session;

        public WarmSessions DetachToWarmSessions()
        {
            this.detached = true;
            return new WarmSessions(this.Connections, batchSession: null, this.Sessions);
        }

        public static ShardSessionArrayScope AdoptWarmed(WarmSessions warmed, PreparedShardSession?[] sessions) =>
            new(warmed.Connections, sessions);

        public async ValueTask DisposeAsync()
        {
            if (this.detached)
            {
                return;
            }

            this.detached = true;
            await DisposeShardSessionsAsync(this.Connections, this.Sessions);
        }
    }

    private int ComputeExpectedShardCount(int desiredShards)
    {
        int keyCap = this.limits.FairnessKey?.Concurrency ?? 0;
        int maxShards = Math.Min(
            8,
            Math.Min(
                Math.Max(1, desiredShards),
                Math.Min(
                    this.topology!.StripeCount,
                    Math.Min(
                        this.limits.Pool,
                        Math.Min(this.limits.PerTenant, keyCap > 0 ? keyCap : 8)))));
        int actual = 1;
        while ((actual * 2) <= maxShards)
        {
            actual *= 2;
        }

        return actual;
    }

    private static readonly NpgsqlDbType[] EnsurePoolShardsParameterTypes =
    [
        NpgsqlDbType.Text,
        NpgsqlDbType.Integer,
        NpgsqlDbType.Integer,
        NpgsqlDbType.Integer,
        NpgsqlDbType.Integer,
        NpgsqlDbType.Integer,
        NpgsqlDbType.Text,
        NpgsqlDbType.Integer,
        NpgsqlDbType.Integer,
        NpgsqlDbType.Boolean,
        NpgsqlDbType.Integer,
    ];

    private async Task PrewarmEmptyShardPoolConnectionsAsync(int desiredShards, CancellationToken cancellationToken)
    {
        var csb = new NpgsqlConnectionStringBuilder(this.dataSource.ConnectionString);
        if (!csb.Pooling)
        {
            return;
        }

        int expectedShards = this.ComputeExpectedShardCount(desiredShards);
        int count = Math.Min(expectedShards, Math.Max(1, csb.MaxPoolSize - 1));
        await using var shardScope = new ShardSessionArrayScope(count);
        var tasks = new Task[count];
        for (int i = 0; i < count; i++)
        {
            tasks[i] = this.StartPrewarmShardSlotTask(shardScope, i, expectedShards, cancellationToken);
        }

        await Task.WhenAll(tasks);
    }

    private async Task StartPrewarmShardSlotTask(
        ShardSessionArrayScope shardScope,
        int slot,
        int expectedShards,
        CancellationToken cancellationToken)
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        cancellationToken.ThrowIfCancellationRequested();
        await this.PrewarmSingleShardSlotAsync(shardScope, slot, expectedShards, cancellationToken);
    }

    private async Task PrewarmSingleShardSlotAsync(
        ShardSessionArrayScope shardScope,
        int slot,
        int expectedShards,
        CancellationToken cancellationToken)
    {
        shardScope.SetConnection(slot, await WorkflowConnectionScope.OpenDedicatedAsync(this.dataSource, cancellationToken));
        NpgsqlConnection conn = shardScope.Connections[slot].Connection;
        await PostgresAllocator.PrepareStatementAsync(
            conn,
            PostgresAllocator.EnsurePoolShardsSql,
            EnsurePoolShardsParameterTypes,
            cancellationToken);
        shardScope.SetSession(slot, await PreparedShardSession.CreateAsync(
            conn,
            this.pool,
            slot,
            this.limits,
            this.options.LeaseDuration,
            this.options.CompletionBatchSize,
            this.options.AsynchronousGrantCommit,
            cancellationToken,
            warmPlpgsqlPlans: true,
            shardCount: expectedShards));
    }

    private async Task PrepareShardSessionsAsync(
        ShardSessionArrayScope shardScope,
        bool warmPlpgsqlPlans,
        CancellationToken cancellationToken)
    {
        int shardCount = shardScope.Connections.Length;
        var initTasks = new Task[shardCount];
        for (int s = 0; s < shardCount; s++)
        {
            initTasks[s] = this.StartPrepareShardSlotTask(shardScope, s, shardCount, warmPlpgsqlPlans, cancellationToken);
        }

        await Task.WhenAll(initTasks);
    }

    private async Task StartPrepareShardSlotTask(
        ShardSessionArrayScope shardScope,
        int shard,
        int shardCount,
        bool warmPlpgsqlPlans,
        CancellationToken cancellationToken)
    {
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
        cancellationToken.ThrowIfCancellationRequested();
        await this.PrepareSingleShardSlotAsync(shardScope, shard, shardCount, warmPlpgsqlPlans, cancellationToken);
    }

    private async Task PrepareSingleShardSlotAsync(
        ShardSessionArrayScope shardScope,
        int shard,
        int shardCount,
        bool warmPlpgsqlPlans,
        CancellationToken cancellationToken)
    {
        if (shard > 0)
        {
            shardScope.SetConnection(shard, await WorkflowConnectionScope.OpenDedicatedAsync(this.dataSource, cancellationToken));
        }

        shardScope.SetSession(shard, await PreparedShardSession.CreateAsync(
            shardScope.Connections[shard].Connection,
            this.pool,
            shard,
            this.limits,
            this.options.LeaseDuration,
            this.options.CompletionBatchSize,
            this.options.AsynchronousGrantCommit,
            cancellationToken,
            warmPlpgsqlPlans,
            shardCount));
    }

    private static ValueTask DisposeShardSessionsAsync(WorkflowConnectionScope[] connections, PreparedShardSession?[] sessions)
    {
        var releases = new Task[connections.Length];
        for (int index = 0; index < connections.Length; index++)
        {
            releases[index] = DisposeShardSlotAsync(connections[index], sessions[index]);
        }

        return new ValueTask(Task.WhenAll(releases));
    }

    private static async Task DisposeShardSlotAsync(WorkflowConnectionScope connection, PreparedShardSession? session)
    {
        await using var releaseConnection = connection;
        if (session is not null)
        {
            await session.DisposeAsync();
        }
    }

    /// <summary>Takes the warmed sessions, if any, so exactly one run uses them.</summary>
    private WarmSessions? TakeWarmSessions() => Interlocked.Exchange(ref this.warmSessions, null);

    // Leave room for the grant round trip even when a notification is lost.
    private TimeSpan GetEffectiveWakeDelay(IPoolWakeNotifier notifier)
    {
        if (notifier is not PostgresWakeNotifier { IsListening: true }) return this.options.PollDelay;
        if (this.options.NotificationFallback is not { } maximum)
            return this.options.PollDelay < TimeSpan.FromMilliseconds(500) ? TimeSpan.FromMilliseconds(500) : this.options.PollDelay;

        long jittered = (long)(maximum.Ticks * (0.6 + (Random.Shared.NextDouble() * 0.3)));
        return TimeSpan.FromTicks(Math.Max(this.options.PollDelay.Ticks, jittered));
    }

    /// <summary>Runs the dispatch loop on the batch or sharded path until it drains, meets its target or is cancelled.</summary>
    /// <remarks>
    /// A grant that returns fewer leases than it asked for has no further eligible rows, so the loop
    /// waits for a completion before it grants again: another grant before then returns nothing and
    /// still commits.
    /// </remarks>
    private async Task<long> RunCoreAsync(bool stopWhenDrained, long? expectedCompletions, CancellationToken cancellationToken)
    {
        await this.ProbeOperatorQueueAsync(cancellationToken);
        if (this.topology is not null)
        {
            return await this.RunShardedRelaxedCoreAsync(stopWhenDrained, expectedCompletions, cancellationToken);
        }

        await using var wakeScope = !stopWhenDrained && this.wakeNotifier is not null
            ? this.wakeNotifier.AcquireScope()
            : null;
        await using var warmed = this.TakeWarmSessions() ?? await this.OpenBatchSessionAsync(warmPlpgsqlPlans: false, cancellationToken);
        var session = warmed?.BatchSession ?? throw new InvalidOperationException("Expected a prepared batch session.");

        var workChannel = Channel.CreateUnbounded<AllocatedWorkGrant>(new UnboundedChannelOptions
        {
            SingleWriter = stopWhenDrained,
            SingleReader = this.options.WorkerCount == 1,
            AllowSynchronousContinuations = false,
        });
        var completionChannel = Channel.CreateUnbounded<AllocationCompletionItem>(new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = this.options.WorkerCount == 1,
            AllowSynchronousContinuations = false,
        });

        using var state = new PumpState(this.options.WorkerCount, expectedCompletions);
        var activeRun = !stopWhenDrained ? new ActiveBatchRun(state, workChannel.Writer, expectedCompletions) : null;
        if (activeRun is not null)
        {
            Interlocked.CompareExchange(ref this.activeBatchRun, activeRun, null);
        }

        await using var workers = new TrackedLoopOwner();
        for (int i = 0; i < this.options.WorkerCount; i++)
        {
            workers.TrackPending(this.RunWorkerAsync(workChannel.Reader, completionChannel.Writer, state));
        }

        var ctx = new BatchPumpContext(
            session,
            workChannel,
            completionChannel,
            state,
            activeRun,
            workers,
            stopWhenDrained,
            expectedCompletions,
            this.SweepsIdleTurns,
            this.options.CompletionBatchSize,
            this.options.WorkerCount,
            this.targetWindow);

        await using (var runScope = new BatchPumpRunScope(this, ctx))
        {
            _ = runScope;
            while (await this.ExecuteBatchPumpIterationAsync(ctx, cancellationToken))
            {
            }
        }

        return Interlocked.Read(ref state.RunApplied);
    }

    private async Task ProbeOperatorQueueAsync(CancellationToken cancellationToken)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(this.dataSource, cancellationToken);
        await using var check = new NpgsqlCommand("SELECT 1 FROM bifrost_allocation.operator_queue WHERE pool=$1", scope.Connection);
        PgParamBuilder.For(check.Parameters).Text(this.pool);
        this.operatorQueue = await check.ExecuteScalarAsync(cancellationToken) is not null;
        if (this.operatorQueue)
        {
            this.options.RequireCommittedLease = true;
        }
    }

    private async Task<bool> ExecuteBatchPumpIterationAsync(BatchPumpContext ctx, CancellationToken cancellationToken)
    {
        try
        {
            return await this.ExecuteBatchPumpStepCoreAsync(ctx, cancellationToken);
        }
        catch (OperationCanceledException) when (!ctx.StopWhenDrained && ctx.ExpectedCompletions is null && cancellationToken.IsCancellationRequested)
        {
            ctx.AcceptingNewWork = false;
            ctx.ActiveRun?.CloseReservations();
            return true;
        }
    }

    private async Task<bool> ExecuteBatchPumpStepCoreAsync(BatchPumpContext ctx, CancellationToken cancellationToken)
    {
        if (ctx.SweepsIdleTurns && Stopwatch.GetTimestamp() >= ctx.NextIdleTurnSweep)
        {
            ctx.NextIdleTurnSweep = Stopwatch.GetTimestamp() + IdleTurnSweepTicks;
            await ctx.Session.SweepIdleTurnsAsync(this.pool, CancellationToken.None);
        }

        this.UpdateBatchAcceptingState(ctx, cancellationToken, out bool targetCovered);
        DrainAvailableCompletions(ctx.CompletionChannel.Reader, ctx.PendingCompletions, this.options.CompletionBatchSize);

        bool liveArrivals = ctx.HasLiveArrivals(targetCovered);
        long preCoalesceWakeEpoch = !ctx.StopWhenDrained && this.wakeNotifier is not null
            ? this.wakeNotifier.ReadEpoch(this.pool)
            : -1L;

        if (ctx.PendingCompletions.Count > 0 && this.ShouldCoalesceMore(ctx.PendingCompletions.Count, ctx.State, liveArrivals))
        {
            await this.CoalesceCompletionsAsync(
                ctx.CompletionChannel.Reader,
                ctx.PendingCompletions,
                ctx.State,
                liveArrivals,
                preCoalesceWakeEpoch,
                ctx.AcceptingNewWork ? cancellationToken : CancellationToken.None);
        }

        if (ctx.PendingCompletions.Count > 0)
        {
            return await this.ExecuteBatchHandoffStepAsync(ctx, targetCovered, cancellationToken);
        }

        int inFlight = Volatile.Read(ref ctx.State.OutstandingLeases);
        if (!ctx.AcceptingNewWork)
        {
            return await ExecuteBatchDrainingShutdownStepAsync(ctx, inFlight);
        }

        return await this.ExecuteBatchGrantAndWaitStepAsync(ctx, inFlight, liveArrivals, cancellationToken);
    }

    private void UpdateBatchAcceptingState(BatchPumpContext ctx, CancellationToken cancellationToken, out bool targetCovered)
    {
        if (!ctx.StopWhenDrained && ctx.ExpectedCompletions is null && cancellationToken.IsCancellationRequested)
        {
            ctx.AcceptingNewWork = false;
        }

        if (ctx.ExpectedCompletions is { } target && Interlocked.Read(ref ctx.State.RunApplied) >= target)
        {
            ctx.AcceptingNewWork = false;
        }

        if (!ctx.AcceptingNewWork)
        {
            ctx.ActiveRun?.CloseReservations();
        }

        targetCovered = ctx.ExpectedCompletions is { } coverageTarget &&
            Interlocked.Read(ref ctx.State.BudgetClaimed) >= coverageTarget;
    }

    private async Task<bool> ExecuteBatchHandoffStepAsync(
        BatchPumpContext ctx,
        bool targetCovered,
        CancellationToken cancellationToken)
    {
        long preHandoffWakeEpoch = !ctx.StopWhenDrained && this.wakeNotifier is not null
            ? this.wakeNotifier.ReadEpoch(this.pool)
            : -1L;
        int finishedNow = ctx.PendingCompletions.Count;
        int desiredGrants = ctx.AcceptingNewWork && !targetCovered
            ? this.ReserveLocalSlots(ctx.State, this.options.MaxGrantBatchSize, finishedNow)
            : 0;

        ctx.GrantBuffer.Clear();
        bool knownNoPending = !ctx.StopWhenDrained &&
            this.wakeNotifier is PostgresWakeNotifier { IsListening: true } &&
            ctx.ConfirmedEmptyWakeEpoch == preHandoffWakeEpoch;
        var (appliedNow, effectiveDesired) = await ExecuteBatchHandoffOrCompleteCallAsync(
            ctx,
            desiredGrants,
            knownNoPending,
            cancellationToken);

        if (appliedNow > 0)
        {
            Interlocked.Add(ref ctx.State.RunApplied, appliedNow);
        }

        RefundCompletionBudget(ctx.State, (effectiveDesired - ctx.GrantBuffer.Count) + (finishedNow - appliedNow));
        Interlocked.Add(ref ctx.State.OutstandingLeases, ctx.GrantBuffer.Count - effectiveDesired - finishedNow);
        if (appliedNow > 0)
        {
            this.RecordCompletions(appliedNow);
        }

        if (!ctx.StopWhenDrained && this.wakeNotifier is not null && !knownNoPending)
        {
            ctx.UpdateWakeEpochsFromClaim(effectiveDesired, ctx.GrantBuffer.Count, preHandoffWakeEpoch);
        }

        ctx.PendingCompletions.Clear();
        ctx.EnqueueClaimedGrantsToWorkers(recordTiming: true);
        return !(ctx.GrantBuffer.Count == 0 && effectiveDesired > 0 && ctx.StopWhenDrained && Volatile.Read(ref ctx.State.OutstandingLeases) == 0);
    }

    private static async Task<(int AppliedNow, int EffectiveDesiredGrants)> ExecuteBatchHandoffOrCompleteCallAsync(
        BatchPumpContext ctx,
        int desiredGrants,
        bool knownNoPending,
        CancellationToken cancellationToken)
    {
        if (desiredGrants > 0 && !knownNoPending)
        {
            using var handoffGuard = new DirectReservationSettlementScope(ctx.State, desiredGrants);
            int applied = await ctx.Session.ExecuteHandoffAsync(
                ctx.PendingCompletions,
                desiredGrants,
                replaceAcceptedOnly: false,
                ctx.GrantBuffer,
                ctx.AcceptingNewWork ? cancellationToken : CancellationToken.None);
            handoffGuard.Disarm();
            return (applied, desiredGrants);
        }

        if (desiredGrants > 0)
        {
            RefundCompletionBudget(ctx.State, desiredGrants);
            Interlocked.Add(ref ctx.State.OutstandingLeases, -desiredGrants);
        }

        int fastApplied = await ctx.Session.ExecuteFastOrCompleteAsync(ctx.PendingCompletions, CancellationToken.None);
        return (fastApplied, 0);
    }

    private static async Task<bool> ExecuteBatchDrainingShutdownStepAsync(BatchPumpContext ctx, int inFlight)
    {
        if (inFlight == 0 && ctx.PendingCompletions.Count == 0)
        {
            if (!ctx.CompletionChannel.Reader.TryRead(out var trailingItem))
            {
                return false;
            }

            ctx.PendingCompletions.Add(trailingItem);
            return true;
        }

        long shutdownTicket = ctx.State.PumpWake.PrepareWait();
        if (ctx.CompletionChannel.Reader.TryRead(out var item))
        {
            ctx.PendingCompletions.Add(item);
            return true;
        }

        if (Volatile.Read(ref ctx.State.OutstandingLeases) > 0)
        {
            await ctx.State.PumpWake.WaitAsync(shutdownTicket, CancellationToken.None);
        }

        return true;
    }

    private async Task<bool> ExecuteBatchGrantAndWaitStepAsync(
        BatchPumpContext ctx,
        int inFlight,
        bool liveArrivals,
        CancellationToken cancellationToken)
    {
        long wakeEpoch = !ctx.StopWhenDrained && this.wakeNotifier is not null
            ? this.wakeNotifier.ReadEpoch(this.pool)
            : 0L;
        bool skipRedundantGrant = !ctx.StopWhenDrained &&
            this.wakeNotifier is not null &&
            ctx.ShortProbeWakeEpoch == wakeEpoch;
        bool skippedForBudget = false;
        if (inFlight < this.targetWindow && !skipRedundantGrant)
        {
            var grantAction = await this.TryExecuteBatchGrantStepAsync(ctx, inFlight, liveArrivals, wakeEpoch, cancellationToken);
            if (grantAction == BatchGrantStepAction.StopLoop)
            {
                return false;
            }

            if (grantAction == BatchGrantStepAction.ImmediateNextTurn)
            {
                return true;
            }

            skippedForBudget = grantAction == BatchGrantStepAction.SkippedForBudget;
        }

        await this.WaitForNextBatchPumpTurnAsync(ctx, wakeEpoch, skippedForBudget, cancellationToken);
        return true;
    }

    private enum BatchGrantStepAction
    {
        ProceedToWait,
        ImmediateNextTurn,
        SkippedForBudget,
        StopLoop,
    }

    private async Task<BatchGrantStepAction> TryExecuteBatchGrantStepAsync(
        BatchPumpContext ctx,
        int inFlight,
        bool liveArrivals,
        long wakeEpoch,
        CancellationToken cancellationToken)
    {
        int wanted = this.ReserveLocalSlots(ctx.State, this.options.MaxGrantBatchSize, finishedNow: 0);
        if (wanted <= 0)
        {
            return BatchGrantStepAction.SkippedForBudget;
        }

        ctx.GrantBuffer.Clear();
        using var grantSettlement = new GrantReservationSettlementScope(ctx, wanted);
        bool useMixedRecoveryFloor = this.limits.Capacity is null &&
            wanted >= 2 &&
            this.options.RecoverySelectionFloor > 0 &&
            await ctx.Session.HasPendingRecoveryWorkAsync(cancellationToken);

        bool canUseInlineWakeClaim = !ctx.StopWhenDrained &&
            this.limits.Capacity is null &&
            !useMixedRecoveryFloor &&
            inFlight == 0 &&
            !this.options.RequireCommittedLease &&
            !this.options.AsynchronousGrantCommit &&
            !(ctx.PreferBatchGrantOnWake && liveArrivals);
        if (canUseInlineWakeClaim)
        {
            return await this.ExecuteInlineWakeClaimStepAsync(ctx, wanted, wakeEpoch, grantSettlement, cancellationToken);
        }

        return await this.ExecuteStandardBatchGrantStepAsync(ctx, wanted, wakeEpoch, grantSettlement, cancellationToken);
    }

    private async Task<BatchGrantStepAction> ExecuteInlineWakeClaimStepAsync(
        BatchPumpContext ctx,
        int wanted,
        long wakeEpoch,
        GrantReservationSettlementScope grantSettlement,
        CancellationToken cancellationToken)
    {
        WakeClaimOutcome wakeClaim = await ctx.Session.ExecuteWakeGrantAndCompleteAsync(
            wanted,
            this.options.WorkerCount,
            this.handler,
            ctx.GrantBuffer,
            ctx.InlineWakeCompletions,
            ctx.CompletionChannel.Writer,
            ctx.State,
            ctx.Workers,
            cancellationToken);

        int retainedBudget = wakeClaim.InlineApplied + wakeClaim.AsyncInFlight + wakeClaim.QueuedToWorkers;
        grantSettlement.Settle(retainedBudget, wakeClaim.QueuedToWorkers);

        if (wakeClaim.ClaimedCount > 0)
        {
            ctx.RecordClaimTiming(wakeClaim.ClaimedCount);
            ctx.PreferBatchGrantOnWake = wakeClaim.InlineApplied < wakeClaim.ClaimedCount;
        }

        if (wakeClaim.InlineApplied > 0)
        {
            Interlocked.Add(ref ctx.State.RunApplied, wakeClaim.InlineApplied);
        }

        if (this.wakeNotifier is not null)
        {
            ctx.UpdateWakeEpochsFromClaim(wanted, wakeClaim.ClaimedCount, wakeEpoch);
        }

        if (wakeClaim.InlineApplied > 0)
        {
            this.RecordCompletions(wakeClaim.InlineApplied);
        }

        if (wakeClaim.QueuedToWorkers > 0)
        {
            ctx.EnqueueClaimedGrantsToWorkers(recordTiming: false);
        }

        return wakeClaim.InlineApplied > 0 || wakeClaim.ClaimedCount == wanted
            ? BatchGrantStepAction.ImmediateNextTurn
            : BatchGrantStepAction.ProceedToWait;
    }

    private async Task<BatchGrantStepAction> ExecuteStandardBatchGrantStepAsync(
        BatchPumpContext ctx,
        int wanted,
        long wakeEpoch,
        GrantReservationSettlementScope grantSettlement,
        CancellationToken cancellationToken)
    {
        await ctx.Session.ExecuteGrantAsync(wanted, ctx.GrantBuffer, cancellationToken);
        int grantedCount = ctx.GrantBuffer.Count;
        grantSettlement.Settle(grantedCount, grantedCount);

        if (!ctx.StopWhenDrained && this.wakeNotifier is not null)
        {
            ctx.UpdateWakeEpochsFromClaim(wanted, grantedCount, wakeEpoch);
        }

        if (grantedCount > 0)
        {
            ctx.EnqueueClaimedGrantsToWorkers(recordTiming: true);
            if (grantedCount == wanted)
            {
                return BatchGrantStepAction.ImmediateNextTurn;
            }
        }

        if (ctx.StopWhenDrained && Volatile.Read(ref ctx.State.OutstandingLeases) == 0)
        {
            return BatchGrantStepAction.StopLoop;
        }

        return BatchGrantStepAction.ProceedToWait;
    }

    private async Task WaitForNextBatchPumpTurnAsync(
        BatchPumpContext ctx,
        long wakeEpoch,
        bool skippedForBudget,
        CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref ctx.State.OutstandingLeases) > 0)
        {
            await this.WaitWhileBatchLeasesOutstandingAsync(ctx, wakeEpoch, skippedForBudget, cancellationToken);
            return;
        }

        if (this.options.PollDelay > TimeSpan.Zero)
        {
            await this.WaitWhileBatchIdleWithPollDelayAsync(ctx, wakeEpoch, skippedForBudget, cancellationToken);
            return;
        }

        await Task.Yield();
    }

    private async Task WaitWhileBatchLeasesOutstandingAsync(
        BatchPumpContext ctx,
        long wakeEpoch,
        bool skippedForBudget,
        CancellationToken cancellationToken)
    {
        long pumpTicket = ctx.State.PumpWake.PrepareWait();
        if (ctx.CompletionChannel.Reader.TryRead(out var readyCompletion))
        {
            ctx.PendingCompletions.Add(readyCompletion);
            return;
        }

        if (skippedForBudget &&
            ctx.ExpectedCompletions is { } waitTarget &&
            Interlocked.Read(ref ctx.State.BudgetClaimed) < waitTarget)
        {
            return;
        }

        if (Volatile.Read(ref ctx.State.OutstandingLeases) == 0)
        {
            await Task.Yield();
            return;
        }

        if (!ctx.StopWhenDrained && this.wakeNotifier is { } liveNotifier)
        {
            await this.WaitOnBatchPumpAndNotifierAsync(ctx, pumpTicket, liveNotifier, wakeEpoch, cancellationToken);
            return;
        }

        await ctx.State.PumpWake.WaitAsync(pumpTicket, cancellationToken);
    }

    private async Task WaitWhileBatchIdleWithPollDelayAsync(
        BatchPumpContext ctx,
        long wakeEpoch,
        bool skippedForBudget,
        CancellationToken cancellationToken)
    {
        if (ctx.StopWhenDrained || this.wakeNotifier is not { } notifier)
        {
            await Task.Delay(this.options.PollDelay, cancellationToken);
            return;
        }

        long pumpTicket = ctx.State.PumpWake.PrepareWait();
        if (Volatile.Read(ref ctx.State.OutstandingLeases) > 0 ||
            ctx.CompletionChannel.Reader.TryPeek(out _) ||
            (skippedForBudget && ctx.ExpectedCompletions is { } idleWaitTarget && Interlocked.Read(ref ctx.State.BudgetClaimed) < idleWaitTarget))
        {
            return;
        }

        await this.WaitOnBatchPumpAndNotifierAsync(ctx, pumpTicket, notifier, wakeEpoch, cancellationToken);
    }

    private async Task WaitOnBatchPumpAndNotifierAsync(
        BatchPumpContext ctx,
        long pumpTicket,
        IPoolWakeNotifier notifier,
        long wakeEpoch,
        CancellationToken cancellationToken)
    {
        bool wakeTimedOut = await this.WaitForShardPumpOrWakeAsync(
            ctx.State.PumpWake,
            pumpTicket,
            notifier,
            wakeEpoch,
            cancellationToken);
        if (!wakeTimedOut)
        {
            return;
        }

        ctx.ShortProbeWakeEpoch = null;
        ctx.ConfirmedEmptyWakeEpoch = null;
    }

    private async Task DrainLeftoverBatchCompletionsAsync(BatchPumpContext ctx)
    {
        while (ctx.CompletionChannel.Reader.TryRead(out var leftover))
        {
            ctx.PendingCompletions.Add(leftover);
            if (ctx.PendingCompletions.Count == this.options.CompletionBatchSize)
            {
                await this.FlushBatchCompletionListAsync(ctx.Session, ctx.State, ctx.PendingCompletions);
            }
        }

        if (ctx.PendingCompletions.Count > 0)
        {
            await this.FlushBatchCompletionListAsync(ctx.Session, ctx.State, ctx.PendingCompletions);
        }
    }

    private async Task FlushBatchCompletionListAsync(
        PreparedBatchSession session,
        PumpState state,
        List<AllocationCompletionItem> completions)
    {
        int flushed = await session.ExecuteCompleteAsync(completions, CancellationToken.None);
        if (flushed > 0)
        {
            Interlocked.Add(ref state.RunApplied, flushed);
            this.RecordCompletions(flushed);
        }

        completions.Clear();
    }

    private sealed class BatchPumpContext(
        PreparedBatchSession session,
        Channel<AllocatedWorkGrant> workChannel,
        Channel<AllocationCompletionItem> completionChannel,
        PumpState state,
        ActiveBatchRun? activeRun,
        TrackedLoopOwner workers,
        bool stopWhenDrained,
        long? expectedCompletions,
        bool sweepsIdleTurns,
        int completionBatchSize,
        int workerCount,
        int targetWindow)
    {
        public PreparedBatchSession Session { get; } = session;

        public Channel<AllocatedWorkGrant> WorkChannel { get; } = workChannel;

        public Channel<AllocationCompletionItem> CompletionChannel { get; } = completionChannel;

        public PumpState State { get; } = state;

        public ActiveBatchRun? ActiveRun { get; } = activeRun;

        public TrackedLoopOwner Workers { get; } = workers;

        public bool StopWhenDrained { get; } = stopWhenDrained;

        public long? ExpectedCompletions { get; } = expectedCompletions;

        public bool SweepsIdleTurns { get; } = sweepsIdleTurns;

        public List<AllocationCompletionItem> PendingCompletions { get; } = new(completionBatchSize);

        public List<AllocationCompletionItem> InlineWakeCompletions { get; } = new(workerCount);

        public List<AllocatedWorkGrant> GrantBuffer { get; } = new(targetWindow);

        public bool AcceptingNewWork { get; set; } = true;

        public long? ShortProbeWakeEpoch { get; set; }

        public long? ConfirmedEmptyWakeEpoch { get; set; }

        public long LastClaimTimestamp { get; set; }

        public TimeSpan LastClaimGap { get; set; } = TimeSpan.MaxValue;

        public int LastClaimedBatchSize { get; set; }

        public bool PreferBatchGrantOnWake { get; set; }

        public bool CurrentGrantSettled { get; set; }

        public long NextIdleTurnSweep { get; set; } = Stopwatch.GetTimestamp() + IdleTurnSweepTicks;

        public bool HasLiveArrivals(bool targetCovered) =>
            !this.StopWhenDrained &&
            this.AcceptingNewWork &&
            !targetCovered &&
            this.LastClaimTimestamp > 0 &&
            ((this.LastClaimedBatchSize > 2 && this.ShortProbeWakeEpoch is null) || this.LastClaimGap <= TimeSpan.FromMilliseconds(4)) &&
            Stopwatch.GetElapsedTime(this.LastClaimTimestamp) <= TimeSpan.FromMilliseconds(15);

        public void RecordClaimTiming(int claimedCount)
        {
            long nowTs = Stopwatch.GetTimestamp();
            this.LastClaimGap = this.LastClaimTimestamp > 0
                ? Stopwatch.GetElapsedTime(this.LastClaimTimestamp, nowTs)
                : TimeSpan.MaxValue;
            this.LastClaimTimestamp = nowTs;
            this.LastClaimedBatchSize = claimedCount;
        }

        public void UpdateWakeEpochsFromClaim(int requestedCount, int claimedCount, long observedEpoch)
        {
            this.ShortProbeWakeEpoch = requestedCount > 0 && claimedCount < requestedCount
                ? observedEpoch
                : null;
            if (requestedCount > 0 && claimedCount < requestedCount && Volatile.Read(ref this.State.OutstandingLeases) == 0)
            {
                this.ConfirmedEmptyWakeEpoch = observedEpoch;
            }
            else if (requestedCount > 0 && claimedCount == requestedCount && Volatile.Read(ref this.State.OutstandingLeases) > 0)
            {
                this.ConfirmedEmptyWakeEpoch = null;
            }
        }

        public void EnqueueClaimedGrantsToWorkers(bool recordTiming)
        {
            int count = this.GrantBuffer.Count;
            if (count <= 0)
            {
                return;
            }

            if (recordTiming)
            {
                this.RecordClaimTiming(count);
            }

            Interlocked.Add(ref this.State.QueuedForWorkers, count);
            foreach (var granted in CollectionsMarshal.AsSpan(this.GrantBuffer))
            {
                this.WorkChannel.Writer.TryWrite(granted);
            }
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct GrantReservationSettlementScope : IDisposable
    {
        private readonly BatchPumpContext? ctx;
        private readonly int wanted;

        public GrantReservationSettlementScope(BatchPumpContext ctx, int wanted)
        {
            this.ctx = ctx;
            this.wanted = wanted;
            ctx.CurrentGrantSettled = false;
        }

        public void Settle(int retainedBudget, int retainedLeases)
        {
            if (this.ctx is not { CurrentGrantSettled: false } active)
            {
                return;
            }

            active.CurrentGrantSettled = true;
            RefundCompletionBudget(active.State, this.wanted - retainedBudget);
            Interlocked.Add(ref active.State.OutstandingLeases, retainedLeases - this.wanted);
        }

        public void Dispose() => this.Settle(retainedBudget: 0, retainedLeases: 0);
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private sealed class DirectReservationSettlementScope(PumpState state, int wanted) : IDisposable
    {
        private bool settled;

        public void Disarm() => this.settled = true;

        public void Dispose()
        {
            if (this.settled)
            {
                return;
            }

            this.settled = true;
            RefundCompletionBudget(state, wanted);
            Interlocked.Add(ref state.OutstandingLeases, -wanted);
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct BatchPumpRunScope(PostgresWorkDispatcher dispatcher, BatchPumpContext ctx) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            if (ctx.ActiveRun is not null)
            {
                ctx.ActiveRun.CloseReservations();
                Interlocked.CompareExchange(ref dispatcher.activeBatchRun, null, ctx.ActiveRun);
            }

            ctx.WorkChannel.Writer.TryComplete();
            await ctx.Workers.StopAsync();
            await dispatcher.DrainLeftoverBatchCompletionsAsync(ctx);
        }
    }

    private bool SweepsIdleTurns => this.limits.RotatesFairnessKeys;

    /// <summary>
    /// Reserves local window slots before a pump claim enters PostgreSQL, against the same counter that
    /// <see cref="StartAndClaimAsync"/> reserves, so the two paths cannot both claim the last slot or the last unit of a
    /// completion target. <paramref name="finishedNow"/> counts leases that the same claim completes. The caller gives back
    /// the slots that the claim did not use.
    /// </summary>
    private int ReserveLocalSlots(PumpState state, int maximum, int finishedNow)
    {
        while (true)
        {
            int currentOut = Volatile.Read(ref state.OutstandingLeases);
            int openAfter = Math.Max(0, currentOut - finishedNow);
            int want = Math.Min(maximum, Math.Max(0, this.targetWindow - openAfter));
            if (state.CompletionBudget is { } target)
            {
                long remaining = target - Interlocked.Read(ref state.BudgetClaimed);
                want = (int)Math.Clamp(remaining, 0L, want);
            }

            if (want <= 0)
            {
                return 0;
            }

            if (Interlocked.CompareExchange(ref state.OutstandingLeases, currentOut + want, currentOut) == currentOut)
            {
                return FinalizeWindowBudgetReservation(state, want);
            }
        }
    }

    private bool ShouldCoalesceMore(int bufferedCompletions, PumpState state, bool liveArrivals)
    {
        if (bufferedCompletions >= this.flushThreshold || bufferedCompletions >= this.options.CompletionBatchSize)
        {
            return false;
        }

        int uncompleted = Volatile.Read(ref state.OutstandingLeases);
        if (uncompleted - bufferedCompletions <= 0)
        {
            return liveArrivals && this.options.CompletionFlushInterval > TimeSpan.Zero;
        }

        return Volatile.Read(ref state.QueuedForWorkers) > 0 || Volatile.Read(ref state.ActiveWorkers) > 0;
    }

    private static void DrainAvailableCompletions(
        ChannelReader<AllocationCompletionItem> reader,
        List<AllocationCompletionItem> buffer,
        int maxCount)
    {
        while (buffer.Count < maxCount && reader.TryRead(out var item))
        {
            buffer.Add(item);
        }
    }

    private ValueTask CoalesceCompletionsAsync(
        ChannelReader<AllocationCompletionItem> reader,
        List<AllocationCompletionItem> buffer,
        PumpState state,
        bool liveArrivals,
        long observedWakeEpoch,
        CancellationToken cancellationToken) =>
        this.options.PrefetchPerWorker == 0
            ? this.CoalesceStrictCompletionsAsync(reader, buffer, state, cancellationToken)
            : this.CoalescePrefetchCompletionsAsync(reader, buffer, state, liveArrivals, observedWakeEpoch, cancellationToken);

    private async ValueTask CoalesceStrictCompletionsAsync(
        ChannelReader<AllocationCompletionItem> reader,
        List<AllocationCompletionItem> buffer,
        PumpState state,
        CancellationToken cancellationToken)
    {
        long strictStart = Stopwatch.GetTimestamp();
        for (int spin = 0; spin < 3 && this.ShouldCoalesceMore(buffer.Count, state, liveArrivals: false); spin++)
        {
            await Task.Yield();
            DrainAvailableCompletions(reader, buffer, this.options.CompletionBatchSize);
        }

        if (this.options.CompletionFlushInterval <= TimeSpan.Zero)
        {
            return;
        }

        TimeSpan strictCap = TimeSpan.FromTicks(Math.Min(
            TimeSpan.FromMicroseconds(500).Ticks,
            this.options.CompletionFlushInterval.Ticks));
        while (this.ShouldCoalesceMore(buffer.Count, state, liveArrivals: false))
        {
            var remaining = strictCap - Stopwatch.GetElapsedTime(strictStart);
            if (remaining <= TimeSpan.Zero)
            {
                break;
            }

            if (!await ChannelCoalesceReader.WaitToReadBoundedAsync(reader, remaining, cancellationToken))
            {
                break;
            }

            DrainAvailableCompletions(reader, buffer, this.options.CompletionBatchSize);
        }
    }

    private async ValueTask CoalescePrefetchCompletionsAsync(
        ChannelReader<AllocationCompletionItem> reader,
        List<AllocationCompletionItem> buffer,
        PumpState state,
        bool liveArrivals,
        long observedWakeEpoch,
        CancellationToken cancellationToken)
    {
        TimeSpan liveCap = TimeSpan.FromTicks(Math.Min(
            TimeSpan.FromMicroseconds(1500).Ticks,
            this.options.CompletionFlushInterval.Ticks));
        long startTimestamp = Stopwatch.GetTimestamp();
        int yieldSpins = 0;
        while (this.ShouldCoalesceMore(buffer.Count, state, liveArrivals))
        {
            bool waitingForArrivalOnly = Volatile.Read(ref state.OutstandingLeases) - buffer.Count <= 0;
            TimeSpan budget = waitingForArrivalOnly || liveArrivals ? liveCap : this.options.CompletionFlushInterval;
            var remaining = budget - Stopwatch.GetElapsedTime(startTimestamp);
            if (remaining <= TimeSpan.Zero)
            {
                break;
            }

            if (waitingForArrivalOnly)
            {
                await this.WaitForArrivalOnlyWakeAsync(reader, buffer, observedWakeEpoch, remaining, cancellationToken);
                break;
            }

            var (continueCoalescing, nextSpins) = await this.WaitOrYieldForPrefetchCompletionAsync(
                reader,
                state,
                remaining,
                yieldSpins,
                cancellationToken);
            yieldSpins = nextSpins;
            if (!continueCoalescing)
            {
                break;
            }

            DrainAvailableCompletions(reader, buffer, this.options.CompletionBatchSize);
        }
    }

    private async ValueTask WaitForArrivalOnlyWakeAsync(
        ChannelReader<AllocationCompletionItem> reader,
        List<AllocationCompletionItem> buffer,
        long observedWakeEpoch,
        TimeSpan remaining,
        CancellationToken cancellationToken)
    {
        if (this.wakeNotifier is null || observedWakeEpoch < 0)
        {
            return;
        }

        if (this.wakeNotifier.ReadEpoch(this.pool) != observedWakeEpoch)
        {
            return;
        }

        await this.wakeNotifier.WaitForWakeAsync(this.pool, observedWakeEpoch, remaining, cancellationToken);
        DrainAvailableCompletions(reader, buffer, this.options.CompletionBatchSize);
    }

    private async ValueTask<(bool ContinueCoalescing, int NextYieldSpins)> WaitOrYieldForPrefetchCompletionAsync(
        ChannelReader<AllocationCompletionItem> reader,
        PumpState state,
        TimeSpan remaining,
        int yieldSpins,
        CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref state.QueuedForWorkers) >= this.options.WorkerCount || yieldSpins >= 2)
        {
            bool canRead = await ChannelCoalesceReader.WaitToReadBoundedAsync(reader, remaining, cancellationToken);
            return (canRead, yieldSpins);
        }

        await Task.Yield();
        return (true, yieldSpins + 1);
    }

    private async Task RunWorkerAsync(
        ChannelReader<AllocatedWorkGrant> workReader,
        ChannelWriter<AllocationCompletionItem> completionWriter,
        PumpState state)
    {
        while (await workReader.WaitToReadAsync())
        {
            while (workReader.TryRead(out var grant))
            {
                await this.ProcessWorkerGrantAsync(grant, completionWriter, state);
            }
        }
    }

    private async Task ProcessWorkerGrantAsync(
        AllocatedWorkGrant grant,
        ChannelWriter<AllocationCompletionItem> completionWriter,
        PumpState state)
    {
        await state.HandlerSlots.WaitAsync(CancellationToken.None);
        AllocationOutcome outcome = await this.InvokeWorkerHandlerUnderSlotAsync(grant, state);
        if (grant.CompletedInline)
        {
            return;
        }

        if (outcome.Kind == AllocationOutcomeKind.None)
        {
            RefundCompletionBudget(state, 1);
            Interlocked.Decrement(ref state.OutstandingLeases);
            state.PumpWake.Pulse();
            return;
        }

        var (doneWorkId, doneLeaseId) = grant.ActiveLeaseOverride ?? (grant.WorkId, grant.Lease!.LeaseId);
        completionWriter.TryWrite(new AllocationCompletionItem(
            grant.Tenant,
            doneWorkId,
            doneLeaseId,
            outcome));
        state.PumpWake.Pulse();
    }

    private async ValueTask<AllocationOutcome> InvokeWorkerHandlerUnderSlotAsync(AllocatedWorkGrant grant, PumpState state)
    {
        using var slotScope = new WorkerHandlerSlotScope(state);
        try
        {
            return await this.handler(grant, CancellationToken.None);
        }
        catch
        {
            return DefaultFailureOutcome;
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct WorkerHandlerSlotScope : IDisposable
    {
        private readonly PumpState? state;

        public WorkerHandlerSlotScope(PumpState state)
        {
            this.state = state;
            Interlocked.Decrement(ref state.QueuedForWorkers);
            Interlocked.Increment(ref state.ActiveWorkers);
        }

        public void Dispose()
        {
            if (this.state is not { } active)
            {
                return;
            }

            Interlocked.Decrement(ref active.ActiveWorkers);
            active.HandlerSlots.Release();
        }
    }

    private async Task<long> RunShardedRelaxedCoreAsync(
        bool stopWhenDrained,
        long? expectedCompletions,
        CancellationToken cancellationToken)
    {
        await using var wakeScope = !stopWhenDrained && this.wakeNotifier is not null
            ? this.wakeNotifier.AcquireScope()
            : null;
        await using var shardScope = await this.AcquireShardedSessionScopeAsync(
            stopWhenDrained,
            expectedCompletions,
            cancellationToken);
        if (shardScope is null)
        {
            return 0L;
        }

        var sessions = shardScope.Sessions;
        int actualShards = sessions.Length;
        if (sessions[0] is null)
        {
            await this.PrepareShardSessionsAsync(shardScope, warmPlpgsqlPlans: false, cancellationToken);
        }

        int subQueues = this.ResolveShardedQueueStripes(actualShards);
        var workQueue = ConcurrentPriorityQueue<int, long>.Create(
            new ConcurrentPriorityQueueOptions<long>
            {
                StripeCount = subQueues,
                LocalityMode = PriorityQueueLocalityMode.Auto,
                StripeAllocation = PriorityQueueStripeAllocation.Eager,
            });
        var slotTable = new ShardedWorkSlotTable(actualShards, this.targetWindow, this.options.MaxGrantBatchSize);
        var completionChannels = this.CreateShardCompletionChannels(actualShards);
        var state = new ShardedPumpState(actualShards, this.options.WorkerCount)
        {
            Collapsed = this.CanCollapseLowDepth(stopWhenDrained, actualShards) ? 1 : 0,
        };
        await using var workers = new TrackedLoopOwner();
        for (int w = 0; w < this.options.WorkerCount; w++)
        {
            workers.TrackPending(this.RunShardedWorkerAsync(w, workQueue, slotTable, completionChannels, state));
        }

        await using (var drainScope = new ShardedWorkersDrainScope(this, state, workers, completionChannels, sessions))
        {
            _ = drainScope;
            await this.RunMonitoredShardPumpsAsync(
                actualShards,
                sessions,
                workQueue,
                slotTable,
                completionChannels,
                state,
                stopWhenDrained,
                expectedCompletions,
                cancellationToken);
        }

        return Interlocked.Read(ref state.RunApplied);
    }

    private async Task<ShardSessionArrayScope?> AcquireShardedSessionScopeAsync(
        bool stopWhenDrained,
        long? expectedCompletions,
        CancellationToken cancellationToken)
    {
        if (Interlocked.Exchange(ref this.warmSessions, null) is { } warmed)
        {
            if (warmed.ShardSessions is { } sessions)
            {
                return ShardSessionArrayScope.AdoptWarmed(warmed, sessions);
            }

            await warmed.DisposeAsync();
        }

        await using var primaryScope = new BatchSessionOpenScope(
            await WorkflowConnectionScope.OpenDedicatedAsync(this.dataSource, cancellationToken));
        int desiredShards = Math.Min(this.options.MaxShardSessions, this.targetWindow);
        int actualShards = await this.WaitForPoolShardsOrStopAsync(
            primaryScope.Connection,
            desiredShards,
            stopWhenDrained,
            expectedCompletions,
            cancellationToken);
        if (actualShards <= 0)
        {
            return null;
        }

        return new ShardSessionArrayScope(actualShards, primaryScope.Detach());
    }

    private async Task<int> WaitForPoolShardsOrStopAsync(
        NpgsqlConnection primaryConnection,
        int desiredShards,
        bool stopWhenDrained,
        long? expectedCompletions,
        CancellationToken cancellationToken)
    {
        try
        {
            return await this.PollUntilPoolShardsReadyAsync(primaryConnection, desiredShards, stopWhenDrained, cancellationToken);
        }
        catch (OperationCanceledException) when (!stopWhenDrained && expectedCompletions is null && cancellationToken.IsCancellationRequested)
        {
            return 0;
        }
    }

    private async Task<int> PollUntilPoolShardsReadyAsync(
        NpgsqlConnection primaryConnection,
        int desiredShards,
        bool stopWhenDrained,
        CancellationToken cancellationToken)
    {
        while (true)
        {
            long wakeEpoch = !stopWhenDrained && this.wakeNotifier is not null
                ? this.wakeNotifier.ReadEpoch(this.pool)
                : 0L;
            int actualShards = await this.EnsurePoolShardsAsync(primaryConnection, desiredShards, cancellationToken);
            if (actualShards > 0)
            {
                return actualShards;
            }

            if (stopWhenDrained)
            {
                return 0;
            }

            await this.WaitBetweenEmptyShardProbesAsync(wakeEpoch, cancellationToken);
        }
    }

    private async Task WaitBetweenEmptyShardProbesAsync(long wakeEpoch, CancellationToken cancellationToken)
    {
        if (this.options.PollDelay <= TimeSpan.Zero)
        {
            await Task.Yield();
            return;
        }

        if (this.wakeNotifier is { } notifier)
        {
            await notifier.WaitForWakeAsync(this.pool, wakeEpoch, this.GetEffectiveWakeDelay(notifier), cancellationToken);
            return;
        }

        await Task.Delay(this.options.PollDelay, cancellationToken);
    }

    private Channel<AllocationCompletionItem>[] CreateShardCompletionChannels(int actualShards)
    {
        var completionChannels = new Channel<AllocationCompletionItem>[actualShards];
        for (int s = 0; s < actualShards; s++)
        {
            completionChannels[s] = Channel.CreateUnbounded<AllocationCompletionItem>(new UnboundedChannelOptions
            {
                SingleReader = true,
                SingleWriter = this.options.WorkerCount == 1,
                AllowSynchronousContinuations = false,
            });
        }

        return completionChannels;
    }

    private async Task RunMonitoredShardPumpsAsync(
        int actualShards,
        PreparedShardSession?[] sessions,
        ConcurrentPriorityQueue<int, long> workQueue,
        ShardedWorkSlotTable slotTable,
        Channel<AllocationCompletionItem>[] completionChannels,
        ShardedPumpState state,
        bool stopWhenDrained,
        long? expectedCompletions,
        CancellationToken cancellationToken)
    {
        var pumps = new Task[actualShards];
        for (int s = 0; s < actualShards; s++)
        {
            int shardWindow = (this.targetWindow / actualShards) + (s < (this.targetWindow % actualShards) ? 1 : 0);
            int shardBatchCap = Math.Max(1, (this.options.CompletionBatchSize + actualShards - 1) / actualShards);
            int shardFlush = Math.Max(1, Math.Min(shardBatchCap, shardWindow));
            pumps[s] = this.RunMonitoredShardPumpAsync(
                s,
                actualShards,
                Math.Max(1, shardWindow),
                shardFlush,
                sessions[s]!,
                workQueue,
                slotTable,
                completionChannels[s].Reader,
                state,
                stopWhenDrained,
                expectedCompletions,
                cancellationToken);
        }

        await Task.WhenAll(pumps);
    }

    private async Task RunMonitoredShardPumpAsync(
        int shardIndex,
        int actualShards,
        int shardWindow,
        int shardFlush,
        PreparedShardSession session,
        ConcurrentPriorityQueue<int, long> workQueue,
        ShardedWorkSlotTable slotTable,
        ChannelReader<AllocationCompletionItem> completionReader,
        ShardedPumpState state,
        bool stopWhenDrained,
        long? expectedCompletions,
        CancellationToken cancellationToken)
    {
        try
        {
            await this.RunShardPumpAsync(
                shardIndex,
                actualShards,
                shardWindow,
                shardFlush,
                session,
                workQueue,
                slotTable,
                completionReader,
                state,
                stopWhenDrained,
                expectedCompletions,
                cancellationToken);
        }
        catch
        {
            Volatile.Write(ref state.Faulted, 1);
            Volatile.Write(ref state.DrainedStop, 1);
            state.PulsePumps();
            throw;
        }
    }

    private async Task DrainAllLeftoverShardCompletionsAsync(
        Channel<AllocationCompletionItem>[] completionChannels,
        PreparedShardSession?[] sessions,
        ShardedPumpState state)
    {
        var leftoverBuffer = new List<AllocationCompletionItem>(this.options.CompletionBatchSize);
        for (int s = 0; s < sessions.Length; s++)
        {
            await this.DrainSingleShardLeftoverCompletionsAsync(
                completionChannels[s].Reader,
                sessions[s]!,
                leftoverBuffer,
                state);
        }
    }

    private async Task DrainSingleShardLeftoverCompletionsAsync(
        ChannelReader<AllocationCompletionItem> reader,
        PreparedShardSession session,
        List<AllocationCompletionItem> leftoverBuffer,
        ShardedPumpState state)
    {
        leftoverBuffer.Clear();
        while (reader.TryRead(out var item))
        {
            leftoverBuffer.Add(item);
            if (leftoverBuffer.Count == this.options.CompletionBatchSize)
            {
                await this.FlushShardCompletionListAsync(session, state, leftoverBuffer);
            }
        }

        if (leftoverBuffer.Count > 0)
        {
            await this.FlushShardCompletionListAsync(session, state, leftoverBuffer);
        }
    }

    private async Task FlushShardCompletionListAsync(
        PreparedShardSession session,
        ShardedPumpState state,
        List<AllocationCompletionItem> completions)
    {
        int flushed = await session.ExecuteCompleteAsync(completions, CancellationToken.None);
        if (flushed > 0)
        {
            Interlocked.Add(ref state.RunApplied, flushed);
            this.RecordCompletions(flushed);
        }

        completions.Clear();
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct ShardedWorkersDrainScope(
        PostgresWorkDispatcher dispatcher,
        ShardedPumpState state,
        TrackedLoopOwner workers,
        Channel<AllocationCompletionItem>[] completionChannels,
        PreparedShardSession?[] sessions) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            Volatile.Write(ref state.WorkersStop, 1);
            state.PulseWorkers();
            await workers.StopAsync();
            await dispatcher.DrainAllLeftoverShardCompletionsAsync(completionChannels, sessions, state);
        }
    }

    private async Task<int> EnsurePoolShardsAsync(
        NpgsqlConnection connection,
        int desiredShards,
        CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(PostgresAllocator.EnsurePoolShardsSql, connection);
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = this.pool });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = desiredShards });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.limits.Pool });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.limits.PerTenant });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.limits.FairnessKey?.Concurrency ?? 0 });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.limits.FairnessKey?.Pending ?? 0 });
        command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = this.limits.OrderingIdentity });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = RelaxedDispatchTopology.AlgorithmVersion });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.topology!.SizingInput });
        command.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = this.topology.ExplicitSizing });
        command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = this.topology.StripeCount });
        try
        {
            return (int)(await command.ExecuteScalarAsync(cancellationToken))!;
        }
        catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.RaiseException)
        {
            throw new InvalidOperationException(exception.MessageText, exception);
        }
    }

    /// <summary>Runs one shard's pump: it flushes completions, hands off and grants leases for its stripe.</summary>
    /// <remarks>
    /// <para>
    /// <c>shortProbeEpoch</c> is the activity epoch right after a grant or handoff that granted fewer
    /// leases than it asked for. While draining and nothing has changed since, another grant would only
    /// repeat that answer, so the pump waits instead.
    /// </para>
    /// <para>
    /// A handoff that completes the run's only outstanding leases and finds nothing to grant ends the drain
    /// only after the read-only pending check: a steal that timed out on a lock also grants nothing.
    /// </para>
    /// <para>
    /// A drain re-probes at once instead of waiting a poll delay: the next empty grant either finds work
    /// or ends the drain, so a poll delay would only add its length to the drain's tail.
    /// </para>
    /// <para>
    /// Both plain grants and handoffs report pressure. A full batch or window wakes parked pumps.
    /// A parked pump finishes its leases before waiting. A fallback probe that finds work also
    /// wakes the other pumps in case another dispatcher owns all capacity on this shard.
    /// </para>
    /// </remarks>
    private int ResolveShardedQueueStripes(int actualShards) =>
        ResolveShardedQueueStripes(this.topology!, this.options.WorkerCount, actualShards);

    internal static int ResolveShardedQueueStripes(RelaxedDispatchTopology topology, int workerCount, int actualShards)
    {
        if (topology.ExplicitSizing)
        {
            return Math.Max(4, topology.StripeCount);
        }

        int targetStripes = Math.Max(4, Math.Max(topology.StripeCount, Math.Max(workerCount * 2, actualShards * 4)));
        return Math.Clamp((int)BitOperations.RoundUpToPowerOf2((uint)targetStripes), 4, 64);
    }

    private static void PublishGrantedBatch(
        int shardIndex,
        ReadOnlySpan<ShardedWorkItem> granted,
        ShardedWorkSlotTable slotTable,
        ref ConcurrentPriorityQueue<int, long>.WorkerSession pumpSession,
        ref (int Element, long Priority)[] enqueueBatch)
    {
        if (enqueueBatch.Length < granted.Length)
        {
            enqueueBatch = new (int Element, long Priority)[granted.Length];
        }

        var span = enqueueBatch.AsSpan(0, granted.Length);
        slotTable.AllocateBatch(shardIndex, granted, span);
        if (granted.Length == 1)
        {
            pumpSession.Enqueue(span[0].Element, span[0].Priority);
        }
        else
        {
            pumpSession.EnqueueRange(span);
        }
    }

    private async Task RunShardPumpAsync(
        int shardIndex,
        int actualShards,
        int shardWindow,
        int shardFlushThreshold,
        PreparedShardSession session,
        ConcurrentPriorityQueue<int, long> workQueue,
        ShardedWorkSlotTable slotTable,
        ChannelReader<AllocationCompletionItem> completionReader,
        ShardedPumpState state,
        bool stopWhenDrained,
        long? expectedCompletions,
        CancellationToken cancellationToken)
    {
        var ctx = new ShardPumpContext(
            shardIndex,
            actualShards,
            shardWindow,
            shardFlushThreshold,
            session,
            workQueue,
            slotTable,
            completionReader,
            state,
            stopWhenDrained,
            expectedCompletions,
            collapseOwner: shardIndex == 0 && this.CanCollapseLowDepth(stopWhenDrained, state.PumpWakes.Length),
            sweepsIdleTurns: shardIndex == 0 && this.SweepsIdleTurns,
            this.options.CompletionBatchSize,
            this.options.MaxGrantBatchSize);

        while (await this.ExecuteShardPumpIterationAsync(ctx, cancellationToken))
        {
        }
    }

    private async Task<bool> ExecuteShardPumpIterationAsync(ShardPumpContext ctx, CancellationToken cancellationToken)
    {
        if (ctx.SweepsIdleTurns && Stopwatch.GetTimestamp() >= ctx.NextIdleTurnSweep)
        {
            ctx.NextIdleTurnSweep = Stopwatch.GetTimestamp() + IdleTurnSweepTicks;
            await ctx.Session.SweepIdleTurnsAsync(this.pool, CancellationToken.None);
        }

        if (Volatile.Read(ref ctx.State.Faulted) != 0)
        {
            return false;
        }

        ctx.UpdateAcceptingState(cancellationToken, out bool targetCovered);
        DrainAvailableCompletions(ctx.CompletionReader, ctx.PendingCompletions, this.options.CompletionBatchSize);
        await this.TryCoalesceShardStepAsync(ctx, cancellationToken);

        if (ctx.PendingCompletions.Count > 0)
        {
            await this.ExecuteShardHandoffStepAsync(ctx, targetCovered, cancellationToken);
            return true;
        }

        if (!ctx.AcceptingNewWork || targetCovered)
        {
            return await WaitWhileShardNotClaimingAsync(ctx, cancellationToken);
        }

        return await this.ExecuteShardGrantAndWaitStepAsync(ctx, cancellationToken);
    }

    private async ValueTask TryCoalesceShardStepAsync(ShardPumpContext ctx, CancellationToken cancellationToken)
    {
        if (ctx.PendingCompletions.Count == 0 ||
            !this.ShouldCoalesceShardMore(
                ctx.PendingCompletions.Count,
                ctx.ShardIndex,
                ctx.ShardFlushThreshold,
                ctx.StopWhenDrained,
                ShardPumpContext.LowDepthThreshold,
                ctx.State))
        {
            return;
        }

        try
        {
            await this.CoalesceShardCompletionsAsync(
                ctx.CompletionReader,
                ctx.PendingCompletions,
                ctx.ShardIndex,
                ctx.ShardFlushThreshold,
                ctx.StopWhenDrained,
                ShardPumpContext.LowDepthThreshold,
                ctx.State,
                ctx.AcceptingNewWork ? cancellationToken : CancellationToken.None);
        }
        catch (OperationCanceledException) when (!ctx.StopWhenDrained && ctx.ExpectedCompletions is null && cancellationToken.IsCancellationRequested)
        {
            ctx.AcceptingNewWork = false;
        }
    }

    private async Task ExecuteShardHandoffStepAsync(
        ShardPumpContext ctx,
        bool targetCovered,
        CancellationToken cancellationToken)
    {
        ctx.ForceFallbackProbe = false;
        long preHandoffWakeEpoch = !ctx.StopWhenDrained && this.wakeNotifier is not null
            ? this.wakeNotifier.ReadEpoch(this.pool)
            : -1L;
        int shardOpen = Volatile.Read(ref ctx.State.ShardOutstanding[ctx.ShardIndex]);
        int finishedNow = ctx.PendingCompletions.Count;
        int openAfterComplete = Math.Max(0, shardOpen - finishedNow);
        bool completingOnly = ctx.ShardIndex != 0 && Volatile.Read(ref ctx.State.Collapsed) != 0;
        int desiredGrants = ctx.AcceptingNewWork && !targetCovered && !completingOnly
            ? Math.Min(this.options.MaxGrantBatchSize, Math.Max(0, ctx.ShardWindow - openAfterComplete))
            : 0;
        int reservedBudget = desiredGrants > 0
            ? ReserveGrantBudget(ctx.State, ctx.ExpectedCompletions, desiredGrants)
            : 0;

        ctx.GrantBuffer.Clear();
        await ctx.SyncSessionCollapsedStateAsync();

        var (appliedNow, effectiveReserved) = await ExecuteShardHandoffOrCompleteCallAsync(
            ctx,
            reservedBudget,
            cancellationToken);

        if (appliedNow > 0)
        {
            Interlocked.Add(ref ctx.State.RunApplied, appliedNow);
        }

        int handoffRefund = Math.Max(0, effectiveReserved - ctx.GrantBuffer.Count) + Math.Max(0, finishedNow - appliedNow);
        RefundShardGrantBudget(ctx, handoffRefund);

        Interlocked.Add(ref ctx.State.ShardOutstanding[ctx.ShardIndex], -finishedNow);
        ctx.IncrementShardOutstandingForGranted();
        int grantedCount = ctx.GrantBuffer.Count;

        bool exhaustedHandoff = effectiveReserved > 0 && grantedCount < effectiveReserved;
        ctx.ObserveYield(this, effectiveReserved, grantedCount, Volatile.Read(ref ctx.State.ShardOutstanding[ctx.ShardIndex]));

        long epochAfterHandoff = Interlocked.Increment(ref ctx.State.ActivityEpoch);
        int remainingTotal = Interlocked.Add(ref ctx.State.TotalOutstandingLeases, grantedCount - finishedNow);
        if (appliedNow > 0)
        {
            this.RecordCompletions(appliedNow);
        }

        bool lowDepthCrossStripeEligible = this.UpdateShardEpochsAfterHandoff(
            ctx,
            effectiveReserved,
            grantedCount,
            remainingTotal,
            exhaustedHandoff,
            preHandoffWakeEpoch,
            epochAfterHandoff);

        bool checkQuietEnd = ctx.StopWhenDrained &&
            Volatile.Read(ref ctx.State.DrainedStop) == 0 &&
            exhaustedHandoff &&
            appliedNow == finishedNow &&
            remainingTotal == 0;
        ctx.PendingCompletions.Clear();
        ctx.PublishBufferToWorkers();
        PulseOtherShardPumpsAfterHandoff(ctx, remainingTotal, lowDepthCrossStripeEligible, appliedNow, effectiveReserved, grantedCount);

        if (checkQuietEnd && await this.TryEndQuietDrainAsync(ctx.Session, ctx.State))
        {
            ctx.State.PulsePumps();
        }
    }

    private static async Task<(int AppliedNow, int EffectiveReservedBudget)> ExecuteShardHandoffOrCompleteCallAsync(
        ShardPumpContext ctx,
        int reservedBudget,
        CancellationToken cancellationToken)
    {
        using var activeCall = new ActiveGrantCallScope(ctx);
        if (reservedBudget <= 0)
        {
            int completedOnly = await ctx.Session.ExecuteCompleteAsync(ctx.PendingCompletions, CancellationToken.None);
            return (completedOnly, 0);
        }

        try
        {
            int applied = await ctx.Session.ExecuteHandoffAsync(
                ctx.PendingCompletions,
                reservedBudget,
                ctx.GrantBuffer,
                ctx.AcceptingNewWork ? cancellationToken : CancellationToken.None);
            return (applied, reservedBudget);
        }
        catch (OperationCanceledException) when (!ctx.StopWhenDrained && ctx.ExpectedCompletions is null && cancellationToken.IsCancellationRequested)
        {
            ctx.AcceptingNewWork = false;
            int fallbackApplied = await ctx.Session.ExecuteCompleteAsync(ctx.PendingCompletions, CancellationToken.None);
            return (fallbackApplied, 0);
        }
    }

    private static void RefundShardGrantBudget(ShardPumpContext ctx, int refund)
    {
        if (refund <= 0 || ctx.ExpectedCompletions is not { } budgetTarget)
        {
            return;
        }

        long postRefund = Interlocked.Add(ref ctx.State.BudgetClaimed, -refund);
        if (postRefund < budgetTarget)
        {
            ctx.State.PulseOtherPumps(ctx.ShardIndex);
        }
    }

    private bool UpdateShardEpochsAfterHandoff(
        ShardPumpContext ctx,
        int reservedBudget,
        int grantedCount,
        int remainingTotal,
        bool exhaustedHandoff,
        long preHandoffWakeEpoch,
        long epochAfterHandoff)
    {
        bool lowDepthCrossStripeEligible = !ctx.StopWhenDrained &&
            ctx.ActualShards > 1 &&
            remainingTotal < ShardPumpContext.LowDepthThreshold &&
            (this.wakeNotifier is null || preHandoffWakeEpoch != ctx.ShortProbeWakeEpoch);
        ctx.ShortProbeEpoch = exhaustedHandoff && !lowDepthCrossStripeEligible ? epochAfterHandoff : -1L;
        ctx.ShortProbeWakeEpoch = !ctx.StopWhenDrained && exhaustedHandoff && !lowDepthCrossStripeEligible && this.wakeNotifier is not null
            ? preHandoffWakeEpoch
            : -1L;
        if (!ctx.StopWhenDrained &&
            ctx.ActualShards == 1 &&
            reservedBudget > 0 &&
            grantedCount == 0 &&
            remainingTotal == 0 &&
            Volatile.Read(ref ctx.State.ActiveGrantCalls) == 0)
        {
            Volatile.Write(ref ctx.State.PoolExhaustedWakeEpoch, preHandoffWakeEpoch);
            Volatile.Write(ref ctx.State.PoolExhaustedActivityEpoch, epochAfterHandoff);
        }

        return lowDepthCrossStripeEligible;
    }

    private static void PulseOtherShardPumpsAfterHandoff(
        ShardPumpContext ctx,
        int remainingTotal,
        bool lowDepthCrossStripeEligible,
        int appliedNow,
        int reservedBudget,
        int grantedCount)
    {
        if (remainingTotal == 0 ||
            lowDepthCrossStripeEligible ||
            (appliedNow > 0 && (reservedBudget == 0 || grantedCount > 0)))
        {
            ctx.State.PulseOtherPumps(ctx.ShardIndex);
        }
    }

    private static async Task<bool> WaitWhileShardNotClaimingAsync(
        ShardPumpContext ctx,
        CancellationToken cancellationToken)
    {
        if (!ctx.AcceptingNewWork &&
            Volatile.Read(ref ctx.State.ShardOutstanding[ctx.ShardIndex]) == 0 &&
            Volatile.Read(ref ctx.State.TotalOutstandingLeases) == 0)
        {
            ctx.State.PulsePumps();
            return false;
        }

        long pumpTicket = ctx.State.PumpWakes[ctx.ShardIndex].PrepareWait();
        if (ctx.CompletionReader.TryRead(out var immediate))
        {
            ctx.PendingCompletions.Add(immediate);
            return true;
        }

        if (ctx.AcceptingNewWork &&
            ctx.ExpectedCompletions is { } uncoveredTarget &&
            Interlocked.Read(ref ctx.State.BudgetClaimed) < uncoveredTarget)
        {
            return true;
        }

        if (Volatile.Read(ref ctx.State.Faulted) != 0 ||
            (!ctx.AcceptingNewWork &&
             Volatile.Read(ref ctx.State.ShardOutstanding[ctx.ShardIndex]) == 0 &&
             Volatile.Read(ref ctx.State.TotalOutstandingLeases) == 0))
        {
            return false;
        }

        var waitToken = ctx.AcceptingNewWork ? cancellationToken : CancellationToken.None;
        await ctx.State.PumpWakes[ctx.ShardIndex].WaitAsync(pumpTicket, waitToken);
        if (ctx.AcceptingNewWork)
        {
            cancellationToken.ThrowIfCancellationRequested();
        }

        return true;
    }

    private async Task<bool> ExecuteShardGrantAndWaitStepAsync(
        ShardPumpContext ctx,
        CancellationToken cancellationToken)
    {
        long wakeEpoch = !ctx.StopWhenDrained && this.wakeNotifier is not null
            ? this.wakeNotifier.ReadEpoch(this.pool)
            : 0L;
        long currentActivityEpoch = Interlocked.Read(ref ctx.State.ActivityEpoch);
        int currentShardOpen = Volatile.Read(ref ctx.State.ShardOutstanding[ctx.ShardIndex]);
        int currentTotalOpen = Volatile.Read(ref ctx.State.TotalOutstandingLeases);
        bool repeatsShortProbe = this.IsRepeatingShortShardProbe(ctx, wakeEpoch, currentActivityEpoch, currentTotalOpen);
        bool parked = ctx.ShardIndex != 0 && Volatile.Read(ref ctx.State.Collapsed) != 0;
        bool skippedGrantForBudget = false;
        if (currentShardOpen < ctx.ShardWindow && !repeatsShortProbe && !parked)
        {
            var grantAction = await this.TryExecuteShardGrantStepAsync(ctx, currentShardOpen, wakeEpoch, cancellationToken);
            if (grantAction == BatchGrantStepAction.StopLoop)
            {
                return false;
            }

            if (grantAction == BatchGrantStepAction.ImmediateNextTurn)
            {
                return true;
            }

            skippedGrantForBudget = grantAction == BatchGrantStepAction.SkippedForBudget;
        }

        await this.WaitForNextShardPumpTurnGuardedAsync(
            ctx,
            parked,
            skippedGrantForBudget,
            currentShardOpen,
            currentActivityEpoch,
            wakeEpoch,
            cancellationToken);
        return true;
    }

    private bool IsRepeatingShortShardProbe(
        ShardPumpContext ctx,
        long wakeEpoch,
        long currentActivityEpoch,
        int currentTotalOpen)
    {
        bool sameShortWake = ctx.StopWhenDrained ||
            (this.wakeNotifier is null ? !ctx.ForceFallbackProbe : (!ctx.ForceFallbackProbe && wakeEpoch == ctx.ShortProbeWakeEpoch));
        bool poolExhaustedAtEpoch = !ctx.StopWhenDrained &&
            !ctx.ForceFallbackProbe &&
            Volatile.Read(ref ctx.State.PoolExhaustedActivityEpoch) == currentActivityEpoch &&
            (this.wakeNotifier is null || Volatile.Read(ref ctx.State.PoolExhaustedWakeEpoch) == wakeEpoch);
        return (ctx.ShortProbeEpoch >= 0 &&
            currentActivityEpoch == ctx.ShortProbeEpoch &&
            sameShortWake &&
            (currentTotalOpen > 0 || !ctx.StopWhenDrained)) ||
            poolExhaustedAtEpoch;
    }

    private async Task<BatchGrantStepAction> TryExecuteShardGrantStepAsync(
        ShardPumpContext ctx,
        int currentShardOpen,
        long wakeEpoch,
        CancellationToken cancellationToken)
    {
        bool fallback = ctx.ForceFallbackProbe;
        ctx.ForceFallbackProbe = false;
        int wanted = Math.Min(this.options.MaxGrantBatchSize, ctx.ShardWindow - currentShardOpen);
        if (ctx.StopWhenDrained &&
            ctx.ShortProbeEpoch >= 0 &&
            Volatile.Read(ref ctx.State.TotalOutstandingLeases) == 0 &&
            await this.TryEndQuietDrainAsync(ctx.Session, ctx.State))
        {
            ctx.State.PulsePumps();
            return BatchGrantStepAction.StopLoop;
        }

        int reserved = ReserveGrantBudget(ctx.State, ctx.ExpectedCompletions, wanted);
        if (reserved <= 0)
        {
            return BatchGrantStepAction.SkippedForBudget;
        }

        using var activeCall = new ActiveGrantCallScope(ctx);
        int totalBefore = Volatile.Read(ref ctx.State.TotalOutstandingLeases);
        long epochBefore = Interlocked.Read(ref ctx.State.ActivityEpoch);
        ctx.GrantBuffer.Clear();
        if (!await TryRunShardGrantQueryAsync(ctx, reserved, cancellationToken))
        {
            return BatchGrantStepAction.ImmediateNextTurn;
        }

        RefundShardGrantBudget(ctx, reserved - ctx.GrantBuffer.Count);
        var (blockedOwner, collapsedDrainedAll, updatedEpochBefore) = await this.EvaluateCollapsedGrantPressureAsync(
            ctx,
            fallback,
            reserved,
            currentShardOpen,
            epochBefore);
        epochBefore = updatedEpochBefore;

        if (ctx.GrantBuffer.Count > 0)
        {
            this.FinishNonEmptyShardGrant(ctx, reserved, collapsedDrainedAll, wakeEpoch, activeCall);
            return BatchGrantStepAction.ImmediateNextTurn;
        }

        return this.FinishEmptyShardGrant(ctx, totalBefore, epochBefore, wakeEpoch, blockedOwner, activeCall);
    }

    private static async Task<bool> TryRunShardGrantQueryAsync(
        ShardPumpContext ctx,
        int reserved,
        CancellationToken cancellationToken)
    {
        try
        {
            await ctx.SyncSessionCollapsedStateAsync();
            await ctx.Session.ExecuteGrantAsync(reserved, ctx.GrantBuffer, cancellationToken);
            return true;
        }
        catch (OperationCanceledException) when (!ctx.StopWhenDrained && ctx.ExpectedCompletions is null && cancellationToken.IsCancellationRequested)
        {
            ctx.AcceptingNewWork = false;
            ctx.State.PulsePumps();
            return false;
        }
    }

    private async Task<(bool BlockedOwner, bool CollapsedDrainedAll, long EpochBefore)> EvaluateCollapsedGrantPressureAsync(
        ShardPumpContext ctx,
        bool fallback,
        int reserved,
        int currentShardOpen,
        long epochBefore)
    {
        bool blockedOwner = fallback &&
            ctx.CollapseOwner &&
            ctx.SessionCollapsed &&
            currentShardOpen == 0 &&
            ctx.GrantBuffer.Count == 0 &&
            (this.options.PollDelay > TimeSpan.Zero || await ctx.Session.PoolHasPendingAsync(CancellationToken.None));
        if (blockedOwner)
        {
            long bumpedEpoch = Interlocked.Increment(ref ctx.State.ActivityEpoch);
            ctx.Expand(this);
            return (true, false, bumpedEpoch);
        }

        if (ctx.CollapseOwner &&
            ctx.SessionCollapsed &&
            (ctx.GrantBuffer.Count >= ctx.ExpandYield || currentShardOpen + ctx.GrantBuffer.Count >= ctx.ShardWindow) &&
            !await ctx.Session.PoolHasPendingAsync(CancellationToken.None))
        {
            return (false, true, epochBefore);
        }

        ctx.ObserveYield(this, reserved, ctx.GrantBuffer.Count, currentShardOpen + ctx.GrantBuffer.Count);
        return (false, false, epochBefore);
    }

    private void FinishNonEmptyShardGrant(
        ShardPumpContext ctx,
        int reserved,
        bool collapsedDrainedAll,
        long wakeEpoch,
        ActiveGrantCallScope activeCall)
    {
        ctx.IncrementShardOutstandingForGranted();
        int grantedCount = ctx.GrantBuffer.Count;
        long epochAfterGrant = Interlocked.Increment(ref ctx.State.ActivityEpoch);
        bool shortGrant = grantedCount < reserved || collapsedDrainedAll;
        ctx.ShortProbeEpoch = shortGrant ? epochAfterGrant : -1L;
        ctx.ShortProbeWakeEpoch = !ctx.StopWhenDrained && shortGrant && this.wakeNotifier is not null
            ? wakeEpoch
            : -1L;
        Interlocked.Add(ref ctx.State.TotalOutstandingLeases, grantedCount);
        _ = activeCall.ReleaseAndGetRemaining();
        ctx.PublishBufferToWorkers();
    }

    private BatchGrantStepAction FinishEmptyShardGrant(
        ShardPumpContext ctx,
        int totalBefore,
        long epochBefore,
        long wakeEpoch,
        bool blockedOwner,
        ActiveGrantCallScope activeCall)
    {
        ctx.ShortProbeEpoch = epochBefore;
        ctx.ShortProbeWakeEpoch = !ctx.StopWhenDrained && this.wakeNotifier is not null ? wakeEpoch : -1L;
        int remainingGrants = activeCall.ReleaseAndGetRemaining();
        if (!ctx.StopWhenDrained &&
            !blockedOwner &&
            remainingGrants == 0 &&
            Volatile.Read(ref ctx.State.TotalOutstandingLeases) == 0 &&
            Interlocked.Read(ref ctx.State.ActivityEpoch) == epochBefore)
        {
            Volatile.Write(ref ctx.State.PoolExhaustedWakeEpoch, this.wakeNotifier is not null ? wakeEpoch : -1L);
            Volatile.Write(ref ctx.State.PoolExhaustedActivityEpoch, epochBefore);
        }

        if (ctx.StopWhenDrained &&
            totalBefore == 0 &&
            remainingGrants == 0 &&
            Volatile.Read(ref ctx.State.TotalOutstandingLeases) == 0 &&
            Interlocked.Read(ref ctx.State.ActivityEpoch) == epochBefore)
        {
            Volatile.Write(ref ctx.State.DrainedStop, 1);
            ctx.State.PulsePumps();
            return BatchGrantStepAction.StopLoop;
        }

        return BatchGrantStepAction.ProceedToWait;
    }

    private async Task WaitForNextShardPumpTurnGuardedAsync(
        ShardPumpContext ctx,
        bool parked,
        bool skippedGrantForBudget,
        int currentShardOpen,
        long currentActivityEpoch,
        long wakeEpoch,
        CancellationToken cancellationToken)
    {
        try
        {
            await this.WaitForNextShardPumpTurnCoreAsync(
                ctx,
                parked,
                skippedGrantForBudget,
                currentShardOpen,
                currentActivityEpoch,
                wakeEpoch,
                cancellationToken);
        }
        catch (OperationCanceledException) when (!ctx.StopWhenDrained && ctx.ExpectedCompletions is null && cancellationToken.IsCancellationRequested)
        {
            ctx.AcceptingNewWork = false;
            ctx.State.PulsePumps();
        }
    }

    private async Task WaitForNextShardPumpTurnCoreAsync(
        ShardPumpContext ctx,
        bool parked,
        bool skippedGrantForBudget,
        int currentShardOpen,
        long currentActivityEpoch,
        long wakeEpoch,
        CancellationToken cancellationToken)
    {
        long pumpTicket = ctx.State.PumpWakes[ctx.ShardIndex].PrepareWait();
        if (ctx.CompletionReader.TryRead(out var nextReady))
        {
            ctx.PendingCompletions.Add(nextReady);
            return;
        }

        if (Volatile.Read(ref ctx.State.DrainedStop) != 0 ||
            (ctx.ExpectedCompletions is { } appliedTarget && Volatile.Read(ref ctx.State.RunApplied) >= appliedTarget))
        {
            ctx.AcceptingNewWork = false;
            return;
        }

        if (skippedGrantForBudget &&
            ctx.AcceptingNewWork &&
            ctx.ExpectedCompletions is { } waitCoverageTarget &&
            Interlocked.Read(ref ctx.State.BudgetClaimed) < waitCoverageTarget)
        {
            return;
        }

        if (parked)
        {
            await WaitWhileShardParkedAsync(ctx, pumpTicket, cancellationToken);
            return;
        }

        if (Volatile.Read(ref ctx.State.TotalOutstandingLeases) > 0 ||
            Volatile.Read(ref ctx.State.ActiveGrantCalls) > 0)
        {
            await this.WaitWhileShardActiveAsync(ctx, pumpTicket, currentShardOpen, currentActivityEpoch, wakeEpoch, cancellationToken);
            return;
        }

        if (this.options.PollDelay > TimeSpan.Zero && !ctx.StopWhenDrained)
        {
            await this.WaitWhileShardIdleWithPollDelayAsync(ctx, currentActivityEpoch, wakeEpoch, cancellationToken);
            return;
        }

        await Task.Yield();
        if (!ctx.StopWhenDrained)
        {
            ctx.ForceFallbackProbe = true;
        }
    }

    private static async Task WaitWhileShardParkedAsync(
        ShardPumpContext ctx,
        long pumpTicket,
        CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref ctx.State.Collapsed) == 0)
        {
            return;
        }

        await ctx.State.PumpWakes[ctx.ShardIndex].WaitAsync(pumpTicket, cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
    }

    private async Task WaitWhileShardActiveAsync(
        ShardPumpContext ctx,
        long pumpTicket,
        int currentShardOpen,
        long currentActivityEpoch,
        long wakeEpoch,
        CancellationToken cancellationToken)
    {
        if (ctx.StopWhenDrained || currentShardOpen >= ctx.ShardWindow || this.wakeNotifier is not { } liveNotifier)
        {
            await ctx.State.PumpWakes[ctx.ShardIndex].WaitAsync(pumpTicket, cancellationToken);
            cancellationToken.ThrowIfCancellationRequested();
            return;
        }

        bool wakeTimedOut = await this.WaitForShardPumpOrWakeAsync(
            ctx.State.PumpWakes[ctx.ShardIndex],
            pumpTicket,
            liveNotifier,
            wakeEpoch,
            cancellationToken);
        if (wakeTimedOut &&
            await this.HasPendingOnIdleFallbackAsync(ctx.Session, ctx.State, currentActivityEpoch, wakeEpoch, cancellationToken))
        {
            ctx.ForceFallbackProbe = true;
        }
    }

    private async Task WaitWhileShardIdleWithPollDelayAsync(
        ShardPumpContext ctx,
        long currentActivityEpoch,
        long wakeEpoch,
        CancellationToken cancellationToken)
    {
        if (this.wakeNotifier is not { } notifier)
        {
            await Task.Delay(this.options.PollDelay, cancellationToken);
            if (await ctx.Session.PoolHasPendingAsync(cancellationToken))
            {
                ctx.ForceFallbackProbe = true;
            }

            return;
        }

        bool woken = await notifier.WaitForWakeAsync(
            this.pool,
            wakeEpoch,
            this.GetEffectiveWakeDelay(notifier),
            cancellationToken);
        if (woken && ctx.ActualShards > 1 && Volatile.Read(ref ctx.State.TotalOutstandingLeases) < ShardPumpContext.LowDepthThreshold)
        {
            ctx.State.PulseOtherPumps(ctx.ShardIndex);
            return;
        }

        if (!woken &&
            await this.HasPendingOnIdleFallbackAsync(ctx.Session, ctx.State, currentActivityEpoch, wakeEpoch, cancellationToken))
        {
            ctx.ForceFallbackProbe = true;
        }
    }

    private sealed class ShardPumpContext(
        int shardIndex,
        int actualShards,
        int shardWindow,
        int shardFlushThreshold,
        PreparedShardSession session,
        ConcurrentPriorityQueue<int, long> workQueue,
        ShardedWorkSlotTable slotTable,
        ChannelReader<AllocationCompletionItem> completionReader,
        ShardedPumpState state,
        bool stopWhenDrained,
        long? expectedCompletions,
        bool collapseOwner,
        bool sweepsIdleTurns,
        int completionBatchSize,
        int maxGrantBatchSize)
    {
        public const int LowDepthThreshold = 4;

        public ConcurrentPriorityQueue<int, long>.WorkerSession PumpSession = workQueue.CreateSession();
        public (int Element, long Priority)[] EnqueueBatch = new (int Element, long Priority)[Math.Max(1, Math.Max(shardWindow, maxGrantBatchSize))];

        public int ShardIndex { get; } = shardIndex;

        public int ActualShards { get; } = actualShards;

        public int ShardWindow { get; } = shardWindow;

        public int ShardFlushThreshold { get; } = shardFlushThreshold;

        public PreparedShardSession Session { get; } = session;

        public ShardedWorkSlotTable SlotTable { get; } = slotTable;

        public ChannelReader<AllocationCompletionItem> CompletionReader { get; } = completionReader;

        public ShardedPumpState State { get; } = state;

        public bool StopWhenDrained { get; } = stopWhenDrained;

        public long? ExpectedCompletions { get; } = expectedCompletions;

        public bool CollapseOwner { get; } = collapseOwner;

        public bool SweepsIdleTurns { get; } = sweepsIdleTurns;

        public int LowDepthYield { get; } = Math.Max(1, Math.Min(shardWindow / 4, maxGrantBatchSize / 2));

        public int ExpandYield { get; } = Math.Min(maxGrantBatchSize, shardWindow);

        public List<AllocationCompletionItem> PendingCompletions { get; } = new(completionBatchSize);

        public List<ShardedWorkItem> GrantBuffer { get; } = new(shardWindow);

        public bool SessionCollapsed { get; set; }

        public bool AcceptingNewWork { get; set; } = true;

        public long ShortProbeEpoch { get; set; } = -1L;

        public long ShortProbeWakeEpoch { get; set; } = -1L;

        public bool ForceFallbackProbe { get; set; }

        public bool ActiveGrantCallReleased { get; set; }

        public long NextIdleTurnSweep { get; set; } = Stopwatch.GetTimestamp() + IdleTurnSweepTicks;

        public void UpdateAcceptingState(CancellationToken cancellationToken, out bool targetCovered)
        {
            if ((!this.StopWhenDrained && this.ExpectedCompletions is null && cancellationToken.IsCancellationRequested) ||
                Volatile.Read(ref this.State.DrainedStop) != 0 ||
                (this.ExpectedCompletions is { } target && Volatile.Read(ref this.State.RunApplied) >= target))
            {
                this.AcceptingNewWork = false;
            }

            targetCovered = this.ExpectedCompletions is { } coverageTarget &&
                Interlocked.Read(ref this.State.BudgetClaimed) >= coverageTarget;
        }

        public async ValueTask SyncSessionCollapsedStateAsync()
        {
            if (!this.CollapseOwner || (Volatile.Read(ref this.State.Collapsed) != 0) == this.SessionCollapsed)
            {
                return;
            }

            this.SessionCollapsed = !this.SessionCollapsed;
            await this.Session.SetCollapsedAsync(this.SessionCollapsed, CancellationToken.None);
        }

        public void IncrementShardOutstandingForGranted()
        {
            var granted = CollectionsMarshal.AsSpan(this.GrantBuffer);
            for (int i = 0; i < granted.Length; i++)
            {
                Interlocked.Increment(ref this.State.ShardOutstanding[granted[i].AssignedShard]);
            }
        }

        public void PublishBufferToWorkers()
        {
            var granted = CollectionsMarshal.AsSpan(this.GrantBuffer);
            if (granted.Length == 0)
            {
                return;
            }

            PublishGrantedBatch(this.ShardIndex, granted, this.SlotTable, ref this.PumpSession, ref this.EnqueueBatch);
            Interlocked.Add(ref this.State.QueuedForWorkers, granted.Length);
            this.State.PulseWorkers(granted.Length);
        }

        public void ObserveYield(PostgresWorkDispatcher dispatcher, int wanted, int granted, int outstanding)
        {
            if (granted >= this.ExpandYield || (this.CollapseOwner && outstanding >= this.ShardWindow))
            {
                this.Expand(dispatcher);
                return;
            }

            if (this.CollapseOwner &&
                wanted >= this.LowDepthYield &&
                granted < this.LowDepthYield &&
                outstanding < this.LowDepthYield &&
                Volatile.Read(ref this.State.Collapsed) == 0 &&
                Interlocked.Exchange(ref this.State.Collapsed, 1) == 0)
            {
                Interlocked.Increment(ref dispatcher.lowDepthCollapses);
            }
        }

        public void Expand(PostgresWorkDispatcher dispatcher)
        {
            if (Volatile.Read(ref this.State.Collapsed) == 0 || Interlocked.Exchange(ref this.State.Collapsed, 0) == 0)
            {
                return;
            }

            Interlocked.Increment(ref dispatcher.lowDepthExpansions);
            this.State.PulseOtherPumps(this.ShardIndex);
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct ActiveGrantCallScope : IDisposable
    {
        private readonly ShardPumpContext? ctx;

        public ActiveGrantCallScope(ShardPumpContext ctx)
        {
            this.ctx = ctx;
            ctx.ActiveGrantCallReleased = false;
            Interlocked.Increment(ref ctx.State.ActiveGrantCalls);
        }

        public int ReleaseAndGetRemaining()
        {
            if (this.ctx is not { ActiveGrantCallReleased: false } active)
            {
                return 0;
            }

            active.ActiveGrantCallReleased = true;
            return Interlocked.Decrement(ref active.State.ActiveGrantCalls);
        }

        public void Dispose() => _ = this.ReleaseAndGetRemaining();
    }

    private static int ReserveGrantBudget(ShardedPumpState state, long? expectedCompletions, int desired)
    {
        if (expectedCompletions is not { } target)
        {
            return desired;
        }

        while (true)
        {
            long claimed = Interlocked.Read(ref state.BudgetClaimed);
            long remaining = target - claimed;
            if (remaining <= 0)
            {
                return 0;
            }

            int take = (int)Math.Min(desired, remaining);
            if (Interlocked.CompareExchange(ref state.BudgetClaimed, claimed + take, claimed) == claimed)
            {
                return take;
            }
        }
    }

    private async Task<bool> WaitForShardPumpOrWakeAsync(
        ResettableWakeSignal pumpWake,
        long pumpTicket,
        IPoolWakeNotifier notifier,
        long wakeEpoch,
        CancellationToken cancellationToken)
    {
        using var cancelLoser = new CancellationTokenSource();
        using var waitScope = DeadlineScope.Link(cancellationToken, cancelLoser.Token);
        Task pumpWait = pumpWake.WaitAsync(pumpTicket, waitScope.Token).AsTask();
        Task<bool> wakeWait = notifier.WaitForWakeAsync(
            this.pool,
            wakeEpoch,
            this.GetEffectiveWakeDelay(notifier),
            waitScope.Token).AsTask();
        Task finished = await Task.WhenAny(pumpWait, wakeWait);
        await cancelLoser.CancelAsync();
        try
        {
            await pumpWait;
        }
        catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested)
        {
            _ = waitScope.Translate(ex);
        }

        bool wakeTimedOut = false;
        try
        {
            bool woken = await wakeWait;
            wakeTimedOut = ReferenceEquals(finished, wakeWait) && !woken;
        }
        catch (OperationCanceledException ex) when (!cancellationToken.IsCancellationRequested)
        {
            _ = waitScope.Translate(ex);
        }

        cancellationToken.ThrowIfCancellationRequested();
        return wakeTimedOut;
    }

    private async ValueTask<bool> HasPendingOnIdleFallbackAsync(
        PreparedShardSession session,
        ShardedPumpState state,
        long activityEpoch,
        long wakeEpoch,
        CancellationToken cancellationToken)
    {
        long bucket = Stopwatch.GetTimestamp() / Math.Max(1L, Stopwatch.Frequency / 4);
        if (Volatile.Read(ref state.ConfirmedEmptyBucket) == bucket &&
            Volatile.Read(ref state.ConfirmedEmptyActivityEpoch) == activityEpoch &&
            Volatile.Read(ref state.ConfirmedEmptyWakeEpoch) == wakeEpoch)
        {
            return false;
        }

        if (await session.PoolHasPendingAsync(cancellationToken))
        {
            return true;
        }

        if (Interlocked.Read(ref state.ActivityEpoch) != activityEpoch)
        {
            return false;
        }

        Volatile.Write(ref state.ConfirmedEmptyWakeEpoch, wakeEpoch);
        Volatile.Write(ref state.ConfirmedEmptyActivityEpoch, activityEpoch);
        Volatile.Write(ref state.ConfirmedEmptyBucket, bucket);
        return false;
    }

    /// <summary>
    /// Ends a drain when nothing is leased or being granted and the pool has no reservation left to grant.
    /// One read-only query replaces the empty grant that would otherwise prove the same.
    /// </summary>
    private async ValueTask<bool> TryEndQuietDrainAsync(PreparedShardSession session, ShardedPumpState state)
    {
        if (Volatile.Read(ref state.DrainedStop) != 0)
        {
            return true;
        }

        if (Volatile.Read(ref state.ActiveGrantCalls) != 0)
        {
            return false;
        }

        long epochBefore = Interlocked.Read(ref state.ActivityEpoch);
        if (await session.PoolHasPendingAsync(CancellationToken.None))
        {
            return false;
        }

        if (Volatile.Read(ref state.TotalOutstandingLeases) != 0 ||
            Volatile.Read(ref state.ActiveGrantCalls) != 0 ||
            Interlocked.Read(ref state.ActivityEpoch) != epochBefore)
        {
            return false;
        }

        await session.SweepIdleTurnsAsync(this.pool, CancellationToken.None);
        Volatile.Write(ref state.DrainedStop, 1);
        return true;
    }

    private bool ShouldCoalesceShardMore(
        int bufferedCompletions,
        int shardIndex,
        int shardFlushThreshold,
        bool stopWhenDrained,
        int lowDepthThreshold,
        ShardedPumpState state)
    {
        if (bufferedCompletions >= shardFlushThreshold || bufferedCompletions >= this.options.CompletionBatchSize)
        {
            return false;
        }

        if (!stopWhenDrained && Volatile.Read(ref state.TotalOutstandingLeases) < lowDepthThreshold)
        {
            return false;
        }

        int uncompleted = Volatile.Read(ref state.ShardOutstanding[shardIndex]);
        if (uncompleted - bufferedCompletions <= 0)
        {
            return false;
        }

        return Volatile.Read(ref state.QueuedForWorkers) > 0 || Volatile.Read(ref state.ActiveWorkers) > 0;
    }

    private ValueTask CoalesceShardCompletionsAsync(
        ChannelReader<AllocationCompletionItem> reader,
        List<AllocationCompletionItem> buffer,
        int shardIndex,
        int shardFlushThreshold,
        bool stopWhenDrained,
        int lowDepthThreshold,
        ShardedPumpState state,
        CancellationToken cancellationToken) =>
        this.options.PrefetchPerWorker == 0
            ? this.CoalesceStrictShardCompletionsAsync(reader, buffer, shardIndex, shardFlushThreshold, stopWhenDrained, lowDepthThreshold, state, cancellationToken)
            : this.CoalescePrefetchShardCompletionsAsync(reader, buffer, shardIndex, shardFlushThreshold, stopWhenDrained, lowDepthThreshold, state, cancellationToken);

    private async ValueTask CoalesceStrictShardCompletionsAsync(
        ChannelReader<AllocationCompletionItem> reader,
        List<AllocationCompletionItem> buffer,
        int shardIndex,
        int shardFlushThreshold,
        bool stopWhenDrained,
        int lowDepthThreshold,
        ShardedPumpState state,
        CancellationToken cancellationToken)
    {
        long strictStart = Stopwatch.GetTimestamp();
        for (int spin = 0; spin < 3 && this.ShouldCoalesceShardMore(buffer.Count, shardIndex, shardFlushThreshold, stopWhenDrained, lowDepthThreshold, state); spin++)
        {
            await Task.Yield();
            DrainAvailableCompletions(reader, buffer, this.options.CompletionBatchSize);
        }

        if (this.options.CompletionFlushInterval <= TimeSpan.Zero)
        {
            return;
        }

        TimeSpan strictCap = TimeSpan.FromTicks(Math.Min(
            TimeSpan.FromMicroseconds(500).Ticks,
            this.options.CompletionFlushInterval.Ticks));
        while (this.ShouldCoalesceShardMore(buffer.Count, shardIndex, shardFlushThreshold, stopWhenDrained, lowDepthThreshold, state))
        {
            var remaining = strictCap - Stopwatch.GetElapsedTime(strictStart);
            if (remaining <= TimeSpan.Zero)
            {
                break;
            }

            if (!await ChannelCoalesceReader.WaitToReadBoundedAsync(reader, remaining, cancellationToken))
            {
                break;
            }

            DrainAvailableCompletions(reader, buffer, this.options.CompletionBatchSize);
        }
    }

    private async ValueTask CoalescePrefetchShardCompletionsAsync(
        ChannelReader<AllocationCompletionItem> reader,
        List<AllocationCompletionItem> buffer,
        int shardIndex,
        int shardFlushThreshold,
        bool stopWhenDrained,
        int lowDepthThreshold,
        ShardedPumpState state,
        CancellationToken cancellationToken)
    {
        TimeSpan coalesceBudget = stopWhenDrained
            ? this.options.CompletionFlushInterval
            : TimeSpan.FromTicks(Math.Min(TimeSpan.FromMilliseconds(1).Ticks, this.options.CompletionFlushInterval.Ticks));
        long startTimestamp = Stopwatch.GetTimestamp();
        while (this.ShouldCoalesceShardMore(buffer.Count, shardIndex, shardFlushThreshold, stopWhenDrained, lowDepthThreshold, state))
        {
            var remaining = coalesceBudget - Stopwatch.GetElapsedTime(startTimestamp);
            if (remaining <= TimeSpan.Zero)
            {
                break;
            }

            if (!await this.WaitOrYieldForShardCompletionAsync(reader, state, remaining, cancellationToken))
            {
                break;
            }

            DrainAvailableCompletions(reader, buffer, this.options.CompletionBatchSize);
        }

        DrainAvailableCompletions(reader, buffer, this.options.CompletionBatchSize);
    }

    private async ValueTask<bool> WaitOrYieldForShardCompletionAsync(
        ChannelReader<AllocationCompletionItem> reader,
        ShardedPumpState state,
        TimeSpan remaining,
        CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref state.QueuedForWorkers) >= this.options.WorkerCount)
        {
            return await ChannelCoalesceReader.WaitToReadBoundedAsync(reader, remaining, cancellationToken);
        }

        await Task.Yield();
        return true;
    }

    private async Task RunShardedWorkerAsync(
        int workerIndex,
        ConcurrentPriorityQueue<int, long> workQueue,
        ShardedWorkSlotTable slotTable,
        Channel<AllocationCompletionItem>[] completionChannels,
        ShardedPumpState state)
    {
        var workerCtx = new ShardedWorkerContext(
            workerIndex,
            this.options.WorkerCount * 2,
            workQueue,
            slotTable,
            completionChannels,
            state);

        while (true)
        {
            await this.DrainShardedWorkerReadyItemsAsync(workerCtx);

            long waitTicket = workerCtx.WorkerWake.PrepareWait();
            using var sleepScope = new SleepingWorkerBitScope(workerCtx);
            if (workerCtx.WorkerSession.TryDequeue(out int racedSlot, out _))
            {
                sleepScope.LeaveEarlyWithItem();
                await this.ExecuteSingleShardedSlotAsync(workerCtx, racedSlot);
                continue;
            }

            if (Volatile.Read(ref state.WorkersStop) != 0)
            {
                break;
            }

            workerCtx.SyncStreak = 0;
            await workerCtx.WorkerWake.WaitAsync(waitTicket);
        }
    }

    private async ValueTask DrainShardedWorkerReadyItemsAsync(ShardedWorkerContext workerCtx)
    {
        while (true)
        {
            if (workerCtx.SyncStreak >= 2 && Volatile.Read(ref workerCtx.State.QueuedForWorkers) >= workerCtx.BatchThreshold)
            {
                bool dequeuedBatch = await this.TryExecuteShardedMiniBatchAsync(workerCtx);
                if (!dequeuedBatch)
                {
                    return;
                }

                continue;
            }

            if (!workerCtx.WorkerSession.TryDequeue(out int slot, out _))
            {
                return;
            }

            await this.ExecuteSingleShardedSlotAsync(workerCtx, slot);
        }
    }

    private async ValueTask<bool> TryExecuteShardedMiniBatchAsync(ShardedWorkerContext workerCtx)
    {
        int popped = workerCtx.WorkerSession.TryDequeueRange(workerCtx.MiniBatch);
        if (popped == 0)
        {
            return false;
        }

        for (int i = 0; i < popped; i++)
        {
            var batchItem = workerCtx.SlotTable.Take(workerCtx.MiniBatch[i].Element);
            var runTask = this.RunShardedItemAsync(batchItem, workerCtx.CompletionChannels, workerCtx.State);
            if (runTask.IsCompletedSuccessfully)
            {
                workerCtx.RecordSyncCompletion();
                continue;
            }

            workerCtx.RequeueRemainingMiniBatch(i, popped);
            await runTask;
            return true;
        }

        return true;
    }

    private async ValueTask ExecuteSingleShardedSlotAsync(ShardedWorkerContext workerCtx, int slot)
    {
        var item = workerCtx.SlotTable.Take(slot);
        var singleTask = this.RunShardedItemAsync(item, workerCtx.CompletionChannels, workerCtx.State);
        if (singleTask.IsCompletedSuccessfully)
        {
            workerCtx.RecordSyncCompletion();
            return;
        }

        workerCtx.SyncStreak = 0;
        await singleTask;
    }

    private sealed class ShardedWorkerContext(
        int workerIndex,
        int batchThreshold,
        ConcurrentPriorityQueue<int, long> workQueue,
        ShardedWorkSlotTable slotTable,
        Channel<AllocationCompletionItem>[] completionChannels,
        ShardedPumpState state)
    {
        private const int MiniBatchSize = 4;

        public ConcurrentPriorityQueue<int, long>.WorkerSession WorkerSession = workQueue.CreateSession();

        public ResettableWakeSignal WorkerWake { get; } = state.WorkerWakes[workerIndex];

        public ulong WorkerBit { get; } = workerIndex < 64 ? (1UL << workerIndex) : 0UL;

        public int BatchThreshold { get; } = batchThreshold;

        public (int Element, long Priority)[] MiniBatch { get; } = new (int Element, long Priority)[MiniBatchSize];

        public ShardedWorkSlotTable SlotTable { get; } = slotTable;

        public Channel<AllocationCompletionItem>[] CompletionChannels { get; } = completionChannels;

        public ShardedPumpState State { get; } = state;

        public int SyncStreak { get; set; }

        public ulong ActiveSleepBit { get; set; }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void RecordSyncCompletion()
        {
            if (this.SyncStreak < 2)
            {
                this.SyncStreak++;
            }
        }

        public void RequeueRemainingMiniBatch(int currentIndex, int popped)
        {
            this.SyncStreak = 0;
            int remaining = popped - currentIndex - 1;
            if (remaining <= 0)
            {
                return;
            }

            this.WorkerSession.EnqueueRange(this.MiniBatch.AsSpan(currentIndex + 1, remaining));
            this.State.PulseWorkers(remaining);
        }
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct SleepingWorkerBitScope : IDisposable
    {
        private readonly ShardedWorkerContext? workerCtx;

        public SleepingWorkerBitScope(ShardedWorkerContext workerCtx)
        {
            this.workerCtx = workerCtx;
            ulong workerBit = workerCtx.WorkerBit;
            workerCtx.ActiveSleepBit = workerBit;
            if (workerBit != 0UL)
            {
                Interlocked.Or(ref workerCtx.State.SleepingWorkersMask, workerBit);
            }
        }

        public void LeaveEarlyWithItem()
        {
            if (this.workerCtx is not { ActiveSleepBit: not 0UL } active)
            {
                return;
            }

            ulong bit = active.ActiveSleepBit;
            active.ActiveSleepBit = 0UL;
            active.State.LeaveSleep(bit);
        }

        public void Dispose()
        {
            if (this.workerCtx is not { ActiveSleepBit: not 0UL } active)
            {
                return;
            }

            ulong bit = active.ActiveSleepBit;
            active.ActiveSleepBit = 0UL;
            Interlocked.And(ref active.State.SleepingWorkersMask, ~bit);
        }
    }

    /// <summary>Runs one sharded grant and queues its completion. A grant completed inline or with no outcome queues nothing.</summary>
    private ValueTask RunShardedItemAsync(
        ShardedWorkItem item,
        Channel<AllocationCompletionItem>[] completionChannels,
        ShardedPumpState state)
    {
        Interlocked.Decrement(ref state.QueuedForWorkers);
        Interlocked.Increment(ref state.ActiveWorkers);
        ValueTask<AllocationOutcome> handlerTask;
        try
        {
            handlerTask = this.handler(item.Grant, CancellationToken.None);
        }
        catch
        {
            this.FinishShardedItem(item, DefaultFailureOutcome, completionChannels, state);
            return ValueTask.CompletedTask;
        }

        if (handlerTask.IsCompletedSuccessfully)
        {
            this.FinishShardedItem(item, handlerTask.Result, completionChannels, state);
            return ValueTask.CompletedTask;
        }

        return this.AwaitShardedItemAsync(item, handlerTask, completionChannels, state);
    }

    private async ValueTask AwaitShardedItemAsync(
        ShardedWorkItem item,
        ValueTask<AllocationOutcome> handlerTask,
        Channel<AllocationCompletionItem>[] completionChannels,
        ShardedPumpState state)
    {
        AllocationOutcome outcome;
        try
        {
            outcome = await handlerTask;
        }
        catch
        {
            outcome = DefaultFailureOutcome;
        }

        this.FinishShardedItem(item, outcome, completionChannels, state);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void FinishShardedItem(
        ShardedWorkItem item,
        AllocationOutcome outcome,
        Channel<AllocationCompletionItem>[] completionChannels,
        ShardedPumpState state)
    {
        var grant = item.Grant;
        if (grant.CompletedInline)
        {
            Interlocked.Decrement(ref state.ActiveWorkers);
            return;
        }

        if (outcome.Kind == AllocationOutcomeKind.None)
        {
            if (Interlocked.Read(ref state.BudgetClaimed) > 0)
            {
                Interlocked.Decrement(ref state.BudgetClaimed);
            }

            Interlocked.Decrement(ref state.ShardOutstanding[item.AssignedShard]);
            Interlocked.Decrement(ref state.TotalOutstandingLeases);
            state.PulsePumps();
            Interlocked.Decrement(ref state.ActiveWorkers);
            return;
        }

        var (doneWorkId, doneLeaseId) = grant.ActiveLeaseOverride ?? (grant.WorkId, grant.Lease!.LeaseId);
        completionChannels[item.AssignedShard].Writer.TryWrite(new AllocationCompletionItem(
            grant.Tenant,
            doneWorkId,
            doneLeaseId,
            outcome));
        state.PumpWakes[item.AssignedShard].Pulse();
        Interlocked.Decrement(ref state.ActiveWorkers);
    }

    internal readonly record struct ShardedWorkItem(AllocatedWorkGrant Grant, int AssignedShard);

    internal sealed class ShardedWorkSlotTable
    {
        private const int PageShift = 8;
        private const int PageSize = 1 << PageShift;
        private const int PageMask = PageSize - 1;
        private const int MaxInitialPagesPerPump = 8;

        private readonly Lock growthGate = new();
        private readonly PumpPartition[] partitions;
        private WorkSlot[][] pages;
        private int pageCount;

        internal ShardedWorkSlotTable(int actualShards, int targetWindow, int maxGrantBatchSize)
        {
            int shardCount = Math.Max(1, actualShards);
            int perShardTarget = Math.Max(1, (targetWindow + shardCount - 1) / shardCount) + Math.Max(1, maxGrantBatchSize);
            int initialPagesPerPump = Math.Clamp((perShardTarget + PageSize - 1) >> PageShift, 1, MaxInitialPagesPerPump);
            int totalInitialPages = shardCount * initialPagesPerPump;

            this.pages = new WorkSlot[Math.Max(16, totalInitialPages * 2)][];
            this.partitions = new PumpPartition[shardCount];
            for (int s = 0; s < shardCount; s++)
            {
                var owned = new int[Math.Max(4, initialPagesPerPump * 2)];
                for (int p = 0; p < initialPagesPerPump; p++)
                {
                    int pageIdx = this.pageCount++;
                    this.pages[pageIdx] = new WorkSlot[PageSize];
                    owned[p] = pageIdx;
                }

                this.partitions[s] = new PumpPartition(owned, initialPagesPerPump);
            }
        }

        internal void AllocateBatch(
            int shardIndex,
            ReadOnlySpan<ShardedWorkItem> items,
            Span<(int Element, long Priority)> destination)
        {
            var partition = this.partitions[shardIndex];
            var table = Volatile.Read(ref this.pages);
            for (int i = 0; i < items.Length; i++)
            {
                ref readonly var item = ref items[i];
                int slot = this.AllocateOne(partition, ref table, item);
                destination[i] = (slot, item.Grant.Rank);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal ShardedWorkItem Take(int slot)
        {
            var table = Volatile.Read(ref this.pages);
            ref var cell = ref table[slot >> PageShift][slot & PageMask];
            var grant = cell.Grant!;
            int assignedShard = cell.AssignedShard;
            Volatile.Write(ref cell.Grant, null);
            return new ShardedWorkItem(grant, assignedShard);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void AdvanceCursor(ref int pageCursor, ref int slotCursor, int ownedCount)
        {
            if (++slotCursor < PageSize)
            {
                return;
            }

            slotCursor = 0;
            pageCursor = pageCursor + 1 == ownedCount ? 0 : pageCursor + 1;
        }

        private int AllocateOne(PumpPartition partition, ref WorkSlot[][] table, in ShardedWorkItem item)
        {
            int ownedCount = partition.OwnedCount;
            int totalSlots = ownedCount << PageShift;
            int pageCursor = partition.PageCursor;
            int slotCursor = partition.SlotCursor;

            for (int probed = 0; probed < totalSlots; probed++)
            {
                int pageIdx = partition.OwnedPages[pageCursor];
                var page = table[pageIdx];
                if (Volatile.Read(ref page[slotCursor].Grant) is null)
                {
                    int allocatedSlot = (pageIdx << PageShift) | slotCursor;
                    page[slotCursor].AssignedShard = item.AssignedShard;
                    Volatile.Write(ref page[slotCursor].Grant, item.Grant);
                    AdvanceCursor(ref pageCursor, ref slotCursor, ownedCount);
                    partition.SlotCursor = slotCursor;
                    partition.PageCursor = pageCursor;
                    return allocatedSlot;
                }

                AdvanceCursor(ref pageCursor, ref slotCursor, ownedCount);
            }

            int newPageIdx = this.AllocatePage(out var freshPage, out table);
            partition.AddOwnedPage(newPageIdx);
            freshPage[0].AssignedShard = item.AssignedShard;
            Volatile.Write(ref freshPage[0].Grant, item.Grant);
            partition.PageCursor = partition.OwnedCount - 1;
            partition.SlotCursor = 1;
            return newPageIdx << PageShift;
        }

        private int AllocatePage(out WorkSlot[] freshPage, out WorkSlot[][] currentTable)
        {
            using (this.growthGate.EnterScope())
            {
                int current = this.pageCount;
                if ((long)(current + 1) * PageSize > Array.MaxLength)
                {
                    throw new InvalidOperationException("The sharded work slot table reached the maximum array length.");
                }

                var table = this.pages;
                if (current == table.Length)
                {
                    var expanded = new WorkSlot[table.Length * 2][];
                    Array.Copy(table, expanded, current);
                    Volatile.Write(ref this.pages, expanded);
                    table = expanded;
                }

                freshPage = new WorkSlot[PageSize];
                Volatile.Write(ref table[current], freshPage);
                Volatile.Write(ref this.pageCount, current + 1);
                currentTable = table;
                return current;
            }
        }

        private struct WorkSlot
        {
            internal AllocatedWorkGrant? Grant;
            internal int AssignedShard;
        }

        private sealed class PumpPartition(int[] ownedPages, int ownedCount)
        {
            internal int[] OwnedPages = ownedPages;
            internal int OwnedCount = ownedCount;
            internal int PageCursor;
            internal int SlotCursor;

            internal void AddOwnedPage(int pageIndex)
            {
                if (this.OwnedCount == this.OwnedPages.Length)
                {
                    Array.Resize(ref this.OwnedPages, this.OwnedPages.Length * 2);
                }

                this.OwnedPages[this.OwnedCount++] = pageIndex;
            }
        }
    }

    private readonly record struct CompletionSegmentParameters(
        NpgsqlParameter<ArraySegment<string>> Tenants,
        NpgsqlParameter<ArraySegment<Guid>> WorkIds,
        NpgsqlParameter<ArraySegment<Guid>> LeaseIds,
        NpgsqlParameter<ArraySegment<short>> Kinds,
        NpgsqlParameter<ArraySegment<string>> Results,
        NpgsqlParameter<ArraySegment<string>> Reasons);

    private static CompletionSegmentParameters AddCompletionSegmentParameters(NpgsqlCommand command) =>
        AddCompletionSegmentParameters(command.Parameters);

    private static CompletionSegmentParameters AddCompletionSegmentParameters(PlannerPinnedCommand command) =>
        AddCompletionSegmentParameters(command.Parameters);

    private static CompletionSegmentParameters AddCompletionSegmentParameters(NpgsqlParameterCollection parameters)
    {
        var builder = PgParamBuilder.For(parameters);
        return new CompletionSegmentParameters(
            builder.AddReusableColumn<string>(NpgsqlDbType.Text),
            builder.AddReusableColumn<Guid>(NpgsqlDbType.Uuid),
            builder.AddReusableColumn<Guid>(NpgsqlDbType.Uuid),
            builder.AddReusableColumn<short>(NpgsqlDbType.Smallint),
            builder.AddReusableColumn<string>(NpgsqlDbType.Text),
            builder.AddReusableColumn<string>(NpgsqlDbType.Text));
    }

    private struct ReusableCompletionBuffers
    {
        private string[] tenantsBuffer;
        private Guid[] workIdsBuffer;
        private Guid[] leaseIdsBuffer;
        private short[] kindsBuffer;
        private string[] resultsBuffer;
        private string[] reasonsBuffer;
        private int lastPackedCount;

        public ReusableCompletionBuffers(int initialCapacity)
        {
            int cap = Math.Max(initialCapacity, 16);
            this.tenantsBuffer = new string[cap];
            this.workIdsBuffer = new Guid[cap];
            this.leaseIdsBuffer = new Guid[cap];
            this.kindsBuffer = new short[cap];
            this.resultsBuffer = new string[cap];
            this.reasonsBuffer = new string[cap];
            this.lastPackedCount = 0;
        }

        public void Bind(IReadOnlyList<AllocationCompletionItem> completions, in CompletionSegmentParameters target)
        {
            ArgumentNullException.ThrowIfNull(completions);
            int count = completions.Count;
            if (count > this.tenantsBuffer.Length)
            {
                this.ClearReferences();
                int nextCap = Math.Max(count, this.tenantsBuffer.Length * 2);
                this.tenantsBuffer = new string[nextCap];
                this.workIdsBuffer = new Guid[nextCap];
                this.leaseIdsBuffer = new Guid[nextCap];
                this.kindsBuffer = new short[nextCap];
                this.resultsBuffer = new string[nextCap];
                this.reasonsBuffer = new string[nextCap];
            }

            int priorPacked = this.lastPackedCount;
            this.lastPackedCount = Math.Max(priorPacked, count);
            PostgresAllocator.PackCompletionsInto(
                completions,
                this.tenantsBuffer.AsSpan(0, count),
                this.workIdsBuffer.AsSpan(0, count),
                this.leaseIdsBuffer.AsSpan(0, count),
                this.kindsBuffer.AsSpan(0, count),
                this.resultsBuffer.AsSpan(0, count),
                this.reasonsBuffer.AsSpan(0, count));

            if (count < priorPacked)
            {
                int tail = priorPacked - count;
                this.tenantsBuffer.AsSpan(count, tail).Clear();
                this.resultsBuffer.AsSpan(count, tail).Clear();
                this.reasonsBuffer.AsSpan(count, tail).Clear();
            }

            this.lastPackedCount = count;
            target.Tenants.TypedValue = new ArraySegment<string>(this.tenantsBuffer, 0, count);
            target.WorkIds.TypedValue = new ArraySegment<Guid>(this.workIdsBuffer, 0, count);
            target.LeaseIds.TypedValue = new ArraySegment<Guid>(this.leaseIdsBuffer, 0, count);
            target.Kinds.TypedValue = new ArraySegment<short>(this.kindsBuffer, 0, count);
            target.Results.TypedValue = new ArraySegment<string>(this.resultsBuffer, 0, count);
            target.Reasons.TypedValue = new ArraySegment<string>(this.reasonsBuffer, 0, count);
        }

        public void ClearReferences()
        {
            if (this.lastPackedCount <= 0)
            {
                return;
            }

            this.tenantsBuffer.AsSpan(0, this.lastPackedCount).Clear();
            this.resultsBuffer.AsSpan(0, this.lastPackedCount).Clear();
            this.reasonsBuffer.AsSpan(0, this.lastPackedCount).Clear();
            this.lastPackedCount = 0;
        }
    }

    internal sealed class ShardedPumpState
    {
        public readonly int[] ShardOutstanding;
        public readonly ResettableWakeSignal[] WorkerWakes;
        public readonly ResettableWakeSignal[] PumpWakes;
        public int TotalOutstandingLeases;
        public int ActiveGrantCalls;
        public int QueuedForWorkers;
        public int ActiveWorkers;
        public int WorkersStop;
        public int DrainedStop;
        public int Faulted;
        public long ActivityEpoch;
        public long RunApplied;
        public long BudgetClaimed;
        public long PoolExhaustedActivityEpoch = -1L;
        public long PoolExhaustedWakeEpoch = -1L;
        public long ConfirmedEmptyActivityEpoch = -1L;
        public long ConfirmedEmptyWakeEpoch = -1L;
        public long ConfirmedEmptyBucket = -1L;
        public ulong SleepingWorkersMask;
        public int Collapsed;

        public ShardedPumpState(int shardCount, int workerCount)
        {
            this.ShardOutstanding = new int[shardCount];
            this.WorkerWakes = new ResettableWakeSignal[workerCount];
            for (int i = 0; i < workerCount; i++)
            {
                this.WorkerWakes[i] = new ResettableWakeSignal();
            }

            this.PumpWakes = new ResettableWakeSignal[shardCount];
            for (int i = 0; i < shardCount; i++)
            {
                this.PumpWakes[i] = new ResettableWakeSignal();
            }
        }

        /// <summary>
        /// Takes back the sleep mark of a worker that found an item before it slept. If a targeted wake already took the
        /// mark, that wake was for another item, so it goes to the next sleeping worker.
        /// </summary>
        public void LeaveSleep(ulong workerBit)
        {
            if (workerBit != 0UL && (Interlocked.And(ref this.SleepingWorkersMask, ~workerBit) & workerBit) == 0UL)
            {
                this.PulseWorkers(1);
            }
        }

        public void PulseWorkers()
        {
            Interlocked.Exchange(ref this.SleepingWorkersMask, 0UL);
            for (int i = 0; i < this.WorkerWakes.Length; i++)
            {
                this.WorkerWakes[i].Pulse();
            }
        }

        public void PulseWorkers(int maxToWake)
        {
            if (maxToWake <= 0)
            {
                return;
            }

            if (this.WorkerWakes.Length > 64 || maxToWake >= this.WorkerWakes.Length)
            {
                this.PulseWorkers();
                return;
            }

            int woken = 0;
            while (woken < maxToWake)
            {
                ulong mask = Volatile.Read(ref this.SleepingWorkersMask);
                if (mask == 0UL)
                {
                    break;
                }

                int idx = System.Numerics.BitOperations.TrailingZeroCount(mask);
                ulong bit = 1UL << idx;
                ulong prior = Interlocked.And(ref this.SleepingWorkersMask, ~bit);
                if ((prior & bit) == 0UL)
                {
                    continue;
                }

                this.WorkerWakes[idx].Pulse();
                woken++;
            }
        }

        public void PulsePumps()
        {
            for (int i = 0; i < this.PumpWakes.Length; i++)
            {
                this.PumpWakes[i].Pulse();
            }
        }

        public void PulseOtherPumps(int callerShard)
        {
            for (int i = 0; i < this.PumpWakes.Length; i++)
            {
                if (i != callerShard)
                {
                    this.PumpWakes[i].Pulse();
                }
            }
        }
    }

    internal sealed class PreparedShardSession : IAsyncDisposable
    {
        private readonly NpgsqlCommand grantCommand;
        private readonly NpgsqlParameter<int> grantWantedParam;
        private readonly NpgsqlParameter<int> grantKeyCapParam;
        private readonly NpgsqlCommand completeCommand;
        private readonly CompletionSegmentParameters completeParams;
        private readonly NpgsqlCommand handoffCommand;
        private readonly CompletionSegmentParameters handoffCompletionParams;
        private readonly NpgsqlParameter<int> handoffMaxGrantsParam;
        private readonly NpgsqlParameter<int> handoffKeyCapParam;
        private readonly NpgsqlCommand pendingCommand;
        private readonly NpgsqlCommand collapseCommand;
        private readonly NpgsqlParameter<bool> collapseParam;
        private readonly int expandedKeyCap;
        private readonly int collapsedKeyCap;
        private ReusableCompletionBuffers completionBuffers;
        private bool collapseSettingMayBeSet;

        private PreparedShardSession(
            NpgsqlCommand grantCommand,
            NpgsqlParameter<int> grantWantedParam,
            NpgsqlParameter<int> grantKeyCapParam,
            NpgsqlCommand completeCommand,
            CompletionSegmentParameters completeParams,
            NpgsqlCommand handoffCommand,
            CompletionSegmentParameters handoffCompletionParams,
            NpgsqlParameter<int> handoffMaxGrantsParam,
            NpgsqlParameter<int> handoffKeyCapParam,
            NpgsqlCommand pendingCommand,
            NpgsqlCommand collapseCommand,
            NpgsqlParameter<bool> collapseParam,
            int expandedKeyCap,
            int collapsedKeyCap,
            int initialCompletionCapacity)
        {
            this.pendingCommand = pendingCommand;
            this.collapseCommand = collapseCommand;
            this.collapseParam = collapseParam;
            this.grantCommand = grantCommand;
            this.grantWantedParam = grantWantedParam;
            this.grantKeyCapParam = grantKeyCapParam;
            this.completeCommand = completeCommand;
            this.completeParams = completeParams;
            this.handoffCommand = handoffCommand;
            this.handoffCompletionParams = handoffCompletionParams;
            this.handoffMaxGrantsParam = handoffMaxGrantsParam;
            this.handoffKeyCapParam = handoffKeyCapParam;
            this.expandedKeyCap = expandedKeyCap;
            this.collapsedKeyCap = collapsedKeyCap;
            this.completionBuffers = new ReusableCompletionBuffers(initialCompletionCapacity);
        }

        public static async Task<PreparedShardSession> CreateAsync(
            NpgsqlConnection connection,
            string pool,
            int shardIndex,
            AllocationLimits limits,
            TimeSpan leaseDuration,
            int initialCompletionCapacity,
            bool asynchronousGrantCommit,
            CancellationToken cancellationToken = default,
            bool warmPlpgsqlPlans = false,
            int shardCount = 1)
        {
            int collapsedKeyCap = limits.FairnessKey?.Concurrency ?? 0;
            int expandedKeyCap = PostgresAllocator.GetRelaxedShardKeyCapacity(collapsedKeyCap, shardIndex, shardCount);
            TimeSpan retention = limits.ReceiptRetention ?? TimeSpan.Zero;

            await using var commands = new SessionCommands<NpgsqlCommand>();
            commands.Add(new NpgsqlCommand(
                asynchronousGrantCommit ? PostgresAllocator.WithAsynchronousCommit(PostgresAllocator.GrantRelaxedShardSql) : PostgresAllocator.GrantRelaxedShardSql,
                connection), out var grant);
            grant.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            grant.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = shardIndex });
            var grantWanted = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
            grant.Parameters.Add(grantWanted);
            var grantKeyCap = AddShardPolicyParameters(grant, expandedKeyCap, retention, limits.MaximumAdmissionWindow, leaseDuration);

            commands.Add(new NpgsqlCommand(PostgresAllocator.CompleteRelaxedShardSql, connection), out var complete);
            var completeSegments = AddCompletionSegmentParameters(complete);
            complete.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });

            commands.Add(new NpgsqlCommand(PostgresAllocator.HandoffRelaxedShardSql, connection), out var handoff);
            var handoffSegments = AddCompletionSegmentParameters(handoff);
            handoff.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            handoff.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = shardIndex });
            var handoffMaxGrants = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
            handoff.Parameters.Add(handoffMaxGrants);
            handoff.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = false });
            var handoffKeyCap = AddShardPolicyParameters(handoff, expandedKeyCap, retention, limits.MaximumAdmissionWindow, leaseDuration);

            commands.Add(new NpgsqlCommand(PostgresAllocator.PoolHasPendingSql, connection), out var pending);
            pending.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });

            commands.Add(new NpgsqlCommand(PostgresAllocator.SetRelaxedCollapseSql, connection), out var collapse);
            collapse.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            var collapseParam = new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = false };
            collapse.Parameters.Add(collapseParam);

            await grant.PrepareAsync(cancellationToken);
            await complete.PrepareAsync(cancellationToken);
            await handoff.PrepareAsync(cancellationToken);
            await pending.PrepareAsync(cancellationToken);
            await collapse.ExecuteNonQueryAsync(cancellationToken);
            if (warmPlpgsqlPlans)
            {
                await PostgresAllocator.WarmShardPlpgsqlPlansAsync(connection, cancellationToken);
            }

            return commands.TransferTo(new PreparedShardSession(
                grant,
                grantWanted,
                grantKeyCap,
                complete,
                completeSegments,
                handoff,
                handoffSegments,
                handoffMaxGrants,
                handoffKeyCap,
                pending,
                collapse,
                collapseParam,
                expandedKeyCap,
                collapsedKeyCap,
                initialCompletionCapacity));
        }

        public async Task ExecuteGrantAsync(
            int wanted,
            List<ShardedWorkItem> destination,
            CancellationToken cancellationToken)
        {
            this.grantWantedParam.TypedValue = wanted;
            try
            {
                await using var reader = await ExecuteShardCommandAsync(this.grantCommand, cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    Guid workId = reader.GetGuid(2);
                    AllocationLease lease = new(
                        workId,
                        reader.GetGuid(4),
                        new DateTimeOffset(reader.GetDateTime(6), TimeSpan.Zero),
                        reader.GetString(5));
                    AllocatedWorkGrant grant = new(
                        reader.GetString(0),
                        reader.GetGuid(1),
                        workId,
                        new DateTimeOffset(reader.GetDateTime(3), TimeSpan.Zero),
                        lease,
                        reader.GetInt64(7));
                    destination.Add(new ShardedWorkItem(grant, reader.GetInt32(8)));
                }
            }
            catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.RaiseException)
            {
                throw new InvalidOperationException(exception.MessageText, exception);
            }
        }

        public async Task<int> ExecuteCompleteAsync(
            IReadOnlyList<AllocationCompletionItem> completions,
            CancellationToken cancellationToken)
        {
            this.completionBuffers.Bind(completions, in this.completeParams);
            int applied = 0;
            await using var reader = await ExecuteShardCommandAsync(this.completeCommand, cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                applied++;
            }

            return applied;
        }

        public async Task<int> ExecuteHandoffAsync(
            IReadOnlyList<AllocationCompletionItem> completions,
            int maxGrants,
            List<ShardedWorkItem> grantedDestination,
            CancellationToken cancellationToken)
        {
            this.completionBuffers.Bind(completions, in this.handoffCompletionParams);
            this.handoffMaxGrantsParam.TypedValue = maxGrants;
            int applied = 0;
            try
            {
                await using var reader = await ExecuteShardCommandAsync(this.handoffCommand, cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    ReadShardHandoffRow(reader, grantedDestination, ref applied);
                }
            }
            catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.RaiseException)
            {
                throw new InvalidOperationException(exception.MessageText, exception);
            }

            return applied;
        }

        private static void ReadShardHandoffRow(
            NpgsqlDataReader reader,
            List<ShardedWorkItem> grantedDestination,
            ref int applied)
        {
            if (reader.GetBoolean(0))
            {
                applied++;
                return;
            }

            Guid workId = reader.GetGuid(3);
            AllocationLease lease = new(
                workId,
                reader.GetGuid(6),
                new DateTimeOffset(reader.GetDateTime(8), TimeSpan.Zero),
                reader.GetString(7));
            AllocatedWorkGrant grant = new(
                reader.GetString(1),
                reader.GetGuid(2),
                workId,
                new DateTimeOffset(reader.GetDateTime(5), TimeSpan.Zero),
                lease,
                reader.GetInt64(9));
            grantedDestination.Add(new ShardedWorkItem(grant, reader.GetInt32(10)));
        }

        // Each prepared function is an implicit transaction. PostgreSQL rolls
        // back a deadlock victim before returning any of the function's rows.
        [RetryPolicy]
        private static async Task<NpgsqlDataReader> ExecuteShardCommandAsync(NpgsqlCommand command, CancellationToken cancellationToken)
        {
            var retry = PostgresTransientRetry.Start(maxAttempts: 4);
            while (true)
            {
                try
                {
                    return await command.ExecuteReaderAsync(cancellationToken);
                }
                catch (PostgresException ex) when (retry.ShouldRetry(ex))
                {
                    await retry.DelayNextAsync(cancellationToken);
                }
            }
        }

        /// <summary>
        /// Points this session's grants and handoffs at every stripe of the pool with full pool key concurrency, or back at
        /// the shard's own stripes and per-shard key share. The setting lives on the session, so the pump sends it only when
        /// the collapse state changes.
        /// </summary>
        public async Task SetCollapsedAsync(bool collapsed, CancellationToken cancellationToken)
        {
            int nextKeyCap = collapsed ? this.collapsedKeyCap : this.expandedKeyCap;
            if (!collapsed)
            {
                this.grantKeyCapParam.TypedValue = nextKeyCap;
                this.handoffKeyCapParam.TypedValue = nextKeyCap;
            }

            this.collapseSettingMayBeSet |= collapsed;
            this.collapseParam.TypedValue = collapsed;
            await this.collapseCommand.ExecuteNonQueryAsync(cancellationToken);
            this.collapseSettingMayBeSet = collapsed;
            this.grantKeyCapParam.TypedValue = nextKeyCap;
            this.handoffKeyCapParam.TypedValue = nextKeyCap;
        }

        /// <summary>Returns whether any reservation of the pool still waits for a grant, without writing or locking.</summary>
        public async Task<bool> PoolHasPendingAsync(CancellationToken cancellationToken) =>
            (bool)(await this.pendingCommand.ExecuteScalarAsync(cancellationToken))!;

        public async Task SweepIdleTurnsAsync(string pool, CancellationToken cancellationToken)
        {
            await using var cmd = new NpgsqlCommand(PostgresAllocator.SweepIdleTurnsSql, this.pendingCommand.Connection!);
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            await cmd.ExecuteNonQueryAsync(cancellationToken);
        }

        /// <summary>
        /// Clears the collapse setting when it may still be set, then disposes the commands. The clear is best-effort:
        /// the value names its pool, only the shard grant and handoff read it, and the next shard session clears it when
        /// it opens.
        /// </summary>
        public async ValueTask DisposeAsync()
        {
            this.completionBuffers.ClearReferences();
            await this.TryClearCollapsedOnDisposeAsync();
            await this.grantCommand.DisposeAsync();
            await this.completeCommand.DisposeAsync();
            await this.handoffCommand.DisposeAsync();
            await this.pendingCommand.DisposeAsync();
            await this.collapseCommand.DisposeAsync();
        }

        private async ValueTask TryClearCollapsedOnDisposeAsync()
        {
            if (!this.collapseSettingMayBeSet || this.collapseCommand.Connection is not { State: ConnectionState.Open })
            {
                return;
            }

            using var deadline = DeadlineScope.Start(CancellationToken.None, TimeSpan.FromSeconds(1));
            try
            {
                await this.SetCollapsedAsync(false, deadline.Token);
            }
            catch (OperationCanceledException ex) when (deadline.Translate(ex) is TimeoutException)
            {
            }
            catch (Exception ex) when (ex is NpgsqlException or InvalidOperationException or ObjectDisposedException or TimeoutException)
            {
            }
        }

        private static NpgsqlParameter<int> AddShardPolicyParameters(
            NpgsqlCommand command,
            int keyCap,
            TimeSpan retention,
            TimeSpan? maximumAdmissionWindow,
            TimeSpan leaseDuration)
        {
            var keyCapParam = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = keyCap };
            command.Parameters.Add(keyCapParam);
            command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = retention });
            if (maximumAdmissionWindow is { } maxWindow)
            {
                command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = maxWindow });
            }
            else
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = DBNull.Value });
            }

            command.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = true });
            command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = leaseDuration });
            return keyCapParam;
        }
    }

    /// <summary>
    /// Holds the commands while a shard or batch session is being prepared. If preparation fails,
    /// every command created up to that point is released before the connection returns to its pool.
    /// </summary>
    [ResourcePrimitive]
    private sealed class SessionCommands<T> : IAsyncDisposable
        where T : IAsyncDisposable
    {
        private readonly List<T> commands = new(7);

        internal void Add(T command, out T borrowed)
        {
            this.commands.Add(command);
            borrowed = command;
        }

        internal TSession TransferTo<TSession>(TSession session)
            where TSession : IAsyncDisposable
        {
            this.commands.Clear();
            return session;
        }

        public async ValueTask DisposeAsync()
        {
            for (int index = this.commands.Count - 1; index >= 0; index--)
            {
                await this.commands[index].DisposeAsync();
            }

            this.commands.Clear();
        }
    }

    /// <summary>Open connections and prepared sessions handed from <see cref="WarmAsync"/> to the next run.</summary>
    private sealed class WarmSessions(
        WorkflowConnectionScope[] connections,
        PreparedBatchSession? batchSession,
        PreparedShardSession?[]? shardSessions) : IAsyncDisposable
    {
        public WorkflowConnectionScope[] Connections { get; } = connections;

        public PreparedBatchSession? BatchSession { get; } = batchSession;

        public PreparedShardSession?[]? ShardSessions { get; } = shardSessions;

        public async ValueTask DisposeAsync()
        {
            if (this.BatchSession is { } batch)
            {
                await using var connection = this.Connections[0];
                await batch.DisposeAsync();
                return;
            }

            await DisposeShardSessionsAsync(this.Connections, this.ShardSessions ?? throw new InvalidOperationException("Missing prepared shard sessions."));
        }
    }

    internal sealed class PumpState(int workerCount, long? completionBudget = null) : IDisposable
    {
        public readonly ResettableWakeSignal PumpWake = new();

        /// <summary>
        /// Limits running handlers to the configured worker count. Workers and inline wake handlers both take a slot, so
        /// prefetched leases do not add handler concurrency.
        /// </summary>
        public readonly SemaphoreSlim HandlerSlots = new(workerCount, workerCount);
        public readonly long? CompletionBudget = completionBudget;
        public int OutstandingLeases;
        public int QueuedForWorkers;
        public int ActiveWorkers;
        public int PendingOverflowSeen;
        public long RunApplied;
        public long BudgetClaimed;

        public void Dispose() => this.HandlerSlots.Dispose();
    }

    private sealed class ActiveBatchRun(
        PumpState state,
        ChannelWriter<AllocatedWorkGrant> workWriter,
        long? expectedCompletions)
    {
        private int reservationGate;

        public PumpState State { get; } = state;

        public ChannelWriter<AllocatedWorkGrant> WorkWriter { get; } = workWriter;

        public long? ExpectedCompletions { get; } = expectedCompletions;

        public int Accepting = 1;

        public bool TryEnterReservation()
        {
            while (true)
            {
                int current = Volatile.Read(ref this.reservationGate);
                if (current < 0 || Volatile.Read(ref this.Accepting) == 0)
                {
                    return false;
                }

                if (Interlocked.CompareExchange(ref this.reservationGate, current + 1, current) == current)
                {
                    return true;
                }
            }
        }

        public void ExitReservation()
        {
            Interlocked.Decrement(ref this.reservationGate);
        }

        public void CloseReservations()
        {
            Volatile.Write(ref this.Accepting, 0);
            SpinWait spinner = default;
            while (true)
            {
                int current = Volatile.Read(ref this.reservationGate);
                if (current < 0)
                {
                    break;
                }

                if (Interlocked.CompareExchange(ref this.reservationGate, current | int.MinValue, current) == current)
                {
                    break;
                }

                spinner.SpinOnce();
            }

            while ((Volatile.Read(ref this.reservationGate) & int.MaxValue) != 0)
            {
                spinner.SpinOnce();
            }
        }
    }

    internal readonly record struct WakeClaimOutcome(
        int ClaimedCount,
        int InlineApplied,
        int AsyncInFlight,
        int QueuedToWorkers);

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct WakeAsyncHandlerSlotScope(PumpState state) : IDisposable
    {
        public void Dispose()
        {
            Interlocked.Decrement(ref state.ActiveWorkers);
            state.HandlerSlots.Release();
        }
    }

    private static async Task<AllocationOutcome> AwaitWakeHandlerUnderSlotAsync(
        Task<AllocationOutcome>[] runningSnapshot,
        PumpState state)
    {
        using var slotScope = new WakeAsyncHandlerSlotScope(state);
        try
        {
            return (await Task.WhenAll(runningSnapshot))[0];
        }
        catch
        {
            return DefaultFailureOutcome;
        }
    }

    private static async Task ObserveWakeAsyncHandlerAsync(
        AllocatedWorkGrant grant,
        Task<AllocationOutcome>[] runningSnapshot,
        Task<bool>[] commitSnapshot,
        ChannelWriter<AllocationCompletionItem> completionWriter,
        PumpState state)
    {
        AllocationOutcome outcome = await AwaitWakeHandlerUnderSlotAsync(runningSnapshot, state);
        if (!(await Task.WhenAll(commitSnapshot))[0])
        {
            return;
        }

        if (grant.CompletedInline)
        {
            return;
        }

        if (outcome.Kind == AllocationOutcomeKind.None)
        {
            RefundCompletionBudget(state, 1);
            Interlocked.Decrement(ref state.OutstandingLeases);
            state.PumpWake.Pulse();
            return;
        }

        var (doneWorkId, doneLeaseId) = grant.ActiveLeaseOverride ?? (grant.WorkId, grant.Lease!.LeaseId);
        completionWriter.TryWrite(new AllocationCompletionItem(
            grant.Tenant,
            doneWorkId,
            doneLeaseId,
            outcome));
        state.PumpWake.Pulse();
    }

    internal sealed class PreparedBatchSession : IAsyncDisposable
    {
        private readonly NpgsqlConnection connection;
        private readonly string pool;
        private readonly int recoverySelectionFloor;
        private readonly long recoveryFloorProbeTicks;
        private bool recoveryFloorActive;
        private long nextRecoveryFloorProbeTicks;
        private (string Pool, AllocationLimits Limits)? Capacity { get; init; }
        private int PoolLimit { get; init; }
        private int PerTenantLimit { get; init; }
        private string? ExcludedRecoveryScopePrefix { get; init; }
        private readonly PlannerPinnedCommand grantCommand;
        private readonly NpgsqlParameter<int> grantWantedParam;
        private readonly PlannerPinnedCommand? fastWakeLockCommand;
        private readonly NpgsqlParameter<int>? fastWakeWantedParam;
        private readonly PlannerPinnedCommand? fastWakeFinalizeSucceededCommand;
        private readonly PlannerPinnedCommand? fastWakeFinalizeLeaseCommand;
        private readonly PlannerPinnedCommand completeCommand;
        private readonly CompletionSegmentParameters completeParams;
        private readonly PlannerPinnedCommand inlineCompleteCommand;
        private readonly CompletionSegmentParameters inlineCompleteParams;
        private readonly PlannerPinnedCommand handoffCommand;
        private readonly CompletionSegmentParameters handoffCompletionParams;
        private readonly NpgsqlParameter<int> handoffMaxGrantsParam;
        private readonly NpgsqlParameter<bool> handoffReplaceAcceptedParam;
        private readonly int completionBuffersCapacity;
        private readonly TimeSpan leaseDuration;
        private ReusableCompletionBuffers completionBuffers;

        private PreparedBatchSession(
            NpgsqlConnection connection,
            string pool,
            int recoverySelectionFloor,
            bool initialRecoveryActive,
            PlannerPinnedCommand grantCommand,
            NpgsqlParameter<int> grantWantedParam,
            PlannerPinnedCommand? fastWakeLockCommand,
            NpgsqlParameter<int>? fastWakeWantedParam,
            PlannerPinnedCommand? fastWakeFinalizeSucceededCommand,
            PlannerPinnedCommand? fastWakeFinalizeLeaseCommand,
            PlannerPinnedCommand completeCommand,
            CompletionSegmentParameters completeParams,
            PlannerPinnedCommand inlineCompleteCommand,
            CompletionSegmentParameters inlineCompleteParams,
            PlannerPinnedCommand handoffCommand,
            CompletionSegmentParameters handoffCompletionParams,
            NpgsqlParameter<int> handoffMaxGrantsParam,
            NpgsqlParameter<bool> handoffReplaceAcceptedParam,
            int initialCompletionCapacity,
            TimeSpan leaseDuration)
        {
            this.connection = connection;
            this.pool = pool;
            this.recoverySelectionFloor = Math.Max(0, recoverySelectionFloor);
            this.recoveryFloorProbeTicks = (long)(Math.Clamp(leaseDuration.TotalSeconds * 0.5, 0.05, 5.0) * Stopwatch.Frequency);
            this.recoveryFloorActive = initialRecoveryActive;
            this.nextRecoveryFloorProbeTicks = this.recoverySelectionFloor > 0
                ? Stopwatch.GetTimestamp() + this.recoveryFloorProbeTicks
                : long.MaxValue;
            this.leaseDuration = leaseDuration;
            this.grantCommand = grantCommand;
            this.grantWantedParam = grantWantedParam;
            this.fastWakeLockCommand = fastWakeLockCommand;
            this.fastWakeWantedParam = fastWakeWantedParam;
            this.fastWakeFinalizeSucceededCommand = fastWakeFinalizeSucceededCommand;
            this.fastWakeFinalizeLeaseCommand = fastWakeFinalizeLeaseCommand;
            this.completeCommand = completeCommand;
            this.completeParams = completeParams;
            this.inlineCompleteCommand = inlineCompleteCommand;
            this.inlineCompleteParams = inlineCompleteParams;
            this.handoffCommand = handoffCommand;
            this.handoffCompletionParams = handoffCompletionParams;
            this.handoffMaxGrantsParam = handoffMaxGrantsParam;
            this.handoffReplaceAcceptedParam = handoffReplaceAcceptedParam;
            this.completionBuffersCapacity = Math.Max(16, initialCompletionCapacity);
            this.completionBuffers = new ReusableCompletionBuffers(initialCompletionCapacity);
        }

        public static async Task<PreparedBatchSession> CreateAsync(
            NpgsqlConnection connection,
            string pool,
            AllocationLimits limits,
            RelaxedDispatchTopology? topology,
            TimeSpan leaseDuration,
            int initialCompletionCapacity,
            bool asynchronousGrantCommit,
            CancellationToken cancellationToken = default,
            bool warmPlpgsqlPlans = false,
            int recoverySelectionFloor = 8,
            string? excludedRecoveryScopePrefix = null)
        {
            await using var commands = new SessionCommands<PlannerPinnedCommand>();
            commands.Add(new PlannerPinnedCommand(
                asynchronousGrantCommit ? PostgresAllocator.WithAsynchronousCommit(PostgresAllocator.GrantBatchSql) : PostgresAllocator.GrantBatchSql,
                connection), out var grant);
            grant.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            var grantWanted = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
            grant.Parameters.Add(grantWanted);
            AddConstantPolicyParameters(grant, limits, topology, leaseDuration);

            PlannerPinnedCommand? fastWakeLock = null;
            NpgsqlParameter<int>? fastWakeWanted = null;
            PlannerPinnedCommand? fastWakeSucceeded = null;
            PlannerPinnedCommand? fastWakeLease = null;
            TimeSpan retention = limits.ReceiptRetention ?? TimeSpan.Zero;
            if (limits.FirstInFirstOut &&
                limits.PerTenant >= limits.Pool &&
                limits.FairnessKey is null &&
                limits.MaximumAdmissionWindow is null &&
                topology is null)
            {
                commands.Add(new PlannerPinnedCommand(PostgresAllocator.LockWakeFifoSql, connection, alreadyPinnedInFunction: true), out fastWakeLock);
                fastWakeLock.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
                fastWakeWanted = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
                fastWakeLock.Parameters.Add(fastWakeWanted);
                fastWakeLock.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = limits.Pool });
                fastWakeLock.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = leaseDuration });

                commands.Add(new PlannerPinnedCommand(PostgresAllocator.FinalizeWakeFifoSucceededSql, connection, alreadyPinnedInFunction: true), out fastWakeSucceeded);
                fastWakeSucceeded.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = PgParamBuilder.ArrayType(NpgsqlDbType.Text), TypedValue = [] });
                fastWakeSucceeded.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = PgParamBuilder.ArrayType(NpgsqlDbType.Uuid), TypedValue = [] });
                fastWakeSucceeded.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = PgParamBuilder.ArrayType(NpgsqlDbType.Uuid), TypedValue = [] });
                fastWakeSucceeded.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = PgParamBuilder.ArrayType(NpgsqlDbType.Uuid), TypedValue = [] });
                fastWakeSucceeded.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { NpgsqlDbType = PgParamBuilder.ArrayType(NpgsqlDbType.TimestampTz), TypedValue = [] });
                fastWakeSucceeded.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = PgParamBuilder.ArrayType(NpgsqlDbType.Text), TypedValue = [] });
                fastWakeSucceeded.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = retention });

                commands.Add(new PlannerPinnedCommand(PostgresAllocator.FinalizeWakeFifoLeaseSql, connection), out fastWakeLease);
                fastWakeLease.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = PgParamBuilder.ArrayType(NpgsqlDbType.Text), TypedValue = [] });
                fastWakeLease.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = PgParamBuilder.ArrayType(NpgsqlDbType.Uuid), TypedValue = [] });
                fastWakeLease.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = PgParamBuilder.ArrayType(NpgsqlDbType.Uuid), TypedValue = [] });
                fastWakeLease.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = PgParamBuilder.ArrayType(NpgsqlDbType.Uuid), TypedValue = [] });
                fastWakeLease.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { NpgsqlDbType = PgParamBuilder.ArrayType(NpgsqlDbType.TimestampTz), TypedValue = [] });
                fastWakeLease.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { NpgsqlDbType = PgParamBuilder.ArrayType(NpgsqlDbType.TimestampTz), TypedValue = [] });
                fastWakeLease.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = retention });
            }

            bool hasPermitFence;
            await using (var fenceProbe = new NpgsqlCommand(PostgresAllocator.HasPermitFenceProbeSql, connection))
            {
                hasPermitFence = await fenceProbe.ExecuteScalarAsync(cancellationToken) is true;
            }

            commands.Add(new PlannerPinnedCommand(PostgresAllocator.CompleteBatchSql, connection), out var complete);
            var completeSegments = AddCompletionSegmentParameters(complete);

            commands.Add(new PlannerPinnedCommand(
                hasPermitFence ? PostgresAllocator.CompleteInlineClaimSql : PostgresAllocator.CompleteInlineClaimPre0044Sql,
                connection), out var inlineComplete);
            var inlineCompleteSegments = AddCompletionSegmentParameters(inlineComplete);

            bool isFastFifoHandoff = fastWakeLock is not null;
            commands.Add(new PlannerPinnedCommand(
                isFastFifoHandoff ? PostgresAllocator.HandoffFastFifoSql : PostgresAllocator.HandoffBatchSql,
                connection,
                alreadyPinnedInFunction: isFastFifoHandoff), out var handoff);
            var handoffSegments = AddCompletionSegmentParameters(handoff);
            handoff.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            var handoffMaxGrants = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
            var handoffReplaceOnly = new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = false };
            handoff.Parameters.Add(handoffMaxGrants);
            handoff.Parameters.Add(handoffReplaceOnly);
            if (isFastFifoHandoff)
            {
                handoff.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = limits.Pool });
                handoff.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = retention });
                handoff.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = leaseDuration });
            }
            else
            {
                AddConstantPolicyParameters(handoff, limits, topology, leaseDuration);
            }

            await grant.PrepareAsync(cancellationToken);
            if (fastWakeLock is { } wakeLock && fastWakeSucceeded is { } wakeSucceeded && fastWakeLease is { } wakeLease)
            {
                await wakeLock.PrepareAsync(cancellationToken);
                await wakeSucceeded.PrepareAsync(cancellationToken);
                await wakeLease.PrepareAsync(cancellationToken);
            }

            await complete.PrepareAsync(cancellationToken);
            await inlineComplete.PrepareAsync(cancellationToken);
            await handoff.PrepareAsync(cancellationToken);
            if (warmPlpgsqlPlans)
            {
                await PostgresAllocator.WarmBatchPlpgsqlPlansAsync(connection, cancellationToken);
            }

            bool supportsMixedRecoveryFloor =
                limits.FirstInFirstOut &&
                limits.FairnessKey is null &&
                limits.RelaxedPriority is null &&
                limits.MaximumAdmissionWindow is null &&
                limits.Capacity is null &&
                topology is null;
            int effectiveRecoveryFloor = supportsMixedRecoveryFloor ? Math.Max(0, recoverySelectionFloor) : 0;
            bool initialRecoveryActive = effectiveRecoveryFloor > 0 &&
                await Workflow.Kernel.WorkflowKernel.HasExpiredLeaseCoreAsync(connection, pool, excludedRecoveryScopePrefix, cancellationToken);

            return commands.TransferTo(new PreparedBatchSession(
                connection,
                pool,
                effectiveRecoveryFloor,
                initialRecoveryActive,
                grant,
                grantWanted,
                fastWakeLock,
                fastWakeWanted,
                fastWakeSucceeded,
                fastWakeLease,
                complete,
                completeSegments,
                inlineComplete,
                inlineCompleteSegments,
                handoff,
                handoffSegments,
                handoffMaxGrants,
                handoffReplaceOnly,
                initialCompletionCapacity,
                leaseDuration)
            {
                Capacity = limits.Capacity is null ? null : (pool, limits),
                PoolLimit = limits.Pool,
                PerTenantLimit = limits.PerTenant,
                ExcludedRecoveryScopePrefix = excludedRecoveryScopePrefix,
            });
        }

        public async ValueTask<bool> HasPendingRecoveryWorkAsync(CancellationToken cancellationToken)
        {
            if (this.recoverySelectionFloor <= 0 || this.Capacity is not null)
            {
                return false;
            }

            if (this.recoveryFloorActive)
            {
                return true;
            }

            long now = Stopwatch.GetTimestamp();
            if (now < this.nextRecoveryFloorProbeTicks)
            {
                return false;
            }

            this.nextRecoveryFloorProbeTicks = now + this.recoveryFloorProbeTicks;
            this.recoveryFloorActive = await Workflow.Kernel.WorkflowKernel.HasExpiredLeaseCoreAsync(
                this.connection, this.pool, this.ExcludedRecoveryScopePrefix, cancellationToken);
            return this.recoveryFloorActive;
        }

        public async Task SweepIdleTurnsAsync(string pool, CancellationToken cancellationToken)
        {
            await using var cmd = new NpgsqlCommand(PostgresAllocator.SweepIdleTurnsSql, this.connection);
            cmd.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            await cmd.ExecuteNonQueryAsync(cancellationToken);
        }

        public async Task<WakeClaimOutcome> ExecuteWakeGrantAndCompleteAsync(
            int wanted,
            int maxInlineHandlers,
            Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler,
            List<AllocatedWorkGrant> destination,
            List<AllocationCompletionItem> inlineCompletions,
            ChannelWriter<AllocationCompletionItem> completionWriter,
            PumpState state,
            TrackedLoopOwner observers,
            CancellationToken cancellationToken)
        {
            destination.Clear();
            inlineCompletions.Clear();
            long claimStart = Stopwatch.GetTimestamp();
            await using var tx = await this.connection.BeginTransactionAsync(cancellationToken);
            await this.ClaimWakeGrantsInTransactionAsync(tx, wanted, destination, cancellationToken);

            int claimed = destination.Count;
            if (claimed == 0)
            {
                await FencedCommit.CommitOnceAsync(tx, CancellationToken.None);
                return new WakeClaimOutcome(0, 0, 0, 0);
            }

            var inlineState = new InlineWakeExecutionState(
                claimed,
                maxInlineHandlers,
                Math.Max(maxInlineHandlers, Math.Min(claimed, this.completionBuffersCapacity)),
                claimStart);

            int applied = await this.ExecuteAndCommitInlineWakeBatchAsync(
                tx,
                inlineState,
                handler,
                destination,
                inlineCompletions,
                completionWriter,
                state,
                observers);

            TrimConsumedInlineGrants(destination, inlineState.NextIndex, claimed);
            return new WakeClaimOutcome(claimed, applied, inlineState.AsyncCount, destination.Count);
        }

        private async Task ClaimWakeGrantsInTransactionAsync(
            NpgsqlTransaction tx,
            int wanted,
            List<AllocatedWorkGrant> destination,
            CancellationToken cancellationToken)
        {
            var activeGrantCmd = this.fastWakeLockCommand ?? this.grantCommand;
            var activeWantedParam = this.fastWakeWantedParam ?? this.grantWantedParam;
            activeWantedParam.TypedValue = wanted;
            using var txScope = new PinnedCommandTransactionScope(activeGrantCmd, tx);
            try
            {
                await using var reader = await activeGrantCmd.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    destination.Add(PostgresAllocator.ReadBatchGrantRow(reader, 0, hasLease: true));
                }
            }
            catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.RaiseException)
            {
                throw new InvalidOperationException(exception.MessageText, exception);
            }
        }

        private async Task<int> ExecuteAndCommitInlineWakeBatchAsync(
            NpgsqlTransaction tx,
            InlineWakeExecutionState inlineState,
            Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler,
            List<AllocatedWorkGrant> destination,
            List<AllocationCompletionItem> inlineCompletions,
            ChannelWriter<AllocationCompletionItem> completionWriter,
            PumpState state,
            TrackedLoopOwner observers)
        {
            try
            {
                await RunInlineWakeHandlersLoopAsync(
                    inlineState,
                    handler,
                    destination,
                    inlineCompletions,
                    completionWriter,
                    state,
                    observers);
                int applied = await this.PersistInlineWakeOutcomesAsync(tx, inlineState, destination, inlineCompletions);
                await FencedCommit.CommitOnceAsync(tx, CancellationToken.None);
                inlineState.PublishCommittedAsyncLeases(state);
                return applied;
            }
            catch (Exception)
            {
                inlineState.AbortCommitGate();
                throw;
            }
        }

        private static async Task RunInlineWakeHandlersLoopAsync(
            InlineWakeExecutionState inlineState,
            Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler,
            List<AllocatedWorkGrant> destination,
            List<AllocationCompletionItem> inlineCompletions,
            ChannelWriter<AllocationCompletionItem> completionWriter,
            PumpState state,
            TrackedLoopOwner observers)
        {
            for (; inlineState.NextIndex < inlineState.Claimed && inlineState.NextIndex < inlineState.MaxInlineBatch; inlineState.NextIndex++)
            {
                if (!inlineState.WithinInlineBudget())
                {
                    inlineState.AllSucceededSync = false;
                    break;
                }

                if (!await state.HandlerSlots.WaitAsync(0, CancellationToken.None))
                {
                    inlineState.AllSucceededSync = false;
                    break;
                }

                await DispatchSingleInlineWakeGrantAsync(
                    destination[inlineState.NextIndex],
                    inlineState,
                    handler,
                    inlineCompletions,
                    completionWriter,
                    state,
                    observers);
            }

            if (inlineState.NextIndex < inlineState.Claimed)
            {
                inlineState.AllSucceededSync = false;
            }
        }

        private static async ValueTask DispatchSingleInlineWakeGrantAsync(
            AllocatedWorkGrant grant,
            InlineWakeExecutionState inlineState,
            Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler,
            List<AllocationCompletionItem> inlineCompletions,
            ChannelWriter<AllocationCompletionItem> completionWriter,
            PumpState state,
            TrackedLoopOwner observers)
        {
            ValueTask<AllocationOutcome> vt = InvokeInlineHandlerSafe(handler, grant);
            if (!vt.IsCompleted)
            {
                inlineState.TrackPendingAsyncHandler(grant, vt.AsTask(), completionWriter, state, observers);
                return;
            }

            AllocationOutcome resolved = await AwaitCompletedInlineOutcomeSafeAsync(vt);
            state.HandlerSlots.Release();
            if (resolved.Kind != AllocationOutcomeKind.Succeeded || resolved.Reason is not null)
            {
                inlineState.AllSucceededSync = false;
            }

            if (resolved.Kind == AllocationOutcomeKind.None)
            {
                return;
            }

            inlineCompletions.Add(new AllocationCompletionItem(
                grant.Tenant,
                grant.WorkId,
                grant.Lease!.LeaseId,
                resolved));
        }

        private static ValueTask<AllocationOutcome> InvokeInlineHandlerSafe(
            Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler,
            AllocatedWorkGrant grant)
        {
            try
            {
                return handler(grant, CancellationToken.None);
            }
            catch
            {
                return ValueTask.FromResult(DefaultFailureOutcome);
            }
        }

        private static async ValueTask<AllocationOutcome> AwaitCompletedInlineOutcomeSafeAsync(ValueTask<AllocationOutcome> vt)
        {
            try
            {
                return await vt;
            }
            catch
            {
                return DefaultFailureOutcome;
            }
        }

        private async Task<int> PersistInlineWakeOutcomesAsync(
            NpgsqlTransaction tx,
            InlineWakeExecutionState inlineState,
            List<AllocatedWorkGrant> destination,
            List<AllocationCompletionItem> inlineCompletions)
        {
            bool deferredLockOnly = this.fastWakeLockCommand is not null;
            bool withinLease = Stopwatch.GetElapsedTime(inlineState.ClaimStart) < this.leaseDuration;
            bool canFastFinalizeAll = deferredLockOnly &&
                withinLease &&
                inlineState.AllSucceededSync &&
                inlineState.NextIndex == inlineState.Claimed &&
                inlineCompletions.Count == inlineState.Claimed;
            if (canFastFinalizeAll)
            {
                return await this.ExecuteFastWakeFinalizeSucceededAsync(tx, destination, inlineCompletions);
            }

            if (deferredLockOnly)
            {
                await this.MaterializeLockedFifoLeasesAsync(tx, destination);
            }

            if (inlineCompletions.Count == 0)
            {
                return 0;
            }

            return await this.ExecuteInlineCompleteInTransactionAsync(tx, inlineCompletions);
        }

        private async Task<int> ExecuteFastWakeFinalizeSucceededAsync(
            NpgsqlTransaction tx,
            List<AllocatedWorkGrant> destination,
            List<AllocationCompletionItem> inlineCompletions)
        {
            int claimed = destination.Count;
            var finalizeCmd = this.fastWakeFinalizeSucceededCommand!;
            string[] tenants = new string[claimed];
            Guid[] invocations = new Guid[claimed];
            Guid[] workIds = new Guid[claimed];
            Guid[] leaseIds = new Guid[claimed];
            DateTimeOffset[] admittedAts = new DateTimeOffset[claimed];
            string[] results = new string[claimed];
            for (int i = 0; i < claimed; i++)
            {
                var g = destination[i];
                tenants[i] = g.Tenant;
                invocations[i] = g.InvocationId;
                workIds[i] = g.WorkId;
                leaseIds[i] = g.Lease!.LeaseId;
                admittedAts[i] = g.AdmittedAt;
                results[i] = inlineCompletions[i].Outcome.ResultReference ?? string.Empty;
            }

            ((NpgsqlParameter<string[]>)finalizeCmd.Parameters[0]).TypedValue = tenants;
            ((NpgsqlParameter<Guid[]>)finalizeCmd.Parameters[1]).TypedValue = invocations;
            ((NpgsqlParameter<Guid[]>)finalizeCmd.Parameters[2]).TypedValue = workIds;
            ((NpgsqlParameter<Guid[]>)finalizeCmd.Parameters[3]).TypedValue = leaseIds;
            ((NpgsqlParameter<DateTimeOffset[]>)finalizeCmd.Parameters[4]).TypedValue = admittedAts;
            ((NpgsqlParameter<string[]>)finalizeCmd.Parameters[5]).TypedValue = results;
            using var txScope = new PinnedCommandTransactionScope(finalizeCmd, tx, inlineCompletions);
            return (int)(await finalizeCmd.ExecuteScalarAsync(CancellationToken.None))!;
        }

        private async Task<int> ExecuteInlineCompleteInTransactionAsync(
            NpgsqlTransaction tx,
            List<AllocationCompletionItem> inlineCompletions)
        {
            using var txScope = new PinnedCommandTransactionScope(this.inlineCompleteCommand, tx, inlineCompletions);
            this.completionBuffers.Bind(inlineCompletions, in this.inlineCompleteParams);
            int applied = 0;
            await using var completeReader = await this.inlineCompleteCommand.ExecuteReaderAsync(CancellationToken.None);
            while (await completeReader.ReadAsync(CancellationToken.None))
            {
                applied++;
            }

            return applied;
        }

        private static void TrimConsumedInlineGrants(List<AllocatedWorkGrant> destination, int nextIndex, int claimed)
        {
            if (nextIndex >= claimed)
            {
                destination.Clear();
            }
            else if (nextIndex > 0)
            {
                destination.RemoveRange(0, nextIndex);
            }
        }

        private sealed class InlineWakeExecutionState(
            int claimed,
            int maxInlineHandlers,
            int maxInlineBatch,
            long claimStart)
        {
            private readonly long inlineStart = Stopwatch.GetTimestamp();
            private readonly long inlineTimeBudgetTicks = Math.Max(1L, Stopwatch.Frequency / 2000);
            private TaskCompletionSource<bool>? commitGate;

            public int Claimed { get; } = claimed;

            public int MaxInlineHandlers { get; } = maxInlineHandlers;

            public int MaxInlineBatch { get; } = maxInlineBatch;

            public long ClaimStart { get; } = claimStart;

            public int AsyncCount { get; private set; }

            public bool AllSucceededSync { get; set; } = true;

            public int NextIndex { get; set; }

            public bool WithinInlineBudget() =>
                this.AsyncCount < this.MaxInlineHandlers &&
                (this.NextIndex <= 0 || (Stopwatch.GetTimestamp() - this.inlineStart) < this.inlineTimeBudgetTicks);

            public void TrackPendingAsyncHandler(
                AllocatedWorkGrant grant,
                Task<AllocationOutcome> runningTask,
                ChannelWriter<AllocationCompletionItem> completionWriter,
                PumpState state,
                TrackedLoopOwner observers)
            {
                this.AllSucceededSync = false;
                this.AsyncCount++;
                this.commitGate ??= new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                Interlocked.Increment(ref state.ActiveWorkers);
                observers.TrackPending(ObserveWakeAsyncHandlerAsync(
                    grant,
                    [runningTask],
                    [this.commitGate.Task],
                    completionWriter,
                    state));
            }

            public void PublishCommittedAsyncLeases(PumpState state)
            {
                if (this.AsyncCount <= 0)
                {
                    return;
                }

                Interlocked.Add(ref state.OutstandingLeases, this.AsyncCount);
                this.commitGate!.TrySetResult(true);
            }

            public void AbortCommitGate() => this.commitGate?.TrySetResult(false);
        }

        [MustScopeResource]
        [ResourcePrimitive]
        private readonly struct PinnedCommandTransactionScope : IDisposable
        {
            private readonly PlannerPinnedCommand? command;
            private readonly List<AllocationCompletionItem>? clearOnDispose;

            public PinnedCommandTransactionScope(
                PlannerPinnedCommand command,
                NpgsqlTransaction transaction,
                List<AllocationCompletionItem>? clearOnDispose = null)
            {
                this.command = command;
                this.clearOnDispose = clearOnDispose;
                command.Transaction = transaction;
            }

            public void Dispose()
            {
                if (this.command is not null)
                {
                    this.command.Transaction = null;
                }

                this.clearOnDispose?.Clear();
            }
        }

        private async Task MaterializeLockedFifoLeasesAsync(NpgsqlTransaction tx, List<AllocatedWorkGrant> grants)
        {
            int count = grants.Count;
            string[] tenants = new string[count];
            Guid[] invocations = new Guid[count];
            Guid[] workIds = new Guid[count];
            Guid[] leaseIds = new Guid[count];
            DateTimeOffset[] admittedAts = new DateTimeOffset[count];
            DateTimeOffset[] expiresAts = new DateTimeOffset[count];
            for (int i = 0; i < count; i++)
            {
                var g = grants[i];
                tenants[i] = g.Tenant;
                invocations[i] = g.InvocationId;
                workIds[i] = g.WorkId;
                leaseIds[i] = g.Lease!.LeaseId;
                admittedAts[i] = g.AdmittedAt;
                expiresAts[i] = g.Lease.ExpiresAt;
            }

            var leaseCmd = this.fastWakeFinalizeLeaseCommand!;
            ((NpgsqlParameter<string[]>)leaseCmd.Parameters[0]).TypedValue = tenants;
            ((NpgsqlParameter<Guid[]>)leaseCmd.Parameters[1]).TypedValue = invocations;
            ((NpgsqlParameter<Guid[]>)leaseCmd.Parameters[2]).TypedValue = workIds;
            ((NpgsqlParameter<Guid[]>)leaseCmd.Parameters[3]).TypedValue = leaseIds;
            ((NpgsqlParameter<DateTimeOffset[]>)leaseCmd.Parameters[4]).TypedValue = admittedAts;
            ((NpgsqlParameter<DateTimeOffset[]>)leaseCmd.Parameters[5]).TypedValue = expiresAts;
            using var txScope = new PinnedCommandTransactionScope(leaseCmd, tx);
            await leaseCmd.ExecuteNonQueryAsync(CancellationToken.None);
        }

        public async Task ExecuteGrantAsync(
            int wanted,
            List<AllocatedWorkGrant> destination,
            CancellationToken cancellationToken)
        {
            if (this.Capacity is { } capacity)
            {
                var grants = await new PostgresAllocator().GrantBatchAsync(this.connection, capacity.Pool, wanted,
                    capacity.Limits, this.leaseDuration, cancellationToken);
                destination.AddRange(grants);
                return;
            }

            if (wanted >= 2 && await this.HasPendingRecoveryWorkAsync(cancellationToken))
            {
                int floor = Math.Clamp(this.recoverySelectionFloor, 1, wanted - 1);
                var (totalClaimed, recoveryClaimed) = await Workflow.Kernel.WorkflowKernel.ClaimMixedFloorGrantsCoreAsync(
                    this.connection,
                    this.pool,
                    wanted,
                    floor,
                    this.PoolLimit,
                    this.PerTenantLimit,
                    this.leaseDuration,
                    destination,
                    this.ExcludedRecoveryScopePrefix,
                    cancellationToken);
                this.recoveryFloorActive = recoveryClaimed > 0;
                if (recoveryClaimed == 0)
                {
                    this.nextRecoveryFloorProbeTicks = Stopwatch.GetTimestamp() + this.recoveryFloorProbeTicks;
                }

                if (totalClaimed > 0)
                {
                    return;
                }
            }

            this.grantWantedParam.TypedValue = wanted;
            try
            {
                await using var reader = await this.grantCommand.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    destination.Add(PostgresAllocator.ReadBatchGrantRow(reader, 0, hasLease: true));
                }
            }
            catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.RaiseException)
            {
                throw new InvalidOperationException(exception.MessageText, exception);
            }
        }

        public async Task<int> ExecuteFastOrCompleteAsync(
            IReadOnlyList<AllocationCompletionItem> completions,
            CancellationToken cancellationToken)
        {
            if (this.fastWakeLockCommand is not null && CanUseInlineFastComplete(completions))
            {
                this.completionBuffers.Bind(completions, in this.inlineCompleteParams);
                int fastApplied = 0;
                await using var fastReader = await this.inlineCompleteCommand.ExecuteReaderAsync(cancellationToken);
                while (await fastReader.ReadAsync(cancellationToken))
                {
                    fastApplied++;
                }

                return fastApplied;
            }

            return await this.ExecuteCompleteAsync(completions, cancellationToken);
        }

        private static bool CanUseInlineFastComplete(IReadOnlyList<AllocationCompletionItem> completions)
        {
            for (int i = 0; i < completions.Count; i++)
            {
                var item = completions[i];
                if (item.LeaseId == Guid.Empty)
                {
                    return false;
                }

                var kind = item.Outcome.Kind;
                if (kind is not (AllocationOutcomeKind.Succeeded or AllocationOutcomeKind.Failed or AllocationOutcomeKind.ReviewRequired))
                {
                    return false;
                }

                bool hasResult = !string.IsNullOrEmpty(item.Outcome.ResultReference);
                if ((kind == AllocationOutcomeKind.Succeeded) != hasResult)
                {
                    return false;
                }
            }

            return true;
        }

        public async Task<int> ExecuteCompleteAsync(
            IReadOnlyList<AllocationCompletionItem> completions,
            CancellationToken cancellationToken)
        {
            this.completionBuffers.Bind(completions, in this.completeParams);
            int applied = 0;
            await using var reader = await this.completeCommand.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                applied++;
            }

            return applied;
        }

        public async Task<int> ExecuteHandoffAsync(
            IReadOnlyList<AllocationCompletionItem> completions,
            int maxGrants,
            bool replaceAcceptedOnly,
            List<AllocatedWorkGrant> grantedDestination,
            CancellationToken cancellationToken)
        {
            if (this.Capacity is { } capacity)
            {
                var result = await new PostgresAllocator().HandoffBatchAsync(this.connection, completions, capacity.Pool,
                    maxGrants, capacity.Limits, this.leaseDuration, replaceAcceptedOnly, cancellationToken);
                grantedDestination.AddRange(result.Granted);
                return result.Completed.Count;
            }

            if (this.fastWakeLockCommand is not null &&
                maxGrants > 0 &&
                await this.HasPendingRecoveryWorkAsync(cancellationToken))
            {
                return await this.ExecuteRecoveryFloorHandoffAsync(
                    completions,
                    maxGrants,
                    replaceAcceptedOnly,
                    grantedDestination,
                    cancellationToken);
            }

            this.completionBuffers.Bind(completions, in this.handoffCompletionParams);
            this.handoffMaxGrantsParam.TypedValue = maxGrants;
            this.handoffReplaceAcceptedParam.TypedValue = replaceAcceptedOnly;
            int applied = 0;
            try
            {
                await using var reader = await this.handoffCommand.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    ReadBatchHandoffRow(reader, grantedDestination, ref applied);
                }
            }
            catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.RaiseException)
            {
                throw new InvalidOperationException(exception.MessageText, exception);
            }

            return applied;
        }

        private async Task<int> ExecuteRecoveryFloorHandoffAsync(
            IReadOnlyList<AllocationCompletionItem> completions,
            int maxGrants,
            bool replaceAcceptedOnly,
            List<AllocatedWorkGrant> grantedDestination,
            CancellationToken cancellationToken)
        {
            int completed = await this.ExecuteFastOrCompleteAsync(completions, CancellationToken.None);
            int grantBudget = replaceAcceptedOnly ? Math.Min(maxGrants, completed) : maxGrants;
            if (grantBudget <= 0)
            {
                return completed;
            }

            int beforeCount = grantedDestination.Count;
            await this.ExecuteGrantAsync(grantBudget, grantedDestination, cancellationToken);
            if (grantBudget == 1)
            {
                this.UpdateSingleGrantRecoveryProbe(grantedDestination, beforeCount);
            }

            return completed;
        }

        private void UpdateSingleGrantRecoveryProbe(List<AllocatedWorkGrant> grantedDestination, int beforeCount)
        {
            bool claimedRecovery = ContainsRecoveredGrant(grantedDestination, beforeCount);
            this.recoveryFloorActive = claimedRecovery;
            if (!claimedRecovery)
            {
                this.nextRecoveryFloorProbeTicks = Stopwatch.GetTimestamp() + this.recoveryFloorProbeTicks;
            }
        }

        private static bool ContainsRecoveredGrant(List<AllocatedWorkGrant> grantedDestination, int startIndex)
        {
            for (int i = startIndex; i < grantedDestination.Count; i++)
            {
                if (grantedDestination[i].RecoveredAttempt > 0)
                {
                    return true;
                }
            }

            return false;
        }

        private static void ReadBatchHandoffRow(
            NpgsqlDataReader reader,
            List<AllocatedWorkGrant> grantedDestination,
            ref int applied)
        {
            if (reader.GetBoolean(0))
            {
                applied++;
                return;
            }

            Guid workId = reader.GetGuid(3);
            AllocationLease lease = new(
                workId,
                reader.GetGuid(6),
                new DateTimeOffset(reader.GetDateTime(8), TimeSpan.Zero),
                reader.GetString(7));
            grantedDestination.Add(new AllocatedWorkGrant(
                reader.GetString(1),
                reader.GetGuid(2),
                workId,
                new DateTimeOffset(reader.GetDateTime(5), TimeSpan.Zero),
                lease));
        }

        public async ValueTask DisposeAsync()
        {
            this.completionBuffers.ClearReferences();
            await this.grantCommand.DisposeAsync();
            if (this.fastWakeLockCommand is { } wakeLock)
            {
                await wakeLock.DisposeAsync();
            }

            if (this.fastWakeFinalizeSucceededCommand is { } wakeSucceeded)
            {
                await wakeSucceeded.DisposeAsync();
            }

            if (this.fastWakeFinalizeLeaseCommand is { } wakeLease)
            {
                await wakeLease.DisposeAsync();
            }

            await this.completeCommand.DisposeAsync();
            await this.inlineCompleteCommand.DisposeAsync();
            await this.handoffCommand.DisposeAsync();
        }

        private static void AddConstantPolicyParameters(
            PlannerPinnedCommand command,
            AllocationLimits limits,
            RelaxedDispatchTopology? topology,
            TimeSpan leaseDuration)
        {
            command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = limits.Pool });
            command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = limits.PerTenant });
            command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = limits.FairnessKey?.Concurrency ?? 0 });
            command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = limits.FairnessKey?.Pending ?? 0 });
            command.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = limits.OrderingIdentity });
            command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion });
            command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = topology?.SizingInput ?? 0 });
            command.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = topology?.ExplicitSizing ?? false });
            command.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = topology?.StripeCount ?? 0 });
            command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = limits.ReceiptRetention ?? TimeSpan.Zero });
            if (limits.MaximumAdmissionWindow is { } maxWindow)
            {
                command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = maxWindow });
            }
            else
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = DBNull.Value });
            }

            command.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = true });
            command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = leaseDuration });
        }
    }
}
