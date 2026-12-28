using System.Diagnostics;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading.Channels;

using Bifrost.Concurrency;

using Npgsql;
using NpgsqlTypes;

using Bifrost.Execution;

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
            if (Interlocked.CompareExchange(ref this.directSlotReleasedSignal, created, existing) == existing)
            {
                current = created;
                break;
            }
        }

        if (this.AvailableDirectSlots != 0)
        {
            return;
        }

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(timeout);
        try
        {
            await current.Task.WaitAsync(cts.Token);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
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
        this.handler = (grant, token) => this.operatorQueue ? this.RunOperatorAsync(grant, handler, token)
            : resolved.Drain is null ? handler(grant, token) : this.RunGuardedAsync(grant, handler, resolved.Drain);
        this.options = resolved;
        this.wakeNotifier = resolved.EnableListenNotifyWake && resolved.PollDelay > TimeSpan.Zero
            ? (resolved.WakeNotifier ?? PostgresWakeNotifier.SharedFor(dataSource))
            : null;
        long desiredWindow = (long)resolved.WorkerCount * (1L + resolved.PrefetchPerWorker);
        this.targetWindow = (int)Math.Clamp(limits.Capacity is null ? desiredWindow : resolved.WorkerCount, 1L, limits.Pool);
        this.flushThreshold = Math.Min(resolved.CompletionBatchSize, this.targetWindow);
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

        var registration = cancellationToken.Register(
            static state =>
            {
                var (dispatcher, signal) = ((PostgresWorkDispatcher, TaskCompletionSource<long>))state!;
                lock (dispatcher.completionWaitersGate)
                {
                    dispatcher.completionWaiters?.RemoveAll(waiter => ReferenceEquals(waiter.Signal, signal));
                }
            },
            (this, tcs));
        _ = tcs.Task.ContinueWith(
            static (_, state) => ((CancellationTokenRegistration)state!).Dispose(),
            registration,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        return tcs.Task.WaitAsync(cancellationToken);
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
        if (requestedCount > 0 && this.options.Drain is not { IsAccepting: false })
        {
            var activeRun = Volatile.Read(ref this.activeBatchRun);
            if (activeRun is not null &&
                this.topology is null &&
                this.limits.FairnessKey is null &&
                this.limits.MaximumAdmissionWindow is null &&
                activeRun.TryEnterReservation())
            {
                try
                {
                    while (Volatile.Read(ref activeRun.Accepting) != 0)
                    {
                        int currentOut = Volatile.Read(ref activeRun.State.OutstandingLeases);
                        int windowFree = Math.Max(0, this.targetWindow - currentOut);
                        if (activeRun.State.CompletionBudget is { } cap)
                        {
                            long remainingCap = cap - Interlocked.Read(ref activeRun.State.BudgetClaimed);
                            windowFree = (int)Math.Clamp(remainingCap, 0L, windowFree);
                        }

                        int want = Math.Min(requestedCount, windowFree);
                        if (want <= 0)
                        {
                            break;
                        }

                        if (Interlocked.CompareExchange(ref activeRun.State.OutstandingLeases, currentOut + want, currentOut) == currentOut)
                        {
                            int granted = ReserveCompletionBudget(activeRun.State, want);
                            if (granted < want)
                            {
                                Interlocked.Add(ref activeRun.State.OutstandingLeases, -(want - granted));
                            }

                            if (granted > 0)
                            {
                                runToken = activeRun;
                                return granted;
                            }

                            break;
                        }
                    }
                }
                finally
                {
                    activeRun.ExitReservation();
                }
            }
        }

        runToken = null;
        return 0;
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
        var activeRun = Volatile.Read(ref this.activeBatchRun);
        if (activeRun is not null && this.options.Drain is not { IsAccepting: false } &&
            this.topology is null &&
            activeRun.TryEnterReservation())
        {
            try
            {
                if (Volatile.Read(ref activeRun.Accepting) != 0 &&
                    ReserveCompletionBudget(activeRun.State, 1) == 1)
                {
                    Interlocked.Increment(ref activeRun.State.OutstandingLeases);
                    runToken = activeRun;
                    return true;
                }
            }
            finally
            {
                activeRun.ExitReservation();
            }
        }

        runToken = null;
        return false;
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
        List<TaskCompletionSource<long>>? ready = null;
        lock (this.completionWaitersGate)
        {
            if (this.completionWaiters is { Count: > 0 } waiters)
            {
                for (int i = waiters.Count - 1; i >= 0; i--)
                {
                    if (total >= waiters[i].Target)
                    {
                        (ready ??= []).Add(waiters[i].Signal);
                        waiters.RemoveAt(i);
                    }
                }
            }
        }

        if (ready is not null)
        {
            for (int i = 0; i < ready.Count; i++)
            {
                ready[i].TrySetResult(total);
            }
        }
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
        gate.Parameters.AddWithValue(this.pool);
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
        ArgumentNullException.ThrowIfNull(requests);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pendingLimits.Pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pendingLimits.PerTenant);
        bool anyFirstGrantAfter = false;
        for (int i = 0; i < requests.Count; i++)
        {
            ArgumentNullException.ThrowIfNull(requests[i]);
            if (!string.Equals(requests[i].Pool, this.pool, StringComparison.Ordinal))
            {
                throw new ArgumentException("Every co-located request must target this dispatcher's pool.", nameof(requests));
            }

            if (requests[i].FirstGrantAfter is not null)
            {
                anyFirstGrantAfter = true;
            }
        }

        if (requests.Count == 0)
        {
            return (0, [], null);
        }

        IntentStatus[]? outcomes = trackOutcomes ? new IntentStatus[requests.Count] : null;

        var activeRun = Volatile.Read(ref this.activeBatchRun);
        bool canLeaseDirect = activeRun is not null && this.options.Drain is not { IsAccepting: false } &&
            this.topology is null &&
            this.limits.FairnessKey is null &&
            this.limits.MaximumAdmissionWindow is null;

        int reserved = 0;
        if (canLeaseDirect && activeRun!.TryEnterReservation())
        {
            try
            {
                while (Volatile.Read(ref activeRun.Accepting) != 0)
                {
                    int currentOut = Volatile.Read(ref activeRun.State.OutstandingLeases);
                    int windowFree = Math.Max(0, this.targetWindow - currentOut);
                    if (activeRun.State.CompletionBudget is { } cap)
                    {
                        long remainingCap = cap - Interlocked.Read(ref activeRun.State.BudgetClaimed);
                        windowFree = (int)Math.Clamp(remainingCap, 0L, windowFree);
                    }

                    int want = Math.Min(requests.Count, windowFree);
                    if (want <= 0)
                    {
                        break;
                    }

                    if (Interlocked.CompareExchange(ref activeRun.State.OutstandingLeases, currentOut + want, currentOut) == currentOut)
                    {
                        int granted = ReserveCompletionBudget(activeRun.State, want);
                        if (granted < want)
                        {
                            Interlocked.Add(ref activeRun.State.OutstandingLeases, -(want - granted));
                        }

                        reserved = granted;
                        break;
                    }
                }
            }
            finally
            {
                activeRun.ExitReservation();
            }
        }

        var directGrants = new List<(int RequestIndex, AllocatedWorkGrant Grant)>(reserved);
        HashSet<int>? preLeasedIndices = null;
        int autocommittedGrants = 0;
        bool committed = false;
        bool queuedAnyOverflow = false;
        try
        {
            var allocator = new PostgresAllocator();
            await using var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);

            bool tryAutocommitDirect = !this.operatorQueue && !anyFirstGrantAfter &&
                reserved > 0 &&
                (requests.Count == 1 || (allowBatchAutocommit && reserved >= requests.Count));
            if (tryAutocommitDirect)
            {
                for (int directAttempt = 0; ; ++directAttempt)
                {
                    var autocommitCandidates = new List<DirectLeaseCandidate>(reserved);
                    var autocommitIndices = new List<int>(reserved);
                    for (int i = 0; i < requests.Count && autocommitCandidates.Count < reserved; i++)
                    {
                        var req = requests[i];
                        if (req.FirstGrantAfter is not null)
                        {
                            continue;
                        }

                        autocommitCandidates.Add(new DirectLeaseCandidate(req, Guid.CreateVersion7(), Guid.CreateVersion7()));
                        autocommitIndices.Add(i);
                    }

                    if (autocommitCandidates.Count == 0)
                    {
                        break;
                    }

                    try
                    {
                        var autocommitLeased = await PostgresAllocator.TryRecordAndLeaseDirectBatchAsync(
                            conn,
                            transaction: null,
                            this.pool,
                            pendingLimits,
                            this.limits,
                            this.options.LeaseDuration,
                            autocommitCandidates,
                            cancellationToken);
                        if (autocommitLeased.Count > 0)
                        {
                            if (autocommitLeased.Count < requests.Count)
                            {
                                preLeasedIndices = new HashSet<int>(autocommitLeased.Count);
                            }

                            foreach (var (ord, admittedAt) in autocommitLeased)
                            {
                                int reqIndex = autocommitIndices[ord];
                                preLeasedIndices?.Add(reqIndex);
                                if (outcomes is not null)
                                {
                                    outcomes[reqIndex] = IntentStatus.Recorded;
                                }

                                var candidate = autocommitCandidates[ord];
                                var req = candidate.Request;
                                var lease = new AllocationLease(
                                    candidate.WorkId,
                                    candidate.LeaseId,
                                    admittedAt + this.options.LeaseDuration,
                                    req.Payload);
                                directGrants.Add((reqIndex, new AllocatedWorkGrant(
                                    req.Tenant,
                                    req.InvocationId,
                                    candidate.WorkId,
                                    admittedAt,
                                    lease)));
                            }

                            autocommittedGrants = directGrants.Count;
                            if (autocommitLeased.Count == requests.Count)
                            {
                                committed = true;
                            }
                        }

                        break;
                    }
                    catch (PostgresException exception) when (
                        (exception.SqlState == PostgresErrorCodes.DeadlockDetected ||
                         exception.SqlState == PostgresErrorCodes.SerializationFailure) &&
                        directAttempt < 3)
                    {
                        await Task.Delay(TimeSpan.FromMilliseconds(Random.Shared.Next(1, 6) * (directAttempt + 1)), cancellationToken);
                    }
                }
            }

            if (!committed)
            {
                int preCommittedGrants = directGrants.Count;
                for (int attempt = 0; ; ++attempt)
                {
                    if (directGrants.Count > preCommittedGrants)
                    {
                        directGrants.RemoveRange(preCommittedGrants, directGrants.Count - preCommittedGrants);
                    }

                    committed = false;
                    queuedAnyOverflow = false;
                    if (outcomes is not null && attempt > 0)
                    {
                        for (int i = 0; i < outcomes.Length; i++)
                        {
                            if (preLeasedIndices is null || !preLeasedIndices.Contains(i))
                            {
                                outcomes[i] = default;
                            }
                        }
                    }

                    try
                    {
                        List<DirectLeaseCandidate>? candidates = null;
                        List<int>? candidateRequestIndices = null;
                        if (!tryAutocommitDirect && reserved > 0)
                        {
                            candidates = new List<DirectLeaseCandidate>(reserved);
                            candidateRequestIndices = new List<int>(reserved);
                            for (int i = 0; i < requests.Count && candidates.Count < reserved; i++)
                            {
                                var req = requests[i];
                                if (req.FirstGrantAfter is not null)
                                {
                                    continue;
                                }

                                candidates.Add(new DirectLeaseCandidate(req, Guid.CreateVersion7(), Guid.CreateVersion7()));
                                candidateRequestIndices.Add(i);
                            }
                        }

                        await using var tx = await conn.BeginTransactionAsync(cancellationToken);

                        HashSet<int>? leasedIndices = preLeasedIndices;
                        if (candidates is { Count: > 0 } &&
                            (!this.operatorQueue || await this.OperatorQueueAllowsDirectLeaseAsync(tx, cancellationToken)))
                        {
                            var leasedByOrd = await PostgresAllocator.TryRecordAndLeaseDirectBatchAsync(
                                tx,
                                this.pool,
                                pendingLimits,
                                this.limits,
                                this.options.LeaseDuration,
                                candidates,
                                cancellationToken);
                            if (leasedByOrd.Count > 0)
                            {
                                leasedIndices = new HashSet<int>(leasedByOrd.Count);
                                foreach (var (ord, admittedAt) in leasedByOrd)
                                {
                                    int reqIndex = candidateRequestIndices![ord];
                                    leasedIndices.Add(reqIndex);
                                    if (outcomes is not null)
                                    {
                                        outcomes[reqIndex] = IntentStatus.Recorded;
                                    }

                                    var candidate = candidates[ord];
                                    var req = candidate.Request;
                                    var lease = new AllocationLease(
                                        candidate.WorkId,
                                        candidate.LeaseId,
                                        admittedAt + this.options.LeaseDuration,
                                        req.Payload);
                                    directGrants.Add((reqIndex, new AllocatedWorkGrant(
                                        req.Tenant,
                                        req.InvocationId,
                                        candidate.WorkId,
                                        admittedAt,
                                        lease)));
                                }
                            }
                        }

                        bool anyQueuedPending = false;
                        int overflowCapacity = requests.Count - (leasedIndices?.Count ?? 0);
                        var overflowRequests = new List<AllocationRequest>(overflowCapacity);
                        var overflowIndices = outcomes is not null ? new List<int>(overflowCapacity) : null;
                        for (int i = 0; i < requests.Count; i++)
                        {
                            if (leasedIndices is not null && leasedIndices.Contains(i))
                            {
                                continue;
                            }

                            overflowRequests.Add(requests[i]);
                            overflowIndices?.Add(i);
                        }

                        if (overflowRequests.Count > 0)
                        {
                            bool fastRecorded = this.topology is null &&
                                this.limits.FairnessKey is null &&
                                this.limits.MaximumAdmissionWindow is null &&
                                await PostgresAllocator.TryRecordOverflowPendingBatchAsync(
                                    tx,
                                    this.pool,
                                    pendingLimits,
                                    this.limits,
                                    overflowRequests,
                                    cancellationToken);
                            if (fastRecorded)
                            {
                                anyQueuedPending = true;
                                if (outcomes is not null && overflowIndices is not null)
                                {
                                    for (int i = 0; i < overflowIndices.Count; i++)
                                    {
                                        outcomes[overflowIndices[i]] = IntentStatus.Recorded;
                                    }
                                }
                            }
                            else
                            {
                                for (int i = 0; i < overflowRequests.Count; i++)
                                {
                                    var recorded = await allocator.RecordWorkflowIntentAsync(
                                        tx,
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
                                    }
                                    else if (outcomes is null && recorded != IntentStatus.Duplicate)
                                    {
                                        await tx.RollbackAsync(CancellationToken.None);
                                        throw new InvalidOperationException(
                                            $"Request {i} was not admitted ({recorded}). No request in the batch was committed.");
                                    }
                                }
                            }
                        }

                        if (anyQueuedPending)
                        {
                            queuedAnyOverflow = true;
                            await PostgresWakeNotifier.NotifyInTransactionAsync(tx, this.pool, cancellationToken);
                        }

                        await tx.CommitAsync(cancellationToken);
                        committed = true;
                        break;
                    }
                    catch (PostgresException exception) when (
                        (exception.SqlState == PostgresErrorCodes.DeadlockDetected ||
                         exception.SqlState == PostgresErrorCodes.SerializationFailure) &&
                        attempt < 3)
                    {
                        await Task.Delay(TimeSpan.FromMilliseconds(Random.Shared.Next(1, 6) * (attempt + 1)), cancellationToken);
                    }
                }
            }

            if (queuedAnyOverflow && Interlocked.Exchange(ref this.analyzedFirstOverflow, 1) == 0)
            {
                _ = Task.Run(this.AnalyzeFirstOverflowAsync, CancellationToken.None);
            }
        }
        finally
        {
            if (!committed && directGrants.Count > autocommittedGrants)
            {
                directGrants.RemoveRange(autocommittedGrants, directGrants.Count - autocommittedGrants);
            }

            int unused = reserved - directGrants.Count;
            if (unused > 0 && activeRun is not null)
            {
                RefundCompletionBudget(activeRun.State, unused);
                Interlocked.Add(ref activeRun.State.OutstandingLeases, -unused);
                this.PulseDirectSlotWaiters();
                activeRun.State.PumpWake.Pulse();
            }

            if (!committed && directGrants.Count > 0 && activeRun is not null)
            {
                bool anyDispatchedOnFailure = false;
                for (int i = 0; i < directGrants.Count; i++)
                {
                    anyDispatchedOnFailure |= DispatchDirectGrantToActiveRun(activeRun, directGrants[i].Grant, pulsePump: false);
                }

                if (anyDispatchedOnFailure)
                {
                    activeRun.State.PumpWake.Pulse();
                }
            }
        }

        Action?[]? deferredDispatches = deferLocalDispatchMask is not null ? new Action?[requests.Count] : null;
        int dispatched = 0;
        bool anyImmediateDirect = false;
        if (directGrants.Count > 0 && activeRun is not null)
        {
            for (int i = 0; i < directGrants.Count; i++)
            {
                var (reqIndex, grant) = directGrants[i];
                if (deferLocalDispatchMask is not null &&
                    (uint)reqIndex < (uint)deferLocalDispatchMask.Length &&
                    deferLocalDispatchMask[reqIndex])
                {
                    var capturedRun = activeRun;
                    var capturedGrant = grant;
                    deferredDispatches![reqIndex] = () => _ = DispatchDirectGrantToActiveRun(capturedRun, capturedGrant, pulsePump: true);
                }
                else
                {
                    anyImmediateDirect = true;
                    if (DispatchDirectGrantToActiveRun(activeRun, grant, pulsePump: false))
                    {
                        dispatched++;
                    }
                }
            }

            if (anyImmediateDirect)
            {
                activeRun.State.PumpWake.Pulse();
            }
        }

        if (queuedAnyOverflow)
        {
            bool anyImmediateOverflow = deferLocalDispatchMask is null;
            if (!anyImmediateOverflow)
            {
                for (int i = 0; i < requests.Count; i++)
                {
                    bool isDeferred = (uint)i < (uint)deferLocalDispatchMask!.Length && deferLocalDispatchMask[i];
                    if (!isDeferred && (deferredDispatches![i] is null))
                    {
                        anyImmediateOverflow = true;
                        break;
                    }
                }
            }

            if (anyImmediateOverflow)
            {
                if (activeRun is not null)
                {
                    Interlocked.Exchange(ref activeRun.State.PendingOverflowSeen, 1);
                    activeRun.State.PumpWake.Pulse();
                }

                this.wakeNotifier?.PulseLocal(this.pool);
                if (deferredDispatches is not null && deferLocalDispatchMask is not null)
                {
                    for (int i = 0; i < requests.Count; i++)
                    {
                        if ((uint)i < (uint)deferLocalDispatchMask.Length &&
                            deferLocalDispatchMask[i] &&
                            deferredDispatches[i] is null &&
                            (outcomes is null || outcomes[i] == IntentStatus.Recorded))
                        {
                            deferredDispatches[i] = static () => { };
                        }
                    }
                }
            }
            else if (deferredDispatches is not null && deferLocalDispatchMask is not null)
            {
                int overflowPulsed = 0;
                var capturedRun = activeRun;
                Action pulseOverflowOnce = () =>
                {
                    if (Interlocked.Exchange(ref overflowPulsed, 1) == 0)
                    {
                        if (capturedRun is not null)
                        {
                            Interlocked.Exchange(ref capturedRun.State.PendingOverflowSeen, 1);
                            capturedRun.State.PumpWake.Pulse();
                        }

                        this.wakeNotifier?.PulseLocal(this.pool);
                    }
                };
                for (int i = 0; i < requests.Count; i++)
                {
                    if ((uint)i < (uint)deferLocalDispatchMask.Length &&
                        deferLocalDispatchMask[i] &&
                        deferredDispatches[i] is null &&
                        (outcomes is null || outcomes[i] == IntentStatus.Recorded))
                    {
                        deferredDispatches[i] = pulseOverflowOnce;
                    }
                }
            }
        }

        return (dispatched, outcomes ?? [], deferredDispatches);
    }

    /// <summary>
    /// Refreshes planner statistics once after the first overflow. It runs apart from admission, so a failure
    /// here cannot hold back committed grants or change the admission result.
    /// </summary>
    private async Task AnalyzeFirstOverflowAsync()
    {
        try
        {
            await using var conn = await this.dataSource.OpenConnectionAsync(CancellationToken.None);
            await using var analyzeCmd = new NpgsqlCommand(
                "ANALYZE bifrost_allocation.workflow_pending, bifrost_allocation.intent",
                conn);
            await analyzeCmd.ExecuteNonQueryAsync(CancellationToken.None);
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

        var warmed = this.topology is null
            ? await this.OpenBatchSessionAsync(warmPlpgsqlPlans: true, cancellationToken)
            : await this.OpenShardSessionsAsync(cancellationToken);
        if (warmed is not null && Interlocked.CompareExchange(ref this.warmSessions, warmed, null) is not null)
        {
            await warmed.DisposeAsync();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref this.warmSessions, null) is { } unused)
        {
            await unused.DisposeAsync();
        }
    }

    private async Task<WarmSessions?> OpenBatchSessionAsync(bool warmPlpgsqlPlans, CancellationToken cancellationToken)
    {
        var connection = await this.dataSource.OpenConnectionAsync(cancellationToken);
        try
        {
            var session = await PreparedBatchSession.CreateAsync(
                connection,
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
            return new WarmSessions([connection], session, shardSessions: null);
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    private async Task<WarmSessions?> OpenShardSessionsAsync(CancellationToken cancellationToken)
    {
        int desiredShards = Math.Min(this.options.MaxShardSessions, this.targetWindow);
        var primary = await this.dataSource.OpenConnectionAsync(cancellationToken);
        int actualShards;
        try
        {
            actualShards = await this.EnsurePoolShardsAsync(primary, desiredShards, cancellationToken);
        }
        catch
        {
            await primary.DisposeAsync();
            throw;
        }

        if (actualShards <= 0)
        {
            await primary.DisposeAsync();
            await this.PrewarmEmptyShardPoolConnectionsAsync(desiredShards, cancellationToken);
            return null;
        }

        var connections = new NpgsqlConnection?[actualShards];
        var sessions = new PreparedShardSession?[actualShards];
        connections[0] = primary;
        try
        {
            await this.PrepareShardSessionsAsync(connections, sessions, warmPlpgsqlPlans: true, cancellationToken);
            return new WarmSessions(connections, batchSession: null, sessions);
        }
        catch
        {
            await DisposeShardSessionsAsync(connections, sessions);
            throw;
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

    private async Task PrewarmEmptyShardPoolConnectionsAsync(int desiredShards, CancellationToken cancellationToken)
    {
        var csb = new NpgsqlConnectionStringBuilder(this.dataSource.ConnectionString);
        if (!csb.Pooling)
        {
            return;
        }

        int expectedShards = this.ComputeExpectedShardCount(desiredShards);
        int count = Math.Min(expectedShards, Math.Max(1, csb.MaxPoolSize - 1));
        var connections = new NpgsqlConnection?[count];
        var sessions = new PreparedShardSession?[count];
        try
        {
            var tasks = new Task[count];
            for (int i = 0; i < count; i++)
            {
                int slot = i;
                tasks[i] = Task.Run(
                    async () =>
                    {
                        var conn = await this.dataSource.OpenConnectionAsync(cancellationToken);
                        connections[slot] = conn;
                        await PostgresAllocator.PrepareStatementAsync(
                            conn,
                            PostgresAllocator.EnsurePoolShardsSql,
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
                            ],
                            cancellationToken);
                        sessions[slot] = await PreparedShardSession.CreateAsync(
                            conn,
                            this.pool,
                            slot,
                            this.limits,
                            this.options.LeaseDuration,
                            this.options.CompletionBatchSize,
                            this.options.AsynchronousGrantCommit,
                            cancellationToken,
                            warmPlpgsqlPlans: true,
                            shardCount: expectedShards);
                    },
                    cancellationToken);
            }

            await Task.WhenAll(tasks);
        }
        finally
        {
            await DisposeShardSessionsAsync(connections, sessions);
        }
    }

    private async Task PrepareShardSessionsAsync(
        NpgsqlConnection?[] connections,
        PreparedShardSession?[] sessions,
        bool warmPlpgsqlPlans,
        CancellationToken cancellationToken)
    {
        int shardCount = connections.Length;
        var initTasks = new Task[shardCount];
        for (int s = 0; s < shardCount; s++)
        {
            int shard = s;
            initTasks[s] = Task.Run(
                async () =>
                {
                    if (shard > 0)
                    {
                        connections[shard] = await this.dataSource.OpenConnectionAsync(cancellationToken);
                    }

                    sessions[shard] = await PreparedShardSession.CreateAsync(
                        connections[shard]!,
                        this.pool,
                        shard,
                        this.limits,
                        this.options.LeaseDuration,
                        this.options.CompletionBatchSize,
                        this.options.AsynchronousGrantCommit,
                        cancellationToken,
                        warmPlpgsqlPlans,
                        shardCount);
                },
                cancellationToken);
        }

        await Task.WhenAll(initTasks);
    }

    private static async ValueTask DisposeShardSessionsAsync(NpgsqlConnection?[] connections, PreparedShardSession?[] sessions)
    {
        for (int s = 0; s < connections.Length; s++)
        {
            if (sessions[s] is { } session)
            {
                await session.DisposeAsync();
            }

            if (connections[s] is { } conn)
            {
                await conn.DisposeAsync();
            }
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
        await using (var check = this.dataSource.CreateCommand("SELECT 1 FROM bifrost_allocation.operator_queue WHERE pool=$1"))
        {
            check.Parameters.AddWithValue(this.pool);
            this.operatorQueue = await check.ExecuteScalarAsync(cancellationToken) is not null;
            if (this.operatorQueue) this.options.RequireCommittedLease = true;
        }

        if (this.topology is not null)
        {
            return await this.RunShardedRelaxedCoreAsync(stopWhenDrained, expectedCompletions, cancellationToken);
        }

        await using var wakeScope = !stopWhenDrained && this.wakeNotifier is not null
            ? this.wakeNotifier.AcquireScope()
            : null;
        var warmed = this.TakeWarmSessions() ?? await this.OpenBatchSessionAsync(warmPlpgsqlPlans: false, cancellationToken);
        await using var connection = warmed!.Connections[0]!;
        await using var session = warmed.BatchSession!;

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

        var state = new PumpState(this.options.WorkerCount, expectedCompletions);
        var activeRun = !stopWhenDrained ? new ActiveBatchRun(state, workChannel.Writer, expectedCompletions) : null;
        if (activeRun is not null)
        {
            Interlocked.CompareExchange(ref this.activeBatchRun, activeRun, null);
        }

        var workers = new Task[this.options.WorkerCount];
        for (int i = 0; i < workers.Length; i++)
        {
            workers[i] = this.RunWorkerAsync(workChannel.Reader, completionChannel.Writer, state);
        }

        var pendingCompletions = new List<AllocationCompletionItem>(this.options.CompletionBatchSize);
        var inlineWakeCompletions = new List<AllocationCompletionItem>(this.options.WorkerCount);
        var wakeAsyncTasks = new List<Task>();
        var grantBuffer = new List<AllocatedWorkGrant>(this.targetWindow);
        bool acceptingNewWork = true;
        long? shortProbeWakeEpoch = null;
        long? confirmedEmptyWakeEpoch = null;
        long lastClaimTimestamp = 0L;
        TimeSpan lastClaimGap = TimeSpan.MaxValue;
        int lastClaimedBatchSize = 0;
        bool preferBatchGrantOnWake = false;
        bool sweepsIdleTurns = this.SweepsIdleTurns;
        long nextIdleTurnSweep = Stopwatch.GetTimestamp() + IdleTurnSweepTicks;

        try
        {
            while (true)
            {
                try
                {
                    if (sweepsIdleTurns && Stopwatch.GetTimestamp() >= nextIdleTurnSweep)
                    {
                        nextIdleTurnSweep = Stopwatch.GetTimestamp() + IdleTurnSweepTicks;
                        await session.SweepIdleTurnsAsync(this.pool, CancellationToken.None);
                    }

                    if (!stopWhenDrained && expectedCompletions is null && cancellationToken.IsCancellationRequested)
                    {
                        acceptingNewWork = false;
                    }

                    if (expectedCompletions is { } target && Interlocked.Read(ref state.RunApplied) >= target)
                    {
                        acceptingNewWork = false;
                    }

                    if (!acceptingNewWork && activeRun is not null)
                    {
                        activeRun.CloseReservations();
                    }

                    bool targetCovered = expectedCompletions is { } coverageTarget &&
                        Interlocked.Read(ref state.BudgetClaimed) >= coverageTarget;

                    while (pendingCompletions.Count < this.options.CompletionBatchSize &&
                           completionChannel.Reader.TryRead(out var readyItem))
                    {
                        pendingCompletions.Add(readyItem);
                    }

                    bool liveArrivals = !stopWhenDrained &&
                        acceptingNewWork &&
                        !targetCovered &&
                        lastClaimTimestamp > 0 &&
                        ((lastClaimedBatchSize > 2 && shortProbeWakeEpoch is null) || lastClaimGap <= TimeSpan.FromMilliseconds(4)) &&
                        Stopwatch.GetElapsedTime(lastClaimTimestamp) <= TimeSpan.FromMilliseconds(15);
                    long preCoalesceWakeEpoch = !stopWhenDrained && this.wakeNotifier is not null
                        ? this.wakeNotifier.ReadEpoch(this.pool)
                        : -1L;

                    if (pendingCompletions.Count > 0 && this.ShouldCoalesceMore(pendingCompletions.Count, state, liveArrivals))
                    {
                        await this.CoalesceCompletionsAsync(
                            completionChannel.Reader,
                            pendingCompletions,
                            state,
                            liveArrivals,
                            preCoalesceWakeEpoch,
                            acceptingNewWork ? cancellationToken : CancellationToken.None);
                    }

                    if (pendingCompletions.Count > 0)
                    {
                        long preHandoffWakeEpoch = !stopWhenDrained && this.wakeNotifier is not null
                            ? this.wakeNotifier.ReadEpoch(this.pool)
                            : -1L;
                        int finishedNow = pendingCompletions.Count;
                        int desiredGrants = acceptingNewWork && !targetCovered
                            ? this.ReserveLocalSlots(state, this.options.MaxGrantBatchSize, finishedNow)
                            : 0;

                        grantBuffer.Clear();
                        bool knownNoPending = !stopWhenDrained &&
                            this.wakeNotifier is PostgresWakeNotifier { IsListening: true } &&
                            confirmedEmptyWakeEpoch == preHandoffWakeEpoch;
                        int appliedNow;
                        if (desiredGrants > 0 && !knownNoPending)
                        {
                            try
                            {
                                appliedNow = await session.ExecuteHandoffAsync(
                                    pendingCompletions,
                                    desiredGrants,
                                    replaceAcceptedOnly: false,
                                    grantBuffer,
                                    acceptingNewWork ? cancellationToken : CancellationToken.None);
                            }
                            catch (Exception)
                            {
                                RefundCompletionBudget(state, desiredGrants);
                                Interlocked.Add(ref state.OutstandingLeases, -desiredGrants);
                                throw;
                            }
                        }
                        else
                        {
                            if (desiredGrants > 0)
                            {
                                RefundCompletionBudget(state, desiredGrants);
                                Interlocked.Add(ref state.OutstandingLeases, -desiredGrants);
                                desiredGrants = 0;
                            }

                            appliedNow = await session.ExecuteFastOrCompleteAsync(
                                pendingCompletions,
                                CancellationToken.None);
                        }

                        if (appliedNow > 0)
                        {
                            Interlocked.Add(ref state.RunApplied, appliedNow);
                        }

                        RefundCompletionBudget(state, (desiredGrants - grantBuffer.Count) + (finishedNow - appliedNow));
                        Interlocked.Add(ref state.OutstandingLeases, grantBuffer.Count - desiredGrants - finishedNow);
                        if (appliedNow > 0)
                        {
                            this.RecordCompletions(appliedNow);
                        }

                        if (!stopWhenDrained && this.wakeNotifier is not null && !knownNoPending)
                        {
                            shortProbeWakeEpoch = desiredGrants > 0 && grantBuffer.Count < desiredGrants
                                ? preHandoffWakeEpoch
                                : null;
                            if (desiredGrants > 0 && grantBuffer.Count < desiredGrants && Volatile.Read(ref state.OutstandingLeases) == 0)
                            {
                                confirmedEmptyWakeEpoch = preHandoffWakeEpoch;
                            }
                            else if (desiredGrants > 0 && grantBuffer.Count == desiredGrants && Volatile.Read(ref state.OutstandingLeases) > 0)
                            {
                                confirmedEmptyWakeEpoch = null;
                            }
                        }

                        pendingCompletions.Clear();
                        if (grantBuffer.Count > 0)
                        {
                            long nowTs = Stopwatch.GetTimestamp();
                            lastClaimGap = lastClaimTimestamp > 0 ? Stopwatch.GetElapsedTime(lastClaimTimestamp, nowTs) : TimeSpan.MaxValue;
                            lastClaimTimestamp = nowTs;
                            lastClaimedBatchSize = grantBuffer.Count;
                            Interlocked.Add(ref state.QueuedForWorkers, grantBuffer.Count);
                            foreach (var granted in CollectionsMarshal.AsSpan(grantBuffer))
                            {
                                workChannel.Writer.TryWrite(granted);
                            }
                        }

                        if (grantBuffer.Count == 0 && desiredGrants > 0 && stopWhenDrained && Volatile.Read(ref state.OutstandingLeases) == 0)
                        {
                            break;
                        }

                        continue;
                    }

                    int inFlight = Volatile.Read(ref state.OutstandingLeases);
                    if (!acceptingNewWork)
                    {
                        if (inFlight == 0 && pendingCompletions.Count == 0)
                        {
                            if (completionChannel.Reader.TryRead(out var trailingItem))
                            {
                                pendingCompletions.Add(trailingItem);
                                continue;
                            }

                            break;
                        }

                        long shutdownTicket = state.PumpWake.PrepareWait();
                        if (completionChannel.Reader.TryRead(out var item))
                        {
                            pendingCompletions.Add(item);
                        }
                        else if (Volatile.Read(ref state.OutstandingLeases) > 0)
                        {
                            await state.PumpWake.WaitAsync(shutdownTicket, CancellationToken.None);
                        }

                        continue;
                    }

                    long wakeEpoch = !stopWhenDrained && this.wakeNotifier is not null
                        ? this.wakeNotifier.ReadEpoch(this.pool)
                        : 0L;
                    bool skipRedundantGrant = !stopWhenDrained &&
                        this.wakeNotifier is not null &&
                        shortProbeWakeEpoch == wakeEpoch;
                    bool skippedForBudget = false;
                    if (inFlight < this.targetWindow && !skipRedundantGrant)
                    {
                        int wanted = this.ReserveLocalSlots(state, this.options.MaxGrantBatchSize, finishedNow: 0);
                        if (wanted > 0)
                        {
                            grantBuffer.Clear();
                            bool useMixedRecoveryFloor;
                            try
                            {
                                useMixedRecoveryFloor = this.limits.Capacity is null &&
                                    wanted >= 2 &&
                                    this.options.RecoverySelectionFloor > 0 &&
                                    await session.HasPendingRecoveryWorkAsync(cancellationToken);
                            }
                            catch (Exception)
                            {
                                RefundCompletionBudget(state, wanted);
                                Interlocked.Add(ref state.OutstandingLeases, -wanted);
                                throw;
                            }

                            if (!stopWhenDrained && this.limits.Capacity is null &&
                                !useMixedRecoveryFloor &&
                                inFlight == 0 &&
                                !this.options.RequireCommittedLease &&
                                !this.options.AsynchronousGrantCommit &&
                                !(preferBatchGrantOnWake && liveArrivals))
                            {
                                if (wakeAsyncTasks.Count > 0)
                                {
                                    wakeAsyncTasks.RemoveAll(static t => t.IsCompleted);
                                }

                                WakeClaimOutcome wakeClaim;
                                try
                                {
                                    wakeClaim = await session.ExecuteWakeGrantAndCompleteAsync(
                                        wanted,
                                        this.options.WorkerCount,
                                        this.handler,
                                        grantBuffer,
                                        inlineWakeCompletions,
                                        completionChannel.Writer,
                                        state,
                                        wakeAsyncTasks,
                                        cancellationToken);
                                }
                                catch (Exception)
                                {
                                    RefundCompletionBudget(state, wanted);
                                    Interlocked.Add(ref state.OutstandingLeases, -wanted);
                                    throw;
                                }

                                if (wakeClaim.ClaimedCount > 0)
                                {
                                    long nowTs = Stopwatch.GetTimestamp();
                                    lastClaimGap = lastClaimTimestamp > 0 ? Stopwatch.GetElapsedTime(lastClaimTimestamp, nowTs) : TimeSpan.MaxValue;
                                    lastClaimTimestamp = nowTs;
                                    lastClaimedBatchSize = wakeClaim.ClaimedCount;
                                    preferBatchGrantOnWake = wakeClaim.InlineApplied < wakeClaim.ClaimedCount;
                                }

                                if (wakeClaim.InlineApplied > 0)
                                {
                                    Interlocked.Add(ref state.RunApplied, wakeClaim.InlineApplied);
                                }

                                int retainedBudget = wakeClaim.InlineApplied + wakeClaim.AsyncInFlight + wakeClaim.QueuedToWorkers;
                                RefundCompletionBudget(state, wanted - retainedBudget);
                                Interlocked.Add(ref state.OutstandingLeases, wakeClaim.QueuedToWorkers - wanted);
                                if (this.wakeNotifier is not null)
                                {
                                    shortProbeWakeEpoch = wakeClaim.ClaimedCount < wanted ? wakeEpoch : null;
                                    if (wakeClaim.ClaimedCount < wanted && Volatile.Read(ref state.OutstandingLeases) == 0)
                                    {
                                        confirmedEmptyWakeEpoch = wakeEpoch;
                                    }
                                    else if (wakeClaim.ClaimedCount == wanted && Volatile.Read(ref state.OutstandingLeases) > 0)
                                    {
                                        confirmedEmptyWakeEpoch = null;
                                    }
                                }

                                if (wakeClaim.InlineApplied > 0)
                                {
                                    this.RecordCompletions(wakeClaim.InlineApplied);
                                }

                                if (wakeClaim.QueuedToWorkers > 0)
                                {
                                    Interlocked.Add(ref state.QueuedForWorkers, wakeClaim.QueuedToWorkers);
                                    foreach (var granted in CollectionsMarshal.AsSpan(grantBuffer))
                                    {
                                        workChannel.Writer.TryWrite(granted);
                                    }
                                }

                                if (wakeClaim.InlineApplied > 0 || wakeClaim.ClaimedCount == wanted)
                                {
                                    continue;
                                }
                            }
                            else
                            {
                                int grantedCount = 0;
                                try
                                {
                                    await session.ExecuteGrantAsync(wanted, grantBuffer, cancellationToken);
                                    grantedCount = grantBuffer.Count;
                                }
                                finally
                                {
                                    RefundCompletionBudget(state, wanted - grantedCount);
                                    Interlocked.Add(ref state.OutstandingLeases, grantedCount - wanted);
                                }

                                if (!stopWhenDrained && this.wakeNotifier is not null)
                                {
                                    shortProbeWakeEpoch = grantedCount < wanted ? wakeEpoch : null;
                                    if (grantedCount < wanted && Volatile.Read(ref state.OutstandingLeases) == 0)
                                    {
                                        confirmedEmptyWakeEpoch = wakeEpoch;
                                    }
                                    else if (grantedCount == wanted && Volatile.Read(ref state.OutstandingLeases) > 0)
                                    {
                                        confirmedEmptyWakeEpoch = null;
                                    }
                                }

                                if (grantedCount > 0)
                                {
                                    long nowTs = Stopwatch.GetTimestamp();
                                    lastClaimGap = lastClaimTimestamp > 0 ? Stopwatch.GetElapsedTime(lastClaimTimestamp, nowTs) : TimeSpan.MaxValue;
                                    lastClaimTimestamp = nowTs;
                                    lastClaimedBatchSize = grantedCount;
                                    Interlocked.Add(ref state.QueuedForWorkers, grantedCount);
                                    foreach (var granted in CollectionsMarshal.AsSpan(grantBuffer))
                                    {
                                        workChannel.Writer.TryWrite(granted);
                                    }

                                    if (grantedCount == wanted)
                                    {
                                        continue;
                                    }
                                }

                                if (stopWhenDrained && Volatile.Read(ref state.OutstandingLeases) == 0)
                                {
                                    break;
                                }
                            }
                        }
                        else
                        {
                            skippedForBudget = true;
                        }
                    }

                    if (Volatile.Read(ref state.OutstandingLeases) > 0)
                    {
                        long pumpTicket = state.PumpWake.PrepareWait();
                        if (completionChannel.Reader.TryRead(out var readyCompletion))
                        {
                            pendingCompletions.Add(readyCompletion);
                        }
                        else if (skippedForBudget &&
                                 expectedCompletions is { } waitTarget &&
                                 Interlocked.Read(ref state.BudgetClaimed) < waitTarget)
                        {
                            continue;
                        }
                        else if (Volatile.Read(ref state.OutstandingLeases) == 0)
                        {
                            await Task.Yield();
                        }
                        else if (!stopWhenDrained && this.wakeNotifier is { } liveNotifier)
                        {
                            bool wakeTimedOut = await this.WaitForShardPumpOrWakeAsync(
                                state.PumpWake,
                                pumpTicket,
                                liveNotifier,
                                wakeEpoch,
                                cancellationToken);
                            if (wakeTimedOut)
                            {
                                shortProbeWakeEpoch = null;
                                confirmedEmptyWakeEpoch = null;
                            }
                        }
                        else
                        {
                            await state.PumpWake.WaitAsync(pumpTicket, cancellationToken);
                        }
                    }
                    else if (this.options.PollDelay > TimeSpan.Zero)
                    {
                        if (!stopWhenDrained && this.wakeNotifier is { } notifier)
                        {
                            long pumpTicket = state.PumpWake.PrepareWait();
                            if (Volatile.Read(ref state.OutstandingLeases) > 0 ||
                                completionChannel.Reader.TryPeek(out _) ||
                                (skippedForBudget && expectedCompletions is { } idleWaitTarget && Interlocked.Read(ref state.BudgetClaimed) < idleWaitTarget))
                            {
                                continue;
                            }

                            bool wakeTimedOut = await this.WaitForShardPumpOrWakeAsync(
                                state.PumpWake,
                                pumpTicket,
                                notifier,
                                wakeEpoch,
                                cancellationToken);
                            if (wakeTimedOut)
                            {
                                shortProbeWakeEpoch = null;
                                confirmedEmptyWakeEpoch = null;
                            }
                        }
                        else
                        {
                            await Task.Delay(this.options.PollDelay, cancellationToken);
                        }
                    }
                    else
                    {
                        await Task.Yield();
                    }
                }
                catch (OperationCanceledException) when (!stopWhenDrained && expectedCompletions is null && cancellationToken.IsCancellationRequested)
                {
                    acceptingNewWork = false;
                    activeRun?.CloseReservations();
                    continue;
                }
            }
        }
        finally
        {
            if (activeRun is not null)
            {
                activeRun.CloseReservations();
                Interlocked.CompareExchange(ref this.activeBatchRun, null, activeRun);
            }

            workChannel.Writer.TryComplete();
            await Task.WhenAll(workers);
            if (wakeAsyncTasks.Count > 0)
            {
                await Task.WhenAll(wakeAsyncTasks);
            }

            while (completionChannel.Reader.TryRead(out var leftover))
            {
                pendingCompletions.Add(leftover);
                if (pendingCompletions.Count == this.options.CompletionBatchSize)
                {
                    int flushed = await session.ExecuteCompleteAsync(pendingCompletions, CancellationToken.None);
                    if (flushed > 0)
                    {
                        Interlocked.Add(ref state.RunApplied, flushed);
                        this.RecordCompletions(flushed);
                    }

                    pendingCompletions.Clear();
                }
            }

            if (pendingCompletions.Count > 0)
            {
                int flushed = await session.ExecuteCompleteAsync(pendingCompletions, CancellationToken.None);
                if (flushed > 0)
                {
                    Interlocked.Add(ref state.RunApplied, flushed);
                    this.RecordCompletions(flushed);
                }
            }
        }

        return Interlocked.Read(ref state.RunApplied);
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
                int granted = ReserveCompletionBudget(state, want);
                if (granted < want)
                {
                    Interlocked.Add(ref state.OutstandingLeases, -(want - granted));
                }

                return granted;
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

    private async ValueTask CoalesceCompletionsAsync(
        ChannelReader<AllocationCompletionItem> reader,
        List<AllocationCompletionItem> buffer,
        PumpState state,
        bool liveArrivals,
        long observedWakeEpoch,
        CancellationToken cancellationToken)
    {
        if (this.options.PrefetchPerWorker == 0)
        {
            long strictStart = Stopwatch.GetTimestamp();
            for (int spin = 0; spin < 3 && this.ShouldCoalesceMore(buffer.Count, state, liveArrivals: false); spin++)
            {
                await Task.Yield();
                while (buffer.Count < this.options.CompletionBatchSize && reader.TryRead(out var item))
                {
                    buffer.Add(item);
                }
            }

            if (this.options.CompletionFlushInterval > TimeSpan.Zero)
            {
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

                    using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                    waitCts.CancelAfter(remaining);
                    try
                    {
                        if (!await reader.WaitToReadAsync(waitCts.Token))
                        {
                            break;
                        }
                    }
                    catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                    {
                        break;
                    }

                    while (buffer.Count < this.options.CompletionBatchSize && reader.TryRead(out var item))
                    {
                        buffer.Add(item);
                    }
                }
            }

            return;
        }

        TimeSpan liveCap = TimeSpan.FromTicks(Math.Min(TimeSpan.FromMicroseconds(1500).Ticks, this.options.CompletionFlushInterval.Ticks));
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
                if (this.wakeNotifier is null || observedWakeEpoch < 0)
                {
                    break;
                }

                if (this.wakeNotifier.ReadEpoch(this.pool) != observedWakeEpoch)
                {
                    break;
                }

                await this.wakeNotifier.WaitForWakeAsync(this.pool, observedWakeEpoch, remaining, cancellationToken);
                while (buffer.Count < this.options.CompletionBatchSize && reader.TryRead(out var trailingAfterWake))
                {
                    buffer.Add(trailingAfterWake);
                }

                break;
            }

            if (Volatile.Read(ref state.QueuedForWorkers) >= this.options.WorkerCount || yieldSpins >= 2)
            {
                using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                waitCts.CancelAfter(remaining);
                try
                {
                    if (!await reader.WaitToReadAsync(waitCts.Token))
                    {
                        break;
                    }
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    break;
                }
            }
            else
            {
                yieldSpins++;
                await Task.Yield();
            }

            while (buffer.Count < this.options.CompletionBatchSize && reader.TryRead(out var item))
            {
                buffer.Add(item);
            }
        }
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
                await state.HandlerSlots.WaitAsync(CancellationToken.None);
                Interlocked.Decrement(ref state.QueuedForWorkers);
                Interlocked.Increment(ref state.ActiveWorkers);
                AllocationOutcome outcome;
                try
                {
                    outcome = await this.handler(grant, CancellationToken.None);
                }
                catch
                {
                    outcome = DefaultFailureOutcome;
                }
                finally
                {
                    Interlocked.Decrement(ref state.ActiveWorkers);
                    state.HandlerSlots.Release();
                }

                if (grant.CompletedInline)
                {
                    continue;
                }

                if (outcome.Kind == AllocationOutcomeKind.None)
                {
                    RefundCompletionBudget(state, 1);
                    Interlocked.Decrement(ref state.OutstandingLeases);
                    state.PumpWake.Pulse();
                    continue;
                }

                var (doneWorkId, doneLeaseId) = grant.ActiveLeaseOverride ?? (grant.WorkId, grant.Lease!.LeaseId);
                completionWriter.TryWrite(new AllocationCompletionItem(
                    grant.Tenant,
                    doneWorkId,
                    doneLeaseId,
                    outcome));
                state.PumpWake.Pulse();
            }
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
        NpgsqlConnection?[] connections;
        PreparedShardSession?[] sessions;
        int actualShards;
        if (this.TakeWarmSessions() is { ShardSessions: { } warmShardSessions } warmedShards)
        {
            connections = warmedShards.Connections;
            sessions = warmShardSessions;
            actualShards = sessions.Length;
        }
        else
        {
            var primaryConnection = await this.dataSource.OpenConnectionAsync(cancellationToken);
            int desiredShards = Math.Min(this.options.MaxShardSessions, this.targetWindow);
            actualShards = 0;
            try
            {
                while (true)
                {
                    long wakeEpoch = !stopWhenDrained && this.wakeNotifier is not null
                        ? this.wakeNotifier.ReadEpoch(this.pool)
                        : 0L;
                    actualShards = await this.EnsurePoolShardsAsync(primaryConnection, desiredShards, cancellationToken);
                    if (actualShards > 0)
                    {
                        break;
                    }

                    if (stopWhenDrained)
                    {
                        await primaryConnection.DisposeAsync();
                        return 0L;
                    }

                    if (this.options.PollDelay > TimeSpan.Zero)
                    {
                        if (this.wakeNotifier is { } notifier)
                        {
                            await notifier.WaitForWakeAsync(this.pool, wakeEpoch, this.GetEffectiveWakeDelay(notifier), cancellationToken);
                        }
                        else
                        {
                            await Task.Delay(this.options.PollDelay, cancellationToken);
                        }
                    }
                    else
                    {
                        await Task.Yield();
                    }
                }
            }
            catch (OperationCanceledException) when (!stopWhenDrained && expectedCompletions is null && cancellationToken.IsCancellationRequested)
            {
                await primaryConnection.DisposeAsync();
                return 0L;
            }
            catch
            {
                await primaryConnection.DisposeAsync();
                throw;
            }

            connections = new NpgsqlConnection?[actualShards];
            sessions = new PreparedShardSession?[actualShards];
            connections[0] = primaryConnection;
        }

        try
        {
            if (sessions[0] is null)
            {
                await this.PrepareShardSessionsAsync(connections, sessions, warmPlpgsqlPlans: false, cancellationToken);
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

            var state = new ShardedPumpState(actualShards, this.options.WorkerCount)
            {
                Collapsed = this.CanCollapseLowDepth(stopWhenDrained, actualShards) ? 1 : 0,
            };
            var workers = new Task[this.options.WorkerCount];
            for (int w = 0; w < workers.Length; w++)
            {
                workers[w] = this.RunShardedWorkerAsync(w, workQueue, slotTable, completionChannels, state);
            }

            var pumps = new Task[actualShards];
            for (int s = 0; s < actualShards; s++)
            {
                int shardWindow = (this.targetWindow / actualShards) + (s < (this.targetWindow % actualShards) ? 1 : 0);
                int shardBatchCap = Math.Max(1, (this.options.CompletionBatchSize + actualShards - 1) / actualShards);
                int shardFlush = Math.Max(1, Math.Min(shardBatchCap, shardWindow));
                pumps[s] = RunMonitoredPumpAsync(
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

            async Task RunMonitoredPumpAsync(
                int idx, int shardCount, int sw, int sf, PreparedShardSession sess,
                ConcurrentPriorityQueue<int, long> wq,
                ShardedWorkSlotTable slots,
                ChannelReader<AllocationCompletionItem> cr,
                ShardedPumpState st, bool swd, long? ec, CancellationToken cancellationToken)
            {
                try
                {
                    await this.RunShardPumpAsync(idx, shardCount, sw, sf, sess, wq, slots, cr, st, swd, ec, cancellationToken);
                }
                catch
                {
                    Volatile.Write(ref st.Faulted, 1);
                    Volatile.Write(ref st.DrainedStop, 1);
                    st.PulsePumps();
                    throw;
                }
            }

            try
            {
                await Task.WhenAll(pumps);
            }
            finally
            {
                Volatile.Write(ref state.WorkersStop, 1);
                state.PulseWorkers();
                await Task.WhenAll(workers);

                var leftoverBuffer = new List<AllocationCompletionItem>(this.options.CompletionBatchSize);
                for (int s = 0; s < actualShards; s++)
                {
                    leftoverBuffer.Clear();
                    while (completionChannels[s].Reader.TryRead(out var item))
                    {
                        leftoverBuffer.Add(item);
                        if (leftoverBuffer.Count == this.options.CompletionBatchSize)
                        {
                            int flushed = await sessions[s]!.ExecuteCompleteAsync(leftoverBuffer, CancellationToken.None);
                            if (flushed > 0)
                            {
                                Interlocked.Add(ref state.RunApplied, flushed);
                                this.RecordCompletions(flushed);
                            }

                            leftoverBuffer.Clear();
                        }
                    }

                    if (leftoverBuffer.Count > 0)
                    {
                        int flushed = await sessions[s]!.ExecuteCompleteAsync(leftoverBuffer, CancellationToken.None);
                        if (flushed > 0)
                        {
                            Interlocked.Add(ref state.RunApplied, flushed);
                            this.RecordCompletions(flushed);
                        }
                    }
                }
            }

            return Interlocked.Read(ref state.RunApplied);
        }
        finally
        {
            for (int s = 0; s < actualShards; s++)
            {
                if (sessions[s] is { } session)
                {
                    await session.DisposeAsync();
                }

                if (connections[s] is { } conn)
                {
                    await conn.DisposeAsync();
                }
            }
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
        var pendingCompletions = new List<AllocationCompletionItem>(this.options.CompletionBatchSize);
        var grantBuffer = new List<ShardedWorkItem>(shardWindow);
        var pumpSession = workQueue.CreateSession();
        var enqueueBatch = new (int Element, long Priority)[Math.Max(1, Math.Max(shardWindow, this.options.MaxGrantBatchSize))];
        int grantCap = this.options.MaxGrantBatchSize;
        int lowDepthYield = Math.Max(1, Math.Min(shardWindow / 4, grantCap / 2));
        int expandYield = Math.Min(grantCap, shardWindow);
        bool collapseOwner = shardIndex == 0 && this.CanCollapseLowDepth(stopWhenDrained, state.PumpWakes.Length);
        bool sessionCollapsed = false;
        bool acceptingNewWork = true;
        int lowDepthThreshold = 4;

        long shortProbeEpoch = -1L;
        long shortProbeWakeEpoch = -1L;
        bool forceFallbackProbe = false;
        bool sweepsIdleTurns = shardIndex == 0 && this.SweepsIdleTurns;
        long nextIdleTurnSweep = Stopwatch.GetTimestamp() + IdleTurnSweepTicks;

        while (true)
        {
            if (sweepsIdleTurns && Stopwatch.GetTimestamp() >= nextIdleTurnSweep)
            {
                nextIdleTurnSweep = Stopwatch.GetTimestamp() + IdleTurnSweepTicks;
                await session.SweepIdleTurnsAsync(this.pool, CancellationToken.None);
            }

            if (Volatile.Read(ref state.Faulted) != 0)
            {
                break;
            }

            if ((!stopWhenDrained && expectedCompletions is null && cancellationToken.IsCancellationRequested) ||
                Volatile.Read(ref state.DrainedStop) != 0 ||
                (expectedCompletions is { } target && Volatile.Read(ref state.RunApplied) >= target))
            {
                acceptingNewWork = false;
            }

            bool targetCovered = expectedCompletions is { } coverageTarget &&
                Interlocked.Read(ref state.BudgetClaimed) >= coverageTarget;

            while (pendingCompletions.Count < this.options.CompletionBatchSize &&
                   completionReader.TryRead(out var readyItem))
            {
                pendingCompletions.Add(readyItem);
            }

            if (pendingCompletions.Count > 0 &&
                this.ShouldCoalesceShardMore(pendingCompletions.Count, shardIndex, shardFlushThreshold, stopWhenDrained, lowDepthThreshold, state))
            {
                try
                {
                    await this.CoalesceShardCompletionsAsync(
                        completionReader,
                        pendingCompletions,
                        shardIndex,
                        shardFlushThreshold,
                        stopWhenDrained,
                        lowDepthThreshold,
                        state,
                        acceptingNewWork ? cancellationToken : CancellationToken.None);
                }
                catch (OperationCanceledException) when (!stopWhenDrained && expectedCompletions is null && cancellationToken.IsCancellationRequested)
                {
                    acceptingNewWork = false;
                }
            }

            if (pendingCompletions.Count > 0)
            {
                forceFallbackProbe = false;
                long preHandoffWakeEpoch = !stopWhenDrained && this.wakeNotifier is not null
                    ? this.wakeNotifier.ReadEpoch(this.pool)
                    : -1L;
                int shardOpen = Volatile.Read(ref state.ShardOutstanding[shardIndex]);
                int finishedNow = pendingCompletions.Count;
                int openAfterComplete = Math.Max(0, shardOpen - finishedNow);
                bool completingOnly = shardIndex != 0 && Volatile.Read(ref state.Collapsed) != 0;
                int desiredGrants = acceptingNewWork && !targetCovered && !completingOnly
                    ? Math.Min(this.options.MaxGrantBatchSize, Math.Max(0, shardWindow - openAfterComplete))
                    : 0;
                int reservedBudget = desiredGrants > 0
                    ? ReserveGrantBudget(state, expectedCompletions, desiredGrants)
                    : 0;

                grantBuffer.Clear();
                if (collapseOwner && (Volatile.Read(ref state.Collapsed) != 0) != sessionCollapsed)
                {
                    sessionCollapsed = !sessionCollapsed;
                    await session.SetCollapsedAsync(sessionCollapsed, CancellationToken.None);
                }

                int appliedNow;
                Interlocked.Increment(ref state.ActiveGrantCalls);
                try
                {
                    if (reservedBudget > 0)
                    {
                        try
                        {
                            appliedNow = await session.ExecuteHandoffAsync(
                                pendingCompletions,
                                reservedBudget,
                                grantBuffer,
                                acceptingNewWork ? cancellationToken : CancellationToken.None);
                        }
                        catch (OperationCanceledException) when (!stopWhenDrained && expectedCompletions is null && cancellationToken.IsCancellationRequested)
                        {
                            acceptingNewWork = false;
                            appliedNow = await session.ExecuteCompleteAsync(pendingCompletions, CancellationToken.None);
                            reservedBudget = 0;
                        }
                    }
                    else
                    {
                        appliedNow = await session.ExecuteCompleteAsync(pendingCompletions, CancellationToken.None);
                    }
                }
                finally
                {
                    Interlocked.Decrement(ref state.ActiveGrantCalls);
                }

                if (appliedNow > 0)
                {
                    Interlocked.Add(ref state.RunApplied, appliedNow);
                }

                int handoffRefund = Math.Max(0, reservedBudget - grantBuffer.Count) + Math.Max(0, finishedNow - appliedNow);
                if (handoffRefund > 0 && expectedCompletions is { } handoffBudgetTarget)
                {
                    long postRefund = Interlocked.Add(ref state.BudgetClaimed, -handoffRefund);
                    if (postRefund < handoffBudgetTarget)
                    {
                        state.PulseOtherPumps(shardIndex);
                    }
                }

                Interlocked.Add(ref state.ShardOutstanding[shardIndex], -finishedNow);
                var handoffGranted = CollectionsMarshal.AsSpan(grantBuffer);
                for (int i = 0; i < handoffGranted.Length; i++)
                {
                    Interlocked.Increment(ref state.ShardOutstanding[handoffGranted[i].AssignedShard]);
                }

                bool exhaustedHandoff = reservedBudget > 0 && handoffGranted.Length < reservedBudget;
                ObserveYield(reservedBudget, handoffGranted.Length, Volatile.Read(ref state.ShardOutstanding[shardIndex]));

                long epochAfterHandoff = Interlocked.Increment(ref state.ActivityEpoch);
                int remainingTotal = Interlocked.Add(ref state.TotalOutstandingLeases, handoffGranted.Length - finishedNow);
                if (appliedNow > 0)
                {
                    this.RecordCompletions(appliedNow);
                }

                bool lowDepthCrossStripeEligible = !stopWhenDrained &&
                    actualShards > 1 &&
                    remainingTotal < lowDepthThreshold &&
                    (this.wakeNotifier is null || preHandoffWakeEpoch != shortProbeWakeEpoch);
                shortProbeEpoch = exhaustedHandoff && !lowDepthCrossStripeEligible ? epochAfterHandoff : -1L;
                shortProbeWakeEpoch = !stopWhenDrained && exhaustedHandoff && !lowDepthCrossStripeEligible && this.wakeNotifier is not null
                    ? preHandoffWakeEpoch
                    : -1L;
                if (!stopWhenDrained &&
                    actualShards == 1 &&
                    reservedBudget > 0 &&
                    handoffGranted.Length == 0 &&
                    remainingTotal == 0 &&
                    Volatile.Read(ref state.ActiveGrantCalls) == 0)
                {
                    Volatile.Write(ref state.PoolExhaustedWakeEpoch, preHandoffWakeEpoch);
                    Volatile.Write(ref state.PoolExhaustedActivityEpoch, epochAfterHandoff);
                }

                bool checkQuietEnd = stopWhenDrained &&
                    Volatile.Read(ref state.DrainedStop) == 0 &&
                    exhaustedHandoff &&
                    appliedNow == finishedNow &&
                    remainingTotal == 0;
                pendingCompletions.Clear();
                if (handoffGranted.Length > 0)
                {
                    PublishGrantedBatch(shardIndex, handoffGranted, slotTable, ref pumpSession, ref enqueueBatch);
                    Interlocked.Add(ref state.QueuedForWorkers, handoffGranted.Length);
                    state.PulseWorkers(handoffGranted.Length);
                }

                if (remainingTotal == 0 || lowDepthCrossStripeEligible)
                {
                    state.PulseOtherPumps(shardIndex);
                }
                else if (appliedNow > 0 && (reservedBudget == 0 || handoffGranted.Length > 0))
                {
                    state.PulseOtherPumps(shardIndex);
                }

                if (checkQuietEnd && await this.TryEndQuietDrainAsync(session, state))
                {
                    state.PulsePumps();
                }

                continue;
            }

            if (!acceptingNewWork || targetCovered)
            {
                if (!acceptingNewWork &&
                    Volatile.Read(ref state.ShardOutstanding[shardIndex]) == 0 &&
                    Volatile.Read(ref state.TotalOutstandingLeases) == 0)
                {
                    state.PulsePumps();
                    break;
                }

                long pumpTicket = state.PumpWakes[shardIndex].PrepareWait();
                if (completionReader.TryRead(out var immediate))
                {
                    pendingCompletions.Add(immediate);
                    continue;
                }

                if (acceptingNewWork &&
                    expectedCompletions is { } uncoveredTarget &&
                    Interlocked.Read(ref state.BudgetClaimed) < uncoveredTarget)
                {
                    continue;
                }

                if (Volatile.Read(ref state.Faulted) != 0 ||
                    (!acceptingNewWork &&
                     Volatile.Read(ref state.ShardOutstanding[shardIndex]) == 0 &&
                     Volatile.Read(ref state.TotalOutstandingLeases) == 0))
                {
                    break;
                }

                var waitToken = acceptingNewWork ? cancellationToken : CancellationToken.None;
                await state.PumpWakes[shardIndex].WaitAsync(pumpTicket, waitToken);
                if (acceptingNewWork)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                }

                continue;
            }

            long wakeEpoch = !stopWhenDrained && this.wakeNotifier is not null
                ? this.wakeNotifier.ReadEpoch(this.pool)
                : 0L;
            long currentActivityEpoch = Interlocked.Read(ref state.ActivityEpoch);
            int currentShardOpen = Volatile.Read(ref state.ShardOutstanding[shardIndex]);
            int currentTotalOpen = Volatile.Read(ref state.TotalOutstandingLeases);
            bool sameShortWake = stopWhenDrained ||
                (this.wakeNotifier is null ? !forceFallbackProbe : (!forceFallbackProbe && wakeEpoch == shortProbeWakeEpoch));
            bool poolExhaustedAtEpoch = !stopWhenDrained &&
                !forceFallbackProbe &&
                Volatile.Read(ref state.PoolExhaustedActivityEpoch) == currentActivityEpoch &&
                (this.wakeNotifier is null || Volatile.Read(ref state.PoolExhaustedWakeEpoch) == wakeEpoch);
            bool repeatsShortProbe = (shortProbeEpoch >= 0 &&
                currentActivityEpoch == shortProbeEpoch &&
                sameShortWake &&
                (currentTotalOpen > 0 || !stopWhenDrained)) ||
                poolExhaustedAtEpoch;
            bool parked = shardIndex != 0 && Volatile.Read(ref state.Collapsed) != 0;
            bool skippedGrantForBudget = false;
            if (currentShardOpen < shardWindow && !repeatsShortProbe && !parked)
            {
                bool fallback = forceFallbackProbe;
                forceFallbackProbe = false;
                int wanted = Math.Min(this.options.MaxGrantBatchSize, shardWindow - currentShardOpen);
                if (stopWhenDrained &&
                    shortProbeEpoch >= 0 &&
                    Volatile.Read(ref state.TotalOutstandingLeases) == 0 &&
                    await this.TryEndQuietDrainAsync(session, state))
                {
                    state.PulsePumps();
                    break;
                }

                int reserved = ReserveGrantBudget(state, expectedCompletions, wanted);
                if (reserved > 0)
                {
                    Interlocked.Increment(ref state.ActiveGrantCalls);
                    int totalBefore = Volatile.Read(ref state.TotalOutstandingLeases);
                    long epochBefore = Interlocked.Read(ref state.ActivityEpoch);
                    grantBuffer.Clear();
                    try
                    {
                        if (collapseOwner && (Volatile.Read(ref state.Collapsed) != 0) != sessionCollapsed)
                        {
                            sessionCollapsed = !sessionCollapsed;
                            await session.SetCollapsedAsync(sessionCollapsed, CancellationToken.None);
                        }

                        await session.ExecuteGrantAsync(reserved, grantBuffer, cancellationToken);
                    }
                    catch (OperationCanceledException) when (!stopWhenDrained && expectedCompletions is null && cancellationToken.IsCancellationRequested)
                    {
                        Interlocked.Decrement(ref state.ActiveGrantCalls);
                        acceptingNewWork = false;
                        state.PulsePumps();
                        continue;
                    }
                    catch
                    {
                        Interlocked.Decrement(ref state.ActiveGrantCalls);
                        throw;
                    }

                    int grantRefund = reserved - grantBuffer.Count;
                    if (grantRefund > 0 && expectedCompletions is { } grantBudgetTarget)
                    {
                        long postRefund = Interlocked.Add(ref state.BudgetClaimed, -grantRefund);
                        if (postRefund < grantBudgetTarget)
                        {
                            state.PulseOtherPumps(shardIndex);
                        }
                    }

                    bool blockedOwner = fallback && collapseOwner && sessionCollapsed && currentShardOpen == 0 &&
                        grantBuffer.Count == 0 && (this.options.PollDelay > TimeSpan.Zero ||
                        await session.PoolHasPendingAsync(CancellationToken.None));
                    bool collapsedDrainedAll = false;
                    if (blockedOwner)
                    {
                        epochBefore = Interlocked.Increment(ref state.ActivityEpoch);
                        Expand();
                    }
                    else if (collapseOwner &&
                             sessionCollapsed &&
                             (grantBuffer.Count >= expandYield || currentShardOpen + grantBuffer.Count >= shardWindow) &&
                             !await session.PoolHasPendingAsync(CancellationToken.None))
                    {
                        collapsedDrainedAll = true;
                    }
                    else
                    {
                        ObserveYield(reserved, grantBuffer.Count, currentShardOpen + grantBuffer.Count);
                    }

                    if (grantBuffer.Count > 0)
                    {
                        var grantedItems = CollectionsMarshal.AsSpan(grantBuffer);
                        for (int i = 0; i < grantedItems.Length; i++)
                        {
                            Interlocked.Increment(ref state.ShardOutstanding[grantedItems[i].AssignedShard]);
                        }

                        long epochAfterGrant = Interlocked.Increment(ref state.ActivityEpoch);
                        bool shortGrant = grantedItems.Length < reserved || collapsedDrainedAll;
                        shortProbeEpoch = shortGrant ? epochAfterGrant : -1L;
                        shortProbeWakeEpoch = !stopWhenDrained && shortGrant && this.wakeNotifier is not null
                            ? wakeEpoch
                            : -1L;
                        Interlocked.Add(ref state.TotalOutstandingLeases, grantedItems.Length);
                        Interlocked.Decrement(ref state.ActiveGrantCalls);
                        PublishGrantedBatch(shardIndex, grantedItems, slotTable, ref pumpSession, ref enqueueBatch);
                        Interlocked.Add(ref state.QueuedForWorkers, grantedItems.Length);
                        state.PulseWorkers(grantedItems.Length);
                        continue;
                    }

                    shortProbeEpoch = epochBefore;
                    shortProbeWakeEpoch = !stopWhenDrained && this.wakeNotifier is not null ? wakeEpoch : -1L;
                    int remainingGrants = Interlocked.Decrement(ref state.ActiveGrantCalls);
                    if (!stopWhenDrained && !blockedOwner &&
                        remainingGrants == 0 &&
                        Volatile.Read(ref state.TotalOutstandingLeases) == 0 &&
                        Interlocked.Read(ref state.ActivityEpoch) == epochBefore)
                    {
                        Volatile.Write(ref state.PoolExhaustedWakeEpoch, this.wakeNotifier is not null ? wakeEpoch : -1L);
                        Volatile.Write(ref state.PoolExhaustedActivityEpoch, epochBefore);
                    }

                    if (stopWhenDrained &&
                        totalBefore == 0 &&
                        remainingGrants == 0 &&
                        Volatile.Read(ref state.TotalOutstandingLeases) == 0 &&
                        Interlocked.Read(ref state.ActivityEpoch) == epochBefore)
                    {
                        Volatile.Write(ref state.DrainedStop, 1);
                        state.PulsePumps();
                        break;
                    }
                }
                else
                {
                    skippedGrantForBudget = true;
                }
            }

            try
            {
                long pumpTicket = state.PumpWakes[shardIndex].PrepareWait();
                if (completionReader.TryRead(out var nextReady))
                {
                    pendingCompletions.Add(nextReady);
                    continue;
                }

                if (Volatile.Read(ref state.DrainedStop) != 0 ||
                    (expectedCompletions is { } appliedTarget && Volatile.Read(ref state.RunApplied) >= appliedTarget))
                {
                    acceptingNewWork = false;
                    continue;
                }

                if (skippedGrantForBudget &&
                    acceptingNewWork &&
                    expectedCompletions is { } waitCoverageTarget &&
                    Interlocked.Read(ref state.BudgetClaimed) < waitCoverageTarget)
                {
                    continue;
                }

                if (parked)
                {
                    if (Volatile.Read(ref state.Collapsed) == 0)
                    {
                        continue;
                    }

                    await state.PumpWakes[shardIndex].WaitAsync(pumpTicket, cancellationToken);
                    cancellationToken.ThrowIfCancellationRequested();
                }
                else if (Volatile.Read(ref state.TotalOutstandingLeases) > 0 ||
                    Volatile.Read(ref state.ActiveGrantCalls) > 0)
                {
                    if (!stopWhenDrained && currentShardOpen < shardWindow && this.wakeNotifier is { } liveNotifier)
                    {
                        bool wakeTimedOut = await this.WaitForShardPumpOrWakeAsync(
                            state.PumpWakes[shardIndex],
                            pumpTicket,
                            liveNotifier,
                            wakeEpoch,
                            cancellationToken);
                        if (wakeTimedOut &&
                            await this.HasPendingOnIdleFallbackAsync(session, state, currentActivityEpoch, wakeEpoch, cancellationToken))
                        {
                            forceFallbackProbe = true;
                        }
                    }
                    else
                    {
                        await state.PumpWakes[shardIndex].WaitAsync(pumpTicket, cancellationToken);
                        cancellationToken.ThrowIfCancellationRequested();
                    }
                }
                else if (this.options.PollDelay > TimeSpan.Zero && !stopWhenDrained)
                {
                    if (this.wakeNotifier is { } notifier)
                    {
                        bool woken = await notifier.WaitForWakeAsync(
                            this.pool,
                            wakeEpoch,
                            this.GetEffectiveWakeDelay(notifier),
                            cancellationToken);
                        if (woken && actualShards > 1 && Volatile.Read(ref state.TotalOutstandingLeases) < lowDepthThreshold)
                        {
                            state.PulseOtherPumps(shardIndex);
                        }
                        else if (!woken &&
                            await this.HasPendingOnIdleFallbackAsync(session, state, currentActivityEpoch, wakeEpoch, cancellationToken))
                        {
                            forceFallbackProbe = true;
                        }
                    }
                    else
                    {
                        await Task.Delay(this.options.PollDelay, cancellationToken);
                        if (await session.PoolHasPendingAsync(cancellationToken))
                        {
                            forceFallbackProbe = true;
                        }
                    }
                }
                else
                {
                    await Task.Yield();
                    if (!stopWhenDrained)
                    {
                        forceFallbackProbe = true;
                    }
                }
            }
            catch (OperationCanceledException) when (!stopWhenDrained && expectedCompletions is null && cancellationToken.IsCancellationRequested)
            {
                acceptingNewWork = false;
                state.PulsePumps();
            }
        }

        void ObserveYield(int wanted, int granted, int outstanding)
        {
            if (granted >= expandYield || (collapseOwner && outstanding >= shardWindow))
            {
                Expand();
            }
            else if (collapseOwner && wanted >= lowDepthYield && granted < lowDepthYield &&
                outstanding < lowDepthYield && Volatile.Read(ref state.Collapsed) == 0 &&
                Interlocked.Exchange(ref state.Collapsed, 1) == 0)
            {
                Interlocked.Increment(ref this.lowDepthCollapses);
            }
        }

        void Expand()
        {
            if (Volatile.Read(ref state.Collapsed) != 0 && Interlocked.Exchange(ref state.Collapsed, 0) != 0)
            {
                Interlocked.Increment(ref this.lowDepthExpansions);
                state.PulseOtherPumps(shardIndex);
            }
        }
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
        using var waitLink = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        Task pumpWait = pumpWake.WaitAsync(pumpTicket, waitLink.Token).AsTask();
        Task<bool> wakeWait = notifier.WaitForWakeAsync(
            this.pool,
            wakeEpoch,
            this.GetEffectiveWakeDelay(notifier),
            waitLink.Token).AsTask();
        Task finished = await Task.WhenAny(pumpWait, wakeWait);
        await waitLink.CancelAsync();
        try
        {
            await pumpWait;
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
        }

        bool wakeTimedOut = false;
        try
        {
            bool woken = await wakeWait;
            wakeTimedOut = ReferenceEquals(finished, wakeWait) && !woken;
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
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

        if (Interlocked.Read(ref state.ActivityEpoch) == activityEpoch)
        {
            Volatile.Write(ref state.ConfirmedEmptyWakeEpoch, wakeEpoch);
            Volatile.Write(ref state.ConfirmedEmptyActivityEpoch, activityEpoch);
            Volatile.Write(ref state.ConfirmedEmptyBucket, bucket);
        }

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

    private async ValueTask CoalesceShardCompletionsAsync(
        ChannelReader<AllocationCompletionItem> reader,
        List<AllocationCompletionItem> buffer,
        int shardIndex,
        int shardFlushThreshold,
        bool stopWhenDrained,
        int lowDepthThreshold,
        ShardedPumpState state,
        CancellationToken cancellationToken)
    {
        if (this.options.PrefetchPerWorker == 0)
        {
            long strictStart = Stopwatch.GetTimestamp();
            for (int spin = 0; spin < 3 && this.ShouldCoalesceShardMore(buffer.Count, shardIndex, shardFlushThreshold, stopWhenDrained, lowDepthThreshold, state); spin++)
            {
                await Task.Yield();
                while (buffer.Count < this.options.CompletionBatchSize && reader.TryRead(out var item))
                {
                    buffer.Add(item);
                }
            }

            if (this.options.CompletionFlushInterval > TimeSpan.Zero)
            {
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

                    using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                    waitCts.CancelAfter(remaining);
                    try
                    {
                        if (!await reader.WaitToReadAsync(waitCts.Token))
                        {
                            break;
                        }
                    }
                    catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                    {
                        break;
                    }

                    while (buffer.Count < this.options.CompletionBatchSize && reader.TryRead(out var item))
                    {
                        buffer.Add(item);
                    }
                }
            }

            return;
        }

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

            if (Volatile.Read(ref state.QueuedForWorkers) >= this.options.WorkerCount)
            {
                using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                waitCts.CancelAfter(remaining);
                try
                {
                    if (!await reader.WaitToReadAsync(waitCts.Token))
                    {
                        break;
                    }
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    break;
                }
            }
            else
            {
                await Task.Yield();
            }

            while (buffer.Count < this.options.CompletionBatchSize && reader.TryRead(out var item))
            {
                buffer.Add(item);
            }
        }

        while (buffer.Count < this.options.CompletionBatchSize && reader.TryRead(out var trailing))
        {
            buffer.Add(trailing);
        }
    }

    private async Task RunShardedWorkerAsync(
        int workerIndex,
        ConcurrentPriorityQueue<int, long> workQueue,
        ShardedWorkSlotTable slotTable,
        Channel<AllocationCompletionItem>[] completionChannels,
        ShardedPumpState state)
    {
        const int MiniBatchSize = 4;
        var workerWake = state.WorkerWakes[workerIndex];
        var workerSession = workQueue.CreateSession();
        var miniBatch = new (int Element, long Priority)[MiniBatchSize];
        int syncStreak = 0;
        int batchThreshold = this.options.WorkerCount * 2;

        while (true)
        {
            while (true)
            {
                if (syncStreak >= 2 && Volatile.Read(ref state.QueuedForWorkers) >= batchThreshold)
                {
                    int popped = workerSession.TryDequeueRange(miniBatch);
                    if (popped == 0)
                    {
                        break;
                    }

                    for (int i = 0; i < popped; i++)
                    {
                        var batchItem = slotTable.Take(miniBatch[i].Element);
                        var runTask = this.RunShardedItemAsync(batchItem, completionChannels, state);
                        if (runTask.IsCompletedSuccessfully)
                        {
                            if (syncStreak < 2)
                            {
                                syncStreak++;
                            }
                        }
                        else
                        {
                            syncStreak = 0;
                            int remaining = popped - i - 1;
                            if (remaining > 0)
                            {
                                workerSession.EnqueueRange(miniBatch.AsSpan(i + 1, remaining));
                                state.PulseWorkers(remaining);
                            }

                            await runTask;
                            break;
                        }
                    }

                    continue;
                }

                if (!workerSession.TryDequeue(out int slot, out _))
                {
                    break;
                }

                var item = slotTable.Take(slot);
                var singleTask = this.RunShardedItemAsync(item, completionChannels, state);
                if (singleTask.IsCompletedSuccessfully)
                {
                    if (syncStreak < 2)
                    {
                        syncStreak++;
                    }
                }
                else
                {
                    syncStreak = 0;
                    await singleTask;
                }
            }

            ulong workerBit = workerIndex < 64 ? (1UL << workerIndex) : 0UL;
            long waitTicket = workerWake.PrepareWait();
            if (workerBit != 0UL)
            {
                Interlocked.Or(ref state.SleepingWorkersMask, workerBit);
            }

            if (workerSession.TryDequeue(out int racedSlot, out _))
            {
                state.LeaveSleep(workerBit);

                var racedItem = slotTable.Take(racedSlot);
                var racedTask = this.RunShardedItemAsync(racedItem, completionChannels, state);
                if (racedTask.IsCompletedSuccessfully)
                {
                    if (syncStreak < 2)
                    {
                        syncStreak++;
                    }
                }
                else
                {
                    syncStreak = 0;
                    await racedTask;
                }

                continue;
            }

            if (Volatile.Read(ref state.WorkersStop) != 0)
            {
                if (workerBit != 0UL)
                {
                    Interlocked.And(ref state.SleepingWorkersMask, ~workerBit);
                }

                break;
            }

            syncStreak = 0;
            try
            {
                await workerWake.WaitAsync(waitTicket);
            }
            finally
            {
                if (workerBit != 0UL)
                {
                    Interlocked.And(ref state.SleepingWorkersMask, ~workerBit);
                }
            }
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
                    page[slotCursor].AssignedShard = item.AssignedShard;
                    Volatile.Write(ref page[slotCursor].Grant, item.Grant);
                    int nextSlot = slotCursor + 1;
                    if (nextSlot == PageSize)
                    {
                        partition.SlotCursor = 0;
                        partition.PageCursor = pageCursor + 1 == ownedCount ? 0 : pageCursor + 1;
                    }
                    else
                    {
                        partition.SlotCursor = nextSlot;
                        partition.PageCursor = pageCursor;
                    }

                    return (pageIdx << PageShift) | slotCursor;
                }

                if (++slotCursor == PageSize)
                {
                    slotCursor = 0;
                    pageCursor = pageCursor + 1 == ownedCount ? 0 : pageCursor + 1;
                }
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
        var tenants = new NpgsqlParameter<ArraySegment<string>>
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
            TypedValue = ArraySegment<string>.Empty,
        };
        var workIds = new NpgsqlParameter<ArraySegment<Guid>>
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid,
            TypedValue = ArraySegment<Guid>.Empty,
        };
        var leaseIds = new NpgsqlParameter<ArraySegment<Guid>>
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid,
            TypedValue = ArraySegment<Guid>.Empty,
        };
        var kinds = new NpgsqlParameter<ArraySegment<short>>
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Smallint,
            TypedValue = ArraySegment<short>.Empty,
        };
        var results = new NpgsqlParameter<ArraySegment<string>>
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
            TypedValue = ArraySegment<string>.Empty,
        };
        var reasons = new NpgsqlParameter<ArraySegment<string>>
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
            TypedValue = ArraySegment<string>.Empty,
        };
        parameters.Add(tenants);
        parameters.Add(workIds);
        parameters.Add(leaseIds);
        parameters.Add(kinds);
        parameters.Add(results);
        parameters.Add(reasons);
        return new CompletionSegmentParameters(tenants, workIds, leaseIds, kinds, results, reasons);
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
            if (this.lastPackedCount > 0)
            {
                this.tenantsBuffer.AsSpan(0, this.lastPackedCount).Clear();
                this.resultsBuffer.AsSpan(0, this.lastPackedCount).Clear();
                this.reasonsBuffer.AsSpan(0, this.lastPackedCount).Clear();
                this.lastPackedCount = 0;
            }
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
                if ((prior & bit) != 0UL)
                {
                    this.WorkerWakes[idx].Pulse();
                    woken++;
                }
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

            var grant = new NpgsqlCommand(
                asynchronousGrantCommit ? PostgresAllocator.WithAsynchronousCommit(PostgresAllocator.GrantRelaxedShardSql) : PostgresAllocator.GrantRelaxedShardSql,
                connection);
            grant.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            grant.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = shardIndex });
            var grantWanted = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
            grant.Parameters.Add(grantWanted);
            var grantKeyCap = AddShardPolicyParameters(grant, expandedKeyCap, retention, limits.MaximumAdmissionWindow, leaseDuration);

            var complete = new NpgsqlCommand(PostgresAllocator.CompleteRelaxedShardSql, connection);
            var completeSegments = AddCompletionSegmentParameters(complete);
            complete.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });

            var handoff = new NpgsqlCommand(PostgresAllocator.HandoffRelaxedShardSql, connection);
            var handoffSegments = AddCompletionSegmentParameters(handoff);
            handoff.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            handoff.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = shardIndex });
            var handoffMaxGrants = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
            handoff.Parameters.Add(handoffMaxGrants);
            handoff.Parameters.Add(new NpgsqlParameter<bool> { NpgsqlDbType = NpgsqlDbType.Boolean, TypedValue = false });
            var handoffKeyCap = AddShardPolicyParameters(handoff, expandedKeyCap, retention, limits.MaximumAdmissionWindow, leaseDuration);

            var pending = new NpgsqlCommand(PostgresAllocator.PoolHasPendingSql, connection);
            pending.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });

            var collapse = new NpgsqlCommand(PostgresAllocator.SetRelaxedCollapseSql, connection);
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

            return new PreparedShardSession(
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
                initialCompletionCapacity);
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
                    if (reader.GetBoolean(0))
                    {
                        applied++;
                    }
                    else
                    {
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
                }
            }
            catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.RaiseException)
            {
                throw new InvalidOperationException(exception.MessageText, exception);
            }

            return applied;
        }

        // Each prepared function is an implicit transaction. PostgreSQL rolls
        // back a deadlock victim before returning any of the function's rows.
        private static async Task<NpgsqlDataReader> ExecuteShardCommandAsync(NpgsqlCommand command, CancellationToken cancellationToken)
        {
            for (int attempt = 0; ; ++attempt)
            {
                try
                {
                    return await command.ExecuteReaderAsync(cancellationToken);
                }
                catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.DeadlockDetected && attempt < 3)
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(Random.Shared.Next(2, 12) * (attempt + 1)), cancellationToken);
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
            try
            {
                if (this.collapseSettingMayBeSet && this.collapseCommand.Connection is { State: System.Data.ConnectionState.Open })
                {
                    using var clearTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(1));
                    await this.SetCollapsedAsync(false, clearTimeout.Token);
                }
            }
            catch (Exception ex) when (ex is NpgsqlException or InvalidOperationException or ObjectDisposedException or TimeoutException or OperationCanceledException)
            {
            }
            finally
            {
                await this.grantCommand.DisposeAsync();
                await this.completeCommand.DisposeAsync();
                await this.handoffCommand.DisposeAsync();
                await this.pendingCommand.DisposeAsync();
                await this.collapseCommand.DisposeAsync();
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

    /// <summary>Open connections and prepared sessions handed from <see cref="WarmAsync"/> to the next run.</summary>
    private sealed class WarmSessions(
        NpgsqlConnection?[] connections,
        PreparedBatchSession? batchSession,
        PreparedShardSession?[]? shardSessions) : IAsyncDisposable
    {
        public NpgsqlConnection?[] Connections { get; } = connections;

        public PreparedBatchSession? BatchSession { get; } = batchSession;

        public PreparedShardSession?[]? ShardSessions { get; } = shardSessions;

        public async ValueTask DisposeAsync()
        {
            if (this.BatchSession is { } batch)
            {
                await batch.DisposeAsync();
            }

            await DisposeShardSessionsAsync(this.Connections, this.ShardSessions ?? new PreparedShardSession?[this.Connections.Length]);
        }
    }

    internal sealed class PumpState(int workerCount, long? completionBudget = null)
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

    private static async Task ObserveWakeAsyncHandlerAsync(
        AllocatedWorkGrant grant,
        Func<ValueTask<AllocationOutcome>> pendingFactory,
        Func<ValueTask<bool>> waitForCommit,
        ChannelWriter<AllocationCompletionItem> completionWriter,
        PumpState state)
    {
        AllocationOutcome outcome;
        try
        {
            outcome = await pendingFactory();
        }
        catch
        {
            outcome = DefaultFailureOutcome;
        }
        finally
        {
            Interlocked.Decrement(ref state.ActiveWorkers);
            state.HandlerSlots.Release();
        }

        if (!await waitForCommit())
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
            var grant = new PlannerPinnedCommand(
                asynchronousGrantCommit ? PostgresAllocator.WithAsynchronousCommit(PostgresAllocator.GrantBatchSql) : PostgresAllocator.GrantBatchSql,
                connection);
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
                fastWakeLock = new PlannerPinnedCommand(PostgresAllocator.LockWakeFifoSql, connection, alreadyPinnedInFunction: true);
                fastWakeLock.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
                fastWakeWanted = new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = 1 };
                fastWakeLock.Parameters.Add(fastWakeWanted);
                fastWakeLock.Parameters.Add(new NpgsqlParameter<int> { NpgsqlDbType = NpgsqlDbType.Integer, TypedValue = limits.Pool });
                fastWakeLock.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = leaseDuration });

                fastWakeSucceeded = new PlannerPinnedCommand(PostgresAllocator.FinalizeWakeFifoSucceededSql, connection, alreadyPinnedInFunction: true);
                fastWakeSucceeded.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = [] });
                fastWakeSucceeded.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Uuid | NpgsqlDbType.Array, TypedValue = [] });
                fastWakeSucceeded.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [] });
                fastWakeSucceeded.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [] });
                fastWakeSucceeded.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, TypedValue = [] });
                fastWakeSucceeded.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = [] });
                fastWakeSucceeded.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = retention });

                fastWakeLease = new PlannerPinnedCommand(PostgresAllocator.FinalizeWakeFifoLeaseSql, connection);
                fastWakeLease.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = [] });
                fastWakeLease.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [] });
                fastWakeLease.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [] });
                fastWakeLease.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = [] });
                fastWakeLease.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, TypedValue = [] });
                fastWakeLease.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz, TypedValue = [] });
                fastWakeLease.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = retention });
            }

            bool hasPermitFence;
            await using (var fenceProbe = new NpgsqlCommand(PostgresAllocator.HasPermitFenceProbeSql, connection))
            {
                hasPermitFence = await fenceProbe.ExecuteScalarAsync(cancellationToken) is true;
            }

            var complete = new PlannerPinnedCommand(PostgresAllocator.CompleteBatchSql, connection);
            var completeSegments = AddCompletionSegmentParameters(complete);

            var inlineComplete = new PlannerPinnedCommand(
                hasPermitFence ? PostgresAllocator.CompleteInlineClaimSql : PostgresAllocator.CompleteInlineClaimPre0044Sql,
                connection);
            var inlineCompleteSegments = AddCompletionSegmentParameters(inlineComplete);

            bool isFastFifoHandoff = fastWakeLock is not null;
            var handoff = new PlannerPinnedCommand(
                isFastFifoHandoff ? PostgresAllocator.HandoffFastFifoSql : PostgresAllocator.HandoffBatchSql,
                connection,
                alreadyPinnedInFunction: isFastFifoHandoff);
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

            return new PreparedBatchSession(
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
            };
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
            if (await Workflow.Kernel.WorkflowKernel.HasExpiredLeaseCoreAsync(this.connection, this.pool, this.ExcludedRecoveryScopePrefix, cancellationToken))
            {
                this.recoveryFloorActive = true;
                return true;
            }

            return false;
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
            List<Task> asyncTasksOut,
            CancellationToken cancellationToken)
        {
            destination.Clear();
            inlineCompletions.Clear();
            long claimStart = Stopwatch.GetTimestamp();
            await using var tx = await this.connection.BeginTransactionAsync(cancellationToken);
            bool deferredLockOnly = this.fastWakeLockCommand is not null;
            var activeGrantCmd = this.fastWakeLockCommand ?? this.grantCommand;
            var activeWantedParam = this.fastWakeWantedParam ?? this.grantWantedParam;
            activeWantedParam.TypedValue = wanted;
            activeGrantCmd.Transaction = tx;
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
            finally
            {
                activeGrantCmd.Transaction = null;
            }

            int claimed = destination.Count;
            if (claimed == 0)
            {
                await tx.CommitAsync(CancellationToken.None);
                return new WakeClaimOutcome(0, 0, 0, 0);
            }

            long inlineStart = Stopwatch.GetTimestamp();
            long inlineTimeBudgetTicks = Math.Max(1L, Stopwatch.Frequency / 2000);
            int maxInlineBatch = Math.Max(maxInlineHandlers, Math.Min(claimed, this.completionBuffersCapacity));
            TaskCompletionSource<bool>? commitGate = null;
            int asyncCount = 0;
            bool allSucceededSync = true;
            int nextIndex = 0;
            int applied = 0;
            try
            {
                for (; nextIndex < claimed && nextIndex < maxInlineBatch; nextIndex++)
                {
                    if (asyncCount >= maxInlineHandlers ||
                        (nextIndex > 0 && (Stopwatch.GetTimestamp() - inlineStart) >= inlineTimeBudgetTicks))
                    {
                        allSucceededSync = false;
                        break;
                    }

                    if (!await state.HandlerSlots.WaitAsync(0, CancellationToken.None))
                    {
                        allSucceededSync = false;
                        break;
                    }

                    var grant = destination[nextIndex];
                    ValueTask<AllocationOutcome> vt;
                    try
                    {
                        vt = handler(grant, CancellationToken.None);
                    }
                    catch
                    {
                        vt = ValueTask.FromResult(DefaultFailureOutcome);
                    }

                    if (vt.IsCompleted)
                    {
                        AllocationOutcome resolved;
                        try
                        {
                            resolved = await vt;
                        }
                        catch
                        {
                            resolved = DefaultFailureOutcome;
                        }

                        state.HandlerSlots.Release();
                        if (resolved.Kind != AllocationOutcomeKind.Succeeded || resolved.Reason is not null)
                        {
                            allSucceededSync = false;
                        }

                        if (resolved.Kind == AllocationOutcomeKind.None)
                        {
                            continue;
                        }

                        inlineCompletions.Add(new AllocationCompletionItem(
                            grant.Tenant,
                            grant.WorkId,
                            grant.Lease!.LeaseId,
                            resolved));
                    }
                    else
                    {
                        allSucceededSync = false;
                        asyncCount++;
                        commitGate ??= new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                        Interlocked.Increment(ref state.ActiveWorkers);
                        Task<AllocationOutcome> running = vt.AsTask();
                        Task<bool> commitTask = commitGate.Task;
                        asyncTasksOut.Add(ObserveWakeAsyncHandlerAsync(
                            grant,
                            () => new ValueTask<AllocationOutcome>(running),
                            () => new ValueTask<bool>(commitTask),
                            completionWriter,
                            state));
                    }
                }

                if (nextIndex < claimed)
                {
                    allSucceededSync = false;
                }

                bool withinLease = Stopwatch.GetElapsedTime(claimStart) < this.leaseDuration;
                if (deferredLockOnly && withinLease && allSucceededSync && nextIndex == claimed && inlineCompletions.Count == claimed)
                {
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
                    finalizeCmd.Transaction = tx;
                    try
                    {
                        applied = (int)(await finalizeCmd.ExecuteScalarAsync(CancellationToken.None))!;
                    }
                    finally
                    {
                        finalizeCmd.Transaction = null;
                        inlineCompletions.Clear();
                    }
                }
                else
                {
                    if (deferredLockOnly)
                    {
                        await this.MaterializeLockedFifoLeasesAsync(tx, destination);
                    }

                    if (inlineCompletions.Count > 0)
                    {
                        this.inlineCompleteCommand.Transaction = tx;
                        try
                        {
                            this.completionBuffers.Bind(inlineCompletions, in this.inlineCompleteParams);
                            await using var completeReader = await this.inlineCompleteCommand.ExecuteReaderAsync(CancellationToken.None);
                            while (await completeReader.ReadAsync(CancellationToken.None))
                            {
                                applied++;
                            }
                        }
                        finally
                        {
                            this.inlineCompleteCommand.Transaction = null;
                            inlineCompletions.Clear();
                        }
                    }
                }

                await tx.CommitAsync(CancellationToken.None);
                if (asyncCount > 0)
                {
                    Interlocked.Add(ref state.OutstandingLeases, asyncCount);
                    commitGate!.TrySetResult(true);
                }
            }
            catch (Exception)
            {
                commitGate?.TrySetResult(false);
                throw;
            }

            if (nextIndex >= claimed)
            {
                destination.Clear();
            }
            else if (nextIndex > 0)
            {
                destination.RemoveRange(0, nextIndex);
            }

            int queuedToWorkers = destination.Count;
            return new WakeClaimOutcome(claimed, applied, asyncCount, queuedToWorkers);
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
            leaseCmd.Transaction = tx;
            try
            {
                await leaseCmd.ExecuteNonQueryAsync(CancellationToken.None);
            }
            finally
            {
                leaseCmd.Transaction = null;
            }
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
                int completed = await this.ExecuteFastOrCompleteAsync(completions, CancellationToken.None);
                int grantBudget = replaceAcceptedOnly ? Math.Min(maxGrants, completed) : maxGrants;
                if (grantBudget > 0)
                {
                    int beforeCount = grantedDestination.Count;
                    await this.ExecuteGrantAsync(grantBudget, grantedDestination, cancellationToken);
                    if (grantBudget == 1)
                    {
                        bool claimedRecovery = false;
                        for (int i = beforeCount; i < grantedDestination.Count; i++)
                        {
                            if (grantedDestination[i].RecoveredAttempt > 0)
                            {
                                claimedRecovery = true;
                                break;
                            }
                        }

                        this.recoveryFloorActive = claimedRecovery;
                        if (!claimedRecovery)
                        {
                            this.nextRecoveryFloorProbeTicks = Stopwatch.GetTimestamp() + this.recoveryFloorProbeTicks;
                        }
                    }
                }

                return completed;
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
                    if (reader.GetBoolean(0))
                    {
                        applied++;
                    }
                    else
                    {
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
                }
            }
            catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.RaiseException)
            {
                throw new InvalidOperationException(exception.MessageText, exception);
            }

            return applied;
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
