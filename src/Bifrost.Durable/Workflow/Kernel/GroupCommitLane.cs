// =============================================================================
// <copyright file="GroupCommitLane.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Threading.Tasks.Sources;
using Bifrost.Buffers;
using Bifrost.Concurrency;
using Bifrost.Conventions;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>Lifecycle control contract implemented by <see cref="GroupCommitLane{TIn, TOut}"/> instances owned by workflow hosts.</summary>
internal interface IGroupCommitLaneControl : IAsyncDisposable
{
    /// <summary>Stops accepting new items, fails unstarted entries, and disposes the pacing timer without blocking.</summary>
    void StopAccepting();
}

/// <summary>
/// A later statement failed after earlier statements in a split flush committed.
/// The mask names the original output slots whose results are final, even for noncontiguous groups.
/// Split flushes contain at most 64 inputs.
/// </summary>
internal sealed class PartialBatchException(ulong committed, Exception cause)
    : Exception("A later statement in a split flush failed.", cause)
{
    internal ulong Committed { get; } = committed;

    internal Exception Cause { get; } = cause;
}

/// <summary>
/// Canonical group-commit coalescer (U-21, BFI028) that amortizes per-item persistence across concurrent
/// callers into <c>O(1/B)</c> batched commits using pooled <see cref="ManualResetValueTaskSourceCore{TResult}"/>
/// completion slots, pooled batch arrays, and a single reusable <see cref="ITimer"/> for adaptive linger pacing.
/// </summary>
/// <typeparam name="TIn">The per-caller input item type.</typeparam>
/// <typeparam name="TOut">The per-caller result type.</typeparam>
internal sealed class GroupCommitLane<TIn, TOut> : IGroupCommitLaneControl
{
    private readonly Func<ReadOnlyMemory<TIn>, Memory<TOut>, CancellationToken, ValueTask> executeBatchAsync;
    private readonly Func<TIn, CancellationToken, ValueTask<TOut>>? isolateItemAsync;
    private readonly Func<Exception, bool>? isItemFault;
    private readonly TimeProvider clock;
    private readonly int maxBatchSize;
    private readonly int maxConcurrency;
    private readonly TimeSpan minLinger;
    private readonly TimeSpan maxLinger;
    private readonly CancellationToken lifetimeToken;
    private readonly Lock gate = new();
    private readonly Queue<PendingEntry> pending = new();
    private readonly ConcurrentStack<CompletionSlot> slotPool = new();
    private readonly int maxPooledSlots;
    private readonly TrackedLoopOwner flushes = new();
    private readonly ITimer lingerTimer;
    private int pooledSlotCount;
    private int activeFlushes;
    private int lastBatchSize;
    private TimeSpan currentLinger;
    private bool lingerArmed;
    private bool disposed;
    private long submittedCount;
    private long batchCount;
    private long completedCount;

    internal static readonly TimeSpan DefaultMaxLinger = TimeSpan.FromMicroseconds(500);

    /// <summary>Initializes a new instance of the <see cref="GroupCommitLane{TIn, TOut}"/> class.</summary>
    /// <param name="executeBatchAsync">Executes one coalesced batch, populating the output memory slice in input order.</param>
    /// <param name="clock">Optional time provider for adaptive linger pacing; defaults to <see cref="TimeProvider.System"/>.</param>
    /// <param name="maxBatchSize">Maximum items coalesced into a single batch commit.</param>
    /// <param name="maxConcurrency">Maximum concurrent in-flight batch executions.</param>
    /// <param name="minLinger">Minimum linger delay when idle; <see cref="TimeSpan.Zero"/> flushes solo arrivals immediately.</param>
    /// <param name="maxLinger">Maximum adaptive linger delay under sustained multi-item bursts.</param>
    /// <param name="lifetimeToken">Optional host shutdown token passed to batch executions.</param>
    /// <param name="isolateItemAsync">Optional per-item fallback executor invoked when a batch fails with an item-scoped fault.</param>
    /// <param name="isItemFault">Optional predicate selecting batch exceptions that should be isolated per item rather than failing siblings.</param>
    internal GroupCommitLane(
        Func<ReadOnlyMemory<TIn>, Memory<TOut>, CancellationToken, ValueTask> executeBatchAsync,
        TimeProvider? clock = null,
        int maxBatchSize = 64,
        int maxConcurrency = 2,
        TimeSpan? minLinger = null,
        TimeSpan? maxLinger = null,
        CancellationToken lifetimeToken = default,
        Func<TIn, CancellationToken, ValueTask<TOut>>? isolateItemAsync = null,
        Func<Exception, bool>? isItemFault = null)
    {
        ArgumentNullException.ThrowIfNull(executeBatchAsync);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxConcurrency);
        if ((isolateItemAsync is null) != (isItemFault is null))
        {
            throw new ArgumentException("Per-item fault isolation requires both isolateItemAsync and isItemFault.");
        }

        this.executeBatchAsync = executeBatchAsync;
        this.isolateItemAsync = isolateItemAsync;
        this.isItemFault = isItemFault;
        this.clock = clock ?? TimeProvider.System;
        this.maxBatchSize = maxBatchSize;
        this.maxConcurrency = maxConcurrency;
        this.minLinger = minLinger ?? TimeSpan.Zero;
        if (this.minLinger < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(minLinger), "Minimum linger cannot be negative.");
        }

        this.maxLinger = maxLinger ?? (this.minLinger > DefaultMaxLinger ? this.minLinger : DefaultMaxLinger);
        if (this.maxLinger < this.minLinger)
        {
            throw new ArgumentOutOfRangeException(nameof(maxLinger), "Maximum linger cannot be less than minimum linger.");
        }

        this.currentLinger = this.minLinger;
        this.lifetimeToken = lifetimeToken;
        this.maxPooledSlots = Math.Max(64, maxBatchSize * Math.Max(2, maxConcurrency * 2));
        this.lingerTimer = this.clock.CreateTimer(OnLingerElapsed, this, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
    }

    /// <summary>Gets the total number of items enqueued into this lane.</summary>
    internal long SubmittedCount => Volatile.Read(ref this.submittedCount);

    /// <summary>Gets the total number of coalesced batch executions started by this lane.</summary>
    internal long BatchCount => Volatile.Read(ref this.batchCount);

    /// <summary>Gets the total number of items completed across all batches.</summary>
    internal long CompletedCount => Volatile.Read(ref this.completedCount);

    /// <summary>Gets a value indicating whether no batches are currently running and no items are queued.</summary>
    internal bool IsIdle
    {
        get
        {
            lock (this.gate)
            {
                return this.activeFlushes == 0 && this.pending.Count == 0;
            }
        }
    }

    /// <summary>Enqueues an item into the next coalesced batch and returns a pooled <see cref="ValueTask{TResult}"/>.</summary>
    /// <param name="item">The item to commit.</param>
    /// <param name="cancellationToken">Optional cancellation token for pre-dispatch cancellation.</param>
    /// <returns>The per-item result produced by the coalesced batch commit.</returns>
    internal ValueTask<TOut> EnqueueAsync(TIn item, CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return ValueTask.FromCanceled<TOut>(cancellationToken);
        }

        using var setup = ResourceAcquisition.Own(this.RentSlot());
        CompletionSlot slot = setup.Value;
        short token = slot.Token;
        slot.RegisterCancellation(cancellationToken);

        bool startFlush = false;
        bool armTimer = false;
        TimeSpan armDelay = TimeSpan.Zero;
        lock (this.gate)
        {
            if (this.disposed)
            {
                slot.CompleteDisposed();
                setup.CommitTo(slot);
                return new ValueTask<TOut>(slot, token);
            }

            this.pending.Enqueue(new PendingEntry(item, slot));
            Interlocked.Increment(ref this.submittedCount);
            DecideDispatchLocked(out startFlush, out armTimer, out armDelay);
        }

        setup.CommitTo(slot);
        if (armTimer)
        {
            this.lingerTimer.Change(armDelay, Timeout.InfiniteTimeSpan);
        }
        else if (startFlush)
        {
            this.LaunchFlushWorker();
        }

        return new ValueTask<TOut>(slot, token);
    }

    /// <summary>Stops accepting new items, fails unstarted entries, and disposes the pacing timer without blocking.</summary>
    public void StopAccepting()
    {
        List<CompletionSlot>? aborted = null;
        lock (this.gate)
        {
            if (this.disposed)
            {
                return;
            }

            this.disposed = true;
            this.lingerArmed = false;
            aborted = DrainUnstartedLocked();
        }

        this.lingerTimer.Dispose();
        CompleteDisposedSlots(aborted);
    }

    /// <summary>Stops accepting new items, drains in-flight batches, and disposes the pacing timer.</summary>
    /// <returns>A task that completes when all active batch executions have finished.</returns>
    public async ValueTask DisposeAsync()
    {
        this.StopAccepting();
        await this.flushes.DisposeAsync();
    }

    private static void OnLingerElapsed(object? state)
    {
        var lane = (GroupCommitLane<TIn, TOut>)state!;
        bool startFlush;
        lock (lane.gate)
        {
            lane.lingerArmed = false;
            startFlush = !lane.disposed && lane.pending.Count > 0 && lane.activeFlushes < lane.maxConcurrency;
            if (startFlush)
            {
                lane.activeFlushes++;
            }
        }

        if (startFlush)
        {
            lane.LaunchFlushWorker();
        }
    }

    private static void CompleteDisposedSlots(List<CompletionSlot>? slots)
    {
        if (slots is null)
        {
            return;
        }

        foreach (var slot in slots)
        {
            slot.CompleteDisposed();
        }
    }

    private List<CompletionSlot>? DrainUnstartedLocked()
    {
        if (this.pending.Count == 0)
        {
            return null;
        }

        var aborted = new List<CompletionSlot>(this.pending.Count);
        while (this.pending.Count > 0)
        {
            aborted.Add(this.pending.Dequeue().Slot);
        }

        return aborted;
    }

    private void DecideDispatchLocked(out bool startFlush, out bool armTimer, out TimeSpan armDelay)
    {
        startFlush = false;
        armTimer = false;
        armDelay = TimeSpan.Zero;
        if (this.activeFlushes >= this.maxConcurrency)
        {
            return;
        }

        bool immediate = this.pending.Count >= this.maxBatchSize
            || this.currentLinger <= TimeSpan.Zero
            || (this.activeFlushes == 0 && this.minLinger <= TimeSpan.Zero)
            || (this.lastBatchSize < 2 && this.minLinger <= TimeSpan.Zero);
        if (immediate)
        {
            this.lingerArmed = false;
            this.activeFlushes++;
            startFlush = true;
            return;
        }

        if (this.lingerArmed)
        {
            return;
        }

        this.lingerArmed = true;
        armTimer = true;
        armDelay = this.currentLinger;
    }

    private void LaunchFlushWorker()
    {
        if (!this.flushes.TryStartInline(this, static lane => lane.DrainLoopAsync(), this.lifetimeToken))
        {
            this.ReleaseActiveFlushSlot(recheckPending: false);
        }
    }

    private async Task DrainLoopAsync()
    {
        using var activeSlot = new FlushWorkerScope(this);
        while (true)
        {
            using var inputs = PooledArrayLease<TIn>.Rent(this.maxBatchSize);
            using var slots = PooledArrayLease<CompletionSlot>.Rent(this.maxBatchSize);
            int count = this.TakeBatch(inputs.Span, slots.Span);
            if (count == 0)
            {
                return;
            }

            using var outputs = PooledArrayLease<TOut>.Rent(count);
            await this.ExecuteSingleBatchAsync(inputs, outputs, slots, count);
        }
    }

    private int TakeBatch(Span<TIn> inputs, Span<CompletionSlot> slots)
    {
        lock (this.gate)
        {
            return this.TakeBatchLocked(inputs, slots);
        }
    }

    private int TakeBatchLocked(Span<TIn> inputs, Span<CompletionSlot> slots)
    {
        int count = 0;
        while (count < this.maxBatchSize && this.pending.Count > 0)
        {
            var entry = this.pending.Dequeue();
            if (!entry.Slot.TryClaimForDispatch())
            {
                entry.Slot.ReleaseProducerReference();
                continue;
            }

            inputs[count] = entry.Item;
            slots[count] = entry.Slot;
            count++;
        }

        this.UpdateLingerLocked(count);
        return count;
    }

    private void UpdateLingerLocked(int batchSize)
    {
        this.lastBatchSize = batchSize;
        if (batchSize <= 1)
        {
            this.currentLinger = this.minLinger;
            return;
        }

        if (this.maxLinger <= this.minLinger)
        {
            return;
        }

        long halfTicks = Math.Max(this.minLinger.Ticks, this.maxLinger.Ticks / 2);
        this.currentLinger = batchSize >= this.maxBatchSize / 2
            ? this.maxLinger
            : TimeSpan.FromTicks(halfTicks);
    }

    private async ValueTask ExecuteSingleBatchAsync(
        PooledArrayLease<TIn> inputs,
        PooledArrayLease<TOut> outputs,
        PooledArrayLease<CompletionSlot> slots,
        int count)
    {
        Interlocked.Increment(ref this.batchCount);
        Exception? failure = null;
        try
        {
            await this.executeBatchAsync(
                inputs.Memory[..count],
                outputs.Memory[..count],
                this.lifetimeToken);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            failure = ex;
        }

        if (failure is null)
        {
            CompleteBatchSlots(slots.Span[..count], outputs.Span[..count]);
        }
        else
        {
            await this.CompleteFailedBatchAsync(failure, inputs.Memory[..count], outputs.Memory[..count], slots.Memory[..count]);
        }

        Interlocked.Add(ref this.completedCount, count);
    }

    private async ValueTask CompleteFailedBatchAsync(
        Exception failure,
        ReadOnlyMemory<TIn> inputs,
        ReadOnlyMemory<TOut> outputs,
        ReadOnlyMemory<CompletionSlot> slots)
    {
        var partial = failure as PartialBatchException;
        var cause = partial?.Cause ?? failure;
        var isolate = this.isItemFault?.Invoke(cause) == true ? this.isolateItemAsync : null;
        for (int i = 0; i < inputs.Length; i++)
        {
            if (partial is not null && i < 64 && (partial.Committed & (1UL << i)) != 0)
            {
                slots.Span[i].CompleteResult(outputs.Span[i]);
                continue;
            }

            if (isolate is null)
            {
                slots.Span[i].CompleteException(cause);
                continue;
            }

            await CompleteSingleIsolatedAsync(isolate, inputs.Span[i], slots.Span[i], this.lifetimeToken);
        }
    }

    private static async ValueTask CompleteSingleIsolatedAsync(
        Func<TIn, CancellationToken, ValueTask<TOut>> isolate,
        TIn item,
        CompletionSlot slot,
        CancellationToken cancellationToken)
    {
        try
        {
            TOut result = await isolate(item, cancellationToken);
            slot.CompleteResult(result);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            slot.CompleteException(ex);
        }
    }

    private static void CompleteBatchSlots(Span<CompletionSlot> slots, Span<TOut> outputs)
    {
        for (int i = 0; i < slots.Length; i++)
        {
            slots[i].CompleteResult(outputs[i]);
        }
    }

    private void ReleaseActiveFlushSlot(bool recheckPending)
    {
        bool startAnother = false;
        lock (this.gate)
        {
            this.activeFlushes = Math.Max(0, this.activeFlushes - 1);
            if (recheckPending && !this.disposed && this.pending.Count > 0 && this.activeFlushes < this.maxConcurrency)
            {
                this.lingerArmed = false;
                this.activeFlushes++;
                startAnother = true;
            }
        }

        if (startAnother)
        {
            this.LaunchFlushWorker();
        }
    }

    private CompletionSlot RentSlot()
    {
        if (this.slotPool.TryPop(out var reused))
        {
            Interlocked.Decrement(ref this.pooledSlotCount);
            return reused;
        }

        return new CompletionSlot(this);
    }

    private void ReturnSlot(CompletionSlot slot)
    {
        if (Interlocked.Increment(ref this.pooledSlotCount) <= this.maxPooledSlots)
        {
            this.slotPool.Push(slot);
            return;
        }

        Interlocked.Decrement(ref this.pooledSlotCount);
    }

    private readonly record struct PendingEntry(TIn Item, CompletionSlot Slot);

    [ResourcePrimitive]
    private readonly struct FlushWorkerScope(GroupCommitLane<TIn, TOut> owner) : IDisposable
    {
        public void Dispose() => owner.ReleaseActiveFlushSlot(recheckPending: true);
    }

    [ResourcePrimitive]
    private sealed class CompletionSlot(GroupCommitLane<TIn, TOut> owner) : IValueTaskSource<TOut>, IDisposable
    {
        private const int StatePending = 0;
        private const int StateDispatched = 1;
        private const int StateCancelled = 2;
        private const int StateCompleted = 3;

        private ManualResetValueTaskSourceCore<TOut> core = new() { RunContinuationsAsynchronously = true };
        private CancellationTokenRegistration cancellationRegistration;
        private int state;
        private int remainingRefs;

        internal short Token => this.core.Version;

        public void Dispose()
        {
            this.cancellationRegistration.Dispose();
            this.cancellationRegistration = default;
        }

        internal void RegisterCancellation(CancellationToken cancellationToken)
        {
            Volatile.Write(ref this.state, StatePending);
            Volatile.Write(ref this.remainingRefs, 2);
            if (cancellationToken.CanBeCanceled)
            {
                this.cancellationRegistration = cancellationToken.UnsafeRegister(static s => ((CompletionSlot)s!).TryCancelBeforeDispatch(), this);
            }
        }

        internal bool TryClaimForDispatch() =>
            Interlocked.CompareExchange(ref this.state, StateDispatched, StatePending) == StatePending;

        internal void CompleteResult(TOut result)
        {
            this.Dispose();
            Volatile.Write(ref this.state, StateCompleted);
            this.core.SetResult(result);
            this.ReleaseProducerReference();
        }

        internal void CompleteException(Exception error)
        {
            this.Dispose();
            Volatile.Write(ref this.state, StateCompleted);
            this.core.SetException(error);
            this.ReleaseProducerReference();
        }

        internal void CompleteDisposed()
        {
            int prior = Interlocked.Exchange(ref this.state, StateCompleted);
            if (prior is not (StateCancelled or StateCompleted))
            {
                this.Dispose();
                this.core.SetException(new ObjectDisposedException(nameof(GroupCommitLane<TIn, TOut>)));
            }

            this.ReleaseProducerReference();
        }

        internal void ReleaseProducerReference()
        {
            if (Interlocked.Decrement(ref this.remainingRefs) == 0)
            {
                this.ResetAndReturn();
            }
        }

        public TOut GetResult(short token)
        {
            using var recycle = new SlotConsumerReleaseScope(this);
            return this.core.GetResult(token);
        }

        public ValueTaskSourceStatus GetStatus(short token) => this.core.GetStatus(token);

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
            this.core.OnCompleted(continuation, state, token, flags);

        private void TryCancelBeforeDispatch()
        {
            if (Interlocked.CompareExchange(ref this.state, StateCancelled, StatePending) != StatePending)
            {
                return;
            }

            this.cancellationRegistration = default;
            this.core.SetException(new OperationCanceledException());
        }

        private void ReleaseConsumerReference()
        {
            if (Interlocked.Decrement(ref this.remainingRefs) == 0)
            {
                this.ResetAndReturn();
            }
        }

        private void ResetAndReturn()
        {
            this.Dispose();
            this.core.Reset();
            Volatile.Write(ref this.state, StatePending);
            owner.ReturnSlot(this);
        }

        [ResourcePrimitive]
        private readonly struct SlotConsumerReleaseScope(CompletionSlot slot) : IDisposable
        {
            public void Dispose() => slot.ReleaseConsumerReference();
        }
    }
}
