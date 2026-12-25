// =============================================================================
// <copyright file="ConcurrentPriorityQueue.Enqueue.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Concurrency;

/// <content>
/// Random insertion routing with try-lock resampling. Contention retries are unbounded;
/// the processor-based stripe count does not bound the number of participating threads.
/// </content>
public sealed partial class ConcurrentPriorityQueue<TElement, TPriority>
{
    /// <summary>
    /// Adds an element with the specified priority to the queue.
    /// </summary>
    /// <param name="element">
    /// The element to enqueue. May be <see langword="null"/> when <typeparamref name="TElement"/>
    /// is a nullable type; elements flow through opaquely and only the priority is ordered
    /// (the <see cref="PriorityQueue{TElement, TPriority}"/> precedent).
    /// </param>
    /// <param name="priority">The priority that orders the element; passed to the queue's comparer.</param>
    /// <remarks>
    /// <para>
    /// Unbounded queues have no capacity rejection; comparer exceptions still propagate.
    /// </para>
    /// <para>
    /// Bounded queues (constructed with a positive <c>boundedCapacity</c>) throw
    /// <see cref="InvalidOperationException"/> when the queue is full; use
    /// <see cref="TryEnqueue"/> for the non-throwing variant. The bounded-capacity gate
    /// reserves a slot atomically before any sub-queue is touched, so a full queue is rejected
    /// without mutating any stripe. The throw is reachable only on a bounded, full queue. On an
    /// unbounded queue <see cref="TryEnqueue"/> always returns <see langword="true"/>, so this method
    /// never throws for capacity.
    /// </para>
    /// <para>
    /// <b>Thread Safety:</b> This method is thread-safe and may be called concurrently from
    /// multiple threads. It scatters across the lock-striped sub-queues and never blocks on a
    /// contended sub-queue: a contended lock triggers a fresh random resample.
    /// </para>
    /// </remarks>
    /// <exception cref="InvalidOperationException">
    /// The queue is bounded (constructed with a positive <c>boundedCapacity</c>) and full.
    /// </exception>
    public void Enqueue(TElement element, TPriority priority)
    {
        if (!TryEnqueue(element, priority))
        {
            throw new InvalidOperationException("The queue is full and cannot accept additional elements.");
        }
    }

    /// <summary>
    /// Attempts to add an element with the specified priority to the queue using try-lock resampling. Completion time is unbounded.
    /// </summary>
    /// <param name="element">
    /// The element to enqueue. May be <see langword="null"/> when <typeparamref name="TElement"/>
    /// is a nullable type (the <see cref="PriorityQueue{TElement, TPriority}"/> precedent).
    /// </param>
    /// <param name="priority">The priority that orders the element; passed to the queue's comparer.</param>
    /// <returns>
    /// <see langword="true"/> when the element was added. On an unbounded queue this is always
    /// <see langword="true"/>; on a bounded queue (constructed with a positive
    /// <c>boundedCapacity</c>) it is <see langword="false"/> when the queue is full.
    /// </returns>
    /// <remarks>
    /// <para>
    /// Bounded queues reserve one slot before trying a stripe lock. Large queues can reuse a
    /// locally returned slot. If the shared counter has no room, the queue collects all returns
    /// before deciding whether to reject the entry.
    /// </para>
    /// <para>
    /// <b>Thread Safety:</b> This method is thread-safe and may be called concurrently from
    /// multiple threads. It scatters across the lock-striped sub-queues and never blocks on a
    /// contended sub-queue: a contended lock triggers a fresh random resample.
    /// </para>
    /// </remarks>
    public bool TryEnqueue(TElement element, TPriority priority)
        => EnqueueCore(element, priority);

    /// <summary>
    /// Scatters an element into a random sub-queue, resampling a fresh random index whenever the
    /// chosen sub-queue's lock is contended. This is the single mutation entry point that
    /// both public enqueue methods funnel through.
    /// </summary>
    /// <param name="element">The element to store.</param>
    /// <param name="priority">The priority that orders the element.</param>
    /// <returns>
    /// <see langword="true"/> when the element was stored; <see langword="false"/> when the queue is
    /// bounded and the reservation gate found it full (the unbounded path always returns
    /// <see langword="true"/>).
    /// </returns>
    /// <remarks>
    /// <para>
    /// A bounded enqueue reserves one slot before the resample loop. A failed push returns
    /// that reservation to the shared counter, including when it came from a return cache.
    /// </para>
    /// <para>
    /// The unbounded path executes no atomic: the reservation is guarded by
    /// <c>_boundedCapacity &gt; 0</c> over the readonly <c>_boundedCapacity</c> field, so an
    /// unbounded queue (<c>_boundedCapacity &lt; 0</c>) runs no
    /// <see cref="System.Threading.Interlocked"/> instruction against the shared gate and the loop
    /// is unchanged from the unbounded design.
    /// </para>
    /// <para>
    /// <c>ThreadHandle.Current</c> is resolved before the reservation. Thus an initialization failure
    /// cannot leak a reservation, and the retry loop does not need initialization inside its
    /// <c>try</c>.
    /// </para>
    /// <para>
    /// A failed <c>TryLockedPush</c> means contention. The call to <c>ResetStickyEnqueue</c> ends the
    /// sticky period, so the next iteration draws a fresh random index. This retry loop has no
    /// per-operation progress bound.
    /// </para>
    /// <para>
    /// The <c>catch</c> block covers a reservation that was taken when the element never landed in a
    /// sub-queue, for example a comparer or heap-path throw inside <c>TryLockedPush</c>. It releases
    /// the reservation, so a transient failure cannot permanently shrink the usable capacity of a
    /// bounded queue.
    /// </para>
    /// </remarks>
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
    private bool EnqueueCore(TElement element, TPriority priority)
    {
        ThreadHandle handle = ThreadHandle.Current;
        if (IsAutoLocalityEnabled)
        {
            int cluster = handle.GetClusterIndexHint(out int op);
            ObserveProducerCluster(cluster, op);
            if (_isElastic && (op & LocalityWindowMask) == 0)
            {
                OnElasticWindowTick();
            }
        }
        else if (_isElastic && (handle.NextOpCounter() & LocalityWindowMask) == 0)
        {
            OnElasticWindowTick();
        }

        bool useLocality = IsLocalityActiveFast;
        if (_boundedCapacity <= 0 && _emptyStripe is null && _stickiness == 1 && !useLocality)
        {
            if (_queues[handle.NextIndex(ReadEnqueueStripeMask())].TryLockedPush(element, priority))
            {
                return true;
            }

            if (_isElastic)
            {
                RecordElasticContention();
            }
        }

        return EnqueueCoreSlow(handle, element, priority, useLocality);
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private bool EnqueueCoreSlow(ThreadHandle handle, TElement element, TPriority priority, bool useLocality)
    {
        SubQueue<TElement, TPriority>[] queues = _queues;
        int mask = ReadEnqueueStripeMask();
        int stickiness = _stickiness;
        SubQueue<TElement, TPriority>? emptyStripe = _emptyStripe;

        if (_boundedCapacity > 0)
        {
            return EnqueueBounded(handle, queues, mask, stickiness, emptyStripe, element, priority, useLocality);
        }

        if (emptyStripe is null)
        {
            if (stickiness == 1)
            {
                if (useLocality)
                {
                    int localIdx = handle.NextLocalityEnqueueIndex(mask, _localityMask, ReadLocalityCpuShift());
                    if (queues[localIdx].TryLockedPush(element, priority))
                    {
                        return true;
                    }

                    if (_isElastic)
                    {
                        RecordElasticContention();
                        mask = Volatile.Read(ref _enqueueStripeMask);
                    }
                }

                int misses = 1;
                while (true)
                {
                    if (queues[handle.NextIndex(mask)].TryLockedPush(element, priority))
                    {
                        return true;
                    }

                    if (_isElastic)
                    {
                        RecordElasticContention();
                        mask = Volatile.Read(ref _enqueueStripeMask);
                    }

                    if ((++misses & 3) == 0)
                    {
                        Thread.SpinWait(1);
                    }
                }
            }

            int stickyMisses = 0;
            while (true)
            {
                int idx = useLocality && stickyMisses == 0
                    ? handle.NextStickyLocalityEnqueueIndex(mask, _localityMask, ReadLocalityCpuShift(), stickiness)
                    : handle.NextStickyIndex(mask, stickiness);
                if (queues[idx].TryLockedPush(element, priority))
                {
                    return true;
                }

                handle.ResetStickyEnqueue();
                if (_isElastic)
                {
                    RecordElasticContention();
                    mask = Volatile.Read(ref _enqueueStripeMask);
                }

                if ((++stickyMisses & 3) == 0)
                {
                    Thread.SpinWait(1);
                }
            }
        }

        int deferredMisses = 0;
        while (true)
        {
            int index = stickiness == 1
                ? (useLocality && deferredMisses == 0
                    ? handle.NextLocalityEnqueueIndex(mask, _localityMask, ReadLocalityCpuShift())
                    : handle.NextIndex(mask))
                : (useLocality && deferredMisses == 0
                    ? handle.NextStickyLocalityEnqueueIndex(mask, _localityMask, ReadLocalityCpuShift(), stickiness)
                    : handle.NextStickyIndex(mask, stickiness));
            var stripe = Volatile.Read(ref queues[index]);
            if (stripe == emptyStripe)
            {
                stripe = MaterializeDeferredStripe(queues, index, emptyStripe);
            }

            if (stripe.TryLockedPush(element, priority))
            {
                return true;
            }

            if (stickiness > 1)
            {
                handle.ResetStickyEnqueue();
            }

            if (_isElastic)
            {
                RecordElasticContention();
                mask = Volatile.Read(ref _enqueueStripeMask);
            }

            deferredMisses++;
        }
    }

    private bool EnqueueBounded(
        ThreadHandle handle,
        SubQueue<TElement, TPriority>[] queues,
        int mask,
        int stickiness,
        SubQueue<TElement, TPriority>? emptyStripe,
        TElement element,
        TPriority priority,
        bool useLocality)
    {
        int index = stickiness == 1
            ? (useLocality ? handle.NextLocalityEnqueueIndex(mask, _localityMask, ReadLocalityCpuShift()) : handle.NextIndex(mask))
            : (useLocality ? handle.NextStickyLocalityEnqueueIndex(mask, _localityMask, ReadLocalityCpuShift(), stickiness) : handle.NextStickyIndex(mask, stickiness));
        if ((_returns is null || !_returns.TryTake(1)) && ReserveBulkBoundedSlots(1, requireAll: true) == 0)
        {
            return false;
        }

        try
        {
            while (true)
            {
                SubQueue<TElement, TPriority> stripe = emptyStripe is null ? queues[index] : Volatile.Read(ref queues[index]);
                if (stripe == emptyStripe)
                {
                    stripe = MaterializeDeferredStripe(queues, index, emptyStripe!);
                }

                if (stripe.TryLockedPush(element, priority))
                {
                    return true;
                }

                if (stickiness > 1)
                {
                    handle.ResetStickyEnqueue();
                }

                if (_isElastic)
                {
                    RecordElasticContention();
                    mask = Volatile.Read(ref _enqueueStripeMask);
                }

                index = stickiness == 1 ? handle.NextIndex(mask) : handle.NextStickyIndex(mask, stickiness);
            }
        }
        catch
        {
            Interlocked.Decrement(ref _boundedCounter![SubQueue<TElement, TPriority>.BoundedCounterSlot]);
            throw;
        }
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private SubQueue<TElement, TPriority> MaterializeDeferredStripe(
        SubQueue<TElement, TPriority>[] queues,
        int index,
        SubQueue<TElement, TPriority> emptyStripe)
    {
        var candidate = new SubQueue<TElement, TPriority>(
            _comparer,
            index,
            _occupancy,
            _bufferCapacity,
            _boundedCounter,
            occupancyStrideShift: OccupancyStrideShift);
        var previous = Interlocked.CompareExchange(ref queues[index], candidate, emptyStripe);
        return previous == emptyStripe ? candidate : previous;
    }
}
