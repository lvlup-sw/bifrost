// =============================================================================
// <copyright file="ConcurrentPriorityQueue.Session.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Bifrost.Concurrency;

/// <content>
/// Zero-TLS caller-owned worker session for dedicated producer/consumer threads and async worker loops.
/// </content>
public sealed partial class ConcurrentPriorityQueue<TElement, TPriority>
{
    /// <summary>
    /// Creates an unshared caller-owned <see cref="WorkerSession"/> seeded for low-overhead operations
    /// that bypass <c>[ThreadStatic]</c> thread-handle lookups.
    /// </summary>
    /// <returns>A new <see cref="WorkerSession"/> bound to this queue.</returns>
    public WorkerSession CreateSession() => new(this);

    /// <summary>
    /// A non-thread-safe, zero-allocation session token carrying inline PRNG, stickiness, and CPU-locality
    /// state for a single logical worker operating on a <see cref="ConcurrentPriorityQueue{TElement, TPriority}"/>.
    /// </summary>
    public struct WorkerSession
    {
        private readonly ConcurrentPriorityQueue<TElement, TPriority> _queue;
        private ulong _seed;
        private int _cpuId;
        private int _clusterIndex;
        private int _ops;
        private int _stuckEnqIndex;
        private int _stuckEnqMask;
        private int _stuckEnqRemaining;
        private int _stuckDeqI;
        private int _stuckDeqJ;
        private int _stuckDeqMask;
        private int _stuckDeqRemaining;

        internal WorkerSession(ConcurrentPriorityQueue<TElement, TPriority> queue)
        {
            _queue = queue;
            _seed = unchecked((ulong)Random.Shared.NextInt64()) | 1UL;
            int cpu = Thread.GetCurrentProcessorId();
            _cpuId = ThreadHandle.MapProcessorToTopologicalRank(cpu);
            _clusterIndex = ThreadHandle.MapProcessorToClusterIndex(cpu);
        }

        /// <summary>Adds an element with the specified priority using this session's inline sampling state.</summary>
        public void Enqueue(TElement element, TPriority priority)
        {
            if (!TryEnqueue(element, priority))
            {
                throw new InvalidOperationException("The queue is full and cannot accept additional elements.");
            }
        }

        /// <summary>Attempts to add an element with the specified priority using this session's inline sampling state.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryEnqueue(TElement element, TPriority priority)
        {
            ConcurrentPriorityQueue<TElement, TPriority> q = _queue ?? ThrowUninitialized();
            if (q.IsAutoLocalityEnabled)
            {
                int op = _ops++;
                if ((op & 63) == 0)
                {
                    RefreshProcessorId();
                }

                q.ObserveProducerCluster(_clusterIndex, op);
                if (q._isElastic && (op & LocalityWindowMask) == 0)
                {
                    q.OnElasticWindowTick();
                }
            }
            else if (q._isElastic && (_ops++ & LocalityWindowMask) == 0)
            {
                q.OnElasticWindowTick();
            }

            bool useLocality = q.IsLocalityActiveFast;
            if (q._boundedCapacity <= 0 && q._emptyStripe is null && q._stickiness == 1)
            {
                int mask = q.ReadEnqueueStripeMask();
                int idx = useLocality
                    ? NextLocalityEnqueueIndex(mask, q._localityMask, q.ReadLocalityCpuShift())
                    : (int)(ThreadHandle.AdvanceSeed(ref _seed) & (ulong)mask);
                if (q._queues[idx].TryLockedPush(element, priority))
                {
                    return true;
                }

                if (q._isElastic)
                {
                    q.RecordElasticContention();
                }
            }

            return TryEnqueueSessionSlow(q, element, priority, useLocality);
        }

        /// <summary>Attempts to remove one of the smallest-priority elements using this session's inline sampling state.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryDequeue([MaybeNullWhen(false)] out TElement element, [MaybeNullWhen(false)] out TPriority priority)
        {
            ConcurrentPriorityQueue<TElement, TPriority> q = _queue ?? ThrowUninitialized();
            SubQueue<TElement, TPriority>[] queues = q._queues;
            int mask = q.ReadDequeueStripeMask();
            int stickiness = q._stickiness;
            ulong[]? arena = q._topArena;
            bool useLocality = q.IsLocalityActiveFast;
            int i = 0;

            if (TopSlot<TPriority>.UsesInline && arena is not null)
            {
                ref ulong arenaBase = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(arena), q._topArenaBase);
                for (int round = 0; round < SampleRounds; round++)
                {
                    SampleDequeuePair(q, mask, stickiness, useLocality, round, out i, out int j);
                    int chosenIndex = q.SelectArenaChoice(ref arenaBase, i, j);
                    if (chosenIndex >= 0)
                    {
                        SubQueuePopStatus popStatus = queues[chosenIndex].TryLockedPop(out element, out priority);
                        if (popStatus == SubQueuePopStatus.Success)
                        {
                            return true;
                        }

                        if (popStatus == SubQueuePopStatus.Contended && q._isElastic)
                        {
                            q.RecordElasticContention();
                            mask = Volatile.Read(ref q._dequeueStripeMask);
                        }
                    }

                    if (stickiness > 1)
                    {
                        _stuckDeqRemaining = 0;
                    }
                }

                return q.TryDequeueSlow(i, out element, out priority);
            }

            return TryDequeueSessionNonArena(q, useLocality, out element, out priority);
        }

        /// <summary>Enqueues a batch of entries using lock-amortized stripe insertion and this session's inline state.</summary>
        public void EnqueueRange(ReadOnlySpan<(TElement Element, TPriority Priority)> items)
        {
            ConcurrentPriorityQueue<TElement, TPriority> q = _queue ?? ThrowUninitialized();
            if (items.IsEmpty)
            {
                return;
            }

            int topoRank = RefreshIfNeededForBatch(q, observeProducer: true);
            q.EnqueueRangeWithSeed(ref _seed, topoRank, items, q.IsLocalityActiveFast);
        }

        /// <summary>Attempts to enqueue as many prefix entries from <paramref name="items"/> as capacity allows.</summary>
        public int TryEnqueueRange(ReadOnlySpan<(TElement Element, TPriority Priority)> items)
        {
            ConcurrentPriorityQueue<TElement, TPriority> q = _queue ?? ThrowUninitialized();
            if (items.IsEmpty)
            {
                return 0;
            }

            int topoRank = RefreshIfNeededForBatch(q, observeProducer: true);
            return q.TryEnqueueRangeWithSeed(ref _seed, topoRank, items, q.IsLocalityActiveFast);
        }

        /// <summary>Attempts to dequeue up to <c>destination.Length</c> entries into <paramref name="destination"/>.</summary>
        public int TryDequeueRange(Span<(TElement Element, TPriority Priority)> destination)
        {
            ConcurrentPriorityQueue<TElement, TPriority> q = _queue ?? ThrowUninitialized();
            if (destination.IsEmpty)
            {
                return 0;
            }

            int topoRank = RefreshIfNeededForBatch(q, observeProducer: false);
            return q.TryDequeueRangeWithSeed(ref _seed, topoRank, destination, q.IsLocalityActiveFast);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int RefreshIfNeededForBatch(ConcurrentPriorityQueue<TElement, TPriority> q, bool observeProducer)
        {
            int op = _ops++;
            if ((op & 63) == 0)
            {
                RefreshProcessorId();
            }

            if (observeProducer)
            {
                if (q.IsAutoLocalityEnabled)
                {
                    q.ObserveProducerCluster(_clusterIndex, op);
                }

                if (q._isElastic && (op & LocalityWindowMask) == 0)
                {
                    q.OnElasticWindowTick();
                }
            }

            return _cpuId;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void SampleDequeuePair(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            int mask,
            int stickiness,
            bool useLocality,
            int round,
            out int i,
            out int j)
        {
            if (mask == 0)
            {
                i = 0;
                j = 0;
            }
            else if (stickiness == 1)
            {
                if (useLocality && round == 0)
                {
                    NextLocalityTwoDistinct(mask, q._localityMask, q.ReadLocalityCpuShift(), out i, out j);
                }
                else
                {
                    NextTwoDistinct(mask, out i, out j);
                }
            }
            else if (useLocality && round == 0)
            {
                NextStickyLocalityPair(mask, q._localityMask, q.ReadLocalityCpuShift(), stickiness, out i, out j);
            }
            else
            {
                NextStickyPair(mask, stickiness, out i, out j);
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private bool TryDequeueSessionNonArena(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            bool useLocality,
            [MaybeNullWhen(false)] out TElement element,
            [MaybeNullWhen(false)] out TPriority priority)
        {
            SubQueue<TElement, TPriority>[] queues = q._queues;
            int mask = q.ReadDequeueStripeMask();
            int stickiness = q._stickiness;
            bool eagerStripes = q._emptyStripe is null;
            int i = 0;

            for (int round = 0; round < SampleRounds; round++)
            {
                SampleDequeuePair(q, mask, stickiness, useLocality, round, out i, out int j);
                SubQueue<TElement, TPriority> qI = eagerStripes ? queues[i] : Volatile.Read(ref queues[i]);
                SubQueue<TElement, TPriority> qJ = eagerStripes ? queues[j] : Volatile.Read(ref queues[j]);
                int chosenIndex = q.SelectStripeChoice(qI, qJ, i, j);
                if (chosenIndex >= 0)
                {
                    SubQueuePopStatus popStatus = (chosenIndex == i ? qI : qJ).TryLockedPop(out element, out priority);
                    if (popStatus == SubQueuePopStatus.Success)
                    {
                        return true;
                    }

                    if (popStatus == SubQueuePopStatus.Contended && q._isElastic)
                    {
                        q.RecordElasticContention();
                        mask = Volatile.Read(ref q._dequeueStripeMask);
                    }
                }

                if (stickiness > 1)
                {
                    _stuckDeqRemaining = 0;
                }
            }

            return q.TryDequeueSlow(i, out element, out priority);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private bool TryEnqueueSessionSlow(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            TElement element,
            TPriority priority,
            bool useLocality)
        {
            if (q._boundedCapacity > 0)
            {
                return TryEnqueueBoundedSession(q, element, priority, useLocality);
            }

            SubQueue<TElement, TPriority>[] queues = q._queues;
            SubQueue<TElement, TPriority>? emptyStripe = q._emptyStripe;
            int mask = q.ReadEnqueueStripeMask();
            int stickiness = q._stickiness;
            int misses = 0;

            if (emptyStripe is null)
            {
                if (stickiness == 1)
                {
                    misses = 1;
                    while (true)
                    {
                        int idx = (int)(ThreadHandle.AdvanceSeed(ref _seed) & (ulong)mask);
                        if (queues[idx].TryLockedPush(element, priority))
                        {
                            return true;
                        }

                        if (q._isElastic)
                        {
                            q.RecordElasticContention();
                            mask = Volatile.Read(ref q._enqueueStripeMask);
                        }

                        if ((++misses & 3) == 0)
                        {
                            Thread.SpinWait(1);
                        }
                    }
                }

                while (true)
                {
                    int idx = useLocality && misses == 0
                        ? NextStickyLocalityIndex(mask, q._localityMask, q.ReadLocalityCpuShift(), stickiness)
                        : NextStickyIndex(mask, stickiness);
                    if (queues[idx].TryLockedPush(element, priority))
                    {
                        return true;
                    }

                    _stuckEnqRemaining = 0;
                    if (q._isElastic)
                    {
                        q.RecordElasticContention();
                        mask = Volatile.Read(ref q._enqueueStripeMask);
                    }

                    if ((++misses & 3) == 0)
                    {
                        Thread.SpinWait(1);
                    }
                }
            }

            while (true)
            {
                int idx = stickiness == 1
                    ? (useLocality && misses == 0
                        ? NextLocalityEnqueueIndex(mask, q._localityMask, q.ReadLocalityCpuShift())
                        : (int)(ThreadHandle.AdvanceSeed(ref _seed) & (ulong)mask))
                    : (useLocality && misses == 0
                        ? NextStickyLocalityIndex(mask, q._localityMask, q.ReadLocalityCpuShift(), stickiness)
                        : NextStickyIndex(mask, stickiness));
                SubQueue<TElement, TPriority> stripe = Volatile.Read(ref queues[idx]);
                if (stripe == emptyStripe)
                {
                    stripe = q.MaterializeDeferredStripe(queues, idx, emptyStripe);
                }

                if (stripe.TryLockedPush(element, priority))
                {
                    return true;
                }

                if (stickiness > 1)
                {
                    _stuckEnqRemaining = 0;
                }

                if (q._isElastic)
                {
                    q.RecordElasticContention();
                    mask = Volatile.Read(ref q._enqueueStripeMask);
                }

                if ((++misses & 3) == 0)
                {
                    Thread.SpinWait(1);
                }
            }
        }

        private bool TryEnqueueBoundedSession(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            TElement element,
            TPriority priority,
            bool useLocality)
        {
            SubQueue<TElement, TPriority>[] queues = q._queues;
            SubQueue<TElement, TPriority>? emptyStripe = q._emptyStripe;
            int mask = q.ReadEnqueueStripeMask();
            int stickiness = q._stickiness;
            int idx = stickiness == 1
                ? (useLocality ? NextLocalityEnqueueIndex(mask, q._localityMask, q.ReadLocalityCpuShift()) : (int)(ThreadHandle.AdvanceSeed(ref _seed) & (ulong)mask))
                : (useLocality ? NextStickyLocalityIndex(mask, q._localityMask, q.ReadLocalityCpuShift(), stickiness) : NextStickyIndex(mask, stickiness));
            if ((q._returns is null || !q._returns.TryTake(1)) && q.ReserveBulkBoundedSlots(1, requireAll: true) == 0)
            {
                return false;
            }

            try
            {
                while (true)
                {
                    SubQueue<TElement, TPriority> stripe = emptyStripe is null ? queues[idx] : Volatile.Read(ref queues[idx]);
                    if (stripe == emptyStripe)
                    {
                        stripe = q.MaterializeDeferredStripe(queues, idx, emptyStripe!);
                    }

                    if (stripe.TryLockedPush(element, priority))
                    {
                        return true;
                    }

                    if (stickiness > 1)
                    {
                        _stuckEnqRemaining = 0;
                    }

                    if (q._isElastic)
                    {
                        q.RecordElasticContention();
                        mask = Volatile.Read(ref q._enqueueStripeMask);
                    }

                    idx = stickiness == 1
                        ? (int)(ThreadHandle.AdvanceSeed(ref _seed) & (ulong)mask)
                        : NextStickyIndex(mask, stickiness);
                }
            }
            catch
            {
                Interlocked.Decrement(ref q._boundedCounter![SubQueue<TElement, TPriority>.BoundedCounterSlot]);
                throw;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int GetTopologicalRankHint()
        {
            if ((_ops++ & 63) == 0)
            {
                RefreshProcessorId();
            }

            return _cpuId;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private void RefreshProcessorId()
        {
            int cpu = Thread.GetCurrentProcessorId();
            _cpuId = ThreadHandle.MapProcessorToTopologicalRank(cpu);
            _clusterIndex = ThreadHandle.MapProcessorToClusterIndex(cpu);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int NextLocalityEnqueueIndex(int mask, int localMask, int cpuShift)
            => ThreadHandle.NextLocalityEnqueueIndex(ref _seed, GetTopologicalRankHint(), mask, localMask, cpuShift);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void NextTwoDistinct(int mask, out int i, out int j)
            => ThreadHandle.NextTwoDistinct(ref _seed, mask, out i, out j);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void NextLocalityTwoDistinct(int mask, int localMask, int cpuShift, out int i, out int j)
            => ThreadHandle.NextLocalityTwoDistinct(ref _seed, GetTopologicalRankHint(), mask, localMask, cpuShift, out i, out j);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int NextStickyIndex(int mask, int stickiness)
        {
            if (_stuckEnqRemaining > 0 && _stuckEnqMask == mask)
            {
                _stuckEnqRemaining--;
                return _stuckEnqIndex;
            }

            _stuckEnqIndex = (int)(ThreadHandle.AdvanceSeed(ref _seed) & (ulong)mask);
            _stuckEnqMask = mask;
            _stuckEnqRemaining = stickiness - 1;
            return _stuckEnqIndex;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int NextStickyLocalityIndex(int mask, int localMask, int cpuShift, int stickiness)
        {
            if (_stuckEnqRemaining > 0 && _stuckEnqMask == mask)
            {
                _stuckEnqRemaining--;
                return _stuckEnqIndex;
            }

            _stuckEnqIndex = NextLocalityEnqueueIndex(mask, localMask, cpuShift);
            _stuckEnqMask = mask;
            _stuckEnqRemaining = stickiness - 1;
            return _stuckEnqIndex;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void NextStickyPair(int mask, int stickiness, out int i, out int j)
        {
            if (_stuckDeqRemaining > 0 && _stuckDeqMask == mask)
            {
                _stuckDeqRemaining--;
                i = _stuckDeqI;
                j = _stuckDeqJ;
                return;
            }

            NextTwoDistinct(mask, out i, out j);
            _stuckDeqI = i;
            _stuckDeqJ = j;
            _stuckDeqMask = mask;
            _stuckDeqRemaining = stickiness - 1;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void NextStickyLocalityPair(int mask, int localMask, int cpuShift, int stickiness, out int i, out int j)
        {
            if (_stuckDeqRemaining > 0 && _stuckDeqMask == mask)
            {
                _stuckDeqRemaining--;
                i = _stuckDeqI;
                j = _stuckDeqJ;
                return;
            }

            NextLocalityTwoDistinct(mask, localMask, cpuShift, out i, out j);
            _stuckDeqI = i;
            _stuckDeqJ = j;
            _stuckDeqMask = mask;
            _stuckDeqRemaining = stickiness - 1;
        }

        [DoesNotReturn]
        private static ConcurrentPriorityQueue<TElement, TPriority> ThrowUninitialized()
            => throw new InvalidOperationException("The WorkerSession was not initialized via CreateSession().");
    }
}
