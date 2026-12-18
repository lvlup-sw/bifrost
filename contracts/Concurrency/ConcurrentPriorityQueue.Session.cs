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
        private int _ops;
        private int _stuckEnqIndex;
        private int _stuckEnqRemaining;
        private int _stuckDeqI;
        private int _stuckDeqJ;
        private int _stuckDeqRemaining;

        internal WorkerSession(ConcurrentPriorityQueue<TElement, TPriority> queue)
        {
            _queue = queue;
            _seed = unchecked((ulong)Random.Shared.NextInt64()) | 1UL;
            _cpuId = ThreadHandle.MapProcessorToTopologicalRank(Thread.GetCurrentProcessorId());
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
            if (q._boundedCapacity <= 0 && q._emptyStripe is null && q._stickiness == 1)
            {
                int mask = q._subQueueMask;
                int idx = q._localityBias
                    ? NextLocalityEnqueueIndex(mask, q._localityMask, q._localityCpuShift)
                    : (int)(ThreadHandle.AdvanceSeed(ref _seed) & (ulong)mask);
                if (q._queues[idx].TryLockedPush(element, priority))
                {
                    return true;
                }
            }

            return TryEnqueueSessionSlow(q, element, priority);
        }

        /// <summary>Attempts to remove one of the smallest-priority elements using this session's inline sampling state.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryDequeue([MaybeNullWhen(false)] out TElement element, [MaybeNullWhen(false)] out TPriority priority)
        {
            ConcurrentPriorityQueue<TElement, TPriority> q = _queue ?? ThrowUninitialized();
            SubQueue<TElement, TPriority>[] queues = q._queues;
            int mask = q._subQueueMask;
            int stickiness = q._stickiness;
            ulong[]? arena = q._topArena;
            int i = 0;

            if (TopSlot<TPriority>.UsesInline && arena is not null)
            {
                ref ulong arenaBase = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(arena), q._topArenaBase);
                for (int round = 0; round < SampleRounds; round++)
                {
                    int j;
                    if (mask == 0)
                    {
                        i = 0;
                        j = 0;
                    }
                    else if (stickiness == 1)
                    {
                        if (q._localityBias && round == 0)
                        {
                            NextLocalityTwoDistinct(mask, q._localityMask, q._localityCpuShift, out i, out j);
                        }
                        else
                        {
                            NextTwoDistinct(mask, out i, out j);
                        }
                    }
                    else
                    {
                        NextStickyPair(mask, stickiness, out i, out j);
                    }

                    bool iFinite = TopSlot<TPriority>.TryReadInline(
                        ref Unsafe.Add(ref arenaBase, i << TopSlotArena.StrideShift),
                        out TPriority topI,
                        out bool emptyI) && !emptyI;
                    bool jFinite = TopSlot<TPriority>.TryReadInline(
                        ref Unsafe.Add(ref arenaBase, j << TopSlotArena.StrideShift),
                        out TPriority topJ,
                        out bool emptyJ) && !emptyJ;

                    int chosenIndex = (iFinite && jFinite)
                        ? (q.CompareEffective(topI, topJ) <= 0 ? i : j)
                        : (jFinite ? j : i);

                    if (queues[chosenIndex].TryLockedPop(out element, out priority) == SubQueuePopStatus.Success)
                    {
                        return true;
                    }

                    if (stickiness > 1)
                    {
                        _stuckDeqRemaining = 0;
                    }
                }

                return q.TryDequeueSlow(i, out element, out priority);
            }

            return q.TryDequeue(out element, out priority);
        }

        /// <summary>Enqueues a batch of entries using lock-amortized stripe insertion.</summary>
        public void EnqueueRange(ReadOnlySpan<(TElement Element, TPriority Priority)> items)
        {
            ConcurrentPriorityQueue<TElement, TPriority> q = _queue ?? ThrowUninitialized();
            q.EnqueueRange(items);
        }

        /// <summary>Attempts to enqueue as many prefix entries from <paramref name="items"/> as capacity allows.</summary>
        public int TryEnqueueRange(ReadOnlySpan<(TElement Element, TPriority Priority)> items)
        {
            ConcurrentPriorityQueue<TElement, TPriority> q = _queue ?? ThrowUninitialized();
            return q.TryEnqueueRange(items);
        }

        /// <summary>Attempts to dequeue up to <c>destination.Length</c> entries into <paramref name="destination"/>.</summary>
        public int TryDequeueRange(Span<(TElement Element, TPriority Priority)> destination)
        {
            ConcurrentPriorityQueue<TElement, TPriority> q = _queue ?? ThrowUninitialized();
            return q.TryDequeueRange(destination);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private bool TryEnqueueSessionSlow(
            ConcurrentPriorityQueue<TElement, TPriority> q,
            TElement element,
            TPriority priority)
        {
            if (q._boundedCapacity > 0 || q._emptyStripe is not null)
            {
                return q.TryEnqueue(element, priority);
            }

            SubQueue<TElement, TPriority>[] queues = q._queues;
            int mask = q._subQueueMask;
            int stickiness = q._stickiness;
            int misses = 1;

            if (stickiness == 1)
            {
                while (true)
                {
                    int idx = (int)(ThreadHandle.AdvanceSeed(ref _seed) & (ulong)mask);
                    if (queues[idx].TryLockedPush(element, priority))
                    {
                        return true;
                    }

                    if ((++misses & 3) == 0)
                    {
                        Thread.SpinWait(1);
                    }
                }
            }

            while (true)
            {
                int idx = NextStickyIndex(mask, stickiness);
                if (queues[idx].TryLockedPush(element, priority))
                {
                    return true;
                }

                _stuckEnqRemaining = 0;
                if ((++misses & 3) == 0)
                {
                    Thread.SpinWait(1);
                }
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
            => _cpuId = ThreadHandle.MapProcessorToTopologicalRank(Thread.GetCurrentProcessorId());

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int NextLocalityEnqueueIndex(int mask, int localMask, int cpuShift)
        {
            ulong r = ThreadHandle.AdvanceSeed(ref _seed);
            if ((r & 7UL) != 0UL)
            {
                int clusterBase = ThreadHandle.ComputeClusterBase(GetTopologicalRankHint(), mask, localMask, cpuShift);
                return clusterBase | ((int)(r >> 3) & localMask);
            }

            return (int)(r >> 3) & mask;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void NextTwoDistinct(int mask, out int i, out int j)
        {
            ulong r = ThreadHandle.AdvanceSeed(ref _seed);
            i = (int)r & mask;
            int offset = (int)(((r >> 32) * (uint)mask) >> 32) + 1;
            j = (i + offset) & mask;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void NextLocalityTwoDistinct(int mask, int localMask, int cpuShift, out int i, out int j)
        {
            ulong r = ThreadHandle.AdvanceSeed(ref _seed);
            int clusterBase = ThreadHandle.ComputeClusterBase(GetTopologicalRankHint(), mask, localMask, cpuShift);
            i = clusterBase | ((int)r & localMask);
            int offset = (int)(((r >> 32) * (uint)mask) >> 32) + 1;
            j = (i + offset) & mask;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int NextStickyIndex(int mask, int stickiness)
        {
            if (_stuckEnqRemaining > 0)
            {
                _stuckEnqRemaining--;
                return _stuckEnqIndex;
            }

            _stuckEnqIndex = (int)(ThreadHandle.AdvanceSeed(ref _seed) & (ulong)mask);
            _stuckEnqRemaining = stickiness - 1;
            return _stuckEnqIndex;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void NextStickyPair(int mask, int stickiness, out int i, out int j)
        {
            if (_stuckDeqRemaining > 0)
            {
                _stuckDeqRemaining--;
                i = _stuckDeqI;
                j = _stuckDeqJ;
                return;
            }

            NextTwoDistinct(mask, out i, out j);
            _stuckDeqI = i;
            _stuckDeqJ = j;
            _stuckDeqRemaining = stickiness - 1;
        }

        [DoesNotReturn]
        private static ConcurrentPriorityQueue<TElement, TPriority> ThrowUninitialized()
            => throw new InvalidOperationException("The WorkerSession was not initialized via CreateSession().");
    }
}
