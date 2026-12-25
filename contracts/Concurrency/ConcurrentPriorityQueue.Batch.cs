// =============================================================================
// <copyright file="ConcurrentPriorityQueue.Batch.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Bifrost.Concurrency;

/// <content>
/// High-throughput lock-amortized batch insertion and two-choice batch removal.
/// </content>
public sealed partial class ConcurrentPriorityQueue<TElement, TPriority>
{
    private const int MaxBatchStripeChunk = 32;

    /// <summary>
    /// Adds every <c>(Element, Priority)</c> pair in <paramref name="items"/> to the queue, amortizing
    /// stripe lock acquisition, seqlock publication, and striped count updates across batches.
    /// </summary>
    /// <param name="items">The entries to enqueue.</param>
    /// <exception cref="InvalidOperationException">
    /// The queue is bounded and lacks sufficient remaining capacity to admit every entry in <paramref name="items"/>.
    /// </exception>
    public void EnqueueRange(ReadOnlySpan<(TElement Element, TPriority Priority)> items)
    {
        if (items.IsEmpty)
        {
            return;
        }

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
        int topoRank = useLocality ? handle.GetTopologicalRankHint() : 0;
        EnqueueRangeWithSeed(ref handle.SeedRef, topoRank, items, useLocality);
    }

    /// <summary>
    /// Attempts to add as many <c>(Element, Priority)</c> pairs from <paramref name="items"/> as the
    /// queue's capacity permits, returning the number of prefix entries admitted (<c>items.Length</c>
    /// on an unbounded queue).
    /// </summary>
    /// <param name="items">The entries to enqueue in prefix order.</param>
    /// <returns>The number of leading entries admitted into the queue.</returns>
    public int TryEnqueueRange(ReadOnlySpan<(TElement Element, TPriority Priority)> items)
    {
        if (items.IsEmpty)
        {
            return 0;
        }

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
        int topoRank = useLocality ? handle.GetTopologicalRankHint() : 0;
        return TryEnqueueRangeWithSeed(ref handle.SeedRef, topoRank, items, useLocality);
    }

    /// <summary>
    /// Attempts to remove up to <c>destination.Length</c> low-priority entries into <paramref name="destination"/>,
    /// amortizing stripe locks while bounding each stripe pop sequence against the two-choice runner-up
    /// priority so relaxed ordering quality is preserved.
    /// </summary>
    /// <param name="destination">The span that receives popped <c>(Element, Priority)</c> pairs.</param>
    /// <returns>
    /// The number of entries written to the prefix of <paramref name="destination"/>, or <c>0</c> if
    /// <paramref name="destination"/> is empty or the queue was observed empty across a full verification scan.
    /// </returns>
    /// <remarks>If a comparison throws, the exception's <see cref="Exception.Data"/> entry
    /// <c>Bifrost.DequeuedCount</c> gives the length of the prefix already removed and written.</remarks>
    public int TryDequeueRange(Span<(TElement Element, TPriority Priority)> destination)
    {
        if (destination.IsEmpty)
        {
            return 0;
        }

        ThreadHandle handle = ThreadHandle.Current;
        bool useLocality = IsLocalityActiveFast;
        int topoRank = useLocality ? handle.GetTopologicalRankHint() : 0;
        return TryDequeueRangeWithSeed(ref handle.SeedRef, topoRank, destination, useLocality);
    }

    internal void EnqueueRangeWithSeed(
        ref ulong seed,
        int topoRank,
        ReadOnlySpan<(TElement Element, TPriority Priority)> items,
        bool useLocality)
    {
        if (_boundedCapacity <= 0)
        {
            EnqueueRangeCore(ref seed, topoRank, items, useLocality);
            return;
        }

        int admitted = TryEnqueueRangeBounded(ref seed, topoRank, items, requireAll: true, useLocality);
        if (admitted < items.Length)
        {
            throw new InvalidOperationException("The queue is full and cannot accept all elements in the batch.");
        }
    }

    internal int TryEnqueueRangeWithSeed(
        ref ulong seed,
        int topoRank,
        ReadOnlySpan<(TElement Element, TPriority Priority)> items,
        bool useLocality)
    {
        if (_boundedCapacity <= 0)
        {
            EnqueueRangeCore(ref seed, topoRank, items, useLocality);
            return items.Length;
        }

        return TryEnqueueRangeBounded(ref seed, topoRank, items, requireAll: false, useLocality);
    }

    internal int TryDequeueRangeWithSeed(
        ref ulong seed,
        int topoRank,
        Span<(TElement Element, TPriority Priority)> destination,
        bool useLocality)
    {
        int totalPopped = 0;
        try
        {
            return TryDequeueRangeCore(ref seed, topoRank, destination, useLocality, ref totalPopped);
        }
        catch (Exception exception)
        {
            exception.Data["Bifrost.DequeuedCount"] = totalPopped;
            throw;
        }
    }

    private void EnqueueRangeCore(
        ref ulong seed,
        int topoRank,
        ReadOnlySpan<(TElement Element, TPriority Priority)> items,
        bool useLocality)
    {
        SubQueue<TElement, TPriority>[] queues = _queues;
        int mask = ReadEnqueueStripeMask();
        SubQueue<TElement, TPriority>? emptyStripe = _emptyStripe;
        int offset = 0;

        while (offset < items.Length)
        {
            int chunkLen = Math.Min(items.Length - offset, MaxBatchStripeChunk);
            ReadOnlySpan<(TElement Element, TPriority Priority)> chunk = items.Slice(offset, chunkLen);
            int misses = 0;

            while (true)
            {
                int index = useLocality && misses == 0
                    ? ThreadHandle.NextLocalityEnqueueIndex(ref seed, topoRank, mask, _localityMask, ReadLocalityCpuShift())
                    : (int)(ThreadHandle.AdvanceSeed(ref seed) & (ulong)mask);
                SubQueue<TElement, TPriority> stripe = emptyStripe is null ? queues[index] : Volatile.Read(ref queues[index]);
                if (stripe == emptyStripe)
                {
                    stripe = MaterializeDeferredStripe(queues, index, emptyStripe!);
                }

                if (stripe.TryLockedPushBatch(chunk, out int pushed))
                {
                    offset += pushed;
                    break;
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
    }

    private int TryEnqueueRangeBounded(
        ref ulong seed,
        int topoRank,
        ReadOnlySpan<(TElement Element, TPriority Priority)> items,
        bool requireAll,
        bool useLocality)
    {
        int reserved = _returns?.TryTake(items.Length) == true
            ? items.Length
            : ReserveBulkBoundedSlots(items.Length, requireAll);
        if (reserved == 0)
        {
            return 0;
        }

        SubQueue<TElement, TPriority>[] queues = _queues;
        int mask = ReadEnqueueStripeMask();
        SubQueue<TElement, TPriority>? emptyStripe = _emptyStripe;
        int committed = 0;

        try
        {
            while (committed < reserved)
            {
                int chunkLen = Math.Min(reserved - committed, MaxBatchStripeChunk);
                ReadOnlySpan<(TElement Element, TPriority Priority)> chunk = items.Slice(committed, chunkLen);
                int misses = 0;

                while (true)
                {
                    int index = useLocality && misses == 0
                        ? ThreadHandle.NextLocalityEnqueueIndex(ref seed, topoRank, mask, _localityMask, ReadLocalityCpuShift())
                        : (int)(ThreadHandle.AdvanceSeed(ref seed) & (ulong)mask);
                    SubQueue<TElement, TPriority> stripe = emptyStripe is null ? queues[index] : Volatile.Read(ref queues[index]);
                    if (stripe == emptyStripe)
                    {
                        stripe = MaterializeDeferredStripe(queues, index, emptyStripe!);
                    }

                    int pushed = 0;
                    try
                    {
                        if (stripe.TryLockedPushBatch(chunk, out pushed))
                        {
                            committed += pushed;
                            break;
                        }
                    }
                    catch
                    {
                        committed += pushed;
                        throw;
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

            return committed;
        }
        catch
        {
            int unpushed = reserved - committed;
            if (unpushed > 0)
            {
                Interlocked.Add(ref _boundedCounter![SubQueue<TElement, TPriority>.BoundedCounterSlot], -unpushed);
            }

            throw;
        }
    }

    private int ReserveBulkBoundedSlots(int requested, bool requireAll)
    {
        int reserved = ReserveAvailable(requested, requireAll, allowPartial: _returns is null);
        if (reserved != 0 || _returns is null)
        {
            return reserved;
        }

        return ReserveAfterSweep(_returns, requested, requireAll);
    }

    private int ReserveAfterSweep(BoundedSlotCache cache, int requested, bool requireAll)
    {
        lock (cache.SweepLock)
        {
            if (cache.TryTake(requested))
            {
                return requested;
            }

            int returned = cache.Freeze();
            ref int counter = ref _boundedCounter![SubQueue<TElement, TPriority>.BoundedCounterSlot];
            int previous = Interlocked.Exchange(ref counter, _boundedCapacity);
            int available = (_boundedCapacity - previous) + returned;
            int reserved = requireAll && requested > available ? 0 : Math.Min(requested, available);
            int remainder = cache.Resume(available - reserved);
            Interlocked.Add(ref counter, -remainder);
            return reserved;
        }
    }

    private int ReserveAvailable(int requested, bool requireAll, bool allowPartial)
    {
        int[] counter = _boundedCounter!;
        int cap = _boundedCapacity;

        while (true)
        {
            int current = Volatile.Read(ref counter[SubQueue<TElement, TPriority>.BoundedCounterSlot]);
            int avail = cap - current;
            if (avail >= requested || (allowPartial && !requireAll && avail > 0))
            {
                int take = requireAll ? requested : Math.Min(requested, avail);
                if (Interlocked.CompareExchange(ref counter[SubQueue<TElement, TPriority>.BoundedCounterSlot], current + take, current) == current)
                {
                    return take;
                }

                continue;
            }

            return 0;
        }
    }

    private int TryDequeueRangeCore(
        ref ulong seed,
        int topoRank,
        Span<(TElement Element, TPriority Priority)> destination,
        bool useLocality,
        ref int totalPopped)
    {
        if (destination.IsEmpty)
        {
            return 0;
        }

        SubQueue<TElement, TPriority>[] queues = _queues;
        int mask = ReadDequeueStripeMask();
        ulong[]? arena = _topArena;
        int arenaBaseOffset = _topArenaBase;
        bool eagerStripes = _emptyStripe is null;
        int lastSampledI = 0;

        while (totalPopped < destination.Length)
        {
            bool roundMadeProgress = false;
            int sliceCap = Math.Min(destination.Length - totalPopped, MaxBatchStripeChunk);

            for (int round = 0; round < SampleRounds; round++)
            {
                int i;
                int j;
                if (mask == 0)
                {
                    i = 0;
                    j = 0;
                }
                else if (useLocality && round == 0)
                {
                    ThreadHandle.NextLocalityTwoDistinct(ref seed, topoRank, mask, _localityMask, ReadLocalityCpuShift(), out i, out j);
                }
                else
                {
                    ThreadHandle.NextTwoDistinct(ref seed, mask, out i, out j);
                }

                lastSampledI = i;
                bool iFinite;
                bool jFinite;
                bool emptyI;
                bool emptyJ;
                TPriority topI;
                TPriority topJ;

                if (TopSlot<TPriority>.UsesInline && arena is not null)
                {
                    ref ulong arenaBase = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(arena), arenaBaseOffset);
                    iFinite = TopSlot<TPriority>.TryReadInline(
                        ref Unsafe.Add(ref arenaBase, i << TopSlotArena.StrideShift),
                        out topI,
                        out emptyI) && !emptyI;
                    jFinite = TopSlot<TPriority>.TryReadInline(
                        ref Unsafe.Add(ref arenaBase, j << TopSlotArena.StrideShift),
                        out topJ,
                        out emptyJ) && !emptyJ;
                }
                else
                {
                    SubQueue<TElement, TPriority> qI = eagerStripes ? queues[i] : Volatile.Read(ref queues[i]);
                    SubQueue<TElement, TPriority> qJ = eagerStripes ? queues[j] : Volatile.Read(ref queues[j]);
                    iFinite = qI.TryReadTop(out topI, out emptyI) && !emptyI;
                    jFinite = qJ.TryReadTop(out topJ, out emptyJ) && !emptyJ;
                }

                int chosenIndex;
                bool hasBound = iFinite && jFinite && i != j;
                TPriority bound = default!;
                if (iFinite && jFinite)
                {
                    if (CompareEffective(topI, topJ) <= 0)
                    {
                        chosenIndex = i;
                        bound = topJ;
                    }
                    else
                    {
                        chosenIndex = j;
                        bound = topI;
                    }
                }
                else if (jFinite)
                {
                    chosenIndex = j;
                }
                else if (emptyI && emptyJ)
                {
                    continue;
                }
                else
                {
                    chosenIndex = i;
                }

                SubQueue<TElement, TPriority> chosen = eagerStripes ? queues[chosenIndex] : Volatile.Read(ref queues[chosenIndex]);
                SubQueuePopStatus popStatus = chosen.TryLockedPopBatch(destination.Slice(totalPopped, sliceCap), hasBound, bound, ref totalPopped);
                if (popStatus == SubQueuePopStatus.Success)
                {
                    roundMadeProgress = true;
                    break;
                }

                if (popStatus == SubQueuePopStatus.Contended && _isElastic)
                {
                    RecordElasticContention();
                    mask = Volatile.Read(ref _dequeueStripeMask);
                }
            }

            if (!roundMadeProgress)
            {
                break;
            }
        }

        while (totalPopped < destination.Length
               && TryRouteViaOccupancy(lastSampledI, out TElement? routedElem, out TPriority? routedPrio))
        {
            destination[totalPopped++] = (routedElem!, routedPrio!);
        }

        if (totalPopped > 0)
        {
            return totalPopped;
        }

        if (_isElastic && Volatile.Read(ref _dequeueStripeMask) > Volatile.Read(ref _enqueueStripeMask))
        {
            TryTightenDequeueHorizon();
        }

        if (TryDequeueVerificationScan(out TElement? scanElem, out TPriority? scanPrio))
        {
            destination[0] = (scanElem!, scanPrio!);
            return 1;
        }

        return 0;
    }
}
