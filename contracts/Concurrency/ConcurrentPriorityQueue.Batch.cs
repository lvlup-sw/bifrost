// =============================================================================
// <copyright file="ConcurrentPriorityQueue.Batch.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Numerics;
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

        if (_boundedCapacity <= 0)
        {
            EnqueueRangeCore(ThreadHandle.Current, items);
            return;
        }

        int admitted = TryEnqueueRangeBounded(ThreadHandle.Current, items, requireAll: true);
        if (admitted < items.Length)
        {
            throw new InvalidOperationException("The queue is full and cannot accept all elements in the batch.");
        }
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
        if (_boundedCapacity <= 0)
        {
            EnqueueRangeCore(handle, items);
            return items.Length;
        }

        return TryEnqueueRangeBounded(handle, items, requireAll: false);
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
        int totalPopped = 0;
        try
        {
            return TryDequeueRangeCore(ThreadHandle.Current, destination, ref totalPopped);
        }
        catch (Exception exception)
        {
            exception.Data["Bifrost.DequeuedCount"] = totalPopped;
            throw;
        }
    }

    internal void EnqueueRangeCore(ThreadHandle handle, ReadOnlySpan<(TElement Element, TPriority Priority)> items)
    {
        SubQueue<TElement, TPriority>[] queues = _queues;
        int mask = _subQueueMask;
        SubQueue<TElement, TPriority>? emptyStripe = _emptyStripe;
        int offset = 0;

        while (offset < items.Length)
        {
            int chunkLen = Math.Min(items.Length - offset, MaxBatchStripeChunk);
            ReadOnlySpan<(TElement Element, TPriority Priority)> chunk = items.Slice(offset, chunkLen);
            int misses = 0;

            while (true)
            {
                int index = handle.NextIndex(mask);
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

                if ((++misses & 3) == 0)
                {
                    Thread.SpinWait(1);
                }
            }
        }
    }

    private int TryEnqueueRangeBounded(
        ThreadHandle handle,
        ReadOnlySpan<(TElement Element, TPriority Priority)> items,
        bool requireAll)
    {
        int reserved = ReserveBulkBoundedSlots(items.Length, requireAll);
        if (reserved == 0)
        {
            return 0;
        }

        SubQueue<TElement, TPriority>[] queues = _queues;
        int mask = _subQueueMask;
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
                    int index = handle.NextIndex(mask);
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
        int reserved = ReserveAvailable(requested, requireAll, allowPartial: _returnSweep is null);
        if (reserved != 0 || _returnSweep is null)
        {
            return reserved;
        }

        return ReserveAfterSweep(requested, requireAll);
    }

    /// <summary>
    /// Freeze each cache before collecting its slots. Subsequent returns go directly to the shared
    /// counter, so the final reservation sees every available slot at one instant. Only sweeps
    /// serialize here. No stripe lock or user comparison participates in the sweep.
    /// </summary>
    private int ReserveAfterSweep(int requested, bool requireAll)
    {
        lock (_returnSweep!)
        {
            int returned = 0;
            foreach (var stripe in _queues)
            {
                returned += stripe.FreezeReturns();
            }

            Interlocked.Add(ref _boundedCounter![SubQueue<TElement, TPriority>.BoundedCounterSlot], -returned);
            int reserved = ReserveAvailable(requested, requireAll, allowPartial: true);
            foreach (var stripe in _queues)
            {
                stripe.ResumeReturns();
            }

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

    private int TryDequeueRangeCore(ThreadHandle handle, Span<(TElement Element, TPriority Priority)> destination, ref int totalPopped)
    {
        if (destination.IsEmpty)
        {
            return 0;
        }

        SubQueue<TElement, TPriority>[] queues = _queues;
        int mask = _subQueueMask;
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
                else
                {
                    handle.NextTwoDistinct(mask, out i, out j);
                }

                lastSampledI = i;
                bool iFinite;
                bool jFinite;
                TPriority topI;
                TPriority topJ;

                if (TopSlot<TPriority>.UsesInline && arena is not null)
                {
                    ref ulong arenaBase = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(arena), arenaBaseOffset);
                    iFinite = TopSlot<TPriority>.TryReadInline(
                        ref Unsafe.Add(ref arenaBase, i << TopSlotArena.StrideShift),
                        out topI,
                        out bool emptyI) && !emptyI;
                    jFinite = TopSlot<TPriority>.TryReadInline(
                        ref Unsafe.Add(ref arenaBase, j << TopSlotArena.StrideShift),
                        out topJ,
                        out bool emptyJ) && !emptyJ;
                }
                else
                {
                    SubQueue<TElement, TPriority> qI = eagerStripes ? queues[i] : Volatile.Read(ref queues[i]);
                    SubQueue<TElement, TPriority> qJ = eagerStripes ? queues[j] : Volatile.Read(ref queues[j]);
                    iFinite = qI.TryReadTop(out topI, out bool emptyI) && !emptyI;
                    jFinite = qJ.TryReadTop(out topJ, out bool emptyJ) && !emptyJ;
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
                else
                {
                    chosenIndex = i;
                }

                SubQueue<TElement, TPriority> chosen = eagerStripes ? queues[chosenIndex] : Volatile.Read(ref queues[chosenIndex]);
                if (chosen.TryLockedPopBatch(destination.Slice(totalPopped, sliceCap), hasBound, bound, ref totalPopped) == SubQueuePopStatus.Success)
                {
                    roundMadeProgress = true;
                    break;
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

        if (TryDequeueVerificationScan(out TElement? scanElem, out TPriority? scanPrio))
        {
            destination[0] = (scanElem!, scanPrio!);
            return 1;
        }

        return 0;
    }
}
