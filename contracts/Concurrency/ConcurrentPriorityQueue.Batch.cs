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

    [InlineArray(MaxBatchStripeChunk)]
    private struct IndirectBatchScratch
    {
        internal (int Handle, TPriority Priority) Element0;
    }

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
        int clusterIndex = 0;
        int topoRank = 0;
        bool useLocality;
        if (IsAutoLocalityEnabled)
        {
            topoRank = handle.GetProcessorHints(out clusterIndex, out int op);
            ObserveProducerCluster(clusterIndex, op);
            if (_isElastic && (op & LocalityWindowMask) == 0)
            {
                OnElasticWindowTick();
            }

            useLocality = IsLocalityActiveFast;
        }
        else
        {
            if (_isElastic && (handle.NextOpCounter() & LocalityWindowMask) == 0)
            {
                OnElasticWindowTick();
            }

            useLocality = IsLocalityActiveFast;
            if (useLocality)
            {
                topoRank = handle.GetProcessorHints(out clusterIndex, out _);
            }
        }

        EnqueueRangeWithSeed(ref handle.SeedRef, topoRank, clusterIndex, items, useLocality);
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
        int clusterIndex = 0;
        int topoRank = 0;
        bool useLocality;
        if (IsAutoLocalityEnabled)
        {
            topoRank = handle.GetProcessorHints(out clusterIndex, out int op);
            ObserveProducerCluster(clusterIndex, op);
            if (_isElastic && (op & LocalityWindowMask) == 0)
            {
                OnElasticWindowTick();
            }

            useLocality = IsLocalityActiveFast;
        }
        else
        {
            if (_isElastic && (handle.NextOpCounter() & LocalityWindowMask) == 0)
            {
                OnElasticWindowTick();
            }

            useLocality = IsLocalityActiveFast;
            if (useLocality)
            {
                topoRank = handle.GetProcessorHints(out clusterIndex, out _);
            }
        }

        return TryEnqueueRangeWithSeed(ref handle.SeedRef, topoRank, clusterIndex, items, useLocality);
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
        int clusterIndex = 0;
        int opCounter = 0;
        int topoRank = useLocality ? handle.GetProcessorHints(out clusterIndex, out opCounter) : 0;
        return TryDequeueRangeWithSeed(
            ref handle.SeedRef,
            topoRank,
            clusterIndex,
            opCounter,
            ref handle.HotClusterBaseRef,
            ref handle.StealBudgetRef,
            destination,
            useLocality);
    }

    internal void EnqueueRangeWithSeed(
        ref ulong seed,
        int topoRank,
        int clusterIndex,
        ReadOnlySpan<(TElement Element, TPriority Priority)> items,
        bool useLocality)
    {
        if (_boundedCapacity <= 0)
        {
            EnqueueRangeCore(ref seed, topoRank, clusterIndex, items, useLocality);
            return;
        }

        int admitted = TryEnqueueRangeBounded(ref seed, topoRank, clusterIndex, items, requireAll: true, useLocality);
        if (admitted < items.Length)
        {
            throw new InvalidOperationException("The queue is full and cannot accept all elements in the batch.");
        }
    }

    internal int TryEnqueueRangeWithSeed(
        ref ulong seed,
        int topoRank,
        int clusterIndex,
        ReadOnlySpan<(TElement Element, TPriority Priority)> items,
        bool useLocality)
    {
        if (_boundedCapacity <= 0)
        {
            EnqueueRangeCore(ref seed, topoRank, clusterIndex, items, useLocality);
            return items.Length;
        }

        return TryEnqueueRangeBounded(ref seed, topoRank, clusterIndex, items, requireAll: false, useLocality);
    }

    internal int TryDequeueRangeWithSeed(
        ref ulong seed,
        int topoRank,
        int clusterIndex,
        int opCounter,
        ref int hotClusterBase,
        ref int stealBudget,
        Span<(TElement Element, TPriority Priority)> destination,
        bool useLocality)
    {
        int totalPopped = 0;
        try
        {
            return TryDequeueRangeCore(
                ref seed,
                topoRank,
                clusterIndex,
                opCounter,
                ref hotClusterBase,
                ref stealBudget,
                destination,
                useLocality,
                ref totalPopped);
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
        int clusterIndex,
        ReadOnlySpan<(TElement Element, TPriority Priority)> items,
        bool useLocality)
    {
        int mask = ReadEnqueueStripeMask();
        int localityConfig = useLocality ? ReadLocalityConfig() : 0;
        int offset = 0;

        while (offset < items.Length)
        {
            int chunkLen = Math.Min(items.Length - offset, MaxBatchStripeChunk);
            ReadOnlySpan<(TElement Element, TPriority Priority)> chunk = items.Slice(offset, chunkLen);
            int misses = 0;

            while (true)
            {
                int index = useLocality && misses == 0
                    ? ThreadHandle.NextLocalityEnqueueIndex(ref seed, topoRank, clusterIndex, mask, localityConfig)
                    : (int)(ThreadHandle.AdvanceSeed(ref seed) & (ulong)mask);

                if (TryPushBatchAt(index, chunk, out int pushed))
                {
                    offset += pushed;
                    break;
                }

                if (_isElastic)
                {
                    RecordElasticContention();
                    mask = Volatile.Read(ref _enqueueStripeMask);
                    if (useLocality)
                    {
                        localityConfig = Volatile.Read(ref _localityConfig);
                    }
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
        int clusterIndex,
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

        int mask = ReadEnqueueStripeMask();
        int localityConfig = useLocality ? ReadLocalityConfig() : 0;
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
                        ? ThreadHandle.NextLocalityEnqueueIndex(ref seed, topoRank, clusterIndex, mask, localityConfig)
                        : (int)(ThreadHandle.AdvanceSeed(ref seed) & (ulong)mask);

                    int pushed = 0;
                    try
                    {
                        if (TryPushBatchAt(index, chunk, out pushed))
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
                        if (useLocality)
                        {
                            localityConfig = Volatile.Read(ref _localityConfig);
                        }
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
        int clusterIndex,
        int opCounter,
        ref int hotClusterBase,
        ref int stealBudget,
        Span<(TElement Element, TPriority Priority)> destination,
        bool useLocality,
        ref int totalPopped)
    {
        if (destination.IsEmpty)
        {
            return 0;
        }

        int mask = ReadDequeueStripeMask();
        int localityConfig = useLocality ? ReadLocalityConfig() : 0;
        ulong[]? arena = _topArena;
        int arenaBaseOffset = _topArenaBase;
        int lastSampledI = 0;

        while (totalPopped < destination.Length)
        {
            bool roundMadeProgress = false;
            int sliceCap = Math.Min(destination.Length - totalPopped, MaxBatchStripeChunk);

            for (int round = 0; round < SampleRounds; round++)
            {
                int i;
                int j;
                int localBase = 0;
                int localMask = 0;
                bool probedRemote = false;

                if (mask == 0)
                {
                    i = 0;
                    j = 0;
                }
                else if (useLocality && round == 0)
                {
                    localBase = ThreadHandle.ResolveLocalBase(topoRank, clusterIndex, mask, localityConfig, out localMask);
                    ThreadHandle.SampleTargetedLocalityPair(
                        ref seed,
                        opCounter++,
                        localBase,
                        mask,
                        localMask,
                        ref hotClusterBase,
                        ref stealBudget,
                        out i,
                        out j,
                        out probedRemote);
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
                    iFinite = TryReadStripeTopAt(i, out topI, out emptyI) && !emptyI;
                    jFinite = TryReadStripeTopAt(j, out topJ, out emptyJ) && !emptyJ;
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
                    if (useLocality && round == 0 && mask > 0)
                    {
                        ThreadHandle.ObserveTargetedLocalityOutcome(-1, j, localBase, mask, localMask, probedRemote, ref hotClusterBase, ref stealBudget);
                    }

                    continue;
                }
                else
                {
                    chosenIndex = i;
                }

                if (useLocality && round == 0 && mask > 0)
                {
                    ThreadHandle.ObserveTargetedLocalityOutcome(chosenIndex, j, localBase, mask, localMask, probedRemote, ref hotClusterBase, ref stealBudget);
                }

                SubQueuePopStatus popStatus = TryPopBatchAt(chosenIndex, destination.Slice(totalPopped, sliceCap), hasBound, bound, ref totalPopped);
                if (popStatus == SubQueuePopStatus.Success)
                {
                    roundMadeProgress = true;
                    break;
                }

                if (popStatus == SubQueuePopStatus.Contended)
                {
                    if (TryRecoverContendedBatch(
                        ref seed,
                        round,
                        mask,
                        i,
                        j,
                        chosenIndex,
                        hasBound,
                        bound,
                        chosenIndex == i ? jFinite : iFinite,
                        chosenIndex == i ? emptyJ : emptyI,
                        chosenIndex == i ? topJ : topI,
                        destination.Slice(totalPopped, sliceCap),
                        ref totalPopped))
                    {
                        roundMadeProgress = true;
                        break;
                    }

                    if (_isElastic)
                    {
                        mask = Volatile.Read(ref _dequeueStripeMask);
                        if (useLocality)
                        {
                            localityConfig = Volatile.Read(ref _localityConfig);
                        }
                    }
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

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryPushBatchAt(int index, ReadOnlySpan<(TElement Element, TPriority Priority)> chunk, out int pushed)
    {
        if (!UsesIndirectStorage)
        {
            StripeStorage<TElement, TPriority>[] direct = _directQueues!;
            StripeStorage<TElement, TPriority>? empty = _emptyDirectStripe;
            StripeStorage<TElement, TPriority> stripe = empty is null ? direct[index] : Volatile.Read(ref direct[index]);
            if (stripe == empty)
            {
                stripe = MaterializeDeferredDirectStripe(direct, index, empty!);
            }

            return stripe.TryLockedPushBatch(chunk, out pushed);
        }

        return TryPushBatchIndirectAt(index, chunk, out pushed);
    }

    private bool TryPushBatchIndirectAt(int index, ReadOnlySpan<(TElement Element, TPriority Priority)> chunk, out int pushed)
    {
        StripeStorage<int, TPriority>[] indirect = _indirectQueues!;
        StripeStorage<int, TPriority>? empty = _emptyIndirectStripe;
        StripeStorage<int, TPriority> stripe = empty is null ? indirect[index] : Volatile.Read(ref indirect[index]);
        if (stripe == empty)
        {
            stripe = MaterializeDeferredIndirectStripe(indirect, index, empty!);
        }

        if (!stripe.TryEnterLock())
        {
            pushed = 0;
            return false;
        }

        pushed = 0;
        try
        {
            ref StripePayloadSlab<TElement> slab = ref _payloadSlabs![index];
            if (stripe.HasNonThrowingComparer)
            {
                stripe.EnsurePushCapacityHeld(chunk.Length);
                slab.EnsureCapacity(chunk.Length);
                IndirectBatchScratch scratchBuf;
                if (RuntimeHelpers.IsReferenceOrContainsReferences<TPriority>())
                {
                    scratchBuf = default;
                }
                else
                {
                    Unsafe.SkipInit(out scratchBuf);
                }

                Span<(int Handle, TPriority Priority)> handles = ((Span<(int Handle, TPriority Priority)>)scratchBuf).Slice(0, chunk.Length);
                for (int k = 0; k < chunk.Length; k++)
                {
                    handles[k] = (slab.Allocate(in chunk[k].Element), chunk[k].Priority);
                }

                stripe.PushBatchHeldTrusted(handles);
                pushed = chunk.Length;
                return true;
            }

            for (int k = 0; k < chunk.Length; k++)
            {
                PushIndirectUntrustedHeld(stripe, ref slab, in chunk[k].Element, chunk[k].Priority);
                pushed = k + 1;
            }

            return true;
        }
        finally
        {
            stripe.ExitLock();
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private SubQueuePopStatus TryPopBatchAt(
        int index,
        Span<(TElement Element, TPriority Priority)> destination,
        bool hasUpperBound,
        TPriority upperBound,
        ref int totalPopped)
    {
        if (!UsesIndirectStorage)
        {
            bool directRead = !_isLazy && !_isElastic;
            StripeStorage<TElement, TPriority>[] direct = _directQueues!;
            StripeStorage<TElement, TPriority> stripe = directRead ? direct[index] : Volatile.Read(ref direct[index]);
            return stripe.TryLockedPopBatch(destination, hasUpperBound, upperBound, ref totalPopped);
        }

        return TryPopBatchIndirectAt(index, destination, hasUpperBound, upperBound, politeRetry: false, ref totalPopped);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool TryRecoverContendedBatch(
        ref ulong seed,
        int round,
        int mask,
        int i,
        int j,
        int chosenIndex,
        bool hasBound,
        TPriority bound,
        bool ruFinite,
        bool ruEmpty,
        TPriority ruTop,
        Span<(TElement Element, TPriority Priority)> slice,
        ref int totalPopped)
    {
        if (round == 0 && TryPopBatchPoliteRetryAt(chosenIndex, slice, hasBound, bound, ref totalPopped) == SubQueuePopStatus.Success)
        {
            return true;
        }

        if (_isElastic)
        {
            RecordElasticContention();
            mask = Volatile.Read(ref _dequeueStripeMask);
        }

        if (round == 0 && i != j)
        {
            int runnerUp = chosenIndex == i ? j : i;
            if (mask >= 3 && runnerUp <= mask && chosenIndex <= mask)
            {
                int k = ThreadHandle.NextThirdDistinct(ref seed, mask, chosenIndex, runnerUp);
                bool kFinite;
                bool emptyK;
                TPriority topK;
                ulong[]? arena = _topArena;
                if (TopSlot<TPriority>.UsesInline && arena is not null)
                {
                    ref ulong arenaBase = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(arena), _topArenaBase);
                    kFinite = TopSlot<TPriority>.TryReadInlineFast(
                        ref Unsafe.Add(ref arenaBase, k << TopSlotArena.StrideShift),
                        out topK,
                        out emptyK) && !emptyK;
                }
                else
                {
                    kFinite = TryReadStripeTopAt(k, out topK, out emptyK) && !emptyK;
                }

                if (!(ruEmpty && emptyK))
                {
                    int tourneyIndex;
                    bool hasTourneyBound = ruFinite && kFinite;
                    TPriority tourneyBound = default!;
                    if (ruFinite && kFinite)
                    {
                        if (CompareEffective(ruTop, topK) <= 0)
                        {
                            tourneyIndex = runnerUp;
                            tourneyBound = topK;
                        }
                        else
                        {
                            tourneyIndex = k;
                            tourneyBound = ruTop;
                        }
                    }
                    else if (kFinite)
                    {
                        tourneyIndex = k;
                    }
                    else
                    {
                        tourneyIndex = runnerUp;
                    }

                    if (TryPopBatchAt(tourneyIndex, slice, hasTourneyBound, tourneyBound, ref totalPopped) == SubQueuePopStatus.Success)
                    {
                        return true;
                    }
                }
            }
            else if (ruFinite && TryPopBatchAt(runnerUp, slice, hasUpperBound: false, default!, ref totalPopped) == SubQueuePopStatus.Success)
            {
                return true;
            }
        }

        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private SubQueuePopStatus TryPopBatchPoliteRetryAt(
        int index,
        Span<(TElement Element, TPriority Priority)> destination,
        bool hasUpperBound,
        TPriority upperBound,
        ref int totalPopped)
    {
        if (!UsesIndirectStorage)
        {
            bool directRead = !_isLazy && !_isElastic;
            StripeStorage<TElement, TPriority>[] direct = _directQueues!;
            StripeStorage<TElement, TPriority> stripe = directRead ? direct[index] : Volatile.Read(ref direct[index]);
            return stripe.TryLockedPopBatchPoliteRetry(destination, hasUpperBound, upperBound, ref totalPopped);
        }

        return TryPopBatchIndirectAt(index, destination, hasUpperBound, upperBound, politeRetry: true, ref totalPopped);
    }

    private SubQueuePopStatus TryPopBatchIndirectAt(
        int index,
        Span<(TElement Element, TPriority Priority)> destination,
        bool hasUpperBound,
        TPriority upperBound,
        bool politeRetry,
        ref int totalPopped)
    {
        bool directRead = !_isLazy && !_isElastic;
        StripeStorage<int, TPriority>[] indirect = _indirectQueues!;
        StripeStorage<int, TPriority> stripe = directRead ? indirect[index] : Volatile.Read(ref indirect[index]);
        if (!(politeRetry ? stripe.TryEnterLockPoliteRetry() : stripe.TryEnterLock()))
        {
            return SubQueuePopStatus.Contended;
        }

        try
        {
            ref StripePayloadSlab<TElement> slab = ref _payloadSlabs![index];
            if (stripe.HasNonThrowingComparer)
            {
                IndirectBatchScratch scratchBuf;
                if (RuntimeHelpers.IsReferenceOrContainsReferences<TPriority>())
                {
                    scratchBuf = default;
                }
                else
                {
                    Unsafe.SkipInit(out scratchBuf);
                }

                Span<(int Handle, TPriority Priority)> handles = ((Span<(int Handle, TPriority Priority)>)scratchBuf).Slice(0, destination.Length);
                int popped = 0;
                SubQueuePopStatus status = stripe.PopBatchHeld(handles, hasUpperBound, upperBound, ref popped);
                if (status == SubQueuePopStatus.Success)
                {
                    for (int k = 0; k < popped; k++)
                    {
                        destination[k] = (slab.Consume(handles[k].Handle), handles[k].Priority);
                    }

                    totalPopped += popped;
                }

                return status;
            }

            if (stripe.PopHeldRoot(out int firstHandle, out TPriority firstPrio) != SubQueuePopStatus.Success)
            {
                return SubQueuePopStatus.Empty;
            }

            destination[0] = (slab.Consume(firstHandle), firstPrio);
            totalPopped++;
            int total = 1;
            while (total < destination.Length)
            {
                if (hasUpperBound && stripe.TryPeekLiveMin(out _, out TPriority nextMin) && CompareEffective(nextMin, upperBound) > 0)
                {
                    break;
                }

                if (stripe.PopHeldRoot(out int nextHandle, out TPriority nextPrio) != SubQueuePopStatus.Success)
                {
                    break;
                }

                destination[total++] = (slab.Consume(nextHandle), nextPrio);
                totalPopped++;
            }

            return SubQueuePopStatus.Success;
        }
        finally
        {
            stripe.ExitLock();
        }
    }
}
