// =============================================================================
// <copyright file="ConcurrentPriorityQueue.Dequeue.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Bifrost.Buffers;

namespace Bifrost.Concurrency;

/// <content>
/// The relaxed dequeue surface: the two-choice rule. A dequeue samples two random sub-queues,
/// reads their cached tops <i>without locking</i>, and pops the one whose published minimum is
/// smaller. This trades exact minimum selection for concurrency. Best-observed inspection scans
/// more stripes but also does not promise a global minimum under concurrent mutation.
/// </content>
/// <remarks>
/// <para>
/// The dequeue is two-phase: bounded two-choice sampling (the fast path), then the authoritative
/// <see cref="TryDequeueVerificationScan"/>. The scan is what makes <see langword="false"/> safe to
/// return under concurrency: it concludes emptiness only after one full pass observes <i>every</i>
/// sub-queue empty, restarting (with <see cref="SpinWait"/> backoff) whenever a pass hits a
/// contended sub-queue: a held lock means another thread is mid-mutation there, so the pass's
/// evidence is void. The returned <see langword="false"/> therefore carries the
/// <c>ConcurrentQueue.TryDequeue</c>-precedent contract: "the queue was observed empty at some
/// point during the call".
/// </para>
/// </remarks>
public sealed partial class ConcurrentPriorityQueue<TElement, TPriority>
{
    /// <summary>
    /// The number of two-choice sampling rounds attempted before falling back to the full scan. A
    /// small bound keeps the common-case fast path short: on a populated queue a handful of fresh
    /// samples almost always lands a successful pop, and an exhausted budget hands off to the scan
    /// (which alone establishes the authoritative empty result).
    /// </summary>
    private const int SampleRounds = 4;

    /// <summary>
    /// TEST-ONLY: the number of sub-queues the final authoritative verification pass observed
    /// empty before the most recent <see langword="false"/> return from <see cref="TryDequeue"/>.
    /// The observed-empty contract requires this to equal the sub-queue count exactly. Written
    /// only on the false path; meaningful only in single-threaded tests.
    /// </summary>
    private int _debugLastFalseScanEmptyObservations;

    /// <inheritdoc cref="_debugLastFalseScanEmptyObservations"/>
    internal int DebugLastFalseScanEmptyObservationsForTest => _debugLastFalseScanEmptyObservations;

    // CS0649: when BIFROST_TEST_HOOKS is undefined (the shipped package, see Bifrost.Concurrency.csproj)
    // these two counters are read by their ...ForTest getters but never assigned, since the only writers
    // are the BIFROST_TEST_HOOKS-gated increments below. That is the intended stripped-build state.
#pragma warning disable CS0649

    /// <summary>
    /// TEST-ONLY instrumentation: the number of times the sparse-fallback routing step popped an
    /// element, i.e. read the occupancy bitmask, routed to a populated sub-queue via
    /// <see cref="BitOperations.TrailingZeroCount(ulong)"/>, and returned without an O(n) scan.
    /// Incremented with <see cref="Interlocked.Increment(ref long)"/> since multiple consumers race.
    /// </summary>
    private long _debugRoutingHitCount;

    /// <summary>
    /// TEST-ONLY instrumentation: the number of times the verification scan ran after routing found
    /// nothing to pop. Under dense load neither this nor <see cref="_debugRoutingHitCount"/> moves,
    /// since sampling lands a pop within budget.
    /// </summary>
    private long _debugScanEntryCount;
#pragma warning restore CS0649

    /// <summary>TEST-ONLY: see <see cref="_debugRoutingHitCount"/>.</summary>
    internal long DebugRoutingHitCountForTest => Volatile.Read(ref _debugRoutingHitCount);

    /// <summary>TEST-ONLY: see <see cref="_debugScanEntryCount"/>.</summary>
    internal long DebugScanEntryCountForTest => Volatile.Read(ref _debugScanEntryCount);

    /// <summary>
    /// TEST-ONLY: invoked with the stripe index before the verification scan observes it.
    /// Production leaves this null. A test uses it to move an item across stripes
    /// between observations.
    /// </summary>
    internal Action<int>? DebugBeforeVerificationIndex { get; set; }

    /// <summary>
    /// TEST-ONLY: drives the post-sampling dequeue path in isolation — bitmask routing first, then
    /// the verification scan only if routing found nothing — <i>skipping</i> the random two-choice
    /// sampling that normally runs ahead of them. This lets the routing tests assert the routing/scan
    /// split deterministically, where the random sampler would only reach it now and then. Production
    /// <see cref="TryDequeue"/> runs the same routing-then-scan sequence once its sampling budget is
    /// spent.
    /// </summary>
    /// <param name="element">The popped element on success; otherwise the default value.</param>
    /// <param name="priority">The popped priority on success; otherwise the default value.</param>
    /// <returns><see langword="true"/> if routing or the scan popped an element; otherwise <see langword="false"/>.</returns>
    internal bool TryDequeueRoutingOnlyForTest([MaybeNullWhen(false)] out TElement element, [MaybeNullWhen(false)] out TPriority priority)
    {
        if (TryRouteViaOccupancy(startStripe: 0, out element, out priority))
        {
            return true;
        }

        return TryDequeueVerificationScan(out element, out priority);
    }

    /// <summary>
    /// Attempts to remove and return an element with one of the smallest priorities in the queue.
    /// </summary>
    /// <param name="element">
    /// When this method returns <see langword="true"/>, the removed element; otherwise the default
    /// value of <typeparamref name="TElement"/>.
    /// </param>
    /// <param name="priority">
    /// When this method returns <see langword="true"/>, the priority of the removed element;
    /// otherwise the default value of <typeparamref name="TPriority"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> when an element was removed; <see langword="false"/> when the queue
    /// was observed empty at some point during the call: a full verification pass saw every
    /// sub-queue empty (the <c>ConcurrentQueue.TryDequeue</c> precedent: concurrent enqueues that
    /// complete after that observation window may be present by the time the caller reacts).
    /// </returns>
    /// <remarks>
    /// <para>
    /// Two distinct sampled stripes compete by cached priority; contention resamples. Occupancy
    /// fallback and verification scans retain the existing relaxed algorithm. Removal is not globally
    /// minimum and no fixed rank bound is promised. Verification can retry indefinitely while a
    /// populated stripe remains locked. Use a synchronized BCL PriorityQueue for exact ordering.
    /// </para>
    /// <para>
    /// Two-choice sampling runs a few bounded rounds (<see cref="SampleRounds"/>) of "sample two, pop
    /// the better top". When <c>mask == 0</c> (one sub-queue), <c>NextStickyPair</c> cannot return
    /// distinct indices, so the round samples the single sub-queue as both choices. Each round reads
    /// both cached tops through <c>TryReadTop</c> without locking. An empty or unknown
    /// (<see langword="false"/>) read counts as +infinity, which loses every comparison, so the round
    /// prefers the other (finite) sub-queue. Two observed empty tops can skip the lock and
    /// resample. When neither is finite and a read was unknown, the round still tries stripe <c>i</c>.
    /// </para>
    /// <para>
    /// After a skipped pair or an Empty or Contended pop, <c>ResetStickyDequeue</c> ends the sticky period. Thus the next
    /// round samples a fresh pair.
    /// A contended pair therefore never blocks, and stickiness stays retry-based. Neither outcome
    /// concludes that the queue is globally empty. Only the authoritative scan does that.
    /// </para>
    /// <para>
    /// When sampling misses its budget, sparse-fallback routing (<see cref="TryRouteViaOccupancy"/>)
    /// runs before the O(n) scan. It consults the occupancy bitmask and routes straight to a populated
    /// sub-queue. This collapses the sparse-but-non-empty drain case (the common case as the queue
    /// empties) to an O(n/64)-word read plus one locked pop. Routing is only a hint. It never returns
    /// <see langword="false"/>, and when no bit is set (or every set bit is stale) it falls through to
    /// the scan.
    /// </para>
    /// <para>
    /// If sampling and routing did not land a pop, <see cref="TryDequeueVerificationScan"/> settles
    /// the outcome: either a real pop or an authoritative observed-empty <see langword="false"/>.
    /// The scan stays the sole authority for returning <see langword="false"/>.
    /// </para>
    /// </remarks>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool TryDequeueSlow(int startStripe, [MaybeNullWhen(false)] out TElement element, [MaybeNullWhen(false)] out TPriority priority)
    {
        if (TryRouteViaOccupancy(startStripe, out element, out priority))
        {
            return true;
        }

        if (_isElastic && Volatile.Read(ref _dequeueStripeMask) > Volatile.Read(ref _enqueueStripeMask))
        {
            TryTightenDequeueHorizon();
        }

        return TryDequeueVerificationScan(out element, out priority);
    }

    /// <summary>Sample two published tops and try the better stripe before falling back to verification.</summary>
    /// <remarks>
    /// Keep packed sample selection in the loop. The high halves hold priorities only when
    /// both status fields are clear. A negative index skips two observed empty stripes.
    /// An unknown top can still have a live root, so it never causes a pair to be skipped.
    /// </remarks>
    public bool TryDequeue([MaybeNullWhen(false)] out TElement element, [MaybeNullWhen(false)] out TPriority priority)
    {
        if (IsLocalityActiveFast)
        {
            return TryDequeueLocality(out element, out priority);
        }

        int mask = ReadDequeueStripeMask();
        ThreadHandle handle = ThreadHandle.Current;
        int stickiness = _stickiness;
        bool adaptive = _adaptiveStickiness;
        ulong[]? arena = _topArena;
        if (TopSlot<TPriority>.UsesInline && arena is not null)
        {
            return TryDequeueNonLocalityArena(handle, arena, mask, stickiness, adaptive, out element, out priority);
        }

        int i = 0;
        for (int round = 0; round < SampleRounds; round++)
        {
            SampleNonLocalityDequeueRoundPair(handle, mask, stickiness, adaptive, round, out i, out int j);
            int chosenIndex = SelectStripeChoice(i, j);
            if (TryHandleDequeueNonArenaChoice(handle, chosenIndex, round, i, j, ref mask, ref mask, useLocality: false, adaptive, out element, out priority, out bool retryRound))
            {
                return true;
            }

            if (retryRound)
            {
                continue;
            }

            if (adaptive || stickiness > 1)
            {
                handle.ResetStickyDequeue();
            }
        }

        return TryDequeueSlow(i, out element, out priority);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryDequeueNonLocalityArena(
        ThreadHandle handle,
        ulong[] arena,
        int mask,
        int stickiness,
        bool adaptive,
        [MaybeNullWhen(false)] out TElement element,
        [MaybeNullWhen(false)] out TPriority priority)
    {
        ref ulong arenaBase = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(arena), _topArenaBase);
        int i = 0;
        for (int round = 0; round < SampleRounds; round++)
        {
            SampleNonLocalityDequeueRoundPair(handle, mask, stickiness, adaptive, round, out i, out int j);
            int chosenIndex = SelectArenaChoice(ref arenaBase, i, j);
            if (TryHandleDequeueArenaChoice(handle, ref arenaBase, chosenIndex, round, i, j, ref mask, ref mask, useLocality: false, adaptive, out element, out priority, out bool retryRound))
            {
                return true;
            }

            if (retryRound)
            {
                continue;
            }

            if (adaptive || stickiness > 1)
            {
                handle.ResetStickyDequeue();
            }
        }

        return TryDequeueSlow(i, out element, out priority);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void SampleNonLocalityDequeueRoundPair(
        ThreadHandle handle,
        int mask,
        int stickiness,
        bool adaptive,
        int round,
        out int i,
        out int j)
    {
        if (mask == 0)
        {
            i = 0;
            j = 0;
            return;
        }

        if (adaptive)
        {
            if (round == 0 && handle.HasActiveAdaptiveDequeue)
            {
                handle.NextAdaptiveDequeue(mask, localityConfig: 0, useLocality: false, out i, out j, out _, out _, out _);
                return;
            }

            handle.NextTwoDistinct(mask, out i, out j);
            return;
        }

        if (stickiness == 1)
        {
            handle.NextTwoDistinct(mask, out i, out j);
            return;
        }

        handle.NextStickyPair(mask, stickiness, out i, out j);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private bool TryDequeueLocality([MaybeNullWhen(false)] out TElement element, [MaybeNullWhen(false)] out TPriority priority)
    {
        int mask = ReadDequeueStripeMask();
        ThreadHandle handle = ThreadHandle.Current;
        int stickiness = _stickiness;
        bool adaptive = _adaptiveStickiness;
        ulong[]? arena = _topArena;
        int localityConfig = ReadLocalityConfig();
        if (TopSlot<TPriority>.UsesInline && arena is not null)
        {
            return TryDequeueLocalityArena(handle, arena, mask, localityConfig, stickiness, adaptive, out element, out priority);
        }

        int i = 0;
        for (int round = 0; round < SampleRounds; round++)
        {
            SampleLocalityRoundPair(
                handle,
                mask,
                localityConfig,
                stickiness,
                adaptive,
                round,
                out i,
                out int j,
                out int localBase,
                out int localMask,
                out bool probedRemote);

            int chosenIndex = SelectStripeChoice(i, j);
            if (round == 0 && mask > 0)
            {
                handle.ObserveLocalityDequeueOutcome(chosenIndex, j, localBase, mask, localMask, probedRemote);
            }

            if (TryHandleDequeueNonArenaChoice(handle, chosenIndex, round, i, j, ref mask, ref localityConfig, useLocality: true, adaptive, out element, out priority, out bool retryRound))
            {
                return true;
            }

            if (retryRound)
            {
                continue;
            }

            if (adaptive || stickiness > 1)
            {
                handle.ResetStickyDequeue();
            }
        }

        return TryDequeueSlow(i, out element, out priority);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryDequeueLocalityArena(
        ThreadHandle handle,
        ulong[] arena,
        int mask,
        int localityConfig,
        int stickiness,
        bool adaptive,
        [MaybeNullWhen(false)] out TElement element,
        [MaybeNullWhen(false)] out TPriority priority)
    {
        ref ulong arenaBase = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(arena), _topArenaBase);
        int i = 0;
        for (int round = 0; round < SampleRounds; round++)
        {
            SampleLocalityRoundPair(
                handle,
                mask,
                localityConfig,
                stickiness,
                adaptive,
                round,
                out i,
                out int j,
                out int localBase,
                out int localMask,
                out bool probedRemote);

            int chosenIndex = SelectArenaChoice(ref arenaBase, i, j);
            if (round == 0 && mask > 0)
            {
                handle.ObserveLocalityDequeueOutcome(chosenIndex, j, localBase, mask, localMask, probedRemote);
            }

            if (TryHandleDequeueArenaChoice(handle, ref arenaBase, chosenIndex, round, i, j, ref mask, ref localityConfig, useLocality: true, adaptive, out element, out priority, out bool retryRound))
            {
                return true;
            }

            if (retryRound)
            {
                continue;
            }

            if (adaptive || stickiness > 1)
            {
                handle.ResetStickyDequeue();
            }
        }

        return TryDequeueSlow(i, out element, out priority);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryHandleDequeueArenaChoice(
        ThreadHandle handle,
        ref ulong arenaBase,
        int chosenIndex,
        int round,
        int i,
        int j,
        ref int mask,
        ref int localityConfig,
        bool useLocality,
        bool adaptive,
        [MaybeNullWhen(false)] out TElement element,
        [MaybeNullWhen(false)] out TPriority priority,
        out bool retryRound)
    {
        retryRound = false;
        if (chosenIndex < 0)
        {
            element = default;
            priority = default;
            return false;
        }

        SubQueuePopStatus popStatus = TryPopStripeAt(chosenIndex, out element, out priority);
        if (popStatus == SubQueuePopStatus.Success)
        {
            NotifyHandleAdaptiveDequeueHit(handle, round, i, j, mask, adaptive);
            return true;
        }

        if (popStatus != SubQueuePopStatus.Contended)
        {
            return false;
        }

        if (TryRecoverContendedArena(handle, ref arenaBase, round, i, j, chosenIndex, mask, out element, out priority))
        {
            return true;
        }

        if (_isElastic)
        {
            mask = Volatile.Read(ref _dequeueStripeMask);
            if (useLocality)
            {
                localityConfig = Volatile.Read(ref _localityConfig);
            }
        }

        retryRound = true;
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryHandleDequeueNonArenaChoice(
        ThreadHandle handle,
        int chosenIndex,
        int round,
        int i,
        int j,
        ref int mask,
        ref int localityConfig,
        bool useLocality,
        bool adaptive,
        [MaybeNullWhen(false)] out TElement element,
        [MaybeNullWhen(false)] out TPriority priority,
        out bool retryRound)
    {
        retryRound = false;
        if (chosenIndex < 0)
        {
            element = default;
            priority = default;
            return false;
        }

        SubQueuePopStatus popStatus = TryPopStripeAt(chosenIndex, out element, out priority);
        if (popStatus == SubQueuePopStatus.Success)
        {
            NotifyHandleAdaptiveDequeueHit(handle, round, i, j, mask, adaptive);
            return true;
        }

        if (popStatus != SubQueuePopStatus.Contended)
        {
            return false;
        }

        if (TryRecoverContendedNonArena(handle, round, i, j, chosenIndex, mask, out element, out priority))
        {
            return true;
        }

        if (_isElastic)
        {
            mask = Volatile.Read(ref _dequeueStripeMask);
            if (useLocality)
            {
                localityConfig = Volatile.Read(ref _localityConfig);
            }
        }

        retryRound = true;
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void NotifyHandleAdaptiveDequeueHit(ThreadHandle handle, int round, int i, int j, int mask, bool adaptive)
    {
        if (!adaptive || !handle.HasActiveAdaptiveDequeue)
        {
            return;
        }

        if (round == 0)
        {
            handle.OnAdaptiveDequeueFirstTrySucceeded();
            return;
        }

        handle.OnAdaptiveDequeueRetrySucceeded(i, j, mask);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void SampleLocalityRoundPair(
        ThreadHandle handle,
        int mask,
        int localityConfig,
        int stickiness,
        bool adaptive,
        int round,
        out int i,
        out int j,
        out int localBase,
        out int localMask,
        out bool probedRemote)
    {
        localBase = 0;
        localMask = 0;
        probedRemote = false;

        if (mask == 0)
        {
            i = 0;
            j = 0;
            return;
        }

        if (round == 0)
        {
            SampleLocalityRound0Pair(handle, mask, localityConfig, stickiness, adaptive, out i, out j, out localBase, out localMask, out probedRemote);
            return;
        }

        if (adaptive || stickiness == 1)
        {
            handle.NextTwoDistinct(mask, out i, out j);
        }
        else
        {
            handle.NextStickyPair(mask, stickiness, out i, out j);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void SampleLocalityRound0Pair(
        ThreadHandle handle,
        int mask,
        int localityConfig,
        int stickiness,
        bool adaptive,
        out int i,
        out int j,
        out int localBase,
        out int localMask,
        out bool probedRemote)
    {
        if (adaptive)
        {
            if (handle.HasActiveAdaptiveDequeue)
            {
                handle.NextAdaptiveDequeue(mask, localityConfig, useLocality: true, out i, out j, out localBase, out localMask, out probedRemote);
                return;
            }

            handle.SampleLocalityDequeuePair(mask, localityConfig, out i, out j, out localBase, out localMask, out probedRemote);
            return;
        }

        if (stickiness == 1)
        {
            handle.SampleLocalityDequeuePair(mask, localityConfig, out i, out j, out localBase, out localMask, out probedRemote);
            return;
        }

        handle.NextStickyLocalityPair(mask, localityConfig, stickiness, out i, out j, out localBase, out localMask, out probedRemote);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int SelectArenaChoice(ref ulong arenaBase, int i, int j)
    {
        ref ulong first = ref Unsafe.Add(ref arenaBase, i << TopSlotArena.StrideShift);
        ref ulong second = ref Unsafe.Add(ref arenaBase, j << TopSlotArena.StrideShift);
        if (TopSlot<TPriority>.UsesInline && TopSlot<TPriority>.UsesPacked32)
        {
            return SelectPacked32ArenaChoice(ref first, ref second, i, j);
        }

        if (TopSlot<TPriority>.UsesInline && TopSlot<TPriority>.UsesAtomic64 && _comparer is null
            && (typeof(TPriority) == typeof(long) || typeof(TPriority) == typeof(ulong)))
        {
            return SelectAtomic64ArenaChoice(ref first, ref second, i, j);
        }

        if (TopSlot<TPriority>.UsesInline && TopSlot<TPriority>.UsesSurrogate64 && _comparer is null)
        {
            return SelectSurrogate64ArenaChoice(ref first, ref second, i, j);
        }

        bool iFinite = TopSlot<TPriority>.TryReadInline(ref first, out TPriority topI, out bool emptyI) && !emptyI;
        bool jFinite = TopSlot<TPriority>.TryReadInline(ref second, out TPriority topJ, out bool emptyJ) && !emptyJ;
        return SelectPairByTop(i, j, iFinite, jFinite, emptyI, emptyJ, topI, topJ);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal int SelectStripeChoice(int i, int j)
    {
        bool iFinite = TryReadStripeTopAt(i, out TPriority topI, out bool emptyI) && !emptyI;
        bool jFinite = TryReadStripeTopAt(j, out TPriority topJ, out bool emptyJ) && !emptyJ;
        return SelectPairByTop(i, j, iFinite, jFinite, emptyI, emptyJ, topI, topJ);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int SelectPacked32ArenaChoice(ref ulong first, ref ulong second, int i, int j)
    {
        ulong a = TopSlot<TPriority>.ReadPackedSample(ref first);
        ulong b = TopSlot<TPriority>.ReadPackedSample(ref second);
        if (((a | b) & TopSlotArena.TopStatusMask) == 0)
        {
            if (typeof(TPriority) == typeof(int) && _comparer is null)
            {
                return unchecked((int)(a >> 32)) <= unchecked((int)(b >> 32)) ? i : j;
            }

            return CompareEffective(TopSlot<TPriority>.DecodePacked(a), TopSlot<TPriority>.DecodePacked(b)) <= 0 ? i : j;
        }

        if ((b & TopSlotArena.TopStatusMask) == 0)
        {
            return j;
        }

        return (a & b & TopSlotArena.TopEmptyBit) != 0 ? -1 : i;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int SelectAtomic64ArenaChoice(ref ulong first, ref ulong second, int i, int j)
    {
        ulong sA = Volatile.Read(ref first);
        ulong sB = Volatile.Read(ref second);
        if (((sA | sB) & TopSlotArena.TopStatusMask) == 0UL)
        {
            ulong wA = Volatile.Read(ref Unsafe.Add(ref first, 1));
            ulong wB = Volatile.Read(ref Unsafe.Add(ref second, 1));
            if (typeof(TPriority) == typeof(long))
            {
                return unchecked((long)wA) <= unchecked((long)wB) ? i : j;
            }

            return wA <= wB ? i : j;
        }

        return SelectSettledOrNonEmptyIndex(sA, sB, i, j);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int SelectSurrogate64ArenaChoice(ref ulong first, ref ulong second, int i, int j)
    {
        ulong sA = Volatile.Read(ref first);
        ulong sB = Volatile.Read(ref second);
        if (((sA | sB) & TopSlotArena.TopStatusMask) == 0UL)
        {
            ulong kA = Volatile.Read(ref Unsafe.Add(ref first, TopSlotArena.SurrogateWordOffset));
            ulong kB = Volatile.Read(ref Unsafe.Add(ref second, TopSlotArena.SurrogateWordOffset));
            return kA <= kB ? i : j;
        }

        return SelectSettledOrNonEmptyIndex(sA, sB, i, j);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int SelectSettledOrNonEmptyIndex(ulong sA, ulong sB, int i, int j)
    {
        if ((sB & TopSlotArena.TopStatusMask) == 0UL)
        {
            return j;
        }

        if ((sA & TopSlotArena.TopStatusMask) == 0UL)
        {
            return i;
        }

        bool emptyA = (sA & TopSlotArena.TopStatusMask) == TopSlotArena.TopEmptyBit;
        bool emptyB = (sB & TopSlotArena.TopStatusMask) == TopSlotArena.TopEmptyBit;
        if (emptyA && emptyB)
        {
            return -1;
        }

        return emptyA ? j : i;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int SelectPairByTop(
        int i,
        int j,
        bool iFinite,
        bool jFinite,
        bool emptyI,
        bool emptyJ,
        TPriority topI,
        TPriority topJ)
    {
        if (iFinite && jFinite)
        {
            return CompareEffective(topI, topJ) <= 0 ? i : j;
        }

        if (jFinite)
        {
            return j;
        }

        return emptyI && emptyJ ? -1 : i;
    }

    /// <summary>
    /// The sparse-fallback routing step: reads the occupancy bitmask and, for each set bit
    /// lowest-first (via <see cref="BitOperations.TrailingZeroCount(ulong)"/>), attempts a locked pop
    /// of that sub-queue. A <see cref="SubQueuePopStatus.Success"/> returns immediately; an
    /// <see cref="SubQueuePopStatus.Empty"/> (a stale-set bit) or <see cref="SubQueuePopStatus.Contended"/>
    /// (a race) skips that bit and continues. When no set bit yields a pop, returns
    /// <see langword="false"/> so the caller falls through to the verification scan.
    /// </summary>
    /// <param name="element">The popped element on success; otherwise the default value.</param>
    /// <param name="priority">The popped priority on success; otherwise the default value.</param>
    /// <returns>
    /// <see langword="true"/> when a populated sub-queue was found and popped; <see langword="false"/>
    /// when routing found nothing to pop (no set bits, or every set bit was stale/contended).
    /// </returns>
    /// <remarks>
    /// <para>
    /// <b>Staleness safety.</b> The occupancy words are read lock-free and <i>will</i> sometimes be
    /// stale, and that is safe in both directions. A <b>stale-set</b> bit (reads 1 while the sub-queue
    /// is actually empty) yields <see cref="SubQueuePopStatus.Empty"/> from the locked pop and is
    /// skipped: wasted work, never a wrong answer. A <b>stale or lost clear</b> can only cost a
    /// redundant routing attempt, because this method never returns <see langword="false"/> as proof
    /// of emptiness; that is the job of the verification scan, which locks and inspects every
    /// sub-queue directly. A multi-word read is not an atomic snapshot, but since an all-zero read is
    /// never treated as proof of emptiness here, the non-atomicity only affects whether routing finds
    /// a populated queue on the first pass, not correctness.
    /// </para>
    /// <para>
    /// The words are re-read on each outer iteration so a bit set by a concurrent producer after the
    /// initial read can still be routed to within the same call, tightening the sparse win under churn.
    /// Progress is bounded: the loop advances only on a freshly observed set bit, and a pop that
    /// succeeds returns, so it cannot spin without either making progress or running out of set bits.
    /// </para>
    /// <para>
    /// Each <c>Volatile.Read</c> of an occupancy word is a snapshot. The loop routes to each set bit
    /// of the snapshot, lowest-first. A bit that a concurrent drainer cleared after the snapshot
    /// resolves to Empty under the lock and is skipped. On Empty (a stale-set bit) or Contended (a
    /// race), <c>bits &amp;= bits - 1</c> drops that bit and the loop tries the next set bit in the
    /// word. Neither outcome lets routing conclude anything about emptiness. When no set bit yields a
    /// pop, routing NEVER returns <see langword="false"/> as proof of emptiness. The caller falls
    /// through to the verification scan, which is the sole authority for <see langword="false"/>.
    /// </para>
    /// </remarks>
    private bool TryRouteViaOccupancy(int startStripe, [MaybeNullWhen(false)] out TElement element, [MaybeNullWhen(false)] out TPriority priority)
    {
        ulong[] occupancy = _occupancy;
        int wordCount = ReadMaterializedOccupancyWords();
        int wordMask = wordCount - 1;
        int startWord = (startStripe >> 6) & wordMask;
        int startBit = startStripe & 63;

        for (int w = 0; w < wordCount; w++)
        {
            int word = (startWord + w) & wordMask;
            ulong rotated = BitOperations.RotateRight(Volatile.Read(ref occupancy[word << OccupancyStrideShift]), startBit);
            int wordBase = word << 6;

            while (rotated != 0)
            {
                int bit = (BitOperations.TrailingZeroCount(rotated) + startBit) & 63;
                if (TryPopFrom(wordBase + bit, out element, out priority) == SubQueuePopStatus.Success)
                {
#if BIFROST_TEST_HOOKS
                    Interlocked.Increment(ref _debugRoutingHitCount);
#endif
                    return true;
                }

                rotated &= rotated - 1;
            }
        }

        element = default;
        priority = default;
        return false;
    }

    /// <summary>
    /// The authoritative empty verification scan. Loops full passes over every sub-queue
    /// until it either pops an entry or completes one pass in which <i>every</i> sub-queue was
    /// observed empty, the only state in which returning <see langword="false"/> is legal.
    /// </summary>
    /// <param name="element">The popped element on success; otherwise the default value.</param>
    /// <param name="priority">The popped priority on success; otherwise the default value.</param>
    /// <returns>
    /// <see langword="true"/> when a sub-queue yielded an entry; <see langword="false"/> only after
    /// one full pass observed every sub-queue empty.
    /// </returns>
    /// <remarks>
    /// <para>
    /// Per sub-queue, the pass first takes the cheap lock-free route: a stable seqlock read that
    /// reports empty counts as that sub-queue's emptiness observation without touching its lock.
    /// Anything else (a published top, or an unreadable top from a writer mid-publication) must be
    /// settled under the lock via <see cref="TryPopFrom"/>: <see cref="SubQueuePopStatus.Success"/>
    /// returns the entry; <see cref="SubQueuePopStatus.Empty"/> is a lock-authoritative emptiness
    /// observation; <see cref="SubQueuePopStatus.Contended"/> voids the pass, since a held lock means
    /// another thread is mid-mutation there, so the pass restarts after a <see cref="SpinWait"/>
    /// step (whose escalation to yields keeps a long contention storm from burning a core).
    /// </para>
    /// <para>
    /// There is no fixed pass cap, by design: every restart requires an observed contention,
    /// i.e. another thread making progress on the same structure, which is the same system-wide
    /// progress argument the design's "retry-based locking" rests on. A false result without a clean
    /// all-empty pass would violate the observed-empty contract, so no bound may convert
    /// "contended" into "empty".
    /// </para>
    /// <para>
    /// The <c>BIFROST_TEST_HOOKS</c> block counts entry into the O(n) scan (test-only
    /// instrumentation). On the sparse path, routing handles the pop and this count does not move. The
    /// scan is reached only on a genuinely empty queue, or on one that looks empty for a moment
    /// because every bit was just cleared. The block is compiled out of the shipped package
    /// (<c>BIFROST_TEST_HOOKS</c> is undefined; see Bifrost.Concurrency.csproj).
    /// </para>
    /// <para>
    /// The cheap route is a stable seqlock read through <c>TryReadTop</c>. When it says "empty", that
    /// is the emptiness observation of the sub-queue for the pass, with no lock traffic. A
    /// published-non-empty or unknown read is settled under the lock. An <c>Empty</c> result from
    /// <see cref="TryPopFrom"/> means that the sub-queue was emptied between the read and the pop, or
    /// that the read was "unknown" over an empty queue. The lock makes that observation authoritative.
    /// A Contended result means that a writer holds the lock of that sub-queue now, so
    /// <c>passVoided</c> voids the evidence of the pass. The pass restarts and never counts a contended
    /// sub-queue as empty. A pass also retries when <c>TryValidateEmptySnapshot</c> fails, because an
    /// item moved behind the scan.
    /// </para>
    /// </remarks>
    private bool TryDequeueVerificationScan([MaybeNullWhen(false)] out TElement element, [MaybeNullWhen(false)] out TPriority priority)
    {
#if BIFROST_TEST_HOOKS
        Interlocked.Increment(ref _debugScanEntryCount);
#endif

        ulong[]? topArena = _topArena;
        int topArenaBase = _topArenaBase;
        SpinWait spinner = default;
        int stackCap = Math.Min(_maxStripeCount, 256);
        Span<ulong> stackVersions = stackalloc ulong[stackCap];
        using var rentedVersions = PooledArrayLease<ulong>.Rent(_maxStripeCount > 256 ? _maxStripeCount : 0);

        while (true)
        {
            int scanCount = _isElastic ? Volatile.Read(ref _materializedStripeCount) : _maxStripeCount;
            Span<ulong> versions = scanCount <= stackVersions.Length
                ? stackVersions.Slice(0, scanCount)
                : rentedVersions.Span.Slice(0, scanCount);

            if (TryObserveVerificationPass(topArena, topArenaBase, scanCount, versions, out element, out priority, out int emptyObserved, out bool passVoided))
            {
                return true;
            }

            if (!passVoided && ConfirmEmptySnapshot(topArena, topArenaBase, scanCount, versions))
            {
                Debug.Assert(emptyObserved == scanCount, "A non-voided pass must have observed every sub-queue empty.");
                _debugLastFalseScanEmptyObservations = emptyObserved;
                element = default;
                priority = default;
                return false;
            }

            spinner.SpinOnce();
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryObserveVerificationPass(
        ulong[]? topArena,
        int topArenaBase,
        int scanCount,
        Span<ulong> versions,
        [MaybeNullWhen(false)] out TElement element,
        [MaybeNullWhen(false)] out TPriority priority,
        out int emptyObserved,
        out bool passVoided)
    {
        if (topArena is not null && this.DebugBeforeVerificationIndex is null)
        {
            return TryObserveVerificationPassArena(topArena, topArenaBase, scanCount, versions, out element, out priority, out emptyObserved, out passVoided);
        }

        return TryObserveVerificationPassFallback(scanCount, versions, out element, out priority, out emptyObserved, out passVoided);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryObserveVerificationPassArena(
        ulong[] topArena,
        int topArenaBase,
        int scanCount,
        Span<ulong> versions,
        [MaybeNullWhen(false)] out TElement element,
        [MaybeNullWhen(false)] out TPriority priority,
        out int emptyObserved,
        out bool passVoided)
    {
        emptyObserved = 0;
        passVoided = false;
        ref ulong arenaBase = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(topArena), topArenaBase);
        for (int index = 0; index < scanCount; index++)
        {
            ulong obs = Volatile.Read(ref Unsafe.Add(ref arenaBase, index << TopSlotArena.StrideShift));
            if ((obs & TopSlotArena.TopStatusMask) == TopSlotArena.TopEmptyBit)
            {
                versions[index] = obs;
                emptyObserved++;
                continue;
            }

            SubQueuePopStatus status = TryPopFrom(index, out element, out priority, out ulong lockedEmptyVersion);
            if (status == SubQueuePopStatus.Success)
            {
                return true;
            }

            if (status == SubQueuePopStatus.Empty)
            {
                versions[index] = lockedEmptyVersion;
                emptyObserved++;
                continue;
            }

            passVoided = true;
            break;
        }

        element = default;
        priority = default;
        return false;
    }

    private bool TryObserveVerificationPassFallback(
        int scanCount,
        Span<ulong> versions,
        [MaybeNullWhen(false)] out TElement element,
        [MaybeNullWhen(false)] out TPriority priority,
        out int emptyObserved,
        out bool passVoided)
    {
        emptyObserved = 0;
        passVoided = false;
        for (int index = 0; index < scanCount; index++)
        {
            this.DebugBeforeVerificationIndex?.Invoke(index);

            if (TryReadStripeStableObservationAt(index, out ulong observedVersion, out bool emptyFlag) && emptyFlag)
            {
                versions[index] = observedVersion;
                emptyObserved++;
                continue;
            }

            SubQueuePopStatus status = TryPopFrom(index, out element, out priority, out ulong lockedEmptyVersion);
            if (status == SubQueuePopStatus.Success)
            {
                return true;
            }

            if (status == SubQueuePopStatus.Empty)
            {
                versions[index] = lockedEmptyVersion;
                emptyObserved++;
                continue;
            }

            passVoided = true;
            break;
        }

        element = default;
        priority = default;
        return false;
    }

    /// <summary>
    /// Confirms that every materialized stripe still holds the exact even, empty seqlock version recorded
    /// during Pass 1 and that no new stripes were materialized mid-scan, proving that all stripes were
    /// simultaneously empty at the boundary between Pass 1 and Pass 2.
    /// </summary>
    private bool ConfirmEmptySnapshot(
        ulong[]? topArena,
        int topArenaBase,
        int scanCount,
        ReadOnlySpan<ulong> versions)
    {
        if (topArena is not null)
        {
            ref ulong arenaBase = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(topArena), topArenaBase);
            ref ulong expectedBase = ref MemoryMarshal.GetReference(versions);
            for (int index = 0; index < scanCount; index++)
            {
                if (Volatile.Read(ref Unsafe.Add(ref arenaBase, index << TopSlotArena.StrideShift))
                    != Unsafe.Add(ref expectedBase, index))
                {
                    return false;
                }
            }

            return !_isElastic || Volatile.Read(ref _materializedStripeCount) == scanCount;
        }

        for (int index = 0; index < scanCount; index++)
        {
            if (!TryReadStripeStableObservationAt(index, out ulong version, out bool empty)
                || !empty
                || version != versions[index])
            {
                return false;
            }
        }

        return !_isElastic || Volatile.Read(ref _materializedStripeCount) == scanCount;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private SubQueuePopStatus TryPopFrom(int index, out TElement element, out TPriority priority)
        => TryPopStripeAt(index, out element, out priority);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private SubQueuePopStatus TryPopFrom(int index, out TElement element, out TPriority priority, out ulong emptyVersion)
        => TryPopStripeAtForVerification(index, out element, out priority, out emptyVersion);

    /// <summary>
    /// Compares two priorities through the dual path: the devirtualized
    /// <see cref="Comparer{T}.Default"/> call when the stored comparer is null (value-type priorities
    /// with default ordering), otherwise the cached comparer field. Mirrors
    /// <c>SubQueue.CompareEffective</c> so the queue-level two-choice ordering uses the same
    /// devirtualized dispatch as the sub-queue heaps. Duplicated rather than shared: the BCL's
    /// <see cref="PriorityQueue{TElement, TPriority}"/> keeps its dual comparer paths local to the
    /// type for the same JIT-constant-folding reason.
    /// </summary>
    /// <param name="x">The left priority.</param>
    /// <param name="y">The right priority.</param>
    /// <returns>The comparison result per <see cref="IComparer{T}.Compare"/>.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private int CompareEffective(TPriority x, TPriority y)
        => typeof(TPriority).IsValueType && _comparer is null
            ? Comparer<TPriority>.Default.Compare(x, y)
            : _comparer!.Compare(x, y);
}
