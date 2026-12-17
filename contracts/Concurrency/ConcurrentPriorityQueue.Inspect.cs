// =============================================================================
// <copyright file="ConcurrentPriorityQueue.Inspect.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Bifrost.Concurrency;

/// <content>
/// The non-destructive inspection surface: <see cref="TryPeekBestObserved"/> returns the minimum-priority
/// element without removing it. The scan of every sub-queue's <i>published top</i> is lock-free:
/// the seqlock (<see cref="SubQueue{TElement, TPriority}.TryReadTop"/>) publishes only the priority,
/// so a single brief lock on the winning sub-queue retrieves the element. The method never blocks:
/// it uses <c>TryEnter</c> only, takes at most one lock per attempt, never locks a non-winning
/// sub-queue, and after a bounded number of scan+retrieve attempts gives up with
/// <see langword="false"/>.
/// </content>
public sealed partial class ConcurrentPriorityQueue<TElement, TPriority>
{
    /// <summary>
    /// The bound on scan+retrieve attempts before <see cref="TryPeekBestObserved"/> reports failure. Each
    /// attempt is a full lock-free scan plus a single <c>TryEnter</c>-guarded element retrieval; an
    /// attempt is consumed only when the winner's lock is contended or its root no longer matches
    /// the scanned minimum (a concurrent writer changed the winner between scan and retrieval).
    /// A small bound keeps the worst case short instead of livelocking against churn, matching the
    /// bounded-retry discipline of the seqlock read path.
    /// </summary>
    private const int PeekRetryLimit = 4;

    /// <summary>
    /// The bound on scan+lock+revalidate attempts before <see cref="TryDequeueBestObserved"/> settles. Each
    /// attempt is a full lock-free scan, a single <c>TryEnter</c>-guarded revalidation of the live
    /// winner against the scanned runner-up, and (when revalidation holds) the pop. An attempt is
    /// consumed when the winner's lock is contended, the winner is now empty, the live root has
    /// become strictly worse than the runner-up (the scanned minimum was popped and a larger element
    /// exposed, so a better candidate may now live elsewhere), or the post-revalidation pop itself
    /// races to empty/contended. After the bound is exhausted the method settles on the best
    /// currently-observable winner rather than livelocking against churn.
    /// </summary>
    private const int DequeueMinRetryLimit = 3;

    /// <summary>Scans published tops and observes a best-observed candidate.</summary>
    /// <param name="element">The selected element, or default on failure.</param>
    /// <param name="priority">Its priority, or default on failure.</param>
    /// <returns>True on success; false when empty or when contention prevents observation.</returns>
    /// <remarks>
    /// <para>
    /// This is not an exact global-minimum operation. The scan is non-atomic, skips unknown tops,
    /// and locks only the selected stripe. Another stripe may contain a smaller priority throughout
    /// the call. Bounded retries may return false while the queue contains elements. Only quiescent,
    /// uncontended use yields exact minimum order. Equal priorities have no stable FIFO guarantee.
    /// </para>
    /// <para>
    /// Each attempt starts with a lock-free pass over every published top
    /// (<see cref="TryScanForMinimum"/>). It finds the index of the winning sub-queue and the minimum
    /// priority observed in this pass. If every sub-queue scanned empty (or unknown), there is
    /// nothing to peek. Each attempt takes at most ONE lock, on the winner only, and never blocks.
    /// A contended winner does not wait. The attempt rescans, because the picture can also have moved.
    /// </para>
    /// <para>
    /// Under the lock, the live minimum is accepted when it is no worse than the scanned minimum.
    /// <c>TryPeekLiveMin</c> reads <c>D.front()</c> on the buffered path (the published top), not the
    /// heap root, so the buffered resident minimum revalidates correctly. Otherwise the winner was
    /// mutated after the scan (it is empty now, or its root is strictly larger than the scanned
    /// minimum), and the next attempt rescans for a possibly-better candidate.
    /// </para>
    /// </remarks>
    public bool TryPeekBestObserved([MaybeNullWhen(false)] out TElement element, [MaybeNullWhen(false)] out TPriority priority)
    {
        SubQueue<TElement, TPriority>[] queues = _queues;

        for (int attempt = 0; attempt < PeekRetryLimit; attempt++)
        {
            if (!TryScanForMinimum(out int winner, out TPriority scannedMin))
            {
                break;
            }

            SubQueue<TElement, TPriority> subQueue = Volatile.Read(ref queues[winner]);

            if (!subQueue.TryEnterLock())
            {
                continue;
            }

            try
            {
                if (subQueue.TryPeekLiveMin(out TElement rootElement, out TPriority rootPriority) &&
                    CompareEffective(rootPriority, scannedMin) <= 0)
                {
                    element = rootElement;
                    priority = rootPriority;
                    return true;
                }
            }
            finally
            {
                subQueue.ExitLock();
            }
        }

        element = default;
        priority = default;
        return false;
    }

    /// <summary>Scans published tops and removes a best-observed candidate.</summary>
    /// <param name="element">The selected element, or default on failure.</param>
    /// <param name="priority">Its priority, or default on failure.</param>
    /// <returns>True on success; false when empty or when contention prevents observation.</returns>
    /// <remarks>
    /// <para>
    /// This is not an exact global-minimum operation. The scan is non-atomic, skips unknown tops,
    /// and locks only the selected stripe. Another stripe may contain a smaller priority throughout
    /// the call. Bounded retries may return false while the queue contains elements. Only quiescent,
    /// uncontended use yields exact minimum order. Equal priorities have no stable FIFO guarantee.
    /// </para>
    /// <para>
    /// Each attempt starts with a lock-free pass over every published top. It finds the winner (the
    /// minimum, from <see cref="TryScanForMinimum"/>) and the runner-up (the second-smallest published
    /// top, from <see cref="TryScanRunnerUp"/>). The runner-up is the bar that the live root of the
    /// winner must meet under the lock. If every sub-queue scanned empty (or unknown), there is
    /// nothing to dequeue. Each attempt takes at
    /// most ONE lock, on the winner only, and never blocks. A contended winner does not wait. The
    /// attempt is consumed and the loop rescans.
    /// </para>
    /// <para>
    /// Under the lock, the live root is read again, because a writer can have changed it since the
    /// scan. The winner is accepted only when it still holds a root that is no worse than the scanned
    /// top of the runner-up. If the live root is strictly larger than the runner-up (the scanned
    /// minimum was popped and a larger element exposed), or the winner is now empty, a better
    /// candidate can live in the sub-queue of the runner-up, so the loop rescans. The revalidation
    /// uses the LIVE minimum of the winner (<c>TryPeekLiveMin</c>), not its heap root. On the buffered
    /// path the live minimum is <c>D.front()</c> (the published top), and the heap root is a larger
    /// key. A heap-only read would mis-revalidate, or wrongly report empty when the heap is empty but
    /// <c>D</c> is full.
    /// </para>
    /// <para>
    /// <c>PopHeldRoot</c> pops the revalidated root while the lock is STILL held. A release followed by
    /// a separate locked pop would expose an unlocked window. In that window another thread can
    /// remove the validated root and surface a worse one, and this path would pop an element that it
    /// never revalidated. A pop under the held lock makes the revalidated root and the popped root the
    /// same element by construction. An Empty result in the post-revalidation window is effectively
    /// unreachable, because the root was just peeked under the same lock. It consumes the attempt and
    /// the loop rescans.
    /// </para>
    /// <para>
    /// This path pops the sub-queue DIRECTLY and bypasses <see cref="TryPopFrom"/>. Thus it must
    /// release the bounded reservation itself through <c>OnElementRemovedFromBounded</c> (which does
    /// nothing on an unbounded queue). This is the same helper that <see cref="TryPopFrom"/> uses, so
    /// there is one decrement site per successful removal.
    /// </para>
    /// </remarks>
    public bool TryDequeueBestObserved([MaybeNullWhen(false)] out TElement element, [MaybeNullWhen(false)] out TPriority priority)
    {
        SubQueue<TElement, TPriority>[] queues = _queues;
        bool eager = _emptyStripe is null;

        for (int attempt = 0; attempt < DequeueMinRetryLimit; attempt++)
        {
            if (!TryScanMinAndRunnerUp(out int winner, out _, out bool hasRunnerUp, out TPriority runnerUp))
            {
                break;
            }

            SubQueue<TElement, TPriority> subQueue = eager ? queues[winner] : Volatile.Read(ref queues[winner]);

            if (!subQueue.TryEnterLock())
            {
                continue;
            }

            try
            {
                bool revalidated =
                    subQueue.TryPeekLiveMin(out _, out TPriority rootPriority) &&
                    (!hasRunnerUp || CompareEffective(rootPriority, runnerUp) <= 0);

                if (!revalidated)
                {
                    continue;
                }

                if (subQueue.PopHeldRoot(out element, out priority) == SubQueuePopStatus.Success)
                {
                    return true;
                }
            }
            finally
            {
                subQueue.ExitLock();
            }
        }

        element = default;
        priority = default;
        return false;
    }

    private bool TryScanForMinimum(out int winner, out TPriority minimum)
    {
        ulong[] occupancy = _occupancy;
        int wordCount = _occupancyWords;
        SubQueue<TElement, TPriority>[] queues = _queues;
        ulong[]? arena = _topArena;
        int arenaBaseOffset = _topArenaBase;
        bool eager = _emptyStripe is null;

        winner = -1;
        minimum = default!;
        bool found = false;

        for (int w = 0; w < wordCount; w++)
        {
            ulong bits = Volatile.Read(ref occupancy[w << OccupancyStrideShift]);
            int wordBase = w << 6;

            while (bits != 0)
            {
                int i = wordBase + BitOperations.TrailingZeroCount(bits);
                bits &= bits - 1;

                TPriority top;
                bool empty;
                if (TopSlot<TPriority>.UsesInline && arena is not null)
                {
                    ref ulong slot = ref Unsafe.Add(
                        ref MemoryMarshal.GetArrayDataReference(arena),
                        arenaBaseOffset + (i << TopSlotArena.StrideShift));
                    if (!TopSlot<TPriority>.TryReadInline(ref slot, out top, out empty) || empty)
                    {
                        continue;
                    }
                }
                else
                {
                    SubQueue<TElement, TPriority> sq = eager ? queues[i] : Volatile.Read(ref queues[i]);
                    if (!sq.TryReadTop(out top, out empty) || empty)
                    {
                        continue;
                    }
                }

                if (found && CompareEffective(top, minimum) >= 0)
                {
                    continue;
                }

                winner = i;
                minimum = top;
                found = true;
            }
        }

        if (!found)
        {
            minimum = default!;
        }

        return found;
    }

    private bool TryScanMinAndRunnerUp(
        out int winner,
        out TPriority minimum,
        out bool hasRunnerUp,
        out TPriority runnerUp)
    {
        ulong[] occupancy = _occupancy;
        int wordCount = _occupancyWords;
        SubQueue<TElement, TPriority>[] queues = _queues;
        ulong[]? arena = _topArena;
        int arenaBaseOffset = _topArenaBase;
        bool eager = _emptyStripe is null;

        winner = -1;
        minimum = default!;
        runnerUp = default!;
        bool found = false;
        hasRunnerUp = false;

        for (int w = 0; w < wordCount; w++)
        {
            ulong bits = Volatile.Read(ref occupancy[w << OccupancyStrideShift]);
            int wordBase = w << 6;

            while (bits != 0)
            {
                int i = wordBase + BitOperations.TrailingZeroCount(bits);
                bits &= bits - 1;

                TPriority top;
                bool empty;
                if (TopSlot<TPriority>.UsesInline && arena is not null)
                {
                    ref ulong slot = ref Unsafe.Add(
                        ref MemoryMarshal.GetArrayDataReference(arena),
                        arenaBaseOffset + (i << TopSlotArena.StrideShift));
                    if (!TopSlot<TPriority>.TryReadInline(ref slot, out top, out empty) || empty)
                    {
                        continue;
                    }
                }
                else
                {
                    SubQueue<TElement, TPriority> sq = eager ? queues[i] : Volatile.Read(ref queues[i]);
                    if (!sq.TryReadTop(out top, out empty) || empty)
                    {
                        continue;
                    }
                }

                if (!found)
                {
                    winner = i;
                    minimum = top;
                    found = true;
                }
                else if (CompareEffective(top, minimum) < 0)
                {
                    runnerUp = minimum;
                    hasRunnerUp = true;
                    minimum = top;
                    winner = i;
                }
                else if (!hasRunnerUp || CompareEffective(top, runnerUp) < 0)
                {
                    runnerUp = top;
                    hasRunnerUp = true;
                }
            }
        }

        if (!found)
        {
            minimum = default!;
            runnerUp = default!;
        }

        return found;
    }

    // CompareEffective (the dual-path queue-level comparer helper) is defined once for the
    // whole partial class in ConcurrentPriorityQueue.Dequeue.cs.
}
