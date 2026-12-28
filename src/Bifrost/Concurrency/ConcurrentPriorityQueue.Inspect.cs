// =============================================================================
// <copyright file="ConcurrentPriorityQueue.Inspect.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Bifrost.Collections;

namespace Bifrost.Concurrency;

/// <content>
/// The non-destructive and best-observed inspection surface: <see cref="TryPeekBestObserved"/> and
/// <see cref="TryDequeueBestObserved"/>.
/// </content>
public sealed partial class ConcurrentPriorityQueue<TElement, TPriority>
{
    private const int PeekRetryLimit = 4;
    private const int DequeueMinRetryLimit = 3;

    /// <summary>Scans published tops and observes a best-observed candidate.</summary>
    public bool TryPeekBestObserved([MaybeNullWhen(false)] out TElement element, [MaybeNullWhen(false)] out TPriority priority)
    {
        bool readVolatile = _isLazy || _isElastic;

        for (int attempt = 0; attempt < PeekRetryLimit; attempt++)
        {
            if (!TryScanForMinimum(out int winner, out TPriority scannedMin))
            {
                break;
            }

            if (TryPeekWinner(winner, scannedMin, readVolatile, out element, out priority))
            {
                return true;
            }
        }

        element = default;
        priority = default;
        return false;
    }

    /// <summary>Scans published tops and removes a best-observed candidate.</summary>
    public bool TryDequeueBestObserved([MaybeNullWhen(false)] out TElement element, [MaybeNullWhen(false)] out TPriority priority)
    {
        bool readVolatile = _isLazy || _isElastic;

        for (int attempt = 0; attempt < DequeueMinRetryLimit; attempt++)
        {
            int winner = ScanMinAndRunnerUp(out bool hasRunnerUp, out TPriority runnerUp);
            if (winner < 0)
            {
                break;
            }

            if (TryDequeueWinner(winner, hasRunnerUp, runnerUp, readVolatile, out element, out priority))
            {
                return true;
            }
        }

        element = default;
        priority = default;
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryPeekWinner(
        int winner,
        TPriority scannedMin,
        bool readVolatile,
        [MaybeNullWhen(false)] out TElement element,
        [MaybeNullWhen(false)] out TPriority priority)
    {
        if (!UsesIndirectStorage)
        {
            return TryPeekDirectWinner(winner, scannedMin, readVolatile, out element, out priority);
        }

        return TryPeekIndirectWinner(winner, scannedMin, readVolatile, out element, out priority);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryDequeueWinner(
        int winner,
        bool hasRunnerUp,
        TPriority runnerUp,
        bool readVolatile,
        [MaybeNullWhen(false)] out TElement element,
        [MaybeNullWhen(false)] out TPriority priority)
    {
        if (!UsesIndirectStorage)
        {
            return TryDequeueDirectWinner(winner, hasRunnerUp, runnerUp, readVolatile, out element, out priority);
        }

        return TryDequeueIndirectWinner(winner, hasRunnerUp, runnerUp, readVolatile, out element, out priority);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryPeekDirectWinner(
        int winner,
        TPriority scannedMin,
        bool readVolatile,
        [MaybeNullWhen(false)] out TElement element,
        [MaybeNullWhen(false)] out TPriority priority)
    {
        StripeStorage<TElement, TPriority>[] direct = _directQueues!;
        StripeStorage<TElement, TPriority> stripe = readVolatile ? Volatile.Read(ref direct[winner]) : direct[winner];
        if (!stripe.TryEnterLock())
        {
            element = default;
            priority = default;
            return false;
        }

        using var lockScope = new StripeStorage<TElement, TPriority>.LockScope(stripe);
        if (stripe.TryPeekLiveMin(out TElement rootElement, out TPriority rootPriority) &&
            CompareEffective(rootPriority, scannedMin) <= 0)
        {
            element = rootElement;
            priority = rootPriority;
            return true;
        }

        element = default;
        priority = default;
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryPeekIndirectWinner(
        int winner,
        TPriority scannedMin,
        bool readVolatile,
        [MaybeNullWhen(false)] out TElement element,
        [MaybeNullWhen(false)] out TPriority priority)
    {
        StripeStorage<int, TPriority>[] indirect = _indirectQueues!;
        StripeStorage<int, TPriority> stripe = readVolatile ? Volatile.Read(ref indirect[winner]) : indirect[winner];
        if (!stripe.TryEnterLock())
        {
            element = default;
            priority = default;
            return false;
        }

        using var lockScope = new StripeStorage<int, TPriority>.LockScope(stripe);
        if (stripe.TryPeekLiveMin(out int rootHandle, out TPriority rootPriority) &&
            CompareEffective(rootPriority, scannedMin) <= 0)
        {
            element = _payloadSlabs![winner].Read(rootHandle);
            priority = rootPriority;
            return true;
        }

        element = default;
        priority = default;
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryDequeueDirectWinner(
        int winner,
        bool hasRunnerUp,
        TPriority runnerUp,
        bool readVolatile,
        [MaybeNullWhen(false)] out TElement element,
        [MaybeNullWhen(false)] out TPriority priority)
    {
        StripeStorage<TElement, TPriority>[] direct = _directQueues!;
        StripeStorage<TElement, TPriority> stripe = readVolatile ? Volatile.Read(ref direct[winner]) : direct[winner];
        if (!stripe.TryEnterLock())
        {
            element = default;
            priority = default;
            return false;
        }

        using var lockScope = new StripeStorage<TElement, TPriority>.LockScope(stripe);
        bool revalidated =
            stripe.TryPeekLiveMin(out _, out TPriority rootPriority) &&
            (!hasRunnerUp || CompareEffective(rootPriority, runnerUp) <= 0);
        if (!revalidated)
        {
            element = default;
            priority = default;
            return false;
        }

        return stripe.PopHeldRoot(out element, out priority) == SubQueuePopStatus.Success;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryDequeueIndirectWinner(
        int winner,
        bool hasRunnerUp,
        TPriority runnerUp,
        bool readVolatile,
        [MaybeNullWhen(false)] out TElement element,
        [MaybeNullWhen(false)] out TPriority priority)
    {
        StripeStorage<int, TPriority>[] indirect = _indirectQueues!;
        StripeStorage<int, TPriority> stripe = readVolatile ? Volatile.Read(ref indirect[winner]) : indirect[winner];
        if (!stripe.TryEnterLock())
        {
            element = default;
            priority = default;
            return false;
        }

        using var lockScope = new StripeStorage<int, TPriority>.LockScope(stripe);
        bool revalidated =
            stripe.TryPeekLiveMin(out _, out TPriority rootPriority) &&
            (!hasRunnerUp || CompareEffective(rootPriority, runnerUp) <= 0);
        if (!revalidated || stripe.PopHeldRoot(out int handle, out priority) != SubQueuePopStatus.Success)
        {
            element = default;
            priority = default;
            return false;
        }

        element = _payloadSlabs![winner].Consume(handle);
        return true;
    }

    private bool TryScanForMinimum(out int winner, out TPriority minimum)
    {
        ulong[] occupancy = _occupancy;
        int wordCount = ReadMaterializedOccupancyWords();
        ulong[]? arena = _topArena;
        int arenaBaseOffset = _topArenaBase;

        winner = -1;
        minimum = default!;
        bool found = false;

        for (int w = 0; w < wordCount; w++)
        {
            ulong bits = Volatile.Read(ref occupancy[w << OccupancyStrideShift]);
            int wordBase = w << 6;

            foreach (int bit in BitMask64.SetBits(bits))
            {
                int i = wordBase + bit;
                if (!TryReadObservedCandidateTop(arena, arenaBaseOffset, i, out TPriority top))
                {
                    continue;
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

    private int ScanMinAndRunnerUp(out bool hasRunnerUp, out TPriority runnerUp)
    {
        ulong[] occupancy = _occupancy;
        int wordCount = ReadMaterializedOccupancyWords();
        ulong[]? arena = _topArena;
        int arenaBaseOffset = _topArenaBase;

        int winner = -1;
        TPriority minimum = default!;
        TPriority second = default!;
        bool hasSecond = false;

        for (int w = 0; w < wordCount; w++)
        {
            ulong bits = Volatile.Read(ref occupancy[w << OccupancyStrideShift]);
            int wordBase = w << 6;

            foreach (int bit in BitMask64.SetBits(bits))
            {
                int i = wordBase + bit;
                if (!TryReadObservedCandidateTop(arena, arenaBaseOffset, i, out TPriority top))
                {
                    continue;
                }

                ObserveMinAndRunnerUpCandidate(i, top, ref winner, ref minimum, ref second, ref hasSecond);
            }
        }

        runnerUp = second;
        hasRunnerUp = hasSecond;
        return winner;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool TryReadObservedCandidateTop(ulong[]? arena, int arenaBaseOffset, int index, out TPriority top)
    {
        bool empty;
        if (TopSlot<TPriority>.UsesInline && arena is not null)
        {
            ref ulong slot = ref Unsafe.Add(
                ref MemoryMarshal.GetArrayDataReference(arena),
                arenaBaseOffset + (index << TopSlotArena.StrideShift));
            return TopSlot<TPriority>.TryReadInline(ref slot, out top, out empty) && !empty;
        }

        return TryReadStripeTopAt(index, out top, out empty) && !empty;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ObserveMinAndRunnerUpCandidate(
        int index,
        TPriority top,
        ref int winner,
        ref TPriority minimum,
        ref TPriority second,
        ref bool hasSecond)
    {
        if (winner < 0)
        {
            winner = index;
            minimum = top;
        }
        else if (CompareEffective(top, minimum) < 0)
        {
            second = minimum;
            hasSecond = true;
            minimum = top;
            winner = index;
        }
        else if (!hasSecond || CompareEffective(top, second) < 0)
        {
            second = top;
            hasSecond = true;
        }
    }
}
