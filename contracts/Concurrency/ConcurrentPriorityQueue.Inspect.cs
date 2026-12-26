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

            if (!UsesIndirectStorage)
            {
                StripeStorage<TElement, TPriority>[] direct = _directQueues!;
                StripeStorage<TElement, TPriority> stripe = readVolatile ? Volatile.Read(ref direct[winner]) : direct[winner];
                if (!stripe.TryEnterLock())
                {
                    continue;
                }

                try
                {
                    if (stripe.TryPeekLiveMin(out TElement rootElement, out TPriority rootPriority) &&
                        CompareEffective(rootPriority, scannedMin) <= 0)
                    {
                        element = rootElement;
                        priority = rootPriority;
                        return true;
                    }
                }
                finally
                {
                    stripe.ExitLock();
                }
            }
            else
            {
                StripeStorage<int, TPriority>[] indirect = _indirectQueues!;
                StripeStorage<int, TPriority> stripe = readVolatile ? Volatile.Read(ref indirect[winner]) : indirect[winner];
                if (!stripe.TryEnterLock())
                {
                    continue;
                }

                try
                {
                    if (stripe.TryPeekLiveMin(out int rootHandle, out TPriority rootPriority) &&
                        CompareEffective(rootPriority, scannedMin) <= 0)
                    {
                        element = _payloadSlabs![winner].Read(rootHandle);
                        priority = rootPriority;
                        return true;
                    }
                }
                finally
                {
                    stripe.ExitLock();
                }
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

            if (!UsesIndirectStorage)
            {
                StripeStorage<TElement, TPriority>[] direct = _directQueues!;
                StripeStorage<TElement, TPriority> stripe = readVolatile ? Volatile.Read(ref direct[winner]) : direct[winner];
                if (!stripe.TryEnterLock())
                {
                    continue;
                }

                try
                {
                    bool revalidated =
                        stripe.TryPeekLiveMin(out _, out TPriority rootPriority) &&
                        (!hasRunnerUp || CompareEffective(rootPriority, runnerUp) <= 0);
                    if (!revalidated)
                    {
                        continue;
                    }

                    if (stripe.PopHeldRoot(out element, out priority) == SubQueuePopStatus.Success)
                    {
                        return true;
                    }
                }
                finally
                {
                    stripe.ExitLock();
                }
            }
            else
            {
                StripeStorage<int, TPriority>[] indirect = _indirectQueues!;
                StripeStorage<int, TPriority> stripe = readVolatile ? Volatile.Read(ref indirect[winner]) : indirect[winner];
                if (!stripe.TryEnterLock())
                {
                    continue;
                }

                try
                {
                    bool revalidated =
                        stripe.TryPeekLiveMin(out _, out TPriority rootPriority) &&
                        (!hasRunnerUp || CompareEffective(rootPriority, runnerUp) <= 0);
                    if (!revalidated)
                    {
                        continue;
                    }

                    if (stripe.PopHeldRoot(out int handle, out priority) == SubQueuePopStatus.Success)
                    {
                        element = _payloadSlabs![winner].Consume(handle);
                        return true;
                    }
                }
                finally
                {
                    stripe.ExitLock();
                }
            }
        }

        element = default;
        priority = default;
        return false;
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
                    if (!TryReadStripeTopAt(i, out top, out empty) || empty)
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
                    if (!TryReadStripeTopAt(i, out top, out empty) || empty)
                    {
                        continue;
                    }
                }

                if (winner < 0)
                {
                    winner = i;
                    minimum = top;
                }
                else if (CompareEffective(top, minimum) < 0)
                {
                    second = minimum;
                    hasSecond = true;
                    minimum = top;
                    winner = i;
                }
                else if (!hasSecond || CompareEffective(top, second) < 0)
                {
                    second = top;
                    hasSecond = true;
                }
            }
        }

        runnerUp = second;
        hasRunnerUp = hasSecond;
        return winner;
    }
}
