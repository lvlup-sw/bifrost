// =============================================================================
// <copyright file="ConcurrentPriorityQueue.Count.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Numerics;

namespace Bifrost.Concurrency;

/// <content>
/// The occupancy surface: a snapshot-semantics <see cref="Count"/> and a short-circuiting
/// <see cref="IsEmpty"/> over the lock-striped sub-queue counts.
/// </content>
public sealed partial class ConcurrentPriorityQueue<TElement, TPriority>
{
    /// <summary>Gets the number of elements contained in the queue.</summary>
    public int Count
    {
        get
        {
            ulong[] occupancy = _occupancy;
            int wordCount = ReadMaterializedOccupancyWords();
            long sum = 0;

            for (int w = 0; w < wordCount; w++)
            {
                ulong bits = Volatile.Read(ref occupancy[w << OccupancyStrideShift]);
                int wordBase = w << 6;
                while (bits != 0)
                {
                    int idx = wordBase + BitOperations.TrailingZeroCount(bits);
                    sum += ReadStripeVolatileCountAt(idx);
                    bits &= bits - 1;
                }
            }

            return sum <= 0 ? 0 : (int)sum;
        }
    }

    /// <summary>Gets a value that indicates whether the queue is empty.</summary>
    public bool IsEmpty
    {
        get
        {
            ulong[] occupancy = _occupancy;
            int wordCount = ReadMaterializedOccupancyWords();

            for (int w = 0; w < wordCount; w++)
            {
                ulong bits = Volatile.Read(ref occupancy[w << OccupancyStrideShift]);
                int wordBase = w << 6;
                while (bits != 0)
                {
                    int idx = wordBase + BitOperations.TrailingZeroCount(bits);
                    if (ReadStripeVolatileCountAt(idx) != 0)
                    {
                        return false;
                    }

                    bits &= bits - 1;
                }
            }

            return true;
        }
    }
}
