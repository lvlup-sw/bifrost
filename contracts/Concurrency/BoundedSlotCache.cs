// =============================================================================
// <copyright file="BoundedSlotCache.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.InteropServices;

namespace Bifrost.Concurrency;

/// <summary>
/// Keeps returned capacity separate from the randomly sampled heap stripes. A thread can
/// recycle a recent return without taking ownership of another worker's cache line.
/// When producers and consumers run on separate threads, a second probe by stripe
/// lets them exchange slots. A thread ID is only a hint. Every bucket is shared.
/// A negative balance freezes the bucket until a capacity sweep finishes.
/// </summary>
internal sealed class BoundedSlotCache(int stripeCount)
{
    internal const int BucketLimit = 16;

    // Stripe counts are powers of two. Cap the padded array at 16 KiB even on larger machines.
    private const int MaxBuckets = 128;
    private readonly Bucket[] _buckets = new Bucket[Math.Min(stripeCount, MaxBuckets)];

    internal Lock SweepLock { get; } = new();

    internal int Count
    {
        get
        {
            int total = 0;
            foreach (ref var bucket in _buckets.AsSpan())
            {
                total += Math.Max(0, Volatile.Read(ref bucket.Slots));
            }

            return total;
        }
    }

    private ref Bucket CurrentBucket => ref _buckets[Environment.CurrentManagedThreadId & (_buckets.Length - 1)];

    internal bool TryTake(int index) =>
        TryTake(ref CurrentBucket.Slots) || TryTake(ref _buckets[index & (_buckets.Length - 1)].Slots);

    private static bool TryTake(ref int slots)
    {
        int available = Volatile.Read(ref slots);
        return available > 0 && Interlocked.CompareExchange(ref slots, available - 1, available) == available;
    }

    internal bool TryReturn(int index, int released) =>
        TryReturn(ref CurrentBucket.Slots, released) || TryReturn(ref _buckets[index & (_buckets.Length - 1)].Slots, released);

    private static bool TryReturn(ref int slots, int released)
    {
        int available = Volatile.Read(ref slots);
        return available >= 0 && released <= BucketLimit - available &&
            Interlocked.CompareExchange(ref slots, available + released, available) == available;
    }

    /// <summary>Under SweepLock, collect all balances and keep them frozen until admission completes.</summary>
    internal int Freeze()
    {
        int returned = 0;
        foreach (ref var bucket in _buckets.AsSpan())
        {
            returned += Interlocked.Exchange(ref bucket.Slots, -1);
        }

        return returned;
    }

    internal void Resume()
    {
        foreach (ref var bucket in _buckets.AsSpan())
        {
            Volatile.Write(ref bucket.Slots, 0);
        }
    }

    [StructLayout(LayoutKind.Sequential, Size = 128)]
    private struct Bucket
    {
        internal int Slots;
    }
}
