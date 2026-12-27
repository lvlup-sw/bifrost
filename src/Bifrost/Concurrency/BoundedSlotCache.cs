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
/// A thread ID is only a hint. When a producer runs out of slots the sweep can
/// redistribute returns from every consumer, including workers that have exited.
/// A negative balance freezes the bucket until a capacity sweep finishes.
/// </summary>
internal sealed class BoundedSlotCache(int stripeCount)
{
    internal const int MinCapacityPerBucket = 16;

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

    internal bool TryTake(int requested)
    {
        ref int slots = ref CurrentBucket.Slots;
        int available = Volatile.Read(ref slots);
        return available >= requested && Interlocked.CompareExchange(ref slots, available - requested, available) == available;
    }

    internal bool TryReturn(int released)
    {
        ref int slots = ref CurrentBucket.Slots;
        int available = Volatile.Read(ref slots);
        return available >= 0 &&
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

    /// <summary>Spread whole shares across workers and return the remainder to the common counter.</summary>
    internal int Resume(int remaining)
    {
        int share = remaining / _buckets.Length;
        if (share < MinCapacityPerBucket)
        {
            share = 0;
        }

        foreach (ref var bucket in _buckets.AsSpan())
        {
            Volatile.Write(ref bucket.Slots, share);
        }

        return remaining - (share * _buckets.Length);
    }

    [StructLayout(LayoutKind.Sequential, Size = 128)]
    private struct Bucket
    {
        internal int Slots;
    }
}
