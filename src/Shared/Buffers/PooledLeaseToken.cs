// =============================================================================
// <copyright file="PooledLeaseToken.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Threading;

#if BIFROST_WIRE_CONTRACTS
namespace Bifrost.Contracts.Buffers;
#elif BIFROST_SCHEMA_LOCAL
namespace Bifrost.Schema.Buffers;
#else
namespace Bifrost.Buffers;
#endif

/// <summary>
/// Gives a rented resource a single return across all copies of its value-type owner.
/// The thread-local cache holds only generation counters. It never retains a caller's buffer.
/// </summary>
internal readonly struct PooledLeaseToken
{
    private const int CacheLimit = 256;

    [ThreadStatic]
    private static Slot? available;

    [ThreadStatic]
    private static int availableCount;

    private readonly Slot? slot;
    private readonly long generation;

    private PooledLeaseToken(Slot slot)
    {
        this.slot = slot;
        this.generation = Volatile.Read(ref slot.Generation);
    }

    /// <summary>True until any copy wins the return. A default token owns nothing.</summary>
    internal bool IsActive =>
        this.slot is { } current && Volatile.Read(ref current.Generation) == this.generation;

    /// <summary>Starts a new rental, reusing a retired counter where available.</summary>
    internal static PooledLeaseToken Acquire()
    {
        if (available is not { } next)
        {
            return new(new Slot());
        }

        available = next.Next;
        availableCount--;
        next.Next = null;
        return new(next);
    }

    /// <summary>
    /// Only the winning copy may detach views and return the resource. Retiring a counter
    /// before it can wrap prevents even a very old copy from authorizing a later return.
    /// </summary>
    internal bool TryRelease()
    {
        if (this.slot is not { } current)
        {
            return false;
        }

        long next = this.generation + 1;
        if (Interlocked.CompareExchange(ref current.Generation, next, this.generation) != this.generation)
        {
            return false;
        }

        if (next == long.MaxValue || availableCount >= CacheLimit)
        {
            return true;
        }

        current.Next = available;
        available = current;
        availableCount++;
        return true;
    }

    private sealed class Slot
    {
        internal long Generation;
        internal Slot? Next;
    }
}
