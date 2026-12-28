// =============================================================================
// <copyright file="SlotReservation.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Threading;
using Bifrost.Conventions;

namespace Bifrost.Durable.Workflow;

/// <summary>Releaser callback interface for <see cref="SlotReservation"/> RAII handles (DR-27, BFI011).</summary>
internal interface ISlotReservationOwner
{
    /// <summary>Releases <paramref name="count"/> unconsumed direct slots back to the pool.</summary>
    /// <param name="runToken">The active run token that owns the reservation.</param>
    /// <param name="count">The positive number of slots to release.</param>
    void ReleaseReservedDirectSlots(object runToken, int count);
}

/// <summary>
/// RAII capacity reservation handle replacing bare <c>out object?</c> tokens (DR-27, BFI006, BFI011).
/// Backed by a lock-free cached state box so steady-state reservation/release adds zero heap allocations,
/// while supporting <c>using var</c> across <c>await</c> without defensive-copy drift.
/// </summary>
[MustScopeResource]
[ResourcePrimitive]
internal readonly struct SlotReservation : IDisposable
{
    private readonly SlotReservationState? state;

    internal SlotReservation(ISlotReservationOwner owner, object token, int count)
    {
        ArgumentNullException.ThrowIfNull(owner);
        ArgumentNullException.ThrowIfNull(token);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);
        this.state = SlotReservationState.Rent(owner, token, count);
    }

    /// <summary>Gets the number of unconsumed reserved slots still held by this handle.</summary>
    public int Count => this.state is { } s ? Volatile.Read(ref s.Remaining) : 0;

    /// <summary>Gets a value indicating whether zero reserved slots remain.</summary>
    public bool IsEmpty => this.Count <= 0 || this.state?.Token is null;

    /// <summary>Gets the underlying active-run token, or <see langword="null"/> when empty.</summary>
    public object? Token => this.Count > 0 ? this.state?.Token : null;

    /// <summary>Transfers ownership of <paramref name="count"/> reserved slots to a running worker, reducing the RAII release count.</summary>
    /// <param name="count">The number of slots transferred.</param>
    /// <returns>The active-run token owning those transferred slots.</returns>
    public object Transfer(int count = 1)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);
        var s = this.state;
        if (s is null || s.Token is not { } activeToken)
        {
            throw new InvalidOperationException($"Cannot transfer {count} slot(s) from an empty reservation.");
        }

        while (true)
        {
            int current = Volatile.Read(ref s.Remaining);
            if (current < count)
            {
                throw new InvalidOperationException($"Cannot transfer {count} slot(s); only {current} remain in reservation.");
            }

            if (Interlocked.CompareExchange(ref s.Remaining, current - count, current) == current)
            {
                return activeToken;
            }
        }
    }

    /// <summary>Transfers ownership of all remaining reserved slots to a caller or worker.</summary>
    /// <returns>The active-run token, or <see langword="null"/> when empty.</returns>
    public object? TransferAll()
    {
        var s = this.state;
        if (s is null)
        {
            return null;
        }

        int current = Interlocked.Exchange(ref s.Remaining, 0);
        return current > 0 ? s.Token : null;
    }

    /// <summary>Releases any remaining unconsumed slots back to the owning pool.</summary>
    public void Dispose() => this.state?.ReleaseAndReturn();

    private sealed class SlotReservationState
    {
        [ThreadStatic]
        private static SlotReservationState? cached;

        public ISlotReservationOwner? Owner;
        public object? Token;
        public int Remaining;
        private int released;

        public static SlotReservationState Rent(ISlotReservationOwner owner, object token, int count)
        {
            var box = cached;
            if (box is not null)
            {
                cached = null;
            }
            else
            {
                box = new SlotReservationState();
            }

            box.Owner = owner;
            box.Token = token;
            box.Remaining = count;
            Volatile.Write(ref box.released, 0);
            return box;
        }

        public void ReleaseAndReturn()
        {
            if (Interlocked.Exchange(ref this.released, 1) != 0)
            {
                return;
            }

            int toRelease = Interlocked.Exchange(ref this.Remaining, 0);
            var activeToken = this.Token;
            var releaser = this.Owner;
            this.Token = null;
            this.Owner = null;
            if (toRelease > 0 && activeToken is not null && releaser is not null)
            {
                releaser.ReleaseReservedDirectSlots(activeToken, toRelease);
            }

            cached ??= this;
        }
    }
}
