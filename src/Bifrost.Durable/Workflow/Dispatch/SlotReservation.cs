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
    private readonly uint generation;

    internal SlotReservation(ISlotReservationOwner owner, object token, int count)
    {
        ArgumentNullException.ThrowIfNull(owner);
        ArgumentNullException.ThrowIfNull(token);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);
        this.state = SlotReservationState.Rent(owner, token, count, out this.generation);
    }

    /// <summary>Gets the number of unconsumed reserved slots still held by this handle.</summary>
    public int Count => this.state?.Available(this.generation) ?? 0;

    /// <summary>Gets a value indicating whether zero reserved slots remain.</summary>
    public bool IsEmpty => this.Count == 0;

    /// <summary>Gets the underlying active-run token, or <see langword="null"/> when empty.</summary>
    public object? Token => this.state?.ReadToken(this.generation);

    /// <summary>Transfers ownership of <paramref name="count"/> reserved slots to a running worker, reducing the RAII release count.</summary>
    /// <param name="count">The number of slots transferred.</param>
    /// <returns>The active-run token owning those transferred slots.</returns>
    public object Transfer(int count = 1)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);
        return this.state?.Take(this.generation, count)
            ?? throw new InvalidOperationException($"Cannot transfer {count} slot(s); only {this.Count} remain in reservation.");
    }

    /// <summary>Transfers ownership of all remaining reserved slots to a caller or worker.</summary>
    /// <returns>The active-run token, or <see langword="null"/> when empty.</returns>
    public object? TransferAll() => this.state?.Take(this.generation, 0);

    /// <summary>Releases any remaining unconsumed slots back to the owning pool.</summary>
    public void Dispose() => this.state?.ReleaseAndReturn(this.generation);

    /// <summary>
    /// Packs a rental generation and its remaining count into one compare-and-exchange word. The low word
    /// is negative once returned. A stale copy can neither transfer nor release slots from a newer rental.
    /// </summary>
    private sealed class SlotReservationState
    {
        [ThreadStatic]
        private static SlotReservationState? cached;

        private ISlotReservationOwner? owner;
        private object? token;
        private long balance;

        public static SlotReservationState Rent(ISlotReservationOwner owner, object token, int count, out uint generation)
        {
            var box = cached ?? new SlotReservationState();
            cached = null;
            generation = Generation(box.balance) + 1;
            box.owner = owner;
            box.token = token;
            Volatile.Write(ref box.balance, Pack(generation, count));
            return box;
        }

        public int Available(uint generation)
        {
            long snapshot = Volatile.Read(ref this.balance);
            return Generation(snapshot) == generation ? Math.Max(0, Remaining(snapshot)) : 0;
        }

        public object? ReadToken(uint generation)
        {
            var current = Volatile.Read(ref this.token);
            return this.Available(generation) > 0 ? current : null;
        }

        public object? Take(uint generation, int requested)
        {
            while (true)
            {
                long snapshot = Volatile.Read(ref this.balance);
                int remaining = Remaining(snapshot);
                if (Generation(snapshot) != generation || remaining <= 0 || remaining < requested)
                {
                    return null;
                }

                var activeToken = this.token;
                int next = requested == 0 ? 0 : remaining - requested;
                if (Interlocked.CompareExchange(ref this.balance, Pack(generation, next), snapshot) == snapshot)
                {
                    return activeToken;
                }
            }
        }

        public void ReleaseAndReturn(uint generation)
        {
            int remaining = this.Retire(generation);
            if (remaining < 0)
            {
                return;
            }

            var activeToken = this.token;
            var releaser = this.owner;
            this.token = null;
            this.owner = null;
            if (remaining > 0 && activeToken is not null && releaser is not null)
            {
                releaser.ReleaseReservedDirectSlots(activeToken, remaining);
            }

            if (generation < uint.MaxValue)
            {
                cached ??= this;
            }
        }

        private int Retire(uint generation)
        {
            while (true)
            {
                long snapshot = Volatile.Read(ref this.balance);
                if (Generation(snapshot) != generation || Remaining(snapshot) < 0)
                {
                    return -1;
                }

                if (Interlocked.CompareExchange(ref this.balance, Pack(generation, -1), snapshot) == snapshot)
                {
                    return Remaining(snapshot);
                }
            }
        }

        private static long Pack(uint generation, int count) => ((long)generation << 32) | unchecked((uint)count);

        private static uint Generation(long value) => unchecked((uint)(value >> 32));

        private static int Remaining(long value) => unchecked((int)value);
    }
}
