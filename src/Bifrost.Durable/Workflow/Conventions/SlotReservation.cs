// =============================================================================
// <copyright file="SlotReservation.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Conventions;
using Bifrost.Conventions.Shared;
using Npgsql;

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
    public void Dispose()
    {
        if (this.state is { } s)
        {
            s.ReleaseAndReturn();
        }
    }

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

/// <summary>
/// Zero-allocation RAII connection scope carrying an active <see cref="NpgsqlConnection"/> and
/// participating in <see cref="PoolReentrancyDetector"/> checks to prevent pool-starvation deadlocks (DR-27, BFI011).
/// </summary>
[MustScopeResource]
internal struct WorkflowConnectionScope : IAsyncDisposable
{
    private readonly NpgsqlConnection? connection;
    private readonly bool ownsConnection;
    private PoolReentrancyDetector.PoolHoldScope reentrancyHold;

    private WorkflowConnectionScope(NpgsqlConnection connection, bool ownsConnection, PoolReentrancyDetector.PoolHoldScope reentrancyHold)
    {
        this.connection = connection;
        this.ownsConnection = ownsConnection;
        this.reentrancyHold = reentrancyHold;
    }

    /// <summary>Gets the open connection held by this scope.</summary>
    public readonly NpgsqlConnection Connection =>
        this.connection ?? throw new InvalidOperationException("WorkflowConnectionScope was not initialized.");

    /// <summary>Opens a new pooled connection under <see cref="PoolReentrancyDetector"/> tracking.</summary>
    /// <param name="dataSource">The data source to open from.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>An owning <see cref="WorkflowConnectionScope"/>.</returns>
    public static async ValueTask<WorkflowConnectionScope> OpenAsync(
        NpgsqlDataSource dataSource,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        var hold = PoolReentrancyDetector.Enter(dataSource.ConnectionString);
        try
        {
            var conn = await dataSource.OpenConnectionAsync(cancellationToken);
            return new WorkflowConnectionScope(conn, ownsConnection: true, hold);
        }
        catch
        {
            hold.Dispose();
            throw;
        }
    }

    /// <summary>Wraps an already-open caller connection without taking ownership of its lifetime.</summary>
    /// <param name="connection">The existing open connection.</param>
    /// <returns>A non-owning <see cref="WorkflowConnectionScope"/>.</returns>
    public static WorkflowConnectionScope Borrow(NpgsqlConnection connection)
    {
        ArgumentNullException.ThrowIfNull(connection);
        return new WorkflowConnectionScope(connection, ownsConnection: false, default);
    }

    /// <summary>Disposes the connection (when owned) and releases the reentrancy detector frame.</summary>
    /// <returns>A task representing the asynchronous dispose operation.</returns>
    public async ValueTask DisposeAsync()
    {
        try
        {
            if (this.ownsConnection && this.connection is not null)
            {
                await this.connection.DisposeAsync();
            }
        }
        finally
        {
            this.reentrancyHold.Dispose();
        }
    }
}
