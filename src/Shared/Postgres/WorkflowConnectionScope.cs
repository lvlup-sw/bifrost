// =============================================================================
// <copyright file="WorkflowConnectionScope.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
#if BIFROST_SCHEMA_LOCAL
using Bifrost.Schema.Conventions;

namespace Bifrost.Schema.Postgres;
#else
using Bifrost.Conventions;
using Bifrost.Conventions.Shared;

namespace Bifrost.Postgres;
#endif

/// <summary>
/// Zero-allocation RAII connection scope carrying an active <see cref="NpgsqlConnection"/> and
/// participating in <see cref="PoolReentrancyDetector"/> checks to prevent pool-starvation deadlocks (DR-27, BFI011, BFI020, BFI026).
/// </summary>
[MustScopeResource]
[ResourcePrimitive]
internal struct WorkflowConnectionScope : IAsyncDisposable
{
    private readonly NpgsqlConnection? connection;
    private readonly bool ownsConnection;
    private PoolReentrancyDetector.PoolHoldScope reentrancyHold;

    private WorkflowConnectionScope(
        NpgsqlConnection connection,
        bool ownsConnection,
        PoolReentrancyDetector.PoolHoldScope reentrancyHold)
    {
        this.connection = connection;
        this.ownsConnection = ownsConnection;
        this.reentrancyHold = reentrancyHold;
    }

    /// <summary>Gets the open connection held by this scope.</summary>
    public readonly NpgsqlConnection Connection =>
        this.connection ?? throw new InvalidOperationException("WorkflowConnectionScope was not initialized.");

    /// <summary>Gets a value indicating whether this scope holds an initialized connection.</summary>
    public readonly bool IsInitialized => this.connection is not null;

    /// <summary>Opens a new pooled connection from <paramref name="dataSource"/> under <see cref="PoolReentrancyDetector"/> tracking.</summary>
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
            NpgsqlConnection conn = await dataSource.OpenConnectionAsync(cancellationToken);
            return new WorkflowConnectionScope(conn, ownsConnection: true, hold);
        }
        catch
        {
            hold.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Opens a dedicated unpooled connection (<c>Pooling = false</c>, <c>NoResetOnClose = false</c>) for
    /// session-stateful operations such as <c>LISTEN</c> or session advisory locks without touching any pool.
    /// </summary>
    /// <param name="connectionString">The base PostgreSQL connection string.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>An owning <see cref="WorkflowConnectionScope"/> over the dedicated connection.</returns>
    public static async ValueTask<WorkflowConnectionScope> OpenDedicatedAsync(
        string connectionString,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        var builder = new NpgsqlConnectionStringBuilder(connectionString)
        {
            Pooling = false,
            NoResetOnClose = false,
        };

        var conn = new NpgsqlConnection(builder.ConnectionString);
        try
        {
            await conn.OpenAsync(cancellationToken);
            return new WorkflowConnectionScope(conn, ownsConnection: true, default);
        }
        catch
        {
            await conn.DisposeAsync();
            throw;
        }
    }

    /// <summary>Opens a connection from an unpooled dedicated <paramref name="dedicatedDataSource"/> without entering pooled reentrancy tracking.</summary>
    /// <param name="dedicatedDataSource">An unpooled <see cref="NpgsqlDataSource"/>.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>An owning <see cref="WorkflowConnectionScope"/>.</returns>
    public static async ValueTask<WorkflowConnectionScope> OpenDedicatedAsync(
        NpgsqlDataSource dedicatedDataSource,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dedicatedDataSource);
        NpgsqlConnection conn = await dedicatedDataSource.OpenConnectionAsync(cancellationToken);
        return new WorkflowConnectionScope(conn, ownsConnection: true, default);
    }

    /// <summary>Creates an unopened pooled connection from <paramref name="dataSource"/> and opens it under <see cref="PoolReentrancyDetector"/> tracking.</summary>
    /// <param name="connectionString">The connection string for cold tooling or schema administration.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>An owning <see cref="WorkflowConnectionScope"/>.</returns>
    public static async ValueTask<WorkflowConnectionScope> OpenFromConnectionStringAsync(
        string connectionString,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        var hold = PoolReentrancyDetector.Enter(connectionString);
        var conn = new NpgsqlConnection(connectionString);
        try
        {
            await conn.OpenAsync(cancellationToken);
            return new WorkflowConnectionScope(conn, ownsConnection: true, hold);
        }
        catch
        {
            await conn.DisposeAsync();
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

    /// <summary>
    /// Begins a transaction wrapped in a <see cref="ScopedPgTransaction"/> whose commit can only execute through
    /// <see cref="FencedCommit"/> so commit-attempt uncertainty is tracked automatically across transient retries.
    /// </summary>
    /// <param name="isolationLevel">The transaction isolation level.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A scoped <see cref="ScopedPgTransaction"/>.</returns>
    public readonly async ValueTask<ScopedPgTransaction> BeginRepeatableAttemptAsync(
        IsolationLevel isolationLevel = IsolationLevel.ReadCommitted,
        CancellationToken cancellationToken = default)
    {
        NpgsqlTransaction tx = await this.Connection.BeginTransactionAsync(isolationLevel, cancellationToken);
        return new ScopedPgTransaction(tx);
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
