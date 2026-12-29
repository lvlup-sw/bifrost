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
internal readonly struct WorkflowConnectionScope : IAsyncDisposable
{
    private readonly NpgsqlConnection? connection;
    private readonly bool ownsConnection;
    private readonly PoolReentrancyDetector.PoolHoldScope reentrancyHold;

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
    public NpgsqlConnection Connection =>
        this.connection ?? throw new InvalidOperationException("WorkflowConnectionScope was not initialized.");

    /// <summary>Gets a value indicating whether this scope holds an initialized connection.</summary>
    public bool IsInitialized => this.connection is not null;

    /// <summary>Opens a new pooled connection from <paramref name="dataSource"/> under <see cref="PoolReentrancyDetector"/> tracking.</summary>
    /// <param name="dataSource">The data source to open from.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>An owning <see cref="WorkflowConnectionScope"/>.</returns>
    public static ValueTask<WorkflowConnectionScope> OpenAsync(
        NpgsqlDataSource dataSource,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        return OpenPooledAsync(dataSource, EnterPool(dataSource), cancellationToken);
    }

    /// <summary>Creates a connection for a provider that owns the open, close and dispose calls.</summary>
    internal static NpgsqlConnection CreateForProvider(NpgsqlDataSource dataSource) => dataSource.CreateConnection();

    /// <summary>
    /// Checks a checkout before ownership passes to a long-lived lane, transaction participant
    /// or connection cache. The receiving owner disposes the connection on eviction or failure.
    /// No hold may survive in the initiating request after that hand-off.
    /// </summary>
    internal static async ValueTask<NpgsqlConnection> OpenRetainedAsync(
        NpgsqlDataSource dataSource,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        using var pending = EnterPool(dataSource);
        return await dataSource.OpenConnectionAsync(cancellationToken);
    }

    /// <summary>
    /// A prepared dispatcher session checks the caller's active pool holds before checkout.
    /// The session owner then keeps the connection across independent dispatch turns.
    /// </summary>
    internal static async ValueTask<WorkflowConnectionScope> OpenRetainedScopeAsync(
        NpgsqlDataSource dataSource,
        CancellationToken cancellationToken = default)
    {
        var connection = await OpenRetainedAsync(dataSource, cancellationToken);
        return new WorkflowConnectionScope(connection, ownsConnection: true, default);
    }

    /// <summary>Opens an observation session that a benchmark retains across measurement phases.</summary>
    internal static async ValueTask<NpgsqlConnection> OpenRetainedAsync(
        string connectionString,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        using var pending = EnterPool(connectionString);
        return await OpenConnectionCoreAsync(connectionString, cancellationToken);
    }

    /// <summary>Opens independently owned pool slots concurrently and rolls back every successful open on failure.</summary>
    internal static async ValueTask<Batch> OpenBatchAsync(
        NpgsqlDataSource dataSource,
        int count,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        var tasks = new Task[count];
        var batch = new Batch(count);
        try
        {
            for (int index = 0; index < count; index++)
            {
                tasks[index] = batch.OpenSlotAsync(index, dataSource, cancellationToken);
            }

            await Task.WhenAll(tasks);
            return batch;
        }
        catch
        {
            await batch.DisposeAsync();
            throw;
        }
    }

    /// <summary>Owns all the slots of a bounded pool warm-up, including partially opened batches.</summary>
    [MustScopeResource]
    [ResourcePrimitive]
    internal readonly struct Batch(int count) : IAsyncDisposable
    {
        private readonly WorkflowConnectionScope[] scopes = new WorkflowConnectionScope[count];

        internal int Count => this.scopes.Length;

        internal NpgsqlConnection this[int index] => this.scopes[index].Connection;

        internal async Task OpenSlotAsync(int index, NpgsqlDataSource dataSource, CancellationToken cancellationToken)
        {
            this.scopes[index] = await OpenAsync(dataSource, cancellationToken);
        }

        /// <inheritdoc/>
        public ValueTask DisposeAsync()
        {
            var tasks = new Task[this.scopes.Length];
            for (int index = 0; index < this.scopes.Length; index++)
            {
                tasks[index] = this.scopes[index].DisposeAsync().AsTask();
            }

            return new ValueTask(Task.WhenAll(tasks));
        }
    }

    /// <summary>Clears a pool after its test database or user is retired.</summary>
    internal static void ClearPool(string connectionString)
    {
        using var connection = new NpgsqlConnection(connectionString);
        NpgsqlConnection.ClearPool(connection);
    }

    /// <summary>
    /// Npgsql leaves the target session attributes out of the key of its connection string pool,
    /// so two strings that differ only there check out from one pool.
    /// </summary>
    private static PoolReentrancyDetector.PoolHoldScope EnterPool(string connectionString)
    {
        if (!PoolReentrancyDetector.Enabled)
        {
            return default;
        }

        var settings = new NpgsqlConnectionStringBuilder(connectionString) { TargetSessionAttributes = null };
        return settings.Pooling ? PoolReentrancyDetector.Enter(settings.ConnectionString) : default;
    }

    private static PoolReentrancyDetector.PoolHoldScope EnterPool(NpgsqlDataSource dataSource)
    {
        if (!PoolReentrancyDetector.Enabled)
        {
            return default;
        }

        var settings = new NpgsqlConnectionStringBuilder(dataSource.ConnectionString);
        return settings.Pooling ? PoolReentrancyDetector.Enter(dataSource, SamePool) : default;
    }

    /// <summary>
    /// Each data source owns its pool, including when its settings match another source or the
    /// process-wide connection string pool. A multi-host owner exposes its cached target views
    /// via WithTargetSession. Two different views alone expose no shared owner in Npgsql's API.
    /// </summary>
    private static bool SamePool(NpgsqlDataSource left, NpgsqlDataSource right) =>
        ReferenceEquals(left, right)
        || (left is NpgsqlMultiHostDataSource first && OwnsTargetView(first, right))
        || (right is NpgsqlMultiHostDataSource second && OwnsTargetView(second, left));

    private static bool OwnsTargetView(NpgsqlMultiHostDataSource owner, NpgsqlDataSource candidate)
    {
        foreach (var target in Enum.GetValues<TargetSessionAttributes>())
        {
            if (ReferenceEquals(owner.WithTargetSession(target), candidate))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// OpenAsync enters the detector synchronously in the caller's execution context.
    /// An async method would restore the old AsyncLocal before the caller could observe the hold.
    /// </summary>
    private static async ValueTask<WorkflowConnectionScope> OpenPooledAsync(
        NpgsqlDataSource dataSource,
        PoolReentrancyDetector.PoolHoldScope hold,
        CancellationToken cancellationToken)
    {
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
        var builder = new NpgsqlConnectionStringBuilder(connectionString);
        BifrostNpgsqlDataSourceDefaults.ApplyDedicatedSession(builder);

        var connection = await OpenConnectionCoreAsync(builder.ConnectionString, cancellationToken);
        return new WorkflowConnectionScope(connection, ownsConnection: true, default);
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
        var settings = new NpgsqlConnectionStringBuilder(dedicatedDataSource.ConnectionString);
        if (settings.Pooling || settings.Multiplexing)
        {
            throw new ArgumentException("A dedicated session requires an unpooled, non-multiplexed source.", nameof(dedicatedDataSource));
        }

        NpgsqlConnection conn = await dedicatedDataSource.OpenConnectionAsync(cancellationToken);
        return new WorkflowConnectionScope(conn, ownsConnection: true, default);
    }

    /// <summary>Opens a connection string under <see cref="PoolReentrancyDetector"/> tracking.</summary>
    /// <param name="connectionString">The connection string for cold tooling or schema administration.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>An owning <see cref="WorkflowConnectionScope"/>.</returns>
    public static ValueTask<WorkflowConnectionScope> OpenFromConnectionStringAsync(
        string? connectionString,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        return OpenPooledAsync(connectionString, EnterPool(connectionString), cancellationToken);
    }

    private static async ValueTask<WorkflowConnectionScope> OpenPooledAsync(
        string connectionString,
        PoolReentrancyDetector.PoolHoldScope hold,
        CancellationToken cancellationToken)
    {
        try
        {
            var connection = await OpenConnectionCoreAsync(connectionString, cancellationToken);
            return new WorkflowConnectionScope(connection, ownsConnection: true, hold);
        }
        catch
        {
            hold.Dispose();
            throw;
        }
    }

    private static async ValueTask<NpgsqlConnection> OpenConnectionCoreAsync(
        string connectionString,
        CancellationToken cancellationToken)
    {
        var connection = new NpgsqlConnection(connectionString);
        try
        {
            await connection.OpenAsync(cancellationToken);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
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
    public async ValueTask<ScopedPgTransaction> BeginRepeatableAttemptAsync(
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
