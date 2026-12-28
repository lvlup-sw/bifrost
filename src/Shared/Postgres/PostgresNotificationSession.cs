// =============================================================================
// <copyright file="PostgresNotificationSession.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Concurrency;
using Npgsql;
#if BIFROST_SCHEMA_LOCAL
using Bifrost.Schema.Conventions;

namespace Bifrost.Schema.Postgres;
#else
using Bifrost.Conventions;

namespace Bifrost.Postgres;
#endif

/// <summary>
/// Canonical PostgreSQL <c>LISTEN</c> / <c>WaitAsync</c> session primitive (BFI011, BFI020, BFI026).
/// Protects dedicated sessions and credential-provider pools with post-<c>LISTEN</c> catch-up ordering, and bounded 5-second shutdown
/// teardown so <c>UNLISTEN</c> never hangs indefinitely on <see cref="CancellationToken.None"/>.
/// </summary>
[MustScopeResource]
[ResourcePrimitive]
internal sealed class PostgresNotificationSession : IAsyncDisposable
{
    private static readonly TimeSpan DefaultUnlistenTimeout = TimeSpan.FromSeconds(5);

    private readonly WorkflowConnectionScope scope;
    private readonly NpgsqlDataSource? listenerPool;
    private readonly Action<NpgsqlNotificationEventArgs> onNotification;
    private readonly Func<NpgsqlConnection, CancellationToken, ValueTask>? executeUnlistenAsync;
    private readonly TimeSpan unlistenTimeout;
    private readonly TimeProvider timeProvider;
    private int disposed;

    private PostgresNotificationSession(
        WorkflowConnectionScope scope,
        NpgsqlDataSource? listenerPool,
        Action<NpgsqlNotificationEventArgs> onNotification,
        Func<NpgsqlConnection, CancellationToken, ValueTask>? executeUnlistenAsync,
        TimeSpan unlistenTimeout,
        TimeProvider timeProvider)
    {
        this.scope = scope;
        this.listenerPool = listenerPool;
        this.onNotification = onNotification;
        this.executeUnlistenAsync = executeUnlistenAsync;
        this.unlistenTimeout = unlistenTimeout;
        this.timeProvider = timeProvider;
    }

    /// <summary>Gets the connection held for the lifetime of the subscription.</summary>
    public NpgsqlConnection Connection => this.scope.Connection;

    /// <summary>
    /// Opens a dedicated unpooled connection, attaches <paramref name="onNotification"/>, executes the store owner's
    /// <paramref name="executeListenAsync"/> callback, and runs optional post-subscribe <paramref name="postSubscribeCatchUpAsync"/>.
    /// </summary>
    public static async ValueTask<PostgresNotificationSession> ConnectAsync(
        string connectionString,
        Func<NpgsqlConnection, CancellationToken, ValueTask> executeListenAsync,
        Action<NpgsqlNotificationEventArgs> onNotification,
        Func<NpgsqlConnection, CancellationToken, ValueTask>? executeUnlistenAsync = null,
        Func<CancellationToken, ValueTask>? postSubscribeCatchUpAsync = null,
        TimeSpan? unlistenTimeout = null,
        TimeProvider? timeProvider = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentNullException.ThrowIfNull(executeListenAsync);
        ArgumentNullException.ThrowIfNull(onNotification);
        var shutdownTimeout = RequireBoundedTimeout(unlistenTimeout);

        var dedicatedScope = await WorkflowConnectionScope.OpenDedicatedAsync(connectionString, cancellationToken);
        return await InitializeSessionAsync(
            dedicatedScope,
            null,
            executeListenAsync,
            onNotification,
            executeUnlistenAsync,
            postSubscribeCatchUpAsync,
            shutdownTimeout,
            timeProvider,
            cancellationToken);
    }

    /// <summary>
    /// Preserves the credentials and callbacks of <paramref name="dedicatedDataSource"/>, attaches <paramref name="onNotification"/>,
    /// executes <paramref name="executeListenAsync"/>, and runs optional <paramref name="postSubscribeCatchUpAsync"/>.
    /// </summary>
    public static async ValueTask<PostgresNotificationSession> ConnectAsync(
        NpgsqlDataSource dedicatedDataSource,
        Func<NpgsqlConnection, CancellationToken, ValueTask> executeListenAsync,
        Action<NpgsqlNotificationEventArgs> onNotification,
        Func<NpgsqlConnection, CancellationToken, ValueTask>? executeUnlistenAsync = null,
        Func<CancellationToken, ValueTask>? postSubscribeCatchUpAsync = null,
        TimeSpan? unlistenTimeout = null,
        TimeProvider? timeProvider = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(dedicatedDataSource);
        ArgumentNullException.ThrowIfNull(executeListenAsync);
        ArgumentNullException.ThrowIfNull(onNotification);
        var shutdownTimeout = RequireBoundedTimeout(unlistenTimeout);

        var settings = new NpgsqlConnectionStringBuilder(dedicatedDataSource.ConnectionString);
        if (settings.Multiplexing)
        {
            throw new ArgumentException("A PostgreSQL notification listener requires a non-multiplexed session.", nameof(dedicatedDataSource));
        }

        var scope = settings.Pooling
            ? await WorkflowConnectionScope.OpenAsync(dedicatedDataSource, cancellationToken)
            : await WorkflowConnectionScope.OpenDedicatedAsync(dedicatedDataSource, cancellationToken);
        return await InitializeSessionAsync(
            scope,
            settings.Pooling ? dedicatedDataSource : null,
            executeListenAsync,
            onNotification,
            executeUnlistenAsync,
            postSubscribeCatchUpAsync,
            shutdownTimeout,
            timeProvider,
            cancellationToken);
    }

    /// <summary>Waits asynchronously for the next server notification or keepalive message on the dedicated connection.</summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that completes when a notification frame arrives.</returns>
    public Task WaitNextAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref this.disposed) != 0, this);
        return this.scope.Connection.WaitAsync(cancellationToken);
    }

    /// <summary>
    /// Detaches the notification handler, runs <c>UNLISTEN</c> under a bounded 5-second <see cref="DeadlineScope"/>
    /// when configured, and disposes the dedicated connection cleanly.
    /// </summary>
    [ExpectedTransientException(Reason = "Bounded UNLISTEN on shutdown falls back to closing the dedicated socket when the server is unreachable.")]
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref this.disposed, 1) != 0)
        {
            return;
        }

        await using var owner = this.scope;
        var connection = owner.Connection;
        connection.Notification -= this.Dispatch;
        try
        {
            if (await this.TryBoundedUnlistenAsync(connection))
            {
                return;
            }
        }
        catch
        {
            this.listenerPool?.Clear();
            throw;
        }

        this.listenerPool?.Clear();
    }

    private void Dispatch(object sender, NpgsqlNotificationEventArgs args) => this.onNotification(args);

    private static TimeSpan RequireBoundedTimeout(TimeSpan? unlistenTimeout)
    {
        var timeout = unlistenTimeout ?? DefaultUnlistenTimeout;
        ArgumentOutOfRangeException.ThrowIfLessThan(timeout, TimeSpan.Zero, nameof(unlistenTimeout));
        return timeout;
    }

    private static async ValueTask<PostgresNotificationSession> InitializeSessionAsync(
        WorkflowConnectionScope dedicatedScope,
        NpgsqlDataSource? listenerPool,
        Func<NpgsqlConnection, CancellationToken, ValueTask> executeListenAsync,
        Action<NpgsqlNotificationEventArgs> onNotification,
        Func<NpgsqlConnection, CancellationToken, ValueTask>? executeUnlistenAsync,
        Func<CancellationToken, ValueTask>? postSubscribeCatchUpAsync,
        TimeSpan unlistenTimeout,
        TimeProvider? timeProvider,
        CancellationToken cancellationToken)
    {
        var session = new PostgresNotificationSession(
            dedicatedScope,
            listenerPool,
            onNotification,
            executeUnlistenAsync,
            unlistenTimeout,
            timeProvider ?? TimeProvider.System);
        try
        {
            session.Connection.Notification += session.Dispatch;
            await executeListenAsync(session.Connection, cancellationToken);
            if (postSubscribeCatchUpAsync is not null)
            {
                await postSubscribeCatchUpAsync(cancellationToken);
            }

            return session;
        }
        catch
        {
            await session.DisposeAsync();
            throw;
        }
    }

    [ExpectedTransientException(Reason = "A failed bounded UNLISTEN retires the listener pool before the connection is returned.")]
    private async ValueTask<bool> TryBoundedUnlistenAsync(NpgsqlConnection connection)
    {
        if (this.executeUnlistenAsync is not { } unlisten || connection.FullState != System.Data.ConnectionState.Open)
        {
            return false;
        }

        try
        {
            return await DeadlineScope.RunBoundedAsync(
                (unlisten, connection),
                this.unlistenTimeout,
                CancellationToken.None,
                static async (state, token) =>
                {
                    await state.unlisten(state.connection, token);
                    return true;
                },
                this.timeProvider);
        }
        catch (Exception ex) when (ex is NpgsqlException or System.IO.IOException or InvalidOperationException or TimeoutException)
        {
            return false;
        }
    }
}
