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
/// Canonical dedicated-connection PostgreSQL <c>LISTEN</c> / <c>WaitAsync</c> session primitive (BFI011, BFI020, BFI026).
/// Enforces unpooled connection isolation, post-<c>LISTEN</c> catch-up ordering, and bounded 5-second shutdown
/// teardown so <c>UNLISTEN</c> never hangs indefinitely on <see cref="CancellationToken.None"/>.
/// </summary>
[MustScopeResource]
[ResourcePrimitive]
internal sealed class PostgresNotificationSession : IAsyncDisposable
{
    private static readonly TimeSpan DefaultUnlistenTimeout = TimeSpan.FromSeconds(5);

    private readonly WorkflowConnectionScope scope;
    private readonly NotificationEventHandler handler;
    private readonly Func<NpgsqlConnection, CancellationToken, ValueTask>? executeUnlistenAsync;
    private readonly TimeSpan unlistenTimeout;
    private readonly TimeProvider timeProvider;
    private int disposed;

    private PostgresNotificationSession(
        WorkflowConnectionScope scope,
        NotificationEventHandler handler,
        Func<NpgsqlConnection, CancellationToken, ValueTask>? executeUnlistenAsync,
        TimeSpan unlistenTimeout,
        TimeProvider timeProvider)
    {
        this.scope = scope;
        this.handler = handler;
        this.executeUnlistenAsync = executeUnlistenAsync;
        this.unlistenTimeout = unlistenTimeout;
        this.timeProvider = timeProvider;
    }

    /// <summary>Gets the underlying dedicated unpooled connection.</summary>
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

        var dedicatedScope = await WorkflowConnectionScope.OpenDedicatedAsync(connectionString, cancellationToken);
        return await InitializeSessionAsync(
            dedicatedScope,
            executeListenAsync,
            onNotification,
            executeUnlistenAsync,
            postSubscribeCatchUpAsync,
            unlistenTimeout,
            timeProvider,
            cancellationToken);
    }

    /// <summary>
    /// Opens a connection from a dedicated unpooled <paramref name="dedicatedDataSource"/>, attaches <paramref name="onNotification"/>,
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

        var dedicatedScope = await WorkflowConnectionScope.OpenDedicatedAsync(dedicatedDataSource, cancellationToken);
        return await InitializeSessionAsync(
            dedicatedScope,
            executeListenAsync,
            onNotification,
            executeUnlistenAsync,
            postSubscribeCatchUpAsync,
            unlistenTimeout,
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

        var conn = this.scope.Connection;
        conn.Notification -= this.handler;
        if (this.executeUnlistenAsync is not null && conn.FullState == System.Data.ConnectionState.Open)
        {
            await this.TryBoundedUnlistenAsync(conn);
        }

        await this.scope.DisposeAsync();
    }

    private static async ValueTask<PostgresNotificationSession> InitializeSessionAsync(
        WorkflowConnectionScope dedicatedScope,
        Func<NpgsqlConnection, CancellationToken, ValueTask> executeListenAsync,
        Action<NpgsqlNotificationEventArgs> onNotification,
        Func<NpgsqlConnection, CancellationToken, ValueTask>? executeUnlistenAsync,
        Func<CancellationToken, ValueTask>? postSubscribeCatchUpAsync,
        TimeSpan? unlistenTimeout,
        TimeProvider? timeProvider,
        CancellationToken cancellationToken)
    {
        NotificationEventHandler eventHandler = (_, args) => onNotification(args);
        dedicatedScope.Connection.Notification += eventHandler;
        try
        {
            await executeListenAsync(dedicatedScope.Connection, cancellationToken);
            if (postSubscribeCatchUpAsync is not null)
            {
                await postSubscribeCatchUpAsync(cancellationToken);
            }

            return new PostgresNotificationSession(
                dedicatedScope,
                eventHandler,
                executeUnlistenAsync,
                unlistenTimeout ?? DefaultUnlistenTimeout,
                timeProvider ?? TimeProvider.System);
        }
        catch
        {
            dedicatedScope.Connection.Notification -= eventHandler;
            await dedicatedScope.DisposeAsync();
            throw;
        }
    }

    [ExpectedTransientException(Reason = "Best-effort bounded UNLISTEN before closing dedicated unpooled connection.")]
    private async ValueTask TryBoundedUnlistenAsync(NpgsqlConnection conn)
    {
        if (this.executeUnlistenAsync is null)
        {
            return;
        }

        using var deadline = DeadlineScope.Start(CancellationToken.None, this.unlistenTimeout, this.timeProvider);
        try
        {
            await this.executeUnlistenAsync(conn, deadline.Token);
        }
        catch (OperationCanceledException ex)
        {
            _ = deadline.Translate(ex);
        }
        catch (Exception)
        {
        }
    }
}
