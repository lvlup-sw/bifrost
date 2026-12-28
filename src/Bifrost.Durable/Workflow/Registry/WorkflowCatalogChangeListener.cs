// =============================================================================
// <copyright file="WorkflowCatalogChangeListener.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Conventions;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Bifrost.Transport;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;

namespace Bifrost.Durable.Workflow.Registry;

/// <summary>
/// Listens on <c>bifrost_catalog_changed</c> and drops the start views of the tenant that each notification names, so a
/// replica sees an activation or a retirement of another replica before the refresh window ends (DR-11).
/// </summary>
/// <remarks>
/// <para>
/// The notification is sent in the transaction of the catalog write, so it arrives only after that write commits. A
/// notification can be lost while no session listens, so the listener drops the views of every tenant each time it
/// starts to listen. The refresh window of the resolver stays the bound when the listener cannot connect.
/// </para>
/// <para>
/// Managed stores provide a dedicated listener source with the same authentication callbacks as the primary.
/// Caller-provided stores can lend a pooled session. Pools of two or fewer continue to rely on the refresh window.
/// </para>
/// </remarks>
internal sealed partial class WorkflowCatalogChangeListener : BackgroundService
{
    /// <summary>The channel that <c>raise_catalog_epoch_v1</c> notifies. The payload is the tenant.</summary>
    internal const string ChannelName = "bifrost_catalog_changed";

    private static readonly TimeSpan ReconnectDelay = TimeSpan.FromMilliseconds(250);

    private readonly WorkflowProgramResolver resolver;
    private readonly NpgsqlDataSource dataSource;
    private readonly ILogger<WorkflowCatalogChangeListener> logger;
    private readonly TimeProvider clock;
    private TaskCompletionSource listening = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Initializes a new instance of the <see cref="WorkflowCatalogChangeListener"/> class.</summary>
    /// <param name="resolver">The resolver whose start views a notification drops.</param>
    /// <param name="dataSource">The data source of the workflow store.</param>
    /// <param name="logger">The logger used to report connection failures.</param>
    /// <param name="clock">The clock of the reconnect delay, or null for the system clock.</param>
    internal WorkflowCatalogChangeListener(
        WorkflowProgramResolver resolver,
        NpgsqlDataSource dataSource,
        ILogger<WorkflowCatalogChangeListener>? logger = null,
        TimeProvider? clock = null)
    {
        ArgumentNullException.ThrowIfNull(resolver);
        ArgumentNullException.ThrowIfNull(dataSource);
        this.resolver = resolver;
        this.dataSource = dataSource;
        this.logger = logger ?? NullLogger<WorkflowCatalogChangeListener>.Instance;
        this.clock = clock ?? TimeProvider.System;
    }

    /// <summary>Occurs after the listener dropped the start views of a tenant for a notification.</summary>
    internal event Action<string>? Invalidated;

    /// <summary>Gives a task that completes when the session listens on the channel.</summary>
    /// <returns>The task.</returns>
    internal Task WhenListening() => Volatile.Read(ref this.listening).Task;

    /// <inheritdoc/>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var settings = new NpgsqlConnectionStringBuilder(this.dataSource.ConnectionString);
        if (settings.Pooling && settings.MaxPoolSize is > 0 and <= 2)
        {
            return;
        }

        var retry = BackoffRetry.Start(this.clock, ReconnectDelay);
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await this.ListenAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception exception) when (retry.ShouldRetry(exception))
            {
                LogListenConnectionFailed(this.logger, exception);
                _ = await retry.TryDelayNextAsync(stoppingToken);
            }
        }
    }

    [LoggerMessage(EventId = 1, Level = LogLevel.Warning, Message = "Failed to maintain catalog change LISTEN session; retrying after delay.")]
    private static partial void LogListenConnectionFailed(ILogger logger, Exception exception);

    private static async ValueTask ExecuteListenCommandAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var listen = new NpgsqlCommand("LISTEN " + ChannelName, connection);
        await listen.ExecuteNonQueryAsync(cancellationToken);
    }

    private static async ValueTask ExecuteUnlistenCommandAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using var unlisten = new NpgsqlCommand("UNLISTEN *", connection);
        await unlisten.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// Holds one session that listens until the host stops or the session breaks. The views of every tenant are dropped
    /// after the LISTEN, because a notification sent before it is not delivered to this session.
    /// </summary>
    private async Task ListenAsync(CancellationToken stoppingToken)
    {
        PostgresWakeNotifier.TryGetDedicatedListenerDataSource(this.dataSource, out var listenerSource);
        await using var session = await PostgresNotificationSession.ConnectAsync(
            listenerSource ?? this.dataSource,
            ExecuteListenCommandAsync,
            this.OnNotification,
            ExecuteUnlistenCommandAsync,
            this.OnSubscribedAsync,
            cancellationToken: stoppingToken);
        using var reset = new ListeningSignalScope(this);
        while (!stoppingToken.IsCancellationRequested)
        {
            await session.WaitNextAsync(stoppingToken);
        }
    }

    private ValueTask OnSubscribedAsync(CancellationToken cancellationToken)
    {
        _ = cancellationToken;
        this.resolver.InvalidateAll();
        Volatile.Read(ref this.listening).TrySetResult();
        return ValueTask.CompletedTask;
    }

    private void OnNotification(NpgsqlNotificationEventArgs args)
    {
        if (!string.Equals(args.Channel, ChannelName, StringComparison.Ordinal) || string.IsNullOrEmpty(args.Payload))
        {
            return;
        }

        this.resolver.Invalidate(args.Payload);
        this.Invalidated?.Invoke(args.Payload);
    }

    [MustScopeResource]
    [ResourcePrimitive]
    private readonly struct ListeningSignalScope(WorkflowCatalogChangeListener owner) : IDisposable
    {
        public void Dispose() =>
            Interlocked.Exchange(ref owner.listening, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
    }
}
