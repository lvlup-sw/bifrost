// =============================================================================
// <copyright file="WorkflowCatalogChangeListener.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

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
/// A data source with a pool of two sessions or fewer gets no listener: one session would stay held by the listener.
/// The resolver then reads the catalog again after its refresh window.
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
    private TaskCompletionSource listening = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Initializes a new instance of the <see cref="WorkflowCatalogChangeListener"/> class.</summary>
    /// <param name="resolver">The resolver whose start views a notification drops.</param>
    /// <param name="dataSource">The data source of the workflow store.</param>
    /// <param name="logger">The logger used to report connection failures.</param>
    internal WorkflowCatalogChangeListener(
        WorkflowProgramResolver resolver,
        NpgsqlDataSource dataSource,
        ILogger<WorkflowCatalogChangeListener>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(resolver);
        ArgumentNullException.ThrowIfNull(dataSource);
        this.resolver = resolver;
        this.dataSource = dataSource;
        this.logger = logger ?? NullLogger<WorkflowCatalogChangeListener>.Instance;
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
            catch (Exception exception)
            {
                LogListenConnectionFailed(this.logger, exception);
                await DelayAsync(stoppingToken);
            }
        }
    }

    [LoggerMessage(EventId = 1, Level = LogLevel.Warning, Message = "Failed to maintain catalog change LISTEN session; retrying after delay.")]
    private static partial void LogListenConnectionFailed(ILogger logger, Exception exception);

    private static async Task DelayAsync(CancellationToken stoppingToken)
    {
        try
        {
            await Task.Delay(ReconnectDelay, stoppingToken);
        }
        catch (OperationCanceledException)
        {
        }
    }

    /// <summary>
    /// Holds one session that listens until the host stops or the session breaks. The views of every tenant are dropped
    /// after the LISTEN, because a notification sent before it is not delivered to this session.
    /// </summary>
    private async Task ListenAsync(CancellationToken stoppingToken)
    {
        await using var connection = await this.dataSource.OpenConnectionAsync(stoppingToken);
        connection.Notification += this.OnNotification;
        try
        {
            await using (var listen = new NpgsqlCommand("LISTEN " + ChannelName, connection))
            {
                await listen.ExecuteNonQueryAsync(stoppingToken);
            }

            this.resolver.InvalidateAll();
            Volatile.Read(ref this.listening).TrySetResult();
            while (!stoppingToken.IsCancellationRequested)
            {
                await connection.WaitAsync(stoppingToken);
            }
        }
        finally
        {
            connection.Notification -= this.OnNotification;
            Interlocked.Exchange(ref this.listening, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
            if (connection.FullState == System.Data.ConnectionState.Open)
            {
                try
                {
                    await using var unlisten = new NpgsqlCommand("UNLISTEN *", connection);
                    await unlisten.ExecuteNonQueryAsync(CancellationToken.None);
                }
                catch (Exception)
                {
                }
            }
        }
    }

    private void OnNotification(object sender, NpgsqlNotificationEventArgs args)
    {
        if (!string.Equals(args.Channel, ChannelName, StringComparison.Ordinal) || string.IsNullOrEmpty(args.Payload))
        {
            return;
        }

        this.resolver.Invalidate(args.Payload);
        this.Invalidated?.Invoke(args.Payload);
    }
}
