using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Postgres;
using Bifrost.Schema;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

using Npgsql;

namespace Bifrost.Durable.Workflow;

internal sealed class DurableSchemaPreflight(
    IServiceProvider services,
    IEnumerable<DurableSchemaPreflight.RequiredStore> stores) : IHostedLifecycleService
{
    private const string WarmerKey = "schema-preflight";
    private static readonly TimeSpan ListenerReadyTimeout = TimeSpan.FromSeconds(5);

    private IAsyncDisposable? wakeScope;

    internal sealed record RequiredStore(string Name);

    internal static void Register(IServiceCollection services, string store)
    {
        services.AddSingleton(new RequiredStore(store));
        services.TryAddSingleton<DurableStartupReadiness>();
        if (!services.Any(descriptor =>
                descriptor.ServiceType == typeof(DurableStartupReadiness.RequiredWarmer) &&
                descriptor.ImplementationInstance is DurableStartupReadiness.RequiredWarmer { Key: WarmerKey }))
        {
            services.AddSingleton(new DurableStartupReadiness.RequiredWarmer(WarmerKey));
        }

        services.AddHostedService<DurableSchemaPreflight>();
    }

    public async Task StartingAsync(CancellationToken cancellationToken)
    {
        var configured = services.GetService<DurableDispatchRoutes>();
        if (configured is { HasBatches: true } or { HasOperations: true })
        {
            var probe = services.GetRequiredService<IServiceProviderIsService>();
            var supervised = probe.IsService(typeof(Supervisor.AttemptSupervisor));
            if (configured.HasBatches && (!supervised || !probe.IsService(typeof(DurableStandaloneJobStore))))
                throw new InvalidOperationException("Batch routes require a workflow supervisor and durable producer registration.");
            if (configured.HasOperations && !supervised)
                throw new InvalidOperationException("Metered routes require a workflow supervisor.");
        }

        var dataSource = DurableWorkflowRegistration.DataSource(services);
        await VerifyDirectSessionAsync(dataSource, ListenerReadyTimeout, cancellationToken);

        var storeSet = new HashSet<string>(StringComparer.Ordinal);
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken))
        {
            var connection = connectionScope.Connection;
            await using var tx = await connection.BeginTransactionAsync(cancellationToken);
            await using var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, tx);
            await readOnly.ExecuteNonQueryAsync(cancellationToken);
            foreach (var store in stores.DistinctBy(s => s.Name).OrderBy(s => s.Name, StringComparer.Ordinal))
            {
                storeSet.Add(store.Name);
                var plan = await SchemaMigrator.PlanAsync(store.Name, tx, cancellationToken);
                if (plan.State != "current")
                {
                    throw new InvalidOperationException($"Store {store.Name} requires operator migration to {plan.Target}.");
                }
            }

            await FencedCommit.CommitOnceAsync(tx, cancellationToken);
        }

        var warmTask = DurableStartupWarmer.WarmAsync(services, storeSet, cancellationToken);
        bool hasDispatcherRole = services.GetServices<HostActivationCheck>().Any(role => role.Role == ServiceRole.Dispatcher);
        if (hasDispatcherRole && services.GetService<IPoolWakeNotifier>() is PostgresWakeNotifier postgresWake)
        {
            this.wakeScope ??= postgresWake.AcquireScope();
            await Task.WhenAll(
                warmTask,
                postgresWake.WaitUntilListeningOrDisabledAsync(ListenerReadyTimeout, cancellationToken));
        }
        else
        {
            await warmTask;
        }

        services.GetService<DurableStartupReadiness>()?.MarkReady(WarmerKey);
    }

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (Interlocked.Exchange(ref this.wakeScope, null) is { } scope)
        {
            await scope.DisposeAsync();
        }
    }

    public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>
    /// Verifies that the PostgreSQL connection supports session-scoped <c>LISTEN</c>/<c>NOTIFY</c> delivery across connections
    /// while the listener is idle. Fails fast when a durable host is pointed at a transaction pooler (such as Cloudflare
    /// Hyperdrive, PgBouncer in transaction mode, or PlanetScale's pooled port 6432).
    /// </summary>
    internal static async Task VerifyDirectSessionAsync(
        NpgsqlDataSource dataSource,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        string channel = "bifrost_preflight_" + Guid.NewGuid().ToString("N");
        NpgsqlDataSource? ownedListenerSource = null;
        NpgsqlDataSource listenerSource;
        bool listenerIsPooled = false;
        bool singleConnectionPool = false;

        if (PostgresWakeNotifier.TryGetDedicatedListenerDataSource(dataSource, out var dedicatedListener) && dedicatedListener is not null)
        {
            listenerSource = dedicatedListener;
        }
        else
        {
            var csBuilder = new NpgsqlConnectionStringBuilder(dataSource.ConnectionString);
            if (csBuilder.Pooling && csBuilder.MaxPoolSize == 1)
            {
                if (!string.IsNullOrEmpty(csBuilder.Password))
                {
                    csBuilder.Pooling = false;
                    csBuilder.NoResetOnClose = false;
                    csBuilder.MaxAutoPrepare = 0;
                    ownedListenerSource = BifrostNpgsqlDataSourceDefaults.CreateDedicated(csBuilder.ConnectionString);
                    listenerSource = ownedListenerSource;
                }
                else
                {
                    listenerSource = dataSource;
                    listenerIsPooled = true;
                    singleConnectionPool = true;
                }
            }
            else
            {
                listenerSource = dataSource;
                listenerIsPooled = csBuilder.Pooling;
            }
        }

        try
        {
            await using var listenerScope = await WorkflowConnectionScope.OpenAsync(listenerSource, cancellationToken);
            var listener = listenerScope.Connection;
            bool delivered = false;
            void OnNotification(object? _, NpgsqlNotificationEventArgs args)
            {
                if (string.Equals(args.Channel, channel, StringComparison.Ordinal))
                {
                    Volatile.Write(ref delivered, true);
                }
            }

            listener.Notification += OnNotification;
            try
            {
                await using (var listen = new NpgsqlCommand($"LISTEN {channel}", listener))
                {
                    await listen.ExecuteNonQueryAsync(cancellationToken);
                }

                if (singleConnectionPool)
                {
                    await using var notify = new NpgsqlCommand("SELECT pg_notify($1, 'probe')", listener);
                    PgParamBuilder.For(notify.Parameters).Text(channel);
                    await notify.ExecuteNonQueryAsync(cancellationToken);
                }
                else
                {
                    await using var notifierScope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
                    var notifier = notifierScope.Connection;
                    await using var notify = new NpgsqlCommand("SELECT pg_notify($1, 'probe')", notifier);
                    PgParamBuilder.For(notify.Parameters).Text(channel);
                    await notify.ExecuteNonQueryAsync(cancellationToken);
                }

                using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                waitCts.CancelAfter(timeout);
                try
                {
                    while (!Volatile.Read(ref delivered))
                    {
                        await listener.WaitAsync(waitCts.Token);
                    }
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    throw CreateTransactionPoolerException(null);
                }
            }
            catch (PostgresException ex)
            {
                throw CreateTransactionPoolerException(ex);
            }
            finally
            {
                listener.Notification -= OnNotification;
                bool unlistenSucceeded = false;
                if (listener.State == System.Data.ConnectionState.Open)
                {
                    using var cleanupCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                    try
                    {
                        await using var unlisten = new NpgsqlCommand($"UNLISTEN {channel}", listener)
                        {
                            CommandTimeout = 5,
                        };
                        await unlisten.ExecuteNonQueryAsync(cleanupCts.Token);
                        unlistenSucceeded = true;
                    }
                    catch (Exception ex) when (ex is NpgsqlException or OperationCanceledException or IOException or InvalidOperationException)
                    {
                    }
                }

                if (!unlistenSucceeded && listenerIsPooled)
                {
                    NpgsqlConnection.ClearPool(listener);
                }
            }
        }
        finally
        {
            if (ownedListenerSource is not null)
            {
                await ownedListenerSource.DisposeAsync();
            }
        }
    }

    internal static InvalidOperationException CreateTransactionPoolerException(Exception? innerException) =>
        new(
            "Durable Bifrost hosts require a direct PostgreSQL session connection, but LISTEN/NOTIFY delivery failed during startup preflight. " +
            "Transaction poolers such as Cloudflare Hyperdrive, PgBouncer in transaction mode, or PlanetScale's pooled port 6432 break LISTEN/NOTIFY wakes " +
            "and Wolverine session-level advisory locks. Connect directly to PostgreSQL (typically port 5432); a separate Worker may still use Hyperdrive for its own data and call Bifrost over HTTP.",
            innerException);
}
