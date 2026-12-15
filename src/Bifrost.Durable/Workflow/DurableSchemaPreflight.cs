using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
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
        var dataSource = DurableWorkflowRegistration.DataSource(services);
        await VerifyDirectSessionAsync(dataSource, ListenerReadyTimeout, cancellationToken);

        var storeSet = new HashSet<string>(StringComparer.Ordinal);
        await using (var connection = await dataSource
            .OpenConnectionAsync(cancellationToken))
        {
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

            await tx.CommitAsync(cancellationToken);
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
        await using var listener = await dataSource.OpenConnectionAsync(cancellationToken);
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

            await using (var notifier = await dataSource.OpenConnectionAsync(cancellationToken))
            await using (var notify = new NpgsqlCommand("SELECT pg_notify($1, 'probe')", notifier))
            {
                notify.Parameters.AddWithValue(channel);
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
            try
            {
                await using var unlisten = new NpgsqlCommand($"UNLISTEN {channel}", listener);
                await unlisten.ExecuteNonQueryAsync(CancellationToken.None);
            }
            catch (PostgresException)
            {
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
