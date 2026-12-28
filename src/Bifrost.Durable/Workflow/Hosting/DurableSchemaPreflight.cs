using Bifrost.Concurrency;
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
    IEnumerable<DurableSchemaPreflight.RequiredStore> stores) : IHostedLifecycleService, IAsyncDisposable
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
            if (this.wakeScope is null)
            {
                this.wakeScope = postgresWake.AcquireScope();
            }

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

    public Task StopAsync(CancellationToken cancellationToken) => this.DisposeAsync().AsTask();

    public async ValueTask DisposeAsync()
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
        var settings = new NpgsqlConnectionStringBuilder(dataSource.ConnectionString);
        bool oneSlot = settings.Pooling && settings.MaxPoolSize == 1;
        PostgresWakeNotifier.TryGetDedicatedListenerDataSource(dataSource, out var dedicated);
        await using var owned = dedicated is null && oneSlot && !string.IsNullOrEmpty(settings.Password)
            ? BifrostNpgsqlDataSourceDefaults.CreateDedicated(settings.ConnectionString)
            : null;
        var source = dedicated ?? owned ?? dataSource;
        var probe = new DirectSessionProbe();

        try
        {
            await using var listener = await PostgresNotificationSession.ConnectAsync(
                source,
                probe.ListenAsync,
                probe.OnNotification,
                probe.UnlistenAsync,
                cancellationToken: cancellationToken);
            await using (var notifier = oneSlot && ReferenceEquals(source, dataSource)
                ? WorkflowConnectionScope.Borrow(listener.Connection)
                : await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken))
            {
                await probe.NotifyAsync(notifier.Connection, cancellationToken);
            }

            await probe.WaitAsync(listener, timeout, cancellationToken);
        }
        catch (PostgresException ex)
        {
            throw CreateTransactionPoolerException(ex);
        }
    }

    private sealed class DirectSessionProbe
    {
        private readonly QuotedPgIdentifier channel = PgIdentifier.Quote("bifrost_preflight_" + Guid.NewGuid().ToString("N"));
        private bool delivered;

        internal void OnNotification(NpgsqlNotificationEventArgs args)
        {
            if (string.Equals(args.Channel, this.channel.Raw, StringComparison.Ordinal))
            {
                Volatile.Write(ref this.delivered, true);
            }
        }

        internal async ValueTask ListenAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
        {
            await using var command = new NpgsqlCommand($"LISTEN {this.channel}", connection);
            await command.ExecuteNonQueryAsync(cancellationToken);
        }

        internal async ValueTask UnlistenAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
        {
            await using var command = new NpgsqlCommand($"UNLISTEN {this.channel}", connection) { CommandTimeout = 5 };
            await command.ExecuteNonQueryAsync(cancellationToken);
        }

        internal async ValueTask NotifyAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
        {
            await using var command = new NpgsqlCommand("SELECT pg_notify($1, 'probe')", connection);
            PgParamBuilder.For(command.Parameters).Text(this.channel.Raw);
            await command.ExecuteNonQueryAsync(cancellationToken);
        }

        internal async Task WaitAsync(PostgresNotificationSession listener, TimeSpan timeout, CancellationToken cancellationToken)
        {
            using var deadline = DeadlineScope.Start(cancellationToken, timeout);
            try
            {
                while (!Volatile.Read(ref this.delivered))
                {
                    await listener.WaitNextAsync(deadline.Token);
                }
            }
            catch (OperationCanceledException ex) when (deadline.Translate(ex) is TimeoutException)
            {
                throw CreateTransactionPoolerException(ex);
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
