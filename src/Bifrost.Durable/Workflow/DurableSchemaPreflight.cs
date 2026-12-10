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
        var storeSet = new HashSet<string>(StringComparer.Ordinal);
        await using (var connection = await DurableWorkflowRegistration.DataSource(services)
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
}
