using Bifrost.Schema;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Npgsql;

namespace Strategos.Durable.Workflow;

internal sealed class DurableSchemaPreflight(IServiceProvider services, IEnumerable<DurableSchemaPreflight.RequiredStore> stores)
    : IHostedLifecycleService
{
    internal sealed record RequiredStore(string Name);

    internal static void Register(IServiceCollection services, string store)
    {
        services.AddSingleton(new RequiredStore(store));
        services.AddHostedService<DurableSchemaPreflight>();
    }

    public async Task StartingAsync(CancellationToken cancellationToken)
    {
        await using var connection = await DurableWorkflowRegistration.DataSource(services)
            .OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var tx = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await using var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, tx);
        await readOnly.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        foreach (var store in stores.DistinctBy(s => s.Name).OrderBy(s => s.Name, StringComparer.Ordinal))
        {
            var plan = await SchemaMigrator.PlanAsync(store.Name, tx, cancellationToken).ConfigureAwait(false);
            if (plan.State != "current")
            {
                throw new InvalidOperationException($"Store {store.Name} requires operator migration to {plan.Target}.");
            }
        }

        await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
