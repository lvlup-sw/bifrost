using System.Data;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Postgres;
using Bifrost.Schema;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

using Npgsql;

namespace Bifrost.Durable.Hosting;

/// <summary>Registers the health check for a host that runs the durable PostgreSQL runtime.</summary>
public static class DurableHealthChecks
{
    /// <summary>Adds a check of storage reachability, pending store migrations and the wake listener.</summary>
    /// <remarks>
    /// Unreachable storage or a store that needs operator migration reports Unhealthy. A started wake listener that is
    /// reconnecting reports Degraded, because dispatchers fall back to polling until it returns.
    /// </remarks>
    public static IHealthChecksBuilder AddBifrostDurableHealth(this IHealthChecksBuilder checks, string name = "bifrost.durable",
        TimeSpan? timeout = null, IEnumerable<string>? tags = null)
    {
        ArgumentNullException.ThrowIfNull(checks);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        var limit = timeout ?? TimeSpan.FromSeconds(5);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(limit, TimeSpan.Zero, nameof(timeout));
        return checks.Add(new HealthCheckRegistration(name,
            provider =>
            {
                var dataSource = DurableWorkflowRegistration.TryGetDataSource(provider)
                    ?? provider.GetRequiredService<NpgsqlDataSource>();
                var notifier = provider.GetService<PostgresWakeNotifier>()
                    ?? (PostgresWorkDispatcherRegistration.HasHostedDispatchers(provider)
                        ? PostgresWakeNotifier.Shared(dataSource).Notifier
                        : null);
                return new DurableHealthCheck(
                    dataSource,
                    provider.GetServices<DurableSchemaPreflight.RequiredStore>().Select(store => store.Name),
                    notifier,
                    provider.GetService<DurableStartupReadiness>(), provider.GetService<DurableWorkerDrain>());
            },
            HealthStatus.Unhealthy, tags, limit));
    }
}

internal sealed class DurableHealthCheck(
    NpgsqlDataSource database,
    IEnumerable<string> stores,
    PostgresWakeNotifier? notifier,
    DurableStartupReadiness? startupReadiness = null, DurableWorkerDrain? drain = null) : IHealthCheck
{
    private readonly string[] stores = stores.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray();

    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var data = new Dictionary<string, object>(StringComparer.Ordinal);
        if (drain is { DependenciesReady: false, Stopping.IsCancellationRequested: false })
            return HealthCheckResult.Unhealthy("Worker prerequisites are pending.");

        if (drain is { IsAccepting: false })
        {
            data["worker"] = drain.Cutoff.IsCancellationRequested ? "stopped" : "draining";
            return HealthCheckResult.Unhealthy("This replica has stopped taking work.", data: data);
        }

        if (startupReadiness is { IsReady: false })
        {
            data["startup"] = "warming";
            return HealthCheckResult.Unhealthy("Durable startup warming has not completed.", data: data);
        }

        try
        {
            await using var scope = await WorkflowConnectionScope.OpenAsync(database, cancellationToken);
            var connection = scope.Connection;
            await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
            await using var readOnly = new NpgsqlCommand("SET TRANSACTION READ ONLY", connection, transaction);
            await readOnly.ExecuteNonQueryAsync(cancellationToken);

            data["storage"] = "reachable";
            var pending = await this.CollectPendingStoresAsync(transaction, data, cancellationToken);
            await transaction.RollbackAsync(cancellationToken);
            if (pending.Count > 0)
            {
                return HealthCheckResult.Unhealthy($"Stores need operator migration: {string.Join(", ", pending)}.", data: data);
            }
        }
        catch (Exception error) when (error is NpgsqlException or InvalidOperationException or TimeoutException)
        {
            data["storage"] = "unavailable";
            return HealthCheckResult.Unhealthy("Durable storage is unavailable or its schema is not recognized.", error, data);
        }

        if (notifier is { ListenerStarted: true })
        {
            data["listener"] = notifier.IsListening ? "listening" : "reconnecting";
            if (!notifier.IsListening)
            {
                return HealthCheckResult.Degraded("The pool wake listener is reconnecting; dispatchers poll until it returns.", data: data);
            }
        }
        else
        {
            data["listener"] = "not-started";
        }

        return HealthCheckResult.Healthy("Durable storage is reachable and its stores are current.", data);
    }

    private async Task<List<string>> CollectPendingStoresAsync(
        NpgsqlTransaction transaction,
        Dictionary<string, object> data,
        CancellationToken cancellationToken)
    {
        var pending = new List<string>();
        foreach (var store in this.stores)
        {
            var plan = await SchemaMigrator.PlanAsync(store, transaction, cancellationToken);
            data["store." + store] = plan.State;
            if (plan.State != "current")
            {
                pending.Add(store);
            }
        }

        return pending;
    }
}
