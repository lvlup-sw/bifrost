using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Strategos.Execution;

namespace Strategos.Durable.Workflow.Supervisor;

/// <summary>Changes a provisioned named quota through the trusted deployment host.</summary>
public static class DurableDependencyAdministration
{
    /// <summary>Changes a declared resource's limits without replenishing consumed permits or revoking running work.</summary>
    /// <remarks>Supply the known previous limits and register the replacement limits on the deployment host.
    /// Retained visits and live hosts immediately honor the stored policy. New hosts validate it before listening.</remarks>
    public static async Task ChangeStrategosDependencyQuotaAsync(this IServiceProvider services, string key,
        DurableDependencyQuota expected, DurableDependencyQuota replacement, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        ArgumentNullException.ThrowIfNull(expected);
        ArgumentNullException.ThrowIfNull(replacement);
        expected.Validate();
        replacement.Validate();
        var routes = services.GetRequiredService<DurableDispatchRoutes>();
        if (!routes.NamedDependencies.Any(route => route.Dependency == key && route.DependencyQuota == replacement))
        {
            throw new InvalidOperationException("Register the replacement quota on the deployment host before changing it.");
        }

        await using var scope = services.CreateAsyncScope();
        var transactions = scope.ServiceProvider.GetRequiredService<WorkflowTransactions>();
        await transactions.ExecuteAsync(ExecutionTransaction.Admit, Guid.NewGuid(), null, async (context, ct) =>
        {
            await LockAsync(context.Transaction, key, ct).ConfigureAwait(false);
            var now = await DurableCoordinator.DatabaseNowAsync(context, ct).ConfigureAwait(false);
            var current = await context.Documents.LoadAsync<WorkflowDependencyBucket>(key, ct).ConfigureAwait(false)
                ?? new(key, replacement, replacement.Burst, now);
            if (current.Quota != replacement)
            {
                current.RequireQuota(expected);
            }

            context.Documents.Store(current with
            {
                Quota = replacement,
                Tokens = Math.Min(replacement.Burst, current.TokensAt(now)),
                RefilledAt = now > current.RefilledAt ? now : current.RefilledAt,
                OperatorAdjusted = true,
            });
            return true;
        }, cancellationToken).ConfigureAwait(false);
    }

    internal static async Task LockAsync(NpgsqlTransaction transaction, string key, CancellationToken ct)
    {
        await using var mutex = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended($1, 76332))",
            transaction.Connection, transaction);
        mutex.Parameters.AddWithValue(key);
        await mutex.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }
}
