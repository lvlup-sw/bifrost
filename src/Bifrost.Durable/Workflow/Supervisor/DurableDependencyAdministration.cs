using Marten;
using Marten.Services;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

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

        await using var connection = await DurableWorkflowRegistration.DataSource(services).OpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await LockAsync(transaction, key, cancellationToken).ConfigureAwait(false);
        await using var documents = services.GetRequiredService<IDocumentStore>().LightweightSession(
            SessionOptions.ForTransaction(transaction, shouldAutoCommit: false));
        await using var clock = new NpgsqlCommand("select clock_timestamp()", connection, transaction);
        var now = new DateTimeOffset((DateTime)(await clock.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!);
        var current = await documents.LoadAsync<WorkflowDependencyBucket>(key, cancellationToken).ConfigureAwait(false)
            ?? new(key, expected, expected.Burst, now);
        if (current.Quota != replacement)
        {
            current.RequireQuota(expected);
        }

        documents.Store(current with
        {
            Quota = replacement,
            Tokens = Math.Min(replacement.Burst, current.TokensAt(now)),
            RefilledAt = now > current.RefilledAt ? now : current.RefilledAt,
            OperatorAdjusted = true,
        });
        await documents.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    internal static async Task LockAsync(NpgsqlTransaction transaction, string key, CancellationToken ct)
    {
        await using var mutex = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended($1, 76332))",
            transaction.Connection, transaction);
        mutex.Parameters.AddWithValue(key);
        await mutex.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }
}
