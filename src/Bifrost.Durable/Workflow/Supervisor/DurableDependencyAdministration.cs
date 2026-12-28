using Bifrost.Concurrency;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Bifrost.Execution;
using Bifrost.Postgres;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>Changes a provisioned named quota through the trusted deployment host.</summary>
public static class DurableDependencyAdministration
{
    /// <summary>Reads the quota stored for a named dependency, or null when no work has used the dependency yet.</summary>
    /// <remarks>The stored quota is the one every host enforces; a host that declares a different one refuses to start.</remarks>
    public static async Task<DurableDependencyQuota?> GetBifrostDependencyQuotaAsync(this IServiceProvider services, string key,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        await using var scope = services.CreateAsyncScope();
        var transactions = scope.ServiceProvider.GetRequiredService<WorkflowTransactions>();
        return await transactions.ExecuteAsync(ExecutionTransaction.Admit, Guid.NewGuid(), null, key,
            static async (key, context, cancellationToken) => (await SqlSupervisorAndBatchStore.LoadDependencyBucketAsync(context, key, cancellationToken))?.Quota, cancellationToken);
    }

    /// <summary>Changes a declared resource's limits without replenishing consumed permits or revoking running work.</summary>
    /// <remarks>Supply the known previous limits and register the replacement limits on the deployment host.
    /// Retained visits and live hosts immediately honor the stored policy. New hosts validate it before listening.</remarks>
    public static Task ChangeBifrostDependencyQuotaAsync(this IServiceProvider services, string key,
        DurableDependencyQuota expected, DurableDependencyQuota replacement, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(expected);
        expected.Validate();
        return ChangeAsync(services, key, expected, replacement, cancellationToken);
    }

    /// <summary>Changes a declared resource's limits to the replacement, whatever is stored now.</summary>
    /// <remarks>
    /// The change reads the stored limits under the dependency's lock and records them as the bucket's previous quota with the
    /// change time, so an operator never needs to know the old value. Register the replacement limits on the deployment host
    /// first; hosts that declare the replacement start once the change commits.
    /// </remarks>
    public static Task ChangeBifrostDependencyQuotaAsync(this IServiceProvider services, string key,
        DurableDependencyQuota replacement, CancellationToken cancellationToken = default) =>
        ChangeAsync(services, key, null, replacement, cancellationToken);

    private static async Task ChangeAsync(IServiceProvider services, string key, DurableDependencyQuota? expected,
        DurableDependencyQuota replacement, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        ArgumentNullException.ThrowIfNull(replacement);
        replacement.Validate();
        var routes = services.GetRequiredService<DurableDispatchRoutes>();
        if (!routes.NamedDependencies.TryGetValue(key, out var enrolled) || enrolled != replacement)
        {
            throw new InvalidOperationException("Register the replacement quota on the deployment host before changing it.");
        }

        await using var scope = services.CreateAsyncScope();
        var transactions = scope.ServiceProvider.GetRequiredService<WorkflowTransactions>();
        await transactions.ExecuteAsync(ExecutionTransaction.Admit, Guid.NewGuid(), null, (key, expected, replacement),
        static async (state, context, cancellationToken) =>
        {
            var (key, expected, replacement) = state;
            await using var mutex = Mutex(context.Transaction, key, wait: true);
            await mutex.ExecuteNonQueryAsync(cancellationToken);
            var now = await EmbeddedWorkflowKernelStore.DatabaseNowAsync(context, cancellationToken);
            var current = await SqlSupervisorAndBatchStore.LoadDependencyBucketAsync(context, key, cancellationToken)
                ?? new(key, replacement, replacement.Burst, now);
            if (expected is not null && current.Quota != replacement)
            {
                current.RequireQuota(expected);
            }

            await SqlSupervisorAndBatchStore.StoreDependencyBucketAsync(
                context,
                current with
                {
                    Quota = replacement,
                    Tokens = Math.Min(replacement.Burst, current.TokensAt(now)),
                    RefilledAt = now > current.RefilledAt ? now : current.RefilledAt,
                    OperatorAdjusted = true,
                    PreviousQuota = current.Quota == replacement ? current.PreviousQuota : current.Quota,
                    AdjustedAt = now,
                },
                cancellationToken);
            return true;
        }, cancellationToken);
    }

    internal static async Task LockAsync(NpgsqlTransaction transaction, string key, CancellationToken cancellationToken)
    {
        await using var mutex = Mutex(transaction, key, wait: true);
        await mutex.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<bool> TryLockAsync(NpgsqlTransaction transaction, string key, CancellationToken cancellationToken)
    {
        await using var mutex = Mutex(transaction, key, wait: false);
        return await mutex.ExecuteScalarAsync(cancellationToken) is true;
    }

    // Probe outside the protected write transaction. Each auto-commit query releases its lock and connection
    // before the delay. BeginOnce must acquire the same key again in the transaction that extends the lease.
    internal static async Task WaitForRenewalAsync(NpgsqlDataSource source, string key, SupervisedClaim claim, CancellationToken cancellationToken)
    {
        int delay = 10;
        while (true)
        {
            await using var check = source.CreateCommand("""
                SELECT pg_try_advisory_xact_lock(hashtextextended($1, 76332))
                FROM bifrost_allocation.intent i JOIN bifrost_allocation.generation g USING (tenant, scope, generation)
                WHERE i.tenant=$2 AND i.scope=$3 AND i.generation=$4 AND i.invocation_id=$5 AND i.work_id=$6
                    AND i.lease_id=$7 AND i.lease_expires_at>clock_timestamp() AND i.outcome_kind IS NULL
                """);
            var p = PgParamBuilder.For(check.Parameters);
            p.Text(key);
            p.Text(claim.Address.Tenant);
            p.Text(claim.Address.Scope);
            p.BigInt(claim.Address.Generation);
            p.Uuid(claim.Address.InvocationId);
            p.Uuid(claim.WorkId);
            p.Uuid(claim.LeaseId);
            if (await check.ExecuteScalarAsync(cancellationToken) is not false) return;

            await Task.Delay(TimeSpan.FromMilliseconds(delay), cancellationToken);
            delay = Math.Min(delay * 2, 100);
        }
    }

    private static NpgsqlCommand Mutex(NpgsqlTransaction transaction, string key, bool wait)
    {
        using var setup = ResourceAcquisition.Own(new NpgsqlCommand(wait
            ? "SELECT pg_advisory_xact_lock(hashtextextended($1, 76332))"
            : "SELECT pg_try_advisory_xact_lock(hashtextextended($1, 76332))",
            transaction.Connection, transaction));
        var command = setup.Value;
        PgParamBuilder.For(command.Parameters).Text(key);
        return setup.Transfer();
    }
}
