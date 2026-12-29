using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Allocation;

public sealed partial class PostgresAllocator
{
    private const string ConfigureFairnessPolicySql = """
        UPDATE bifrost_allocation.pool SET fairness_pending = $2, fairness_concurrency = $3
        WHERE pool = $1 AND relaxed_version = 0 AND fairness_pending IS NULL
          AND NOT EXISTS (
              SELECT 1 FROM bifrost_allocation.open_work AS ow
              WHERE ow.pool = $1 AND ow.fairness_key IS NULL)
          AND NOT EXISTS (
              SELECT 1 FROM bifrost_allocation.workflow_pending AS p
              JOIN bifrost_allocation.intent AS i ON i.tenant = p.tenant AND i.invocation_id = p.invocation_id
              WHERE p.pool = $1 AND i.fairness_key IS NULL)
        """;

    private const string CheckFairnessPolicySql = """
        SELECT coalesce(fairness_pending, 0) = $2 AND coalesce(fairness_concurrency, 0) = $3
        FROM bifrost_allocation.pool WHERE pool = $1
        """;

    // A physical pool may switch to keyed operation only after unkeyed work has drained.
    // The caller holds the pool lock while checking or first setting this policy.
    private static async Task CheckFairnessPolicyAsync(
        NpgsqlTransaction transaction, AllocationRequest request, DurableFairnessLimits? limits, CancellationToken cancellationToken)
    {
        ValidateFairnessPolicyInputs(request, limits);

        if (limits is { } keyed)
        {
            await using var configure = Command(transaction, ConfigureFairnessPolicySql);
            PgParamBuilder.For(configure.Parameters)
                .Text(request.Pool)
                .Int(keyed.Pending)
                .Int(keyed.Concurrency);
            if (await configure.ExecuteNonQueryAsync(cancellationToken) == 1)
            {
                return;
            }
        }

        await using var check = Command(transaction, CheckFairnessPolicySql);
        PgParamBuilder.For(check.Parameters)
            .Text(request.Pool)
            .Int(limits?.Pending ?? 0)
            .Int(limits?.Concurrency ?? 0);
        if (await check.ExecuteScalarAsync(cancellationToken) is not true)
        {
            throw new InvalidOperationException("The physical pool is configured with different fairness limits or still has unkeyed work.");
        }
    }
}
