using Npgsql;

namespace Strategos.Durable.Allocation;

public sealed partial class PostgresAllocator
{
    private static async Task CheckFairnessPolicyAsync(
        NpgsqlTransaction transaction, AllocationRequest request, DurableFairnessLimits? limits, CancellationToken cancellationToken)
    {
        if ((request.FairnessKey is null) != (limits is null))
        {
            throw new ArgumentException("The request and its pool must agree on fairness keying.", nameof(request));
        }

        if (limits is { } keyed)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(keyed.Pending);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(keyed.Concurrency);

            // A physical pool may switch to keyed operation only after unkeyed work has drained.
            // The caller holds the pool lock while checking or first setting this policy.
            await using var configure = Command(transaction, """
                UPDATE strategos_allocation.pool SET fairness_pending = $2, fairness_concurrency = $3
                WHERE pool = $1 AND relaxed_version = 0 AND fairness_pending IS NULL AND NOT EXISTS (
                    SELECT 1 FROM strategos_allocation.intent AS i
                    WHERE i.pool = $1 AND i.fairness_key IS NULL AND
                          ((i.work_id IS NOT NULL AND i.outcome_kind IS NULL) OR EXISTS (
                              SELECT 1 FROM strategos_allocation.workflow_pending AS p
                              WHERE p.tenant = i.tenant AND p.invocation_id = i.invocation_id)))
                """, request.Pool, keyed.Pending, keyed.Concurrency);
            if (await configure.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 1)
            {
                return;
            }
        }

        await using var check = Command(transaction, """
            SELECT coalesce(fairness_pending, 0) = $2 AND coalesce(fairness_concurrency, 0) = $3
            FROM strategos_allocation.pool WHERE pool = $1
            """, request.Pool, limits?.Pending ?? 0, limits?.Concurrency ?? 0);
        if (await check.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not true)
        {
            throw new InvalidOperationException("The physical pool is configured with different fairness limits or still has unkeyed work.");
        }
    }
}
