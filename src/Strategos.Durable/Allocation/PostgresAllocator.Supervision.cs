using Npgsql;

using Strategos.Execution.Continuation;

namespace Strategos.Durable.Allocation;

public sealed partial class PostgresAllocator
{
    internal static async Task<DateTimeOffset?> RenewSupervisedLeaseAsync(
        NpgsqlTransaction transaction, DispatchAddress address, Guid workId, Guid leaseId,
        TimeSpan? duration, CancellationToken cancellationToken)
    {
        var generation = await LockGenerationAsync(transaction, address.Tenant, address.Scope, cancellationToken).ConfigureAwait(false);
        if (generation != address.Generation)
        {
            return null;
        }

        await using var command = Command(transaction, """
            WITH timing AS MATERIALIZED (SELECT clock_timestamp() AS now)
            UPDATE strategos_allocation.intent AS i
            SET lease_expires_at = GREATEST(i.lease_expires_at, timing.now + $7)
            FROM timing
            WHERE i.tenant = $1 AND i.scope = $2 AND i.generation = $3 AND i.invocation_id = $4
                AND i.work_id = $5 AND i.lease_id = $6 AND i.lease_expires_at > timing.now AND i.outcome_kind IS NULL
            RETURNING timing.now
            """, address.Tenant, address.Scope, address.Generation, address.InvocationId, workId, leaseId, duration ?? TimeSpan.Zero);
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is DateTime now ? AsUtc(now) : null;
    }
}
