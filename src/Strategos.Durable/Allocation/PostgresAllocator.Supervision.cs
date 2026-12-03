using Npgsql;

using Strategos.Execution.Continuation;

namespace Strategos.Durable.Allocation;

internal sealed record SupervisionCandidate(DispatchAddress Address, Guid WorkId);

public sealed partial class PostgresAllocator
{
    internal static async Task<IReadOnlyList<SupervisionCandidate>> ReadSupervisionCandidatesAsync(
        NpgsqlTransaction transaction, IReadOnlyCollection<string> pools, Guid after, int limit, CancellationToken cancellationToken)
    {
        await using var command = Command(transaction, """
            SELECT i.tenant, i.scope, i.generation, i.invocation_id, i.work_id
            FROM strategos_allocation.intent AS i
            JOIN strategos_allocation.generation AS g USING (tenant, scope, generation)
            WHERE i.pool = ANY($1) AND i.work_id > $2 AND i.outcome_kind IS NULL
                AND (i.lease_expires_at IS NULL OR i.lease_expires_at <= clock_timestamp())
            ORDER BY i.work_id
            LIMIT $3
            """, pools.ToArray(), after, limit);
        await using var rows = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        var candidates = new List<SupervisionCandidate>();
        while (await rows.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            candidates.Add(new(new(rows.GetString(0), rows.GetString(1), rows.GetInt64(2), rows.GetGuid(3)), rows.GetGuid(4)));
        }

        return candidates;
    }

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
