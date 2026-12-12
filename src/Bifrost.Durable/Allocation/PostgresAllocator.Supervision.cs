using Npgsql;
using NpgsqlTypes;

using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Allocation;

internal sealed record SupervisionCandidate(DispatchAddress Address, Guid WorkId, string Pool);

public sealed partial class PostgresAllocator
{
    internal const string RenewLeaseBatchSql = """
        WITH input AS (
            SELECT *
            FROM unnest($1::text[], $2::text[], $3::bigint[], $4::uuid[], $5::uuid[], $6::uuid[])
                AS u(tenant, scope, generation, invocation_id, work_id, lease_id)
        )
        UPDATE bifrost_allocation.intent AS i
        SET lease_expires_at = GREATEST(i.lease_expires_at, clock_timestamp() + $7)
        FROM input AS u
        JOIN bifrost_allocation.generation AS g
            ON g.tenant = u.tenant AND g.scope = u.scope AND g.generation = u.generation
        WHERE i.tenant = u.tenant AND i.scope = u.scope AND i.generation = u.generation
            AND i.invocation_id = u.invocation_id AND i.work_id = u.work_id AND i.lease_id = u.lease_id
            AND i.lease_expires_at > clock_timestamp() AND i.outcome_kind IS NULL
        RETURNING i.work_id
        """;

    internal static async Task<IReadOnlyList<SupervisionCandidate>> ReadSupervisionCandidatesAsync(
        NpgsqlTransaction transaction, IReadOnlyCollection<string> pools, Guid after, int limit, CancellationToken cancellationToken)
    {
        await using var command = Command(transaction, """
            WITH candidate_intents AS (
                SELECT i.tenant, i.scope, i.generation, i.invocation_id, i.work_id, i.pool
                FROM (
                    SELECT tenant, invocation_id, work_id FROM bifrost_allocation.open_work
                    WHERE pool = ANY($1) AND work_id > $2
                    UNION ALL
                    SELECT tenant, invocation_id, work_id FROM bifrost_allocation.shard_held_work
                    WHERE pool = ANY($1) AND work_id > $2
                ) AS ow
                JOIN bifrost_allocation.intent AS i
                    ON i.tenant = ow.tenant AND i.invocation_id = ow.invocation_id
                WHERE i.outcome_kind IS NULL
                    AND (i.first_grant_after IS NULL OR i.ever_leased IS TRUE OR i.first_grant_after <= clock_timestamp())
                    AND (i.external_recheck_at IS NULL OR i.external_recheck_at <= clock_timestamp())
                    AND (i.lease_expires_at IS NULL OR i.lease_expires_at <= clock_timestamp())
                UNION ALL
                SELECT i.tenant, i.scope, i.generation, i.invocation_id, i.work_id, i.pool
                FROM (
                    SELECT pta.pool, pta.tenant
                    FROM bifrost_allocation.pool_tenant_active AS pta
                    WHERE pta.pool = ANY($1) AND pta.active_count > 0
                    OFFSET 0
                ) AS active_pta
                CROSS JOIN LATERAL (
                    SELECT i.tenant, i.scope, i.generation, i.invocation_id, i.work_id, i.pool
                    FROM bifrost_allocation.intent AS i
                    WHERE i.tenant = active_pta.tenant AND i.pool = active_pta.pool
                        AND i.work_id IS NOT NULL AND i.pruned_at IS NULL
                        AND i.work_id > $2 AND i.outcome_kind IS NULL
                        AND i.dispatch_shard IS NULL AND i.fast_claim AND i.fairness_key IS NULL
                        AND (i.first_grant_after IS NULL OR i.ever_leased IS TRUE OR i.first_grant_after <= clock_timestamp())
                        AND (i.external_recheck_at IS NULL OR i.external_recheck_at <= clock_timestamp())
                        AND (i.lease_expires_at IS NULL OR i.lease_expires_at <= clock_timestamp())
                ) AS i
            )
            SELECT ci.tenant, ci.scope, ci.generation, ci.invocation_id, ci.work_id, ci.pool
            FROM candidate_intents AS ci
            JOIN bifrost_allocation.generation AS g
                ON g.tenant = ci.tenant AND g.scope = ci.scope AND g.generation = ci.generation
            ORDER BY ci.work_id
            LIMIT $3
            """, pools.ToArray(), after, limit);
        await using var rows = await command.ExecuteReaderAsync(cancellationToken);
        var candidates = new List<SupervisionCandidate>();
        while (await rows.ReadAsync(cancellationToken))
        {
            candidates.Add(new(new(rows.GetString(0), rows.GetString(1), rows.GetInt64(2), rows.GetGuid(3)), rows.GetGuid(4), rows.GetString(5)));
        }

        return candidates;
    }

    // The row is left exactly as a lapsed lease leaves it, so the next owner takes the same path as after a crash.
    internal static async Task<int> ExpireOwnedLeasesAsync(
        NpgsqlDataSource source, IReadOnlyCollection<SupervisedClaim> claims, CancellationToken cancellationToken)
    {
        await using var command = source.CreateCommand("""
            UPDATE bifrost_allocation.intent AS i
            SET lease_expires_at = clock_timestamp()
            FROM unnest($1::text[], $2::uuid[], $3::uuid[]) AS owned(tenant, work_id, lease_id)
            WHERE i.tenant = owned.tenant AND i.work_id = owned.work_id AND i.lease_id = owned.lease_id
                AND i.lease_expires_at > clock_timestamp() AND i.outcome_kind IS NULL
            """);
        command.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = claims.Select(claim => claim.Address.Tenant).ToArray() });
        command.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = claims.Select(claim => claim.WorkId).ToArray() });
        command.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = claims.Select(claim => claim.LeaseId).ToArray() });
        return await command.ExecuteNonQueryAsync(cancellationToken);
    }

    internal static async Task<bool> ReleaseForExternalRecheckAsync(
        NpgsqlTransaction transaction, string tenant, Guid workId, Guid leaseId, DateTimeOffset recheckAt, CancellationToken cancellationToken)
    {
        await using var command = Command(transaction, """
            UPDATE bifrost_allocation.intent
            SET external_recheck_at = $4, lease_id = NULL, lease_expires_at = NULL
            WHERE tenant = $1 AND work_id = $2 AND lease_id = $3 AND lease_expires_at > clock_timestamp()
                AND outcome_kind IS NULL
            """, tenant, workId, leaseId, recheckAt.ToUniversalTime());
        return await command.ExecuteNonQueryAsync(cancellationToken) == 1;
    }

    internal static async Task<DateTimeOffset?> RenewSupervisedLeaseAsync(
        NpgsqlTransaction transaction, DispatchAddress address, Guid workId, Guid leaseId,
        TimeSpan? duration, CancellationToken cancellationToken)
    {
        var generation = await LockGenerationAsync(transaction, address.Tenant, address.Scope, cancellationToken);
        if (generation != address.Generation)
        {
            return null;
        }

        return await RenewLockedSupervisedLeaseAsync(transaction, address, workId, leaseId, duration, cancellationToken);
    }

    // The caller holds LockGenerationAsync for the matching address generation.
    internal static async Task<DateTimeOffset?> RenewLockedSupervisedLeaseAsync(
        NpgsqlTransaction transaction, DispatchAddress address, Guid workId, Guid leaseId,
        TimeSpan? duration, CancellationToken cancellationToken)
    {
        await using var command = Command(transaction, """
            WITH timing AS MATERIALIZED (SELECT clock_timestamp() AS now)
            UPDATE bifrost_allocation.intent AS i
            SET lease_expires_at = GREATEST(i.lease_expires_at, timing.now + $7)
            FROM timing
            WHERE i.tenant = $1 AND i.scope = $2 AND i.generation = $3 AND i.invocation_id = $4
                AND i.work_id = $5 AND i.lease_id = $6 AND i.lease_expires_at > timing.now AND i.outcome_kind IS NULL
            RETURNING timing.now
            """, address.Tenant, address.Scope, address.Generation, address.InvocationId, workId, leaseId, duration ?? TimeSpan.Zero);
        return await command.ExecuteScalarAsync(cancellationToken) is DateTime now ? AsUtc(now) : null;
    }

    /// <summary>Renews a batch of active step leases in one SQL statement and returns the work identifiers still owned.</summary>
    internal static async Task<HashSet<Guid>> RenewLeaseBatchAsync(
        NpgsqlDataSource dataSource,
        IReadOnlyList<SupervisedClaim> claims,
        TimeSpan duration,
        CancellationToken cancellationToken)
    {
        if (claims.Count == 0)
        {
            return [];
        }

        int count = claims.Count;
        var tenants = new string[count];
        var scopes = new string[count];
        var generations = new long[count];
        var invocations = new Guid[count];
        var workIds = new Guid[count];
        var leaseIds = new Guid[count];
        for (int i = 0; i < count; i++)
        {
            var item = claims[i];
            tenants[i] = item.Address.Tenant;
            scopes[i] = item.Address.Scope;
            generations[i] = item.Address.Generation;
            invocations[i] = item.Address.InvocationId;
            workIds[i] = item.WorkId;
            leaseIds[i] = item.LeaseId;
        }

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var command = new NpgsqlCommand(RenewLeaseBatchSql, connection);
        command.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = tenants });
        command.Parameters.Add(new NpgsqlParameter<string[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, TypedValue = scopes });
        command.Parameters.Add(new NpgsqlParameter<long[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, TypedValue = generations });
        command.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = invocations });
        command.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = workIds });
        command.Parameters.Add(new NpgsqlParameter<Guid[]> { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Uuid, TypedValue = leaseIds });
        command.Parameters.Add(new NpgsqlParameter<TimeSpan> { NpgsqlDbType = NpgsqlDbType.Interval, TypedValue = duration });

        var renewed = new HashSet<Guid>(count);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            renewed.Add(reader.GetGuid(0));
        }

        return renewed;
    }
}
