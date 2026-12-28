using Npgsql;
using NpgsqlTypes;

using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;

namespace Bifrost.Durable.Allocation;

internal sealed record SupervisionCandidate(DispatchAddress Address, Guid WorkId, string Pool);

public sealed partial class PostgresAllocator
{
    /// <summary>
    /// Renews a batch of leases in one statement (U-10). The scan finds the candidates, and its clock filter only drops a
    /// lease that had already ended, which a later sample cannot make live again. The rows are locked with
    /// <c>SKIP LOCKED</c>, so the statement never waits while it holds a peer. After the locks it samples
    /// <c>clock_timestamp()</c> one time (<c>sampled</c> reads every locked row first). A lease renews only when it ends
    /// after that sample, so an expiry equal to the sample is stale, and the new expiry derives from the same sample. A
    /// skipped row is retried alone by <see cref="RetryBusyRenewalAsync"/>, which locks first. The kernel host renews its
    /// carried leases through this statement.
    /// </summary>
    internal const string RenewLeaseBatchSql = """
        WITH eligible AS MATERIALIZED (
            SELECT u.ord, i.ctid AS tid
            FROM unnest($1::text[], $2::text[], $3::bigint[], $4::uuid[], $5::uuid[], $6::uuid[])
                WITH ORDINALITY AS u(tenant, scope, generation, invocation_id, work_id, lease_id, ord)
            JOIN bifrost_allocation.generation AS g
                ON g.tenant = u.tenant AND g.scope = u.scope AND g.generation = u.generation
            JOIN bifrost_allocation.intent AS i
                ON i.tenant = u.tenant AND i.scope = u.scope AND i.generation = u.generation
                AND i.invocation_id = u.invocation_id AND i.work_id = u.work_id AND i.lease_id = u.lease_id
            WHERE i.lease_expires_at > clock_timestamp() AND i.outcome_kind IS NULL
        ),
        locked AS MATERIALIZED (
            SELECT i.ctid AS tid
            FROM eligible AS e JOIN bifrost_allocation.intent AS i ON i.ctid = e.tid
            FOR NO KEY UPDATE OF i SKIP LOCKED
        ),
        sampled AS MATERIALIZED (
            SELECT clock_timestamp() AS now FROM (SELECT count(*) FROM locked) AS c
        ),
        renewed AS (
            UPDATE bifrost_allocation.intent AS i
            SET lease_expires_at = GREATEST(i.lease_expires_at, s.now + $7)
            FROM locked AS l, sampled AS s
            WHERE i.ctid = l.tid AND i.lease_expires_at > s.now
            RETURNING l.tid, i.work_id
        )
        SELECT e.ord, r.work_id FROM eligible AS e LEFT JOIN renewed AS r ON r.tid = e.tid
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
                    SELECT pta.pool, pta.tenant, pta.active_count
                    FROM bifrost_allocation.pool_tenant_active AS pta
                    WHERE pta.pool = ANY($1) AND pta.active_count > 0
                    OFFSET 0
                ) AS active_pta
                CROSS JOIN LATERAL (
                    -- A fast carrier usually has a recent work ID. The tenant count includes
                    -- slots, so use it only to prove that no older carriers can be missing.
                    WITH recent AS MATERIALIZED (
                        SELECT i.tenant, i.scope, i.generation, i.invocation_id, i.work_id, i.pool,
                               i.first_grant_after, i.ever_leased, i.external_recheck_at, i.lease_expires_at,
                               (i.pool = active_pta.pool AND i.pruned_at IS NULL AND i.outcome_kind IS NULL
                                AND i.dispatch_shard IS NULL AND i.fast_claim AND i.fairness_key IS NULL
                                AND i.supervisor_retry_at IS NULL) AS live
                        FROM bifrost_allocation.intent AS i
                        WHERE i.tenant = active_pta.tenant AND i.work_id > $2
                        ORDER BY i.work_id DESC
                        LIMIT 128
                    )
                    SELECT r.tenant, r.scope, r.generation, r.invocation_id, r.work_id, r.pool,
                           r.first_grant_after, r.ever_leased, r.external_recheck_at, r.lease_expires_at
                    FROM recent AS r
                    WHERE r.live
                    UNION ALL
                    SELECT i.tenant, i.scope, i.generation, i.invocation_id, i.work_id, i.pool,
                           i.first_grant_after, i.ever_leased, i.external_recheck_at, i.lease_expires_at
                    FROM bifrost_allocation.intent AS i
                    WHERE (SELECT count(*) = 128 AND count(*) FILTER (WHERE live) < active_pta.active_count FROM recent)
                        AND i.tenant = active_pta.tenant AND i.pool = active_pta.pool
                        AND i.work_id > $2 AND i.work_id < (SELECT work_id FROM recent ORDER BY work_id LIMIT 1)
                        AND i.pruned_at IS NULL AND i.outcome_kind IS NULL
                        AND i.dispatch_shard IS NULL AND i.fast_claim AND i.fairness_key IS NULL
                        AND i.supervisor_retry_at IS NULL
                ) AS i
                WHERE (i.first_grant_after IS NULL OR i.ever_leased IS TRUE OR i.first_grant_after <= clock_timestamp())
                    AND (i.external_recheck_at IS NULL OR i.external_recheck_at <= clock_timestamp())
                    AND (i.lease_expires_at IS NULL OR i.lease_expires_at <= clock_timestamp())
            )
            SELECT ci.tenant, ci.scope, ci.generation, ci.invocation_id, ci.work_id, ci.pool
            FROM candidate_intents AS ci
            JOIN bifrost_allocation.generation AS g
                ON g.tenant = ci.tenant AND g.scope = ci.scope AND g.generation = ci.generation
            ORDER BY ci.work_id
            LIMIT $3
            """, pools as string[] ?? [.. pools], after, limit);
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
        int count = claims.Count;
        if (count == 0)
        {
            return 0;
        }

        using var tenants = PooledUnnestColumn<string>.Rent(count);
        using var workIds = PooledUnnestColumn<Guid>.Rent(count);
        using var leaseIds = PooledUnnestColumn<Guid>.Rent(count);
        int index = 0;
        foreach (var claim in claims)
        {
            tenants[index] = claim.Address.Tenant;
            workIds[index] = claim.WorkId;
            leaseIds[index] = claim.LeaseId;
            index++;
        }

        await using var scope = await WorkflowConnectionScope.OpenAsync(source, cancellationToken);
        await using var command = new NpgsqlCommand("""
            UPDATE bifrost_allocation.intent AS i
            SET lease_expires_at = clock_timestamp()
            FROM unnest($1::text[], $2::uuid[], $3::uuid[]) AS owned(tenant, work_id, lease_id)
            WHERE i.tenant = owned.tenant AND i.work_id = owned.work_id AND i.lease_id = owned.lease_id
                AND i.lease_expires_at > clock_timestamp() AND i.outcome_kind IS NULL
            """, scope.Connection);
        PgParamBuilder.For(command.Parameters)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Uuid, workIds)
            .Array(NpgsqlDbType.Uuid, leaseIds);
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

    /// <summary>Renews available claims together, then retries any busy claims one at a time.</summary>
    /// <remarks>
    /// A fused completion can hold several intents in a different order. Never wait for one of
    /// them while holding its peers. A skipped lock is not evidence that the lease was lost.
    /// The batch uses tuple locations only within the statement that checked ownership.
    /// A concurrent update changes the location and sends the claim through the fresh checks.
    /// </remarks>
    internal static async Task<HashSet<Guid>> RenewLeaseBatchAsync(
        NpgsqlDataSource dataSource,
        IReadOnlyList<SupervisedClaim> claims,
        TimeSpan duration,
        CancellationToken cancellationToken)
    {
        int count = claims.Count;
        if (count == 0)
        {
            return [];
        }

        using var tenants = PooledUnnestColumn<string>.Rent(count);
        using var scopes = PooledUnnestColumn<string>.Rent(count);
        using var generations = PooledUnnestColumn<long>.Rent(count);
        using var invocations = PooledUnnestColumn<Guid>.Rent(count);
        using var workIds = PooledUnnestColumn<Guid>.Rent(count);
        using var leaseIds = PooledUnnestColumn<Guid>.Rent(count);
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

        await using var scope = await WorkflowConnectionScope.OpenAsync(dataSource, cancellationToken);
        await using var command = new NpgsqlCommand(RenewLeaseBatchSql, scope.Connection);
        PgParamBuilder.For(command.Parameters)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Text, scopes)
            .Array(NpgsqlDbType.Bigint, generations)
            .Array(NpgsqlDbType.Uuid, invocations)
            .Array(NpgsqlDbType.Uuid, workIds)
            .Array(NpgsqlDbType.Uuid, leaseIds)
            .Interval(duration);

        var (renewed, busy) = await ReadRenewLeaseBatchResultsAsync(command, claims, cancellationToken);
        if (busy is null)
        {
            return renewed;
        }

        await RetryBusyRenewalsAsync(scope.Connection, busy, renewed, duration, cancellationToken);
        return renewed;
    }

    private static async Task<(HashSet<Guid> Renewed, List<SupervisedClaim>? Busy)> ReadRenewLeaseBatchResultsAsync(
        NpgsqlCommand command,
        IReadOnlyList<SupervisedClaim> claims,
        CancellationToken cancellationToken)
    {
        var renewed = new HashSet<Guid>(claims.Count);
        List<SupervisedClaim>? busy = null;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            if (row.GuidOrNull(1) is { } renewedWorkId)
            {
                renewed.Add(renewedWorkId);
                continue;
            }

            (busy ??= []).Add(claims[checked((int)row.Int64(0) - 1)]);
        }

        return (renewed, busy);
    }

    private static async Task RetryBusyRenewalsAsync(
        NpgsqlConnection connection,
        List<SupervisedClaim> busy,
        HashSet<Guid> renewed,
        TimeSpan duration,
        CancellationToken cancellationToken)
    {
        foreach (var claim in busy)
        {
            if (await RetryBusyRenewalAsync(connection, claim, duration, cancellationToken))
            {
                renewed.Add(claim.WorkId);
            }
        }
    }

    /// <summary>Recheck the generation and acquire the intent before sampling the expiry clock.</summary>
    private static async Task<bool> RetryBusyRenewalAsync(
        NpgsqlConnection connection, SupervisedClaim claim, TimeSpan duration, CancellationToken cancellationToken)
    {
        var address = claim.Address;
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        if (await LockGenerationSharedAsync(transaction, address.Tenant, address.Scope, cancellationToken) != address.Generation)
        {
            return false;
        }

        await using var intent = Command(transaction, """
            SELECT 1 FROM bifrost_allocation.intent
            WHERE tenant = $1 AND invocation_id = $2 AND work_id = $3 AND lease_id = $4
            FOR NO KEY UPDATE
            """, address.Tenant, address.InvocationId, claim.WorkId, claim.LeaseId);
        if (await intent.ExecuteScalarAsync(cancellationToken) is null)
        {
            return false;
        }

        var renewedAt = await RenewLockedSupervisedLeaseAsync(
            transaction, address, claim.WorkId, claim.LeaseId, duration, cancellationToken);
        await FencedCommit.CommitOnceAsync(transaction, cancellationToken);
        return renewedAt.HasValue;
    }
}
