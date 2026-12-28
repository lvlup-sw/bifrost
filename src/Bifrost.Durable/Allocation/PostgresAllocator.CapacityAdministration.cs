using Bifrost.Execution;
using Bifrost.Postgres;

using Npgsql;

namespace Bifrost.Durable.Allocation;

/// <summary>One authorized tenant or key. Borrowed counts admitted allocations above the owner's effective floor.</summary>
public sealed record CapacityStatus(long Revision, CapacityMode Mode, int Floor, int Ceiling, long Allocated,
    long Running, long Borrowed, long Waiting, long Blocked, TimeSpan? OldestWait);

public sealed partial class PostgresAllocator
{
    /// <summary>Reads capacity and wait data only for the supplied tenant or nested key. The host authorizes this scope.</summary>
    public static async Task<CapacityStatus?> ReadCapacityAsync(NpgsqlTransaction transaction, string pool,
        string tenant, string? key = null, CancellationToken cancellationToken = default)
    {
        ValidateKey(pool, nameof(pool));
        ValidateKey(tenant, nameof(tenant));
        if (key is not null) ValidateKey(key, nameof(key));
        await using var command = ReadCommand(transaction, """
            WITH items AS (
                SELECT i.work_id, i.lease_expires_at, i.external_recheck_at, i.supervisor_retry_at, i.first_grant_after,
                       coalesce(i.admitted_at, to_timestamp(p.virtual_time / 1000000.0)) AS entered
                FROM bifrost_allocation.intent i
                JOIN bifrost_allocation.generation g USING (tenant, scope, generation)
                LEFT JOIN bifrost_allocation.workflow_pending p USING (tenant, invocation_id)
                WHERE i.pool = $1 AND i.tenant = $2 AND ($3::text IS NULL OR i.fairness_key = $3)
                  AND i.outcome_kind IS NULL AND i.pruned_at IS NULL
                  AND (i.work_id IS NOT NULL OR (p.invocation_id IS NOT NULL AND i.deadline > statement_timestamp()))
            ), scoped AS (
                SELECT *, coalesce(lease_expires_at > statement_timestamp(), false) AS running FROM items
            )
            SELECT (SELECT virtual_policy FROM bifrost_allocation.pool WHERE pool = $1),
                   count(work_id), count(*) FILTER (WHERE running), count(*) FILTER (WHERE NOT running),
                   count(*) FILTER (WHERE NOT running AND (external_recheck_at > statement_timestamp()
                       OR supervisor_retry_at > statement_timestamp() OR first_grant_after > statement_timestamp())),
                   statement_timestamp() - min(entered) FILTER (WHERE NOT running)
            FROM scoped
            """);
        PgParamBuilder.For(command.Parameters)
            .Text(pool)
            .Text(tenant)
            .Text(key);
        await using var rows = await command.ExecuteReaderAsync(cancellationToken);
        if (!await rows.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(rows);
        if (row.StringOrNull(0) is not { } rawPolicy || !rawPolicy.StartsWith(CapacityDeployment.Prefix, StringComparison.Ordinal))
        {
            return null;
        }

        var policy = CapacityDeployment.Read(rawPolicy);
        var plan = policy.Plan();
        int ceiling = key is null ? plan.Ceiling(tenant) : Math.Min(plan.Ceiling(tenant), plan.KeyCeiling(tenant, key));
        int floor = plan.Floor(tenant, key);
        long allocated = row.Int64(1);
        long waiting = row.Int64(3);
        long running = row.Int64(2);
        long blocked = Math.Max(row.Int64(4), waiting - Math.Max(0, ceiling - running));
        return new(policy.Policy.Revision, policy.Policy.Mode, floor, ceiling, allocated, running,
            Math.Max(0, allocated - floor), waiting, blocked,
            row.TimeSpanOrNull(5));
    }

    /// <summary>Atomically installs the next revision on a drained capacity pool. An expected-revision mismatch fails.</summary>
    /// <remarks>Stop new submissions and drain pending, active and deferred work. False means work remains.
    /// Deploy matching limits on all hosts before reopening ingress. Commit the supplied transaction to activate the revision.</remarks>
    public static async Task<bool> TryChangeCapacityAsync(NpgsqlTransaction transaction, string pool, long expectedRevision,
        AllocationLimits replacement, CancellationToken cancellationToken = default)
    {
        ValidateKey(pool, nameof(pool));
        if (replacement.Capacity is null || replacement.Capacity.Revision <= expectedRevision)
            throw new ArgumentException("Supply a later capacity revision.", nameof(replacement));
        ValidateLimits(replacement);
        await using var read = Command(transaction, LockPoolOrderingSql, pool);
        if (await read.ExecuteScalarAsync(cancellationToken) is not string identity ||
            !identity.StartsWith(CapacityDeployment.Prefix, StringComparison.Ordinal) ||
            CapacityDeployment.Read(identity).Policy.Revision != expectedRevision)
            throw new InvalidOperationException("The pool has a different capacity revision.");

        await using var apply = Command(transaction, """
            UPDATE bifrost_allocation.pool
            SET virtual_policy = $2, fairness_concurrency = nullif($3, 0), fairness_pending = nullif($4, 0)
            WHERE pool = $1 AND active_count = 0
              AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending WHERE pool = $1)
              AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.open_work WHERE pool = $1)
            """, pool, replacement.OrderingIdentity, replacement.FairnessKey?.Concurrency ?? 0, replacement.FairnessKey?.Pending ?? 0);
        return await apply.ExecuteNonQueryAsync(cancellationToken) == 1;
    }
}
