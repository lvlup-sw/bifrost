using System.Security.Cryptography;

using Npgsql;
using NpgsqlTypes;

using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;

namespace Bifrost.Durable.Allocation;

/// <summary>Bounds pending workflow admission separately from live worker capacity.</summary>
/// <remarks>
/// Set both limits to <see cref="int.MaxValue"/> for a pool without a pending limit. A workflow start in a transaction of
/// the caller then does not lock the pool. With a lower limit, or in a pool that admits work only through the allocator,
/// that start locks the pool until the caller commits. A start of a newer generation that replaces a run with a pool place
/// also locks the pool, with any limit. The limits refuse a start whose first step is a job. They do not refuse a start that
/// begins with a fork or a subworkflow, and its arms and children count as pending work above the limit.
/// </remarks>
public readonly record struct WorkflowPendingLimits
{
    /// <summary>Gets the maximum pending workflow admissions in the pool.</summary>
    public required int Pool { get; init; }

    /// <summary>Gets the maximum pending workflow admissions per tenant.</summary>
    public required int PerTenant { get; init; }

    /// <summary>Optional lower ceiling on all pending work for the tenant when admitting this job route.</summary>
    /// <remarks>Set a lower ceiling on batch job routes to reserve admission headroom for interactive jobs in the same pool.</remarks>
    public int? RoutePerTenant { get; init; }

    /// <summary>Optional per-class fractions of <see cref="Pool"/> that reject lower classes before the pool is full.</summary>
    /// <remarks>
    /// The fractions are not stored with the pool, so every dispatcher admitting to one physical pool must configure the same
    /// watermarks. A rejected request returns the existing Full disposition.
    /// </remarks>
    public DurableClassWatermarks? ClassWatermarks { get; init; }

    /// <summary>Optional per-class fractions of <see cref="PerTenant"/> that reject a tenant's lower classes before its ceiling.</summary>
    /// <remarks>
    /// The tenant ceiling for a request is the lower of the route ceiling (<see cref="RoutePerTenant"/>, or
    /// <see cref="PerTenant"/>) and the fraction for the request's work class, and at least 1. The fractions are not stored
    /// with the pool, so every dispatcher admitting to one physical pool must configure the same watermarks. A rejected
    /// request returns the existing Full disposition.
    /// </remarks>
    public DurableClassWatermarks? TenantClassWatermarks { get; init; }

    internal int PoolCeiling(PoolWorkClass workClass) => this.ClassWatermarks?.Ceiling(this.Pool, workClass) ?? this.Pool;

    internal int TenantCeiling(PoolWorkClass workClass)
    {
        int route = this.RoutePerTenant ?? this.PerTenant;
        return this.TenantClassWatermarks is { } watermarks
            ? Math.Clamp(watermarks.Ceiling(this.PerTenant, workClass), 1, route)
            : route;
    }
}

/// <summary>Rejects a work class at or above its fraction of the pool's pending capacity.</summary>
public sealed record DurableClassWatermarks
{
    /// <summary>Gets the fraction of pending capacity available to batch work. The default is 0.90.</summary>
    public double Batch { get; init; } = 0.90;

    /// <summary>Gets the fraction of pending capacity available to ordinary work. The default is 0.95.</summary>
    public double Default { get; init; } = 0.95;

    /// <summary>Gets the fraction of pending capacity available to interactive work. The default is 1.0.</summary>
    public double Interactive { get; init; } = 1.0;

    internal void Validate()
    {
        if (!(this.Batch > 0 && this.Batch <= this.Default && this.Default <= this.Interactive && this.Interactive <= 1))
        {
            throw new ArgumentException("Priority watermarks must increase from batch to interactive within (0, 1].");
        }
    }

    internal int Ceiling(int pool, PoolWorkClass workClass)
    {
        double fraction = workClass switch
        {
            PoolWorkClass.Batch => this.Batch,
            PoolWorkClass.Interactive => this.Interactive,
            _ => this.Default,
        };
        return (int)Math.Clamp(Math.Floor((pool * fraction) + 1e-9), 1, pool);
    }
}

internal readonly record struct ScheduledPendingIdentity(string Tenant, string Scope, long Generation, Guid InvocationId, string OperationKey);

internal readonly record struct WorkflowGrantAuthorization(AllocationLimits Limits, DateTimeOffset Cutoff);

internal readonly record struct PendingIntentFacts(
    string Tenant,
    Guid InvocationId,
    string Scope,
    long Generation,
    string Pool,
    string OperationKey,
    byte[] RequestFingerprint,
    DateTimeOffset Deadline,
    string? FairnessKey,
    DateTimeOffset? FirstGrantAfter,
    bool PendingEligible)
{
    public bool Matches(AllocationRequest request)
    {
        Span<byte> digest = stackalloc byte[SHA256.HashSizeInBytes];
        PostgresAllocator.WriteFingerprint(request, digest);
        DateTimeOffset? normalizedFirstGrant = request.FirstGrantAfter is { } fga
            ? PostgresAllocator.ToPostgresTimestamp(fga)
            : null;
        return this.PendingEligible
            && this.Tenant == request.Tenant
            && this.InvocationId == request.InvocationId
            && this.Scope == request.Scope
            && this.Generation == request.Generation
            && this.Pool == request.Pool
            && this.OperationKey == request.OperationKey
            && this.Deadline == PostgresAllocator.ToPostgresTimestamp(request.Deadline)
            && this.FairnessKey == request.FairnessKey
            && this.FirstGrantAfter == normalizedFirstGrant
            && digest.SequenceEqual(this.RequestFingerprint);
    }
}

public sealed partial class PostgresAllocator
{
    /// <summary>
    /// True for an allocated intent that holds a place in its tenant's and key's running limits. An intent whose supervised
    /// retry is scheduled later than now gives its place back until the retry comes due. The pool-wide limit still counts it.
    /// </summary>
    internal const string HoldsTenantPlace = "(supervisor_retry_at IS NULL OR supervisor_retry_at <= clock_timestamp())";

    /// <summary>The same test as <see cref="HoldsTenantPlace"/> for an intent row aliased as <c>i</c>.</summary>
    internal const string HoldsTenantPlaceOfI = "(i.supervisor_retry_at IS NULL OR i.supervisor_retry_at <= clock_timestamp())";

    private const string LockPoolShardsSql = """
        SELECT 1
        FROM bifrost_allocation.pool_shard
        WHERE pool = $1
        ORDER BY shard
        FOR UPDATE
        """;

    private const string DueRetryHasPlaceSql = """
        WITH me AS (
            SELECT coalesce(supervisor_retry_at, '-infinity'::timestamptz) AS due
            FROM bifrost_allocation.intent WHERE tenant = $2 AND work_id = $3
        ), ahead AS (
            SELECT i.fairness_key
            FROM bifrost_allocation.intent AS i CROSS JOIN me
            WHERE i.pool = $1 AND i.tenant = $2 AND i.work_id IS NOT NULL AND i.outcome_kind IS NULL AND i.work_id <> $3
                AND (i.supervisor_retry_at IS NULL OR (i.supervisor_retry_at, i.work_id) < (me.due, $3))
        )
        SELECT count(*) < $4 AND ($5::text IS NULL OR count(*) FILTER (WHERE fairness_key = $5) < $6)
        FROM ahead
        """;

    /// <summary>
    /// Tells if a due supervised retry has a place in its tenant's and key's running limits. The count holds the work
    /// with no retry mark and the due retries before this retry in due-time order. A later retry does not count, so
    /// due retries of one tenant start one after another and never block each other.
    /// </summary>
    /// <remarks>
    /// On relaxed-priority pools, locks the pool's <c>pool_shard</c> rows in shard order before checking capacity so
    /// no concurrent relaxed grant can slip in between this check and clearing <c>supervisor_retry_at</c>.
    /// </remarks>
    /// <param name="transaction">The supervisor transaction that holds the claim of the work.</param>
    /// <param name="pool">The physical pool of the work.</param>
    /// <param name="tenant">The tenant of the work.</param>
    /// <param name="workId">The work that waits to retry.</param>
    /// <param name="fairnessKey">The fairness key of the work, or null.</param>
    /// <param name="limits">The route limits of the work.</param>
    /// <param name="cancellationToken">Cancellation for the read.</param>
    /// <returns>True when the retry can start.</returns>
    internal static async Task<bool> DueRetryHasPlaceAsync(NpgsqlTransaction transaction, string pool, string tenant, Guid workId,
        string? fairnessKey, AllocationLimits limits, CancellationToken cancellationToken)
    {
        await using (var lockShards = new NpgsqlCommand(LockPoolShardsSql, transaction.Connection, transaction))
        {
            PgParamBuilder.For(lockShards.Parameters).Text(pool);
            await using var reader = await lockShards.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
            }
        }

        string? key = limits.FairnessKey is null ? null : fairnessKey;
        await using var command = new NpgsqlCommand(DueRetryHasPlaceSql, transaction.Connection, transaction);
        PgParamBuilder.For(command.Parameters)
            .Text(pool)
            .Text(tenant)
            .Uuid(workId)
            .Int(limits.PerTenant)
            .Text(key)
            .Int(limits.FairnessKey?.Concurrency ?? 0);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    private const string ReadTenantPendingSql =
        "SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1 AND tenant = $2";

    private const string ReadBoundedPoolPendingSql = """
        SELECT count(*)::integer
        FROM (SELECT 1 FROM bifrost_allocation.workflow_pending WHERE pool = $1 LIMIT $2) AS pending_rows
        """;

    private const string CheckAdoptedClosedSql = """
        SELECT clock_timestamp() >= $1 OR work_id IS NOT NULL OR pruned_at IS NOT NULL
        FROM bifrost_allocation.intent WHERE tenant = $2 AND invocation_id = $3
        """;

    private const string LockAndVerifyWorkflowPoolSql = """
        SELECT workflow_capacity = $2 AND workflow_tenant_capacity = $3
            AND COALESCE(virtual_policy, '') = $8
            AND (relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes) = ($4, $5, $6, $7)
            AND coalesce(fairness_pending, 0) = $9 AND coalesce(fairness_concurrency, 0) = $10
        FROM bifrost_allocation.pool
        WHERE pool = $1
        FOR UPDATE
        """;

    // A configured pool only needs to stay configured while a visit is recorded. FOR KEY SHARE does not conflict with
    // the FOR NO KEY UPDATE a batch grant takes on the pool row, so recording no longer queues behind grants.
    private const string ShareAndVerifyWorkflowPoolSql = """
        SELECT workflow_capacity = $2 AND workflow_tenant_capacity = $3
            AND COALESCE(virtual_policy, '') = $8
            AND (relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes) = ($4, $5, $6, $7)
            AND coalesce(fairness_pending, 0) = $9 AND coalesce(fairness_concurrency, 0) = $10
        FROM bifrost_allocation.pool
        WHERE pool = $1
        FOR KEY SHARE
        """;

    private const string ConfigureWorkflowPoolSql = """
        UPDATE bifrost_allocation.pool
        SET workflow_capacity = $2, workflow_tenant_capacity = $3,
            relaxed_version = $4, relaxed_sizing_input = $5, relaxed_explicit = $6, relaxed_stripes = $7, virtual_policy = NULLIF($8, '')
        WHERE pool = $1 AND (
            (workflow_capacity IS NULL AND ($4 = 0 OR (
                active_count = 0
                AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.open_work AS i WHERE i.pool = $1)
                AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.pool_shard AS ps WHERE ps.pool = $1 AND ps.active_count > 0))))
            OR (workflow_capacity = $2 AND workflow_tenant_capacity = $3 AND COALESCE(virtual_policy, '') = $8 AND
                (relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes) = ($4, $5, $6, $7)))
        """;

    private const string ExistsWorkflowPendingSql =
        "SELECT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending WHERE tenant = $1 AND invocation_id = $2)";

    private const string ReserveWorkflowPendingSql = """
        INSERT INTO bifrost_allocation.workflow_pending
            (tenant, invocation_id, pool, priority, virtual_time, dispatch_key, dispatch_stripe, dispatch_rank, dispatch_scope, dispatch_generation, dispatch_deadline)
        SELECT $1, $2, $3, $4, CASE WHEN $16 THEN (EXTRACT(EPOCH FROM statement_timestamp()) * 1000000)::bigint ELSE v.vt END,
               $11, $12, coalesce(v.vt, -$4::bigint), $13, $14, $15
        FROM (SELECT CASE WHEN $9 THEN (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint + $10::bigint END AS vt) AS v
        WHERE (SELECT count(*) FROM (SELECT 1 FROM bifrost_allocation.workflow_pending WHERE pool = $3 LIMIT $5) AS c1) < $5
            AND (SELECT count(*) FROM (SELECT 1 FROM bifrost_allocation.workflow_pending WHERE pool = $3 AND tenant = $1 LIMIT $6) AS c2) < $6
            AND ($7 IS NULL OR (SELECT count(*) FROM (
                SELECT 1 FROM bifrost_allocation.workflow_pending AS p
                WHERE p.pool = $3 AND p.tenant = $1 AND p.dispatch_key = $11 LIMIT $8) AS c3) < $8)
        """;

    private const string PrecheckPoolFullSql = """
        SELECT (p.active_count
            + COALESCE((SELECT sum(ps.active_count) FROM bifrost_allocation.pool_shard AS ps WHERE ps.pool = $1 AND ps.active_count > 0), 0)
            + (SELECT count(*) FROM (SELECT 1 FROM bifrost_allocation.open_work AS i WHERE i.pool = $1 LIMIT $9) AS open_rows)) >= $9
        FROM bifrost_allocation.pool AS p
        WHERE p.pool = $1 AND COALESCE(p.virtual_policy, '') = $6
            AND (p.relaxed_version, p.relaxed_sizing_input, p.relaxed_explicit, p.relaxed_stripes) = ($2, $3, $4, $5)
            AND coalesce(p.fairness_pending, 0) = $7 AND coalesce(fairness_concurrency, 0) = $8
        UNION ALL
        SELECT true WHERE $10 AND NOT EXISTS (SELECT FROM bifrost_allocation.pool WHERE pool=$1)
        """;

    private const string CheckWorkflowTopologyUnlockedSql = """
        SELECT last_workflow_tenant, last_workflow_position
        FROM bifrost_allocation.pool
        WHERE pool = $1 AND COALESCE(virtual_policy, '') = $6 AND
            (relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes) = ($2, $3, $4, $5)
        """;

    private const string CheckWorkflowTopologyLockedSql = """
        SELECT last_workflow_tenant, last_workflow_position
        FROM bifrost_allocation.pool
        WHERE pool = $1 AND COALESCE(virtual_policy, '') = $6 AND
            (relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes) = ($2, $3, $4, $5)
            AND coalesce(fairness_pending, 0) = $7 AND coalesce(fairness_concurrency, 0) = $8
        FOR UPDATE
        """;

    private const string FenceSelectedWinnerMinimalSql = """
        SELECT i.deadline, i.fairness_key, p.dispatch_rank
        FROM bifrost_allocation.generation AS g
        JOIN bifrost_allocation.intent AS i ON i.tenant = g.tenant AND i.scope = g.scope AND i.generation = g.generation
        JOIN bifrost_allocation.workflow_pending AS p ON p.tenant = i.tenant AND p.invocation_id = i.invocation_id
        WHERE g.tenant = $1 AND g.scope = $2 AND g.generation = $3 AND i.invocation_id = $4 AND p.pool = $5
        FOR SHARE OF g SKIP LOCKED
        FOR UPDATE OF i, p SKIP LOCKED
        """;

    private const string FenceSelectedWinnerSql = """
        SELECT i.deadline, i.fairness_key, i.pool, i.operation_key, i.request_fingerprint, i.first_grant_after,
               i.work_id IS NULL AND i.pruned_at IS NULL
        FROM bifrost_allocation.generation AS g
        JOIN bifrost_allocation.intent AS i ON i.tenant = g.tenant AND i.scope = g.scope AND i.generation = g.generation
        JOIN bifrost_allocation.workflow_pending AS p ON p.tenant = i.tenant AND p.invocation_id = i.invocation_id
        WHERE g.tenant = $1 AND g.scope = $2 AND g.generation = $3 AND i.invocation_id = $4 AND p.pool = $5
        FOR SHARE OF g SKIP LOCKED
        FOR UPDATE OF i, p SKIP LOCKED
        """;

    private const string SelectGlobalFifoWorkflowSql = $"""
        WITH activity AS MATERIALIZED (
            SELECT tenant, lane_key, sum(cnt) AS key_active,
                   sum(sum(cnt)) OVER (PARTITION BY tenant) AS tenant_active
            FROM (
                SELECT tenant, coalesce(fairness_key, '') AS lane_key, count(*) AS cnt
                FROM bifrost_allocation.open_work
                WHERE pool = $1 AND {HoldsTenantPlace}
                GROUP BY tenant, coalesce(fairness_key, '')
                UNION ALL
                SELECT pta.tenant, ''::text AS lane_key, pta.active_count::bigint AS cnt
                FROM bifrost_allocation.pool_tenant_active AS pta
                WHERE pta.pool = $1 AND pta.active_count > 0
            ) AS act
            GROUP BY tenant, lane_key
        ), fast AS MATERIALIZED (
            SELECT fq.tenant, fq.lane_key, fq.scope, fq.generation, fq.invocation_id
            FROM (
                SELECT p.tenant, p.dispatch_key AS lane_key, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.invocation_id, p.dispatch_deadline AS deadline
                FROM bifrost_allocation.workflow_pending AS p
                WHERE p.pool = $1 AND p.dispatch_stripe = -2
                ORDER BY p.position
                LIMIT 1
            ) AS fq
            LEFT JOIN activity ON activity.tenant = fq.tenant AND activity.lane_key = fq.lane_key
            WHERE fq.deadline > clock_timestamp()
                AND NOT EXISTS (SELECT 1 FROM activity AS busy WHERE busy.tenant = fq.tenant AND busy.tenant_active >= $2)
                AND ($3 = 0 OR coalesce(activity.key_active, 0) < $3)
                AND EXISTS (SELECT 1 FROM bifrost_allocation.generation AS g
                            WHERE g.tenant = fq.tenant AND g.scope = fq.scope AND g.generation = fq.generation)
                AND EXISTS (SELECT 1 FROM bifrost_allocation.intent AS i
                            WHERE i.tenant = fq.tenant AND i.invocation_id = fq.invocation_id AND i.work_id IS NULL)
        ), fallback AS (
            SELECT p.tenant, p.dispatch_key AS lane_key, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.invocation_id
            FROM bifrost_allocation.workflow_pending AS p
            LEFT JOIN activity ON activity.tenant = p.tenant AND activity.lane_key = p.dispatch_key
            WHERE NOT EXISTS (SELECT 1 FROM fast)
                AND p.pool = $1 AND p.dispatch_stripe = -2
                AND p.dispatch_deadline > clock_timestamp()
                AND NOT EXISTS (SELECT 1 FROM activity AS busy WHERE busy.tenant = p.tenant AND busy.tenant_active >= $2)
                AND ($3 = 0 OR coalesce(activity.key_active, 0) < $3)
                AND EXISTS (SELECT 1 FROM bifrost_allocation.generation AS g
                            WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                AND EXISTS (SELECT 1 FROM bifrost_allocation.intent AS i
                            WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
            ORDER BY p.position
            LIMIT 1
        )
        SELECT tenant, lane_key, scope, generation, invocation_id FROM fast
        UNION ALL
        SELECT tenant, lane_key, scope, generation, invocation_id FROM fallback
        LIMIT 1
        """;

    private const string SelectGlobalRankWorkflowSql = $"""
        WITH activity AS MATERIALIZED (
            SELECT tenant, lane_key, sum(cnt) AS key_active,
                   sum(sum(cnt)) OVER (PARTITION BY tenant) AS tenant_active
            FROM (
                SELECT tenant, coalesce(fairness_key, '') AS lane_key, count(*) AS cnt
                FROM bifrost_allocation.open_work
                WHERE pool = $1 AND {HoldsTenantPlace}
                GROUP BY tenant, coalesce(fairness_key, '')
                UNION ALL
                SELECT pta.tenant, ''::text AS lane_key, pta.active_count::bigint AS cnt
                FROM bifrost_allocation.pool_tenant_active AS pta
                WHERE pta.pool = $1 AND pta.active_count > 0
            ) AS act
            GROUP BY tenant, lane_key
        ), fast AS MATERIALIZED (
            SELECT fq.tenant, fq.lane_key, fq.scope, fq.generation, fq.invocation_id
            FROM (
                SELECT p.tenant, p.dispatch_key AS lane_key, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.invocation_id, p.dispatch_deadline AS deadline
                FROM bifrost_allocation.workflow_pending AS p
                WHERE p.pool = $1 AND p.dispatch_stripe = -1
                ORDER BY p.dispatch_rank, p.position
                LIMIT 1
            ) AS fq
            LEFT JOIN activity ON activity.tenant = fq.tenant AND activity.lane_key = fq.lane_key
            WHERE fq.deadline > clock_timestamp()
                AND NOT EXISTS (SELECT 1 FROM activity AS busy WHERE busy.tenant = fq.tenant AND busy.tenant_active >= $2)
                AND ($3 = 0 OR coalesce(activity.key_active, 0) < $3)
                AND EXISTS (SELECT 1 FROM bifrost_allocation.generation AS g
                            WHERE g.tenant = fq.tenant AND g.scope = fq.scope AND g.generation = fq.generation)
                AND EXISTS (SELECT 1 FROM bifrost_allocation.intent AS i
                            WHERE i.tenant = fq.tenant AND i.invocation_id = fq.invocation_id AND i.work_id IS NULL)
        ), fallback AS (
            SELECT p.tenant, p.dispatch_key AS lane_key, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.invocation_id
            FROM bifrost_allocation.workflow_pending AS p
            LEFT JOIN activity ON activity.tenant = p.tenant AND activity.lane_key = p.dispatch_key
            WHERE NOT EXISTS (SELECT 1 FROM fast)
                AND p.pool = $1 AND p.dispatch_stripe = -1
                AND p.dispatch_deadline > clock_timestamp()
                AND NOT EXISTS (SELECT 1 FROM activity AS busy WHERE busy.tenant = p.tenant AND busy.tenant_active >= $2)
                AND ($3 = 0 OR coalesce(activity.key_active, 0) < $3)
                AND EXISTS (SELECT 1 FROM bifrost_allocation.generation AS g
                            WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                AND EXISTS (SELECT 1 FROM bifrost_allocation.intent AS i
                            WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
            ORDER BY p.dispatch_rank, p.position
            LIMIT 1
        )
        SELECT tenant, lane_key, scope, generation, invocation_id FROM fast
        UNION ALL
        SELECT tenant, lane_key, scope, generation, invocation_id FROM fallback
        LIMIT 1
        """;

    private const string SelectRotatedExactWorkflowSql = $"""
        WITH activity AS MATERIALIZED (
            SELECT tenant, lane_key, sum(cnt) AS key_active,
                   sum(sum(cnt)) OVER (PARTITION BY tenant) AS tenant_active
            FROM (
                SELECT tenant, coalesce(fairness_key, '') AS lane_key, count(*) AS cnt
                FROM bifrost_allocation.open_work
                WHERE pool = $1 AND {HoldsTenantPlace}
                GROUP BY tenant, coalesce(fairness_key, '')
                UNION ALL
                SELECT pta.tenant, ''::text AS lane_key, pta.active_count::bigint AS cnt
                FROM bifrost_allocation.pool_tenant_active AS pta
                WHERE pta.pool = $1 AND pta.active_count > 0
            ) AS act
            GROUP BY tenant, lane_key
        ), turn_fast AS MATERIALIZED (
            SELECT t.tenant, t.key AS lane_key, h.deadline, h.scope, h.generation, h.invocation_id
            FROM bifrost_allocation.workflow_key_turn AS t
            CROSS JOIN LATERAL (
                SELECT p.position, p.dispatch_deadline AS deadline, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.invocation_id
                FROM bifrost_allocation.workflow_pending AS p
                WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = t.key AND p.dispatch_stripe >= 0
                ORDER BY p.position
                LIMIT 1
            ) AS h
            LEFT JOIN activity ON activity.tenant = t.tenant AND activity.lane_key = t.key
            WHERE t.pool = $1
                AND NOT EXISTS (SELECT 1 FROM activity AS busy WHERE busy.tenant = t.tenant AND busy.tenant_active >= $2)
                AND (NOT $4 OR coalesce(activity.key_active, 0) < $3)
            ORDER BY CASE WHEN $5 IS NULL OR t.tenant > $5 THEN 0 ELSE 1 END,
                     t.tenant,
                     CASE WHEN $4 THEN greatest(h.position, t.last_turn) ELSE 0 END
            LIMIT 1
        ), fast AS MATERIALIZED (
            SELECT c.tenant, tf.lane_key, c.scope, c.generation, c.invocation_id
            FROM turn_fast AS tf
            CROSS JOIN LATERAL (
                SELECT p.tenant, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.invocation_id, p.dispatch_deadline AS deadline
                FROM bifrost_allocation.workflow_pending AS p
                WHERE p.pool = $1 AND p.tenant = tf.tenant AND p.dispatch_key = tf.lane_key AND p.dispatch_stripe = 0
                ORDER BY p.dispatch_rank, p.position
                LIMIT 1
            ) AS c
            WHERE (NOT $4 OR (tf.deadline > clock_timestamp()
                    AND EXISTS (SELECT 1 FROM bifrost_allocation.generation AS g
                                WHERE g.tenant = tf.tenant AND g.scope = tf.scope AND g.generation = tf.generation)
                    AND EXISTS (SELECT 1 FROM bifrost_allocation.intent AS i
                                WHERE i.tenant = tf.tenant AND i.invocation_id = tf.invocation_id AND i.work_id IS NULL)))
                AND c.deadline > clock_timestamp()
                AND EXISTS (SELECT 1 FROM bifrost_allocation.generation AS g
                            WHERE g.tenant = c.tenant AND g.scope = c.scope AND g.generation = c.generation)
                AND EXISTS (SELECT 1 FROM bifrost_allocation.intent AS i
                            WHERE i.tenant = c.tenant AND i.invocation_id = c.invocation_id AND i.work_id IS NULL)
        ), fallback AS (
            SELECT c.tenant, te.lane_key, c.scope, c.generation, c.invocation_id
            FROM (
                SELECT t.tenant, t.key AS lane_key
                FROM bifrost_allocation.workflow_key_turn AS t
                CROSS JOIN LATERAL (
                    SELECT p.position
                    FROM bifrost_allocation.workflow_pending AS p
                    WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = t.key AND p.dispatch_stripe >= 0
                        AND p.dispatch_deadline > clock_timestamp()
                        AND EXISTS (SELECT 1 FROM bifrost_allocation.generation AS g
                                    WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                        AND EXISTS (SELECT 1 FROM bifrost_allocation.intent AS i
                                    WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                    ORDER BY p.position
                    LIMIT 1
                ) AS h
                LEFT JOIN activity ON activity.tenant = t.tenant AND activity.lane_key = t.key
                WHERE EXISTS (SELECT 1 FROM turn_fast) AND NOT EXISTS (SELECT 1 FROM fast)
                    AND t.pool = $1
                    AND NOT EXISTS (SELECT 1 FROM activity AS busy WHERE busy.tenant = t.tenant AND busy.tenant_active >= $2)
                    AND (NOT $4 OR coalesce(activity.key_active, 0) < $3)
                ORDER BY CASE WHEN $5 IS NULL OR t.tenant > $5 THEN 0 ELSE 1 END,
                         t.tenant,
                         CASE WHEN $4 THEN greatest(h.position, t.last_turn) ELSE 0 END
                LIMIT 1
            ) AS te
            CROSS JOIN LATERAL (
                SELECT p.tenant, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.invocation_id
                FROM bifrost_allocation.workflow_pending AS p
                WHERE p.pool = $1 AND p.tenant = te.tenant AND p.dispatch_key = te.lane_key AND p.dispatch_stripe = 0
                    AND p.dispatch_deadline > clock_timestamp()
                    AND EXISTS (SELECT 1 FROM bifrost_allocation.generation AS g
                                WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                    AND EXISTS (SELECT 1 FROM bifrost_allocation.intent AS i
                                WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                ORDER BY p.dispatch_rank, p.position
                LIMIT 1
            ) AS c
        )
        SELECT tenant, lane_key, scope, generation, invocation_id FROM fast
        UNION ALL
        SELECT tenant, lane_key, scope, generation, invocation_id FROM fallback
        LIMIT 1
        """;

    private const string SelectRotatedRelaxedWorkflowSql = $"""
        WITH activity AS MATERIALIZED (
            SELECT tenant, lane_key, sum(cnt) AS key_active,
                   sum(sum(cnt)) OVER (PARTITION BY tenant) AS tenant_active
            FROM (
                SELECT tenant, coalesce(fairness_key, '') AS lane_key, count(*) AS cnt
                FROM bifrost_allocation.open_work
                WHERE pool = $1 AND {HoldsTenantPlace}
                GROUP BY tenant, coalesce(fairness_key, '')
                UNION ALL
                SELECT pta.tenant, ''::text AS lane_key, pta.active_count::bigint AS cnt
                FROM bifrost_allocation.pool_tenant_active AS pta
                WHERE pta.pool = $1 AND pta.active_count > 0
                UNION ALL
                SELECT psk.tenant, coalesce(NULLIF(psk.key, ''), '') AS lane_key, psk.active_count::bigint AS cnt
                FROM bifrost_allocation.pool_shard_key AS psk
                WHERE psk.pool = $1 AND psk.active_count > 0
                UNION ALL
                SELECT i.tenant, coalesce(i.fairness_key, '') AS lane_key, count(*) AS cnt
                FROM bifrost_allocation.shard_held_work AS sw
                JOIN bifrost_allocation.intent AS i ON i.tenant = sw.tenant AND i.invocation_id = sw.invocation_id
                WHERE sw.pool = $1 AND i.outcome_kind IS NULL AND i.dispatch_shard IS NOT NULL
                    AND i.supervisor_retry_at IS NOT NULL AND i.supervisor_retry_at <= clock_timestamp()
                GROUP BY i.tenant, coalesce(i.fairness_key, '')
            ) AS act
            GROUP BY tenant, lane_key
        ), turn_fast AS MATERIALIZED (
            SELECT t.tenant, t.key AS lane_key, h.deadline, h.scope, h.generation, h.invocation_id
            FROM bifrost_allocation.workflow_key_turn AS t
            CROSS JOIN LATERAL (
                SELECT p.position, p.dispatch_deadline AS deadline, p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.invocation_id
                FROM bifrost_allocation.workflow_pending AS p
                WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = t.key AND p.dispatch_stripe >= 0
                ORDER BY p.position
                LIMIT 1
            ) AS h
            LEFT JOIN activity ON activity.tenant = t.tenant AND activity.lane_key = t.key
            WHERE t.pool = $1
                AND NOT EXISTS (SELECT 1 FROM activity AS busy WHERE busy.tenant = t.tenant AND busy.tenant_active >= $2)
                AND (NOT $4 OR coalesce(activity.key_active, 0) < $3)
            ORDER BY CASE WHEN $5 IS NULL OR t.tenant > $5 THEN 0 ELSE 1 END,
                     t.tenant,
                     CASE WHEN $4 THEN greatest(h.position, t.last_turn) ELSE 0 END
            LIMIT 1
        ), fast AS MATERIALIZED (
            SELECT tf.tenant, tf.lane_key, c.scope, c.generation, c.invocation_id
            FROM turn_fast AS tf
            CROSS JOIN LATERAL (
                (SELECT s.scope, s.generation, s.invocation_id, s.deadline
                 FROM (
                     (SELECT p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.invocation_id, p.dispatch_deadline AS deadline, p.dispatch_rank AS rank, p.position
                      FROM bifrost_allocation.workflow_pending AS p
                      WHERE p.pool = $1 AND p.tenant = tf.tenant AND p.dispatch_key = tf.lane_key AND p.dispatch_stripe = $6 AND p.dispatch_stripe >= 0
                      ORDER BY p.dispatch_rank, p.position
                      LIMIT 1)
                     UNION ALL
                     (SELECT p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.invocation_id, p.dispatch_deadline AS deadline, p.dispatch_rank AS rank, p.position
                      FROM bifrost_allocation.workflow_pending AS p
                      WHERE $7 <> $6 AND p.pool = $1 AND p.tenant = tf.tenant AND p.dispatch_key = tf.lane_key AND p.dispatch_stripe = $7 AND p.dispatch_stripe >= 0
                      ORDER BY p.dispatch_rank, p.position
                      LIMIT 1)
                 ) AS s
                 ORDER BY s.rank, s.position
                 LIMIT 1)
                UNION ALL
                (SELECT p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.invocation_id, p.dispatch_deadline AS deadline
                 FROM bifrost_allocation.workflow_pending AS p
                 WHERE p.pool = $1 AND p.tenant = tf.tenant AND p.dispatch_key = tf.lane_key AND p.dispatch_stripe >= $8 AND p.dispatch_stripe >= 0
                 ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                 LIMIT 1)
                UNION ALL
                (SELECT p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.invocation_id, p.dispatch_deadline AS deadline
                 FROM bifrost_allocation.workflow_pending AS p
                 WHERE $8 > 0 AND p.pool = $1 AND p.tenant = tf.tenant AND p.dispatch_key = tf.lane_key AND p.dispatch_stripe >= 0 AND p.dispatch_stripe < $8
                 ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                 LIMIT 1)
                LIMIT 1
            ) AS c
            WHERE (NOT $4 OR (tf.deadline > clock_timestamp()
                    AND EXISTS (SELECT 1 FROM bifrost_allocation.generation AS g
                                WHERE g.tenant = tf.tenant AND g.scope = tf.scope AND g.generation = tf.generation)
                    AND EXISTS (SELECT 1 FROM bifrost_allocation.intent AS i
                                WHERE i.tenant = tf.tenant AND i.invocation_id = tf.invocation_id AND i.work_id IS NULL)))
                AND c.deadline > clock_timestamp()
                AND EXISTS (SELECT 1 FROM bifrost_allocation.generation AS g
                            WHERE g.tenant = tf.tenant AND g.scope = c.scope AND g.generation = c.generation)
                AND EXISTS (SELECT 1 FROM bifrost_allocation.intent AS i
                            WHERE i.tenant = tf.tenant AND i.invocation_id = c.invocation_id AND i.work_id IS NULL)
        ), fallback AS (
            SELECT te.tenant, te.lane_key, c.scope, c.generation, c.invocation_id
            FROM (
                SELECT t.tenant, t.key AS lane_key
                FROM bifrost_allocation.workflow_key_turn AS t
                CROSS JOIN LATERAL (
                    SELECT p.position
                    FROM bifrost_allocation.workflow_pending AS p
                    WHERE p.pool = t.pool AND p.tenant = t.tenant AND p.dispatch_key = t.key AND p.dispatch_stripe >= 0
                        AND p.dispatch_deadline > clock_timestamp()
                        AND EXISTS (SELECT 1 FROM bifrost_allocation.generation AS g
                                     WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                        AND EXISTS (SELECT 1 FROM bifrost_allocation.intent AS i
                                     WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                    ORDER BY p.position
                    LIMIT 1
                ) AS h
                LEFT JOIN activity ON activity.tenant = t.tenant AND activity.lane_key = t.key
                WHERE EXISTS (SELECT 1 FROM turn_fast) AND NOT EXISTS (SELECT 1 FROM fast)
                    AND t.pool = $1
                    AND NOT EXISTS (SELECT 1 FROM activity AS busy WHERE busy.tenant = t.tenant AND busy.tenant_active >= $2)
                    AND (NOT $4 OR coalesce(activity.key_active, 0) < $3)
                ORDER BY CASE WHEN $5 IS NULL OR t.tenant > $5 THEN 0 ELSE 1 END,
                         t.tenant,
                         CASE WHEN $4 THEN greatest(h.position, t.last_turn) ELSE 0 END
                LIMIT 1
            ) AS te
            CROSS JOIN LATERAL (
                (SELECT s.scope, s.generation, s.invocation_id
                 FROM (
                     (SELECT p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.invocation_id, p.dispatch_rank AS rank, p.position
                      FROM bifrost_allocation.workflow_pending AS p
                      WHERE p.pool = $1 AND p.tenant = te.tenant AND p.dispatch_key = te.lane_key AND p.dispatch_stripe = $6 AND p.dispatch_stripe >= 0
                          AND p.dispatch_deadline > clock_timestamp()
                          AND EXISTS (SELECT 1 FROM bifrost_allocation.generation AS g
                                      WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                          AND EXISTS (SELECT 1 FROM bifrost_allocation.intent AS i
                                      WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                      ORDER BY p.dispatch_rank, p.position
                      LIMIT 1)
                     UNION ALL
                     (SELECT p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.invocation_id, p.dispatch_rank AS rank, p.position
                      FROM bifrost_allocation.workflow_pending AS p
                      WHERE $7 <> $6 AND p.pool = $1 AND p.tenant = te.tenant AND p.dispatch_key = te.lane_key AND p.dispatch_stripe = $7 AND p.dispatch_stripe >= 0
                          AND p.dispatch_deadline > clock_timestamp()
                          AND EXISTS (SELECT 1 FROM bifrost_allocation.generation AS g
                                      WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                          AND EXISTS (SELECT 1 FROM bifrost_allocation.intent AS i
                                      WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                      ORDER BY p.dispatch_rank, p.position
                      LIMIT 1)
                 ) AS s
                 ORDER BY s.rank, s.position
                 LIMIT 1)
                UNION ALL
                (SELECT p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.invocation_id
                 FROM bifrost_allocation.workflow_pending AS p
                 WHERE p.pool = $1 AND p.tenant = te.tenant AND p.dispatch_key = te.lane_key AND p.dispatch_stripe >= $8 AND p.dispatch_stripe >= 0
                     AND p.dispatch_deadline > clock_timestamp()
                     AND EXISTS (SELECT 1 FROM bifrost_allocation.generation AS g
                                 WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                     AND EXISTS (SELECT 1 FROM bifrost_allocation.intent AS i
                                 WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                 ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                 LIMIT 1)
                UNION ALL
                (SELECT p.dispatch_scope AS scope, p.dispatch_generation AS generation, p.invocation_id
                 FROM bifrost_allocation.workflow_pending AS p
                 WHERE $8 > 0 AND p.pool = $1 AND p.tenant = te.tenant AND p.dispatch_key = te.lane_key AND p.dispatch_stripe >= 0 AND p.dispatch_stripe < $8
                     AND p.dispatch_deadline > clock_timestamp()
                     AND EXISTS (SELECT 1 FROM bifrost_allocation.generation AS g
                                 WHERE g.tenant = p.tenant AND g.scope = p.dispatch_scope AND g.generation = p.dispatch_generation)
                     AND EXISTS (SELECT 1 FROM bifrost_allocation.intent AS i
                                 WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)
                 ORDER BY p.dispatch_stripe, p.dispatch_rank, p.position
                 LIMIT 1)
                LIMIT 1
            ) AS c
        )
        SELECT tenant, lane_key, scope, generation, invocation_id FROM fast
        UNION ALL
        SELECT tenant, lane_key, scope, generation, invocation_id FROM fallback
        LIMIT 1
        """;

    private const string CloseScheduledPendingSql = """
        DELETE FROM bifrost_allocation.workflow_pending AS p
        USING bifrost_allocation.intent AS i, unnest($1::text[], $2::text[], $3::bigint[], $4::uuid[], $5::text[])
            AS occurrence(tenant, scope, generation, invocation, operation)
        WHERE p.tenant = i.tenant AND p.invocation_id = i.invocation_id
            AND i.tenant = occurrence.tenant AND i.scope = occurrence.scope AND i.generation = occurrence.generation
            AND i.invocation_id = occurrence.invocation AND i.operation_key = occurrence.operation
        """;

    private const string DeleteWorkflowPendingSql =
        "DELETE FROM bifrost_allocation.workflow_pending WHERE tenant = $1 AND invocation_id = $2 RETURNING position";

    private const string RotateWorkflowKeyTurnSql = """
        UPDATE bifrost_allocation.workflow_key_turn
        SET last_turn = nextval(pg_get_serial_sequence('bifrost_allocation.workflow_pending', 'position'))
        WHERE pool = $1 AND tenant = $2 AND key = $3
        """;

    private const string AdvanceWorkflowPoolSql =
        "UPDATE bifrost_allocation.pool SET last_workflow_tenant = $2, last_workflow_position = $3 WHERE pool = $1";

    /// <summary>Counts the exact pending reservations used by workflow admission for the trusted tenant and physical pool.</summary>
    public async Task<long> ReadTenantPendingAsync(NpgsqlTransaction transaction, string pool, string tenant,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        await using var query = ReadCommand(transaction, ReadTenantPendingSql);
        AddTextParam(query, pool);
        AddTextParam(query, tenant);
        return (long)(await query.ExecuteScalarAsync(cancellationToken))!;
    }

    internal NpgsqlBatchCommand CreateTenantPendingBatchCommand(NpgsqlTransaction transaction, string pool, string tenant)
    {
        _ = this;
        ArgumentNullException.ThrowIfNull(transaction);
        if (transaction.Connection is null)
        {
            throw new InvalidOperationException("The transaction must be active.");
        }

        if (transaction.IsolationLevel is not (System.Data.IsolationLevel.ReadCommitted or System.Data.IsolationLevel.RepeatableRead))
        {
            throw new InvalidOperationException("Allocation reads require a read-committed or repeatable-read transaction.");
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenant);
        var query = new NpgsqlBatchCommand(ReadTenantPendingSql);
        AddTextParam(query, pool);
        AddTextParam(query, tenant);
        return query;
    }

    internal async Task<int> ReadBoundedPoolPendingAsync(
        NpgsqlTransaction transaction, string pool, int limit, CancellationToken cancellationToken)
    {
        await using var query = ReadCommand(transaction, ReadBoundedPoolPendingSql);
        AddTextParam(query, pool);
        AddIntParam(query, limit);
        return (await query.ExecuteScalarAsync(cancellationToken)) is int count
            ? count
            : throw new InvalidOperationException("Expected integer pending count.");
    }

    /// <summary>Records an immutable dispatch intent and reserves a bounded pending workflow slot in its physical pool.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="request">The immutable allocation request.</param>
    /// <param name="pending">Pending backlog bounds for the pool and tenant.</param>
    /// <param name="priority">Integer priority within a turn when virtual priority is not configured.</param>
    /// <param name="limits">Configured pool limits and dispatch policy.</param>
    /// <param name="cancellationToken">Cancellation for the reservation.</param>
    /// <returns>Whether the intent and pending reservation were recorded, duplicated, conflicted, superseded or overloaded.</returns>
    public Task<IntentStatus> RecordWorkflowIntentAsync(
        NpgsqlTransaction transaction, AllocationRequest request, WorkflowPendingLimits pending, int priority,
        AllocationLimits limits, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(request);
        return this.RecordWorkflowIntentCoreAsync(transaction, request, pending, priority, limits, cancellationToken, adoptExisting: false);
    }

    internal Task<IntentStatus> RecordWorkflowIntentAsync(
        NpgsqlTransaction transaction, AllocationRequest request, WorkflowPendingLimits pending, int priority,
        AllocationLimits limits, CancellationToken cancellationToken, bool adoptExisting, bool sharePool = false) =>
        this.RecordWorkflowIntentCoreAsync(transaction, request, pending, priority, limits, cancellationToken, adoptExisting, sharePool);

    /// <summary>
    /// Configures the pool row of a workflow pool, as the first reservation of the allocator does, with no intent: the
    /// pending limits, the relaxed topology, the ordering identity and the fairness limits. A pool that already has this
    /// configuration does not change. A pool with another configuration, or with direct work that must drain first,
    /// throws, as a reservation does. The embedded kernel calls it at start for a pool that needs a carrier, so the kernel
    /// functions that check the pool configuration find it (DR-8).
    /// </summary>
    /// <param name="transaction">The transaction.</param>
    /// <param name="pool">The pool.</param>
    /// <param name="pending">The pending limits of the pool.</param>
    /// <param name="limits">The limits and dispatch policy of the pool.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that completes when the pool row has the configuration.</returns>
    internal async Task ConfigureWorkflowPoolAsync(
        NpgsqlTransaction transaction, string pool, WorkflowPendingLimits pending, AllocationLimits limits, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentException.ThrowIfNullOrEmpty(pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pending.Pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pending.PerTenant);
        var topology = limits.RelaxedPriority?.Bind();
        var fairness = limits.FairnessKey;
        int relaxedVersion = topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion;
        int sizingInput = topology?.SizingInput ?? 0;
        bool explicitSizing = topology?.ExplicitSizing ?? false;
        int stripeCount = topology?.StripeCount ?? 0;
        if (limits.ContinuationBurst != 0) ValidateLimits(limits);
        string orderingIdentity = limits.OrderingIdentity;
        var (poolRowExists, alreadyConfigured) = await VerifyWorkflowPoolAsync(
            transaction, LockAndVerifyWorkflowPoolSql, pool, pending,
            relaxedVersion, sizingInput, explicitSizing, stripeCount, orderingIdentity, fairness, cancellationToken);
        if (alreadyConfigured)
        {
            return;
        }

        var configuration = new AllocationRequest(string.Empty, string.Empty, 1, Guid.Empty, pool, string.Empty, string.Empty, DateTimeOffset.MaxValue)
        {
            FairnessKey = fairness is null ? null : string.Empty,
        };
        if (!poolRowExists)
        {
            await this.LockPoolAsync(transaction, configuration, cancellationToken);
        }

        await CheckFairnessPolicyAsync(transaction, configuration, fairness, cancellationToken);
        await using (var configure = Command(transaction, ConfigureWorkflowPoolSql))
        {
            AddTextParam(configure, pool);
            AddIntParam(configure, pending.Pool);
            AddIntParam(configure, pending.PerTenant);
            AddIntParam(configure, relaxedVersion);
            AddIntParam(configure, sizingInput);
            AddBoolParam(configure, explicitSizing);
            AddIntParam(configure, stripeCount);
            AddTextParam(configure, orderingIdentity);
            if (await configure.ExecuteNonQueryAsync(cancellationToken) != 1)
            {
                throw new InvalidOperationException("The workflow pool has different pending limits or topology, or needs to drain direct work first.");
            }
        }

        await CheckWorkflowTopologyAsync(transaction, pool, topology, orderingIdentity, cancellationToken);
    }

    private async Task<IntentStatus> RecordWorkflowIntentCoreAsync(
        NpgsqlTransaction transaction, AllocationRequest request, WorkflowPendingLimits pending, int priority,
        AllocationLimits limits, CancellationToken cancellationToken, bool adoptExisting, bool sharePool = false)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pending.Pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pending.PerTenant);
        pending.ClassWatermarks?.Validate();
        pending.TenantClassWatermarks?.Validate();

        if (observer is null && !adoptExisting && sharePool)
        {
            var fastStatus = await TryRecordConfiguredBatchWorkflowIntentFastAsync(
                transaction,
                request,
                pending,
                priority,
                limits,
                cancellationToken);
            if (fastStatus is { } resolvedFastStatus)
            {
                return resolvedFastStatus;
            }
        }

        const string savepoint = "bifrost_workflow_pending";
        await transaction.SaveAsync(savepoint, cancellationToken);
        var recorded = await this.RecordIntentAsync(transaction, request, cancellationToken);
        if (recorded != IntentStatus.Recorded && !(adoptExisting && recorded == IntentStatus.Duplicate))
        {
            await transaction.ReleaseAsync(savepoint, cancellationToken);
            return recorded;
        }

        if (adoptExisting)
        {
            await using var closed = Command(transaction, CheckAdoptedClosedSql);
            AddTimestampParam(closed, request.Deadline);
            AddTextParam(closed, request.Tenant);
            AddGuidParam(closed, request.InvocationId);
            if (await closed.ExecuteScalarAsync(cancellationToken) is true)
            {
                await transaction.ReleaseAsync(savepoint, cancellationToken);
                return recorded;
            }
        }

        var topology = limits.RelaxedPriority?.Bind();
        var fairness = limits.FairnessKey;
        var rank = limits.VirtualPriority;
        ValidateFairnessPolicyInputs(request, fairness);

        int relaxedVersion = topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion;
        int sizingInput = topology?.SizingInput ?? 0;
        bool explicitSizing = topology?.ExplicitSizing ?? false;
        int stripeCount = topology?.StripeCount ?? 0;
        if (limits.ContinuationBurst != 0) ValidateLimits(limits);
        string orderingIdentity = limits.OrderingIdentity;
        var (poolRowExists, alreadyConfigured) = await VerifyWorkflowPoolAsync(
            transaction, sharePool ? ShareAndVerifyWorkflowPoolSql : LockAndVerifyWorkflowPoolSql, request.Pool, pending,
            relaxedVersion, sizingInput, explicitSizing, stripeCount, orderingIdentity, fairness, cancellationToken);
        if (sharePool && !alreadyConfigured)
        {
            (poolRowExists, alreadyConfigured) = await VerifyWorkflowPoolAsync(
                transaction, LockAndVerifyWorkflowPoolSql, request.Pool, pending,
                relaxedVersion, sizingInput, explicitSizing, stripeCount, orderingIdentity, fairness, cancellationToken);
        }

        if (!alreadyConfigured)
        {
            if (!poolRowExists)
            {
                await this.LockPoolAsync(transaction, request, cancellationToken);
            }

            await CheckFairnessPolicyAsync(transaction, request, fairness, cancellationToken);
            await using (var configure = Command(transaction, ConfigureWorkflowPoolSql))
            {
                AddTextParam(configure, request.Pool);
                AddIntParam(configure, pending.Pool);
                AddIntParam(configure, pending.PerTenant);
                AddIntParam(configure, relaxedVersion);
                AddIntParam(configure, sizingInput);
                AddBoolParam(configure, explicitSizing);
                AddIntParam(configure, stripeCount);
                AddTextParam(configure, orderingIdentity);
                if (await configure.ExecuteNonQueryAsync(cancellationToken) != 1)
                {
                    throw new InvalidOperationException("The workflow pool has different pending limits or topology, or needs to drain direct work first.");
                }
            }

            await CheckWorkflowTopologyAsync(transaction, request.Pool, topology, orderingIdentity, cancellationToken);
        }

        if (recorded != IntentStatus.Recorded)
        {
            await using var find = Command(transaction, ExistsWorkflowPendingSql);
            AddTextParam(find, request.Tenant);
            AddGuidParam(find, request.InvocationId);
            if (await find.ExecuteScalarAsync(cancellationToken) is true)
            {
                await transaction.ReleaseAsync(savepoint, cancellationToken);
                return recorded;
            }
        }

        string laneKey = request.FairnessKey ?? string.Empty;
        int initialStripe = ComputeInitialStripe(limits, stripeCount);
        await using var reserve = Command(transaction, ReserveWorkflowPendingSql);
        AddTextParam(reserve, request.Tenant);
        AddGuidParam(reserve, request.InvocationId);
        AddTextParam(reserve, request.Pool);
        AddIntParam(reserve, priority);
        AddIntParam(reserve, pending.PoolCeiling(request.WorkClass));
        AddIntParam(reserve, pending.TenantCeiling(request.WorkClass));
        AddFairnessKey(reserve, request.FairnessKey);
        AddIntParam(reserve, fairness?.Pending ?? 0);
        AddBoolParam(reserve, rank is not null);
        AddLongParam(reserve, rank?.Offset(request.WorkClass) ?? 0L);
        AddTextParam(reserve, laneKey);
        AddIntParam(reserve, initialStripe);
        AddTextParam(reserve, request.Scope);
        AddLongParam(reserve, request.Generation);
        AddTimestampParam(reserve, request.Deadline);
        AddBoolParam(reserve, limits.Capacity is not null);
        if (await reserve.ExecuteNonQueryAsync(cancellationToken) != 1)
        {
            await transaction.RollbackAsync(savepoint, cancellationToken);
            await transaction.ReleaseAsync(savepoint, cancellationToken);
            return IntentStatus.PendingOverloaded;
        }

        if (request.IsContinuation && limits.ContinuationBurst > 0)
        {
            await using var mark = Command(transaction, """
                UPDATE bifrost_allocation.intent SET is_continuation = true
                WHERE tenant=$1 AND invocation_id=$2 AND work_id IS NULL
                """, request.Tenant, request.InvocationId);
            if (await mark.ExecuteNonQueryAsync(cancellationToken) != 1)
                throw new InvalidOperationException("Missing pending continuation.");
        }

        await transaction.ReleaseAsync(savepoint, cancellationToken);
        await this.ObserveWriteAsync(ExecutionTransaction.Request, request.InvocationId,
            "pending-reservation", cancellationToken);
        return recorded;
    }

    internal static int ComputeInitialStripe(AllocationLimits limits, int stripeCount)
    {
        if (limits.FirstInFirstOut)
        {
            return -10002;
        }

        if (limits.VirtualPriority?.PoolWide == true)
        {
            return -10001;
        }

        return stripeCount > 1 ? -stripeCount : 0;
    }

    private static async Task<(bool Exists, bool Configured)> VerifyWorkflowPoolAsync(
        NpgsqlTransaction transaction, string sql, string pool, WorkflowPendingLimits pending, int relaxedVersion, int sizingInput,
        bool explicitSizing, int stripeCount, string orderingIdentity, DurableFairnessLimits? fairness, CancellationToken cancellationToken)
    {
        await using var lockVerify = Command(transaction, sql);
        AddTextParam(lockVerify, pool);
        AddIntParam(lockVerify, pending.Pool);
        AddIntParam(lockVerify, pending.PerTenant);
        AddIntParam(lockVerify, relaxedVersion);
        AddIntParam(lockVerify, sizingInput);
        AddBoolParam(lockVerify, explicitSizing);
        AddIntParam(lockVerify, stripeCount);
        AddTextParam(lockVerify, orderingIdentity);
        AddIntParam(lockVerify, fairness?.Pending ?? 0);
        AddIntParam(lockVerify, fairness?.Concurrency ?? 0);
        await using var reader = await lockVerify.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (false, false);
        }

        return (true, PgRowReader.Over(reader).BooleanOrNull(0) == true);
    }

    // An idle poll can beat the first admission. Distinguish an absent pool from an incompatible one in the same snapshot.
    private static async Task<bool> PrecheckPoolFullAsync(
        NpgsqlTransaction transaction, string pool, RelaxedDispatchTopology? topology, string orderingIdentity,
        DurableFairnessLimits? fairness, int poolCeiling, bool skipMissingPool, CancellationToken cancellationToken)
    {
        await using var check = Command(transaction, PrecheckPoolFullSql);
        AddTextParam(check, pool);
        AddIntParam(check, topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion);
        AddIntParam(check, topology?.SizingInput ?? 0);
        AddBoolParam(check, topology?.ExplicitSizing ?? false);
        AddIntParam(check, topology?.StripeCount ?? 0);
        AddTextParam(check, orderingIdentity);
        AddIntParam(check, fairness?.Pending ?? 0);
        AddIntParam(check, fairness?.Concurrency ?? 0);
        AddIntParam(check, poolCeiling);
        AddBoolParam(check, skipMissingPool);
        return await check.ExecuteScalarAsync(cancellationToken) is bool full
            ? full
            : throw new InvalidOperationException("The physical pool is configured with a different priority topology.");
    }

    private static async Task<PoolRotationCursor> CheckWorkflowTopologyAsync(
        NpgsqlTransaction transaction, string pool, RelaxedDispatchTopology? topology, string orderingIdentity,
        CancellationToken cancellationToken) =>
        await ReadWorkflowTopologyAsync(transaction, pool, topology, orderingIdentity, cancellationToken, lockPool: false)
        ?? throw new InvalidOperationException("The physical pool is configured with a different priority topology.");

    private static async Task<PoolRotationCursor?> ReadWorkflowTopologyAsync(
        NpgsqlTransaction transaction, string pool, RelaxedDispatchTopology? topology, string orderingIdentity,
        CancellationToken cancellationToken, bool lockPool, DurableFairnessLimits? fairness = null, bool skipBusyPool = false)
    {
        var sql = SelectWorkflowTopologySql(lockPool, skipBusyPool);
        await using var check = Command(transaction, sql);
        AddTextParam(check, pool);
        AddIntParam(check, topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion);
        AddIntParam(check, topology?.SizingInput ?? 0);
        AddBoolParam(check, topology?.ExplicitSizing ?? false);
        AddIntParam(check, topology?.StripeCount ?? 0);
        AddTextParam(check, orderingIdentity);
        if (lockPool)
        {
            AddIntParam(check, fairness?.Pending ?? 0);
            AddIntParam(check, fairness?.Concurrency ?? 0);
        }

        await using var reader = await check.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var row = PgRowReader.Over(reader);
        return new(row.StringOrNull(0), row.Int64(1));
    }

    private static string SelectWorkflowTopologySql(bool lockPool, bool skipBusyPool)
    {
        if (!lockPool)
        {
            return CheckWorkflowTopologyUnlockedSql;
        }

        return skipBusyPool ? CheckWorkflowTopologyLockedSql + " SKIP LOCKED" : CheckWorkflowTopologyLockedSql;
    }

    internal static async ValueTask<bool> MatchesPendingRequestAsync(
        NpgsqlTransaction transaction, AllocationRequest request, CancellationToken cancellationToken) =>
        await FindIntentAsync(transaction, request, Fingerprint(request), cancellationToken)
            is { Matches: true, Pruned: false, Receipt: null };

    // The owner authorizes the selected visit and
    // supplies its external admission cutoff, or returns null to defer it (e.g. a scheduled claim).
    // The owner must commit its workflow link and grant in this transaction.
    internal Task<(DispatchAddress? Address, AdmissionResult Result)> GrantNextWorkflowAsync(
        NpgsqlTransaction transaction, string pool, AllocationLimits limits,
        Func<DispatchAddress, CancellationToken, ValueTask<DateTimeOffset?>> authorize, CancellationToken cancellationToken)
        => this.GrantAuthorizedWorkflowCoreAsync(transaction, pool, limits, includeFacts: false, (limits, authorize),
            static async (state, address, _, ct) => await state.authorize(address, ct) is { } cutoff
                ? new WorkflowGrantAuthorization(state.limits, cutoff) : null, cancellationToken, null);

    internal Task<(DispatchAddress? Address, AdmissionResult Result)> GrantAuthorizedWorkflowAsync(
        NpgsqlTransaction transaction, string pool, AllocationLimits limits,
        Func<DispatchAddress, CancellationToken, ValueTask<WorkflowGrantAuthorization?>> authorize, CancellationToken cancellationToken,
        int? poolCeiling = null) =>
        this.GrantAuthorizedWorkflowCoreAsync(transaction, pool, limits, includeFacts: false, authorize,
            static (check, address, _, ct) => check(address, ct), cancellationToken, poolCeiling);

    internal Task<(DispatchAddress? Address, AdmissionResult Result)> GrantAuthorizedWorkflowAsync<TState>(
        NpgsqlTransaction transaction, string pool, AllocationLimits limits, TState state,
        Func<TState, DispatchAddress, CancellationToken, ValueTask<WorkflowGrantAuthorization?>> authorize,
        CancellationToken cancellationToken, int? poolCeiling = null) =>
        this.GrantAuthorizedWorkflowCoreAsync(transaction, pool, limits, includeFacts: false, (state, authorize),
            static (call, address, _, ct) => call.authorize(call.state, address, ct), cancellationToken, poolCeiling);

    internal Task<(DispatchAddress? Address, AdmissionResult Result)> GrantAuthorizedWorkflowAsync(
        NpgsqlTransaction transaction, string pool, AllocationLimits limits,
        Func<DispatchAddress, PendingIntentFacts, CancellationToken, ValueTask<WorkflowGrantAuthorization?>> authorize,
        CancellationToken cancellationToken, int? poolCeiling = null) =>
        this.GrantAuthorizedWorkflowCoreAsync(transaction, pool, limits, includeFacts: true, authorize,
            static (check, address, facts, ct) => check(address, facts, ct), cancellationToken, poolCeiling);

    internal Task<(DispatchAddress? Address, AdmissionResult Result)> GrantAuthorizedWorkflowAsync<TState>(
        NpgsqlTransaction transaction, string pool, AllocationLimits limits, TState state,
        Func<TState, DispatchAddress, PendingIntentFacts, CancellationToken, ValueTask<WorkflowGrantAuthorization?>> authorize,
        CancellationToken cancellationToken, int? poolCeiling = null) =>
        this.GrantAuthorizedWorkflowCoreAsync(transaction, pool, limits, includeFacts: true, state, authorize,
            cancellationToken, poolCeiling);

    // Named admissions lock generation before pool. Never wait for a generation while holding
    // the pool, and never grant a runner-up when the winning generation is busy.
    // Routes can share ordering while retaining their own caps and receipt retention.
    private async Task<(DispatchAddress? Address, AdmissionResult Result)> GrantAuthorizedWorkflowCoreAsync<TState>(
        NpgsqlTransaction transaction, string pool, AllocationLimits limits,
        bool includeFacts, TState state,
        Func<TState, DispatchAddress, PendingIntentFacts, CancellationToken, ValueTask<WorkflowGrantAuthorization?>> authorize,
        CancellationToken cancellationToken,
        int? poolCeiling, Action<long>? captureRank = null, bool skipBusyPool = false)
    {
        ValidateLimits(limits);
        var topology = limits.RelaxedPriority?.Bind();
        int ceiling = Math.Max(limits.Pool, poolCeiling ?? limits.Pool);
        if (await PrecheckPoolFullAsync(transaction, pool, topology, limits.OrderingIdentity, limits.FairnessKey, ceiling, skipBusyPool, cancellationToken))
        {
            return (null, new(AdmissionStatus.Full));
        }

        if (await ReadWorkflowTopologyAsync(transaction, pool, topology, limits.OrderingIdentity,
            cancellationToken, lockPool: true, limits.FairnessKey, skipBusyPool) is not { } cursor)
        {
            if (skipBusyPool) return (null, new(AdmissionStatus.Full));
            throw new InvalidOperationException("The physical pool is configured with a different priority topology.");
        }

        var winner = await SelectNextWorkflowAsync(transaction, pool, limits, topology, cursor, cancellationToken);
        if (winner is null)
        {
            return (null, new(AdmissionStatus.Full));
        }

        await using var fence = Command(transaction, includeFacts ? FenceSelectedWinnerSql : FenceSelectedWinnerMinimalSql);
        AddTextParam(fence, winner.Tenant);
        AddTextParam(fence, winner.Scope);
        AddLongParam(fence, winner.Generation);
        AddGuidParam(fence, winner.InvocationId);
        AddTextParam(fence, pool);
        DateTimeOffset deadline;
        string? key;
        PendingIntentFacts facts = default;
        await using (var row = await fence.ExecuteReaderAsync(cancellationToken))
        {
            if (!await row.ReadAsync(cancellationToken))
            {
                return (null, new(AdmissionStatus.Full));
            }

            var r = PgRowReader.Over(row);
            deadline = AsUtc(row.GetDateTime(0));
            key = r.StringOrNull(1);
            captureRank?.Invoke(r.Int64(2));
            if (includeFacts)
            {
                string intentPool = r.String(2);
                string operationKey = r.String(3);
                byte[] requestFingerprint = new byte[SHA256.HashSizeInBytes];
                _ = row.GetBytes(4, 0, requestFingerprint, 0, SHA256.HashSizeInBytes);
                DateTimeOffset? firstGrantAfter = r.IsNull(5)
                    ? null
                    : AsUtc(row.GetDateTime(5));
                bool pendingEligible = r.Boolean(6);
                facts = new PendingIntentFacts(
                    winner.Tenant,
                    winner.InvocationId,
                    winner.Scope,
                    winner.Generation,
                    intentPool,
                    operationKey,
                    requestFingerprint,
                    deadline,
                    key,
                    firstGrantAfter,
                    pendingEligible);
            }
        }

        var authorization = await authorize(state, winner, facts, cancellationToken);
        if (authorization is not { } owner)
        {
            return (winner, new(AdmissionStatus.Full));
        }

        if (owner.Limits != limits)
        {
            ValidateLimits(owner.Limits);
            if (owner.Limits.OrderingIdentity != limits.OrderingIdentity || owner.Limits.RelaxedPriority != limits.RelaxedPriority ||
                owner.Limits.FairnessKey != limits.FairnessKey)
            {
                return (winner, new(AdmissionStatus.Full));
            }

            if (owner.Limits.PerTenant != limits.PerTenant &&
                await SelectNextWorkflowAsync(transaction, pool, owner.Limits, topology, cursor, cancellationToken) != winner)
            {
                return (winner, new(AdmissionStatus.Full));
            }
        }

        var target = new GrantTarget(winner.Tenant, winner.InvocationId, pool, key, deadline, owner.Cutoff);
        var result = await this.GrantUnderLocksAsync(transaction, target, owner.Limits,
            AdmissionTurn.SelectedWorkflow, allowNewAllocation: true, topology, cursor, cancellationToken);
        return (winner, result);
    }

    // All dispatchers under the pool lock use the same samples until an admission advances the cursor.
    // A key starts at its oldest reservation and moves behind waiting keys after a grant. Exact ranking
    // selects the best row. Relaxed ranking probes the two sampled stripe heads of the winning turn and
    // wraps cyclically on miss. FIFO and pool-wide priority retain their global order.
    private static Task<DispatchAddress?> SelectNextWorkflowAsync(
        NpgsqlTransaction transaction, string pool, AllocationLimits limits, RelaxedDispatchTopology? topology,
        PoolRotationCursor cursor, CancellationToken cancellationToken, GrantTarget? expected = null)
    {
        if (limits.Capacity is not null) return SelectCapacityAsync(transaction, pool, limits, cursor, cancellationToken);
        if (limits.FirstInFirstOut || limits.VirtualPriority?.PoolWide == true)
        {
            return SelectGlobalWorkflowAsync(transaction, pool, limits, cancellationToken, expected);
        }

        if (topology is { StripeCount: > 1 })
        {
            return SelectRotatedRelaxedWorkflowAsync(transaction, pool, limits, topology, cursor, cancellationToken, expected);
        }

        return SelectRotatedExactWorkflowAsync(transaction, pool, limits, cursor, cancellationToken, expected);
    }

    private static async Task<DispatchAddress?> SelectGlobalWorkflowAsync(
        NpgsqlTransaction transaction, string pool, AllocationLimits limits, CancellationToken cancellationToken,
        GrantTarget? expected)
    {
        await using var select = Command(
            transaction,
            limits.FirstInFirstOut ? SelectGlobalFifoWorkflowSql : SelectGlobalRankWorkflowSql);
        AddTextParam(select, pool);
        AddIntParam(select, limits.PerTenant);
        AddIntParam(select, limits.FairnessKey?.Concurrency ?? 0);
        return await ReadSelectedAddressAsync(select, rotateKeys: false, expected, cancellationToken);
    }

    private static async Task<DispatchAddress?> SelectRotatedExactWorkflowAsync(
        NpgsqlTransaction transaction, string pool, AllocationLimits limits, PoolRotationCursor cursor,
        CancellationToken cancellationToken, GrantTarget? expected)
    {
        bool rotateKeys = limits.RotatesFairnessKeys;
        await using var select = Command(transaction, SelectRotatedExactWorkflowSql);
        AddTextParam(select, pool);
        AddIntParam(select, limits.PerTenant);
        AddIntParam(select, limits.FairnessKey?.Concurrency ?? 0);
        AddBoolParam(select, rotateKeys);
        AddFairnessKey(select, cursor.LastTenant);
        return await ReadSelectedAddressAsync(select, rotateKeys, expected, cancellationToken);
    }

    private static async Task<DispatchAddress?> SelectRotatedRelaxedWorkflowAsync(
        NpgsqlTransaction transaction, string pool, AllocationLimits limits, RelaxedDispatchTopology topology,
        PoolRotationCursor cursor, CancellationToken cancellationToken, GrantTarget? expected)
    {
        bool rotateKeys = limits.RotatesFairnessKeys;
        var draw = new Random(unchecked((int)(cursor.LastPosition ^ (cursor.LastPosition >> 32))));
        int firstStripe = draw.Next(topology.StripeCount);
        int secondStripe = draw.Next(topology.StripeCount);
        int origin = draw.Next(topology.StripeCount);
        await using var select = Command(transaction, SelectRotatedRelaxedWorkflowSql);
        AddTextParam(select, pool);
        AddIntParam(select, limits.PerTenant);
        AddIntParam(select, limits.FairnessKey?.Concurrency ?? 0);
        AddBoolParam(select, rotateKeys);
        AddFairnessKey(select, cursor.LastTenant);
        AddIntParam(select, firstStripe);
        AddIntParam(select, secondStripe);
        AddIntParam(select, origin);
        return await ReadSelectedAddressAsync(select, rotateKeys, expected, cancellationToken);
    }

    private static async Task<DispatchAddress?> ReadSelectedAddressAsync(
        NpgsqlCommand select, bool rotateKeys, GrantTarget? expected, CancellationToken cancellationToken)
    {
        await using var selected = await select.ExecuteReaderAsync(cancellationToken);
        if (!await selected.ReadAsync(cancellationToken))
        {
            return null;
        }

        string tenant = selected.GetString(0);
        string laneKey = selected.GetString(1);
        if (expected is { } named && (tenant != named.Tenant || (rotateKeys && laneKey != named.FairnessKey)))
        {
            return null;
        }

        return new(tenant, selected.GetString(2), selected.GetInt64(3), selected.GetGuid(4));
    }

    internal async Task CloseWorkflowPendingAsync(
        NpgsqlTransaction transaction, AllocationRequest request, CancellationToken cancellationToken)
    {
        await this.LockPoolAsync(transaction, request, cancellationToken);
        await ReleaseWorkflowPendingAsync(transaction, new GrantTarget(request), null, cancellationToken);
    }

    // The caller holds the occurrence locks, so a late delivery cannot reserve these rows again.
    internal static async Task CloseScheduledPendingAsync(NpgsqlTransaction transaction,
        IReadOnlyList<ScheduledPendingIdentity> scheduled, CancellationToken cancellationToken)
    {
        int count = scheduled.Count;
        if (count == 0)
        {
            return;
        }

        using var tenants = PooledUnnestColumn<string>.Rent(count);
        using var scopes = PooledUnnestColumn<string>.Rent(count);
        using var generations = PooledUnnestColumn<long>.Rent(count);
        using var invocations = PooledUnnestColumn<Guid>.Rent(count);
        using var operations = PooledUnnestColumn<string>.Rent(count);
        for (int i = 0; i < count; i++)
        {
            var item = scheduled[i];
            tenants[i] = item.Tenant;
            scopes[i] = item.Scope;
            generations[i] = item.Generation;
            invocations[i] = item.InvocationId;
            operations[i] = item.OperationKey;
        }

        await using var close = Command(transaction, CloseScheduledPendingSql);
        PgParamBuilder.For(close.Parameters)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Text, scopes)
            .Array(NpgsqlDbType.Bigint, generations)
            .Array(NpgsqlDbType.Uuid, invocations)
            .Array(NpgsqlDbType.Text, operations);
        await close.ExecuteNonQueryAsync(cancellationToken);
    }

    // New and returning keys take their turn numbers from the reservation sequence.
    private static async Task ReleaseWorkflowPendingAsync(
        NpgsqlTransaction transaction, GrantTarget request, AllocationLimits? granted, CancellationToken cancellationToken)
    {
        await using var delete = Command(transaction, DeleteWorkflowPendingSql);
        AddTextParam(delete, request.Tenant);
        AddGuidParam(delete, request.InvocationId);
        var position = await delete.ExecuteScalarAsync(cancellationToken);
        if (granted is not { } limits || position is not long admittedPosition)
        {
            return;
        }

        if (limits.RotatesFairnessKeys && request.FairnessKey is { } key)
        {
            await using var rotate = Command(transaction, RotateWorkflowKeyTurnSql);
            AddTextParam(rotate, request.Pool);
            AddTextParam(rotate, request.Tenant);
            AddTextParam(rotate, key);
            await rotate.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var advance = Command(transaction, AdvanceWorkflowPoolSql);
        AddTextParam(advance, request.Pool);
        AddTextParam(advance, request.Tenant);
        AddLongParam(advance, admittedPosition);
        await advance.ExecuteNonQueryAsync(cancellationToken);
    }
}
