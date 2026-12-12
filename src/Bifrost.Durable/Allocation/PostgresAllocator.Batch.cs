using System.Buffers;
using System.Data;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

using Npgsql;
using NpgsqlTypes;

using Bifrost.Execution;

namespace Bifrost.Durable.Allocation;

/// <summary>An admitted workflow allocation and its optional initial worker lease.</summary>
/// <param name="Tenant">Authorized tenant that owns the work.</param>
/// <param name="InvocationId">Visit that owns the allocation.</param>
/// <param name="WorkId">Allocated work identifier.</param>
/// <param name="AdmittedAt">Database admission timestamp.</param>
/// <param name="Lease">Initial worker lease when claimed together with admission.</param>
/// <param name="Rank">persisted dispatch rank used by relaxed priority queues.</param>
public sealed record AllocatedWorkGrant(
    string Tenant,
    Guid InvocationId,
    Guid WorkId,
    DateTimeOffset AdmittedAt,
    AllocationLease? Lease = null,
    long Rank = 0)
{
    internal (Guid WorkId, Guid LeaseId)? ActiveLeaseOverride { get; set; }

    internal object? DirectSingleSlotRunToken { get; set; }

    internal bool CompletedInline { get; set; }

    /// <summary>Gets or sets a value indicating whether the lease is on the workflow run row and a slot row holds the pool place.</summary>
    internal bool KernelLease { get; set; }
}

/// <summary>One leased work outcome submitted in a completion or handoff batch.</summary>
/// <param name="Tenant">Authorized tenant that owns the work.</param>
/// <param name="WorkId">Allocated work identifier.</param>
/// <param name="LeaseId">Active worker lease fence token.</param>
/// <param name="Outcome">Terminal worker disposition.</param>
public readonly record struct AllocationCompletionItem(
    string Tenant,
    Guid WorkId,
    Guid LeaseId,
    AllocationOutcome Outcome);

/// <summary>A newly applied outcome recorded by a batch completion or handoff.</summary>
/// <param name="Tenant">Authorized tenant that owns the work.</param>
/// <param name="WorkId">Allocated work identifier.</param>
/// <param name="Revision">Committed outcome revision.</param>
/// <param name="RecordedAt">Database timestamp of the outcome.</param>
public sealed record AppliedOutcomeItem(
    string Tenant,
    Guid WorkId,
    long Revision,
    DateTimeOffset RecordedAt);

/// <summary>Outcomes applied and replacement workflow allocations granted in one atomic handoff.</summary>
/// <param name="Completed">Lease completions newly applied by the batch.</param>
/// <param name="Granted">Replacement workflow allocations admitted in the same commit.</param>
public sealed record AllocationHandoffResult(
    IReadOnlyList<AppliedOutcomeItem> Completed,
    IReadOnlyList<AllocatedWorkGrant> Granted);

public sealed partial class PostgresAllocator
{
    internal const string GrantBatchSql = """
        SELECT tenant, invocation_id, work_id, admitted_at, lease_id, payload, lease_expires_at
        FROM bifrost_allocation.grant_workflow_batch($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
        """;

    internal const string TryClaimBatchFifoUnnestSql = """
        WITH pool_ok AS MATERIALIZED (
            SELECT p.pool,
                   greatest(0, $11::integer - (p.active_count + (
                       SELECT count(*)::int FROM (
                           SELECT 1 FROM bifrost_allocation.open_work AS oi
                           WHERE oi.pool = $1::text
                           LIMIT $11::integer
                       ) AS po
                   ))) AS room
            FROM bifrost_allocation.pool AS p
            WHERE p.pool = $1::text
              AND p.workflow_capacity = $9::integer
              AND p.workflow_tenant_capacity = $10::integer
              AND COALESCE(p.virtual_policy, '') = 'fifo:1'
              AND p.relaxed_version = 0
              AND coalesce(p.fairness_pending, 0) = 0
              AND coalesce(p.fairness_concurrency, 0) = 0
              AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $1::text)
            FOR NO KEY UPDATE OF p
        ),
        timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        ),
        candidates AS (
            SELECT u.ord, u.tenant, u.scope, u.generation, u.invocation_id, u.op_key, u.fingerprint, u.payload,
                   u.deadline, u.work_id, u.lease_id,
                   row_number() OVER (ORDER BY u.ord) AS pool_rank,
                   row_number() OVER (PARTITION BY u.tenant ORDER BY u.ord) AS tenant_rank
            FROM unnest($2::int[], $3::text[], $4::text[], $5::bigint[], $6::uuid[], $7::text[], $8::bytea[],
                        $12::text[], $13::timestamptz[], $14::uuid[], $15::uuid[])
                AS u(ord, tenant, scope, generation, invocation_id, op_key, fingerprint, payload, deadline, work_id, lease_id)
        ),
        tenant_open AS MATERIALIZED (
            SELECT dt.tenant,
                   CASE WHEN $17::integer >= $11::integer THEN 0 ELSE (
                       coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta WHERE pta.pool = $1::text AND pta.tenant = dt.tenant), 0)
                       + (SELECT count(*)::int FROM (
                           SELECT 1 FROM bifrost_allocation.open_work AS ti
                           WHERE ti.pool = $1::text AND ti.tenant = dt.tenant
                             AND (ti.supervisor_retry_at IS NULL OR ti.supervisor_retry_at <= clock_timestamp())
                           LIMIT $17::integer) AS trows)
                   ) END AS open_cnt
            FROM (SELECT DISTINCT tenant FROM candidates) AS dt
        ),
        gen_ok AS MATERIALIZED (
            SELECT g.tenant, g.scope, g.generation
            FROM bifrost_allocation.generation AS g
            JOIN (SELECT DISTINCT tenant, scope FROM candidates) AS dg
              ON g.tenant = dg.tenant AND g.scope = dg.scope
            ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
            FOR SHARE OF g
        ),
        inserted AS (
            INSERT INTO bifrost_allocation.intent (
                tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                deadline, work_id, admitted_at, lease_id, lease_expires_at, ever_leased, fast_claim, fast_lease_id)
            SELECT c.tenant, c.invocation_id, c.scope, c.generation, $1::text, c.op_key, c.fingerprint, c.payload,
                   c.deadline, c.work_id, t.now, c.lease_id, t.now + $16::interval, TRUE, TRUE, c.lease_id
            FROM candidates AS c
            CROSS JOIN pool_ok AS po
            CROSS JOIN timing AS t
            JOIN tenant_open AS tob ON tob.tenant = c.tenant
            JOIN gen_ok AS g ON g.tenant = c.tenant AND g.scope = c.scope AND g.generation = c.generation
            WHERE po.room >= c.pool_rank
              AND tob.open_cnt + c.tenant_rank <= $17::integer
              AND t.now < c.deadline
            ON CONFLICT DO NOTHING
            RETURNING tenant, invocation_id, admitted_at
        )
        SELECT c.ord, ins.admitted_at
        FROM candidates AS c
        JOIN inserted AS ins ON ins.tenant = c.tenant AND ins.invocation_id = c.invocation_id
        ORDER BY c.ord
        """;

    internal const string CompleteBatchFifoSucceededUnnestSql = """
        /* complete_workflow_batch */
        WITH timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        ),
        input AS (
            SELECT u.ord, u.tenant, u.work_id, u.lease_id, u.res
            FROM unnest($1::int[], $2::text[], $3::uuid[], $4::uuid[], $5::text[])
                AS u(ord, tenant, work_id, lease_id, res)
        ),
        upd AS MATERIALIZED (
            UPDATE bifrost_allocation.intent AS i
            SET external_recheck_at = NULL,
                outcome_kind = 1,
                revision = i.revision + 1,
                lease_id = NULL,
                lease_expires_at = NULL,
                completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN timing.now ELSE i.completed_at END,
                result_reference = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN NULLIF(inp.res, '') ELSE i.result_reference END,
                outcome_reason = NULL
            FROM input AS inp, timing
            WHERE i.tenant = inp.tenant
              AND i.work_id = inp.work_id
              AND i.lease_id = inp.lease_id
              AND i.outcome_kind IS NULL
              AND i.lease_expires_at > timing.now
              AND EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = i.tenant
                    AND g.scope = i.scope
                    AND g.generation = i.generation)
            RETURNING inp.ord, i.tenant, i.work_id, i.revision, i.fast_claim, i.fast_lease_id, inp.res, inp.lease_id AS req_lease_id, timing.now
        ),
        written AS (
            INSERT INTO bifrost_allocation.outcome
                (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
            SELECT tenant, work_id, revision, 1, NULLIF(res, ''), NULL, req_lease_id, now
            FROM upd
            WHERE NOT (fast_claim AND fast_lease_id IS NOT NULL AND revision = 1)
        )
        SELECT ord FROM upd
        """;

    internal const string CompleteAndClaimBatchFifoUnnestSql = """
        WITH timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        ),
        comp_input AS (
            SELECT u.ord, u.tenant, u.work_id, u.lease_id, u.res
            FROM unnest($18::int[], $19::text[], $20::uuid[], $21::uuid[], $22::text[])
                AS u(ord, tenant, work_id, lease_id, res)
        ),
        comp_upd AS MATERIALIZED (
            UPDATE bifrost_allocation.intent AS i
            SET external_recheck_at = NULL,
                outcome_kind = 1,
                revision = i.revision + 1,
                lease_id = NULL,
                lease_expires_at = NULL,
                completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN timing.now ELSE i.completed_at END,
                result_reference = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN NULLIF(inp.res, '') ELSE i.result_reference END,
                outcome_reason = NULL
            FROM comp_input AS inp, timing
            WHERE i.tenant = inp.tenant
              AND i.work_id = inp.work_id
              AND i.lease_id = inp.lease_id
              AND i.outcome_kind IS NULL
              AND i.lease_expires_at > timing.now
              AND EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = i.tenant
                    AND g.scope = i.scope
                    AND g.generation = i.generation)
            RETURNING inp.ord, i.tenant, i.work_id, i.revision, i.fast_claim, i.fast_lease_id, inp.res, inp.lease_id AS req_lease_id, timing.now
        ),
        comp_written AS (
            INSERT INTO bifrost_allocation.outcome
                (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
            SELECT tenant, work_id, revision, 1, NULLIF(res, ''), NULL, req_lease_id, now
            FROM comp_upd
            WHERE NOT (fast_claim AND fast_lease_id IS NOT NULL AND revision = 1)
        ),
        pool_ok AS MATERIALIZED (
            SELECT p.pool,
                   greatest(0, $11::integer - greatest(0, p.active_count + (
                       SELECT count(*)::int FROM (
                           SELECT 1 FROM bifrost_allocation.open_work AS oi
                           WHERE oi.pool = $1::text
                           LIMIT ($11::integer + 128)
                       ) AS po
                   ) - (SELECT count(*)::int FROM comp_upd))) AS room
            FROM bifrost_allocation.pool AS p
            WHERE p.pool = $1::text
              AND p.workflow_capacity = $9::integer
              AND p.workflow_tenant_capacity = $10::integer
              AND COALESCE(p.virtual_policy, '') = 'fifo:1'
              AND p.relaxed_version = 0
              AND coalesce(p.fairness_pending, 0) = 0
              AND coalesce(p.fairness_concurrency, 0) = 0
              AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $1::text)
            FOR NO KEY UPDATE OF p
        ),
        candidates AS (
            SELECT u.ord, u.tenant, u.scope, u.generation, u.invocation_id, u.op_key, u.fingerprint, u.payload,
                   u.deadline, u.work_id, u.lease_id,
                   row_number() OVER (ORDER BY u.ord) AS pool_rank,
                   row_number() OVER (PARTITION BY u.tenant ORDER BY u.ord) AS tenant_rank
            FROM unnest($2::int[], $3::text[], $4::text[], $5::bigint[], $6::uuid[], $7::text[], $8::bytea[],
                        $12::text[], $13::timestamptz[], $14::uuid[], $15::uuid[])
                AS u(ord, tenant, scope, generation, invocation_id, op_key, fingerprint, payload, deadline, work_id, lease_id)
        ),
        tenant_open AS MATERIALIZED (
            SELECT dt.tenant,
                   CASE WHEN $17::integer >= $11::integer THEN 0 ELSE greatest(0, coalesce((
                       SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta
                       WHERE pta.pool = $1::text AND pta.tenant = dt.tenant
                   ), 0) + (
                       SELECT count(*)::int FROM (
                           SELECT 1 FROM bifrost_allocation.open_work AS ti
                           WHERE ti.pool = $1::text AND ti.tenant = dt.tenant
                             AND (ti.supervisor_retry_at IS NULL OR ti.supervisor_retry_at <= clock_timestamp())
                           LIMIT ($17::integer + 128)) AS trows
                   ) - (SELECT count(*)::int FROM comp_upd AS cu WHERE cu.tenant = dt.tenant)) END AS open_cnt
            FROM (SELECT DISTINCT tenant FROM candidates) AS dt
        ),
        gen_ok AS MATERIALIZED (
            SELECT g.tenant, g.scope, g.generation
            FROM bifrost_allocation.generation AS g
            JOIN (SELECT DISTINCT tenant, scope FROM candidates) AS dg
              ON g.tenant = dg.tenant AND g.scope = dg.scope
            ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
            FOR SHARE OF g
        ),
        inserted AS (
            INSERT INTO bifrost_allocation.intent (
                tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                deadline, work_id, admitted_at, lease_id, lease_expires_at, ever_leased, fast_claim, fast_lease_id)
            SELECT c.tenant, c.invocation_id, c.scope, c.generation, $1::text, c.op_key, c.fingerprint, c.payload,
                   c.deadline, c.work_id, t.now, c.lease_id, t.now + $16::interval, TRUE, TRUE, c.lease_id
            FROM candidates AS c
            CROSS JOIN pool_ok AS po
            CROSS JOIN timing AS t
            JOIN tenant_open AS tob ON tob.tenant = c.tenant
            JOIN gen_ok AS g ON g.tenant = c.tenant AND g.scope = c.scope AND g.generation = c.generation
            WHERE po.room >= c.pool_rank
              AND tob.open_cnt + c.tenant_rank <= $17::integer
              AND t.now < c.deadline
            ON CONFLICT DO NOTHING
            RETURNING tenant, invocation_id, admitted_at
        )
        SELECT TRUE AS is_complete, cu.ord, cu.now AS ts
        FROM comp_upd AS cu
        UNION ALL
        SELECT FALSE AS is_complete, c.ord, ins.admitted_at AS ts
        FROM candidates AS c
        JOIN inserted AS ins ON ins.tenant = c.tenant AND ins.invocation_id = c.invocation_id
        """;

    internal const string LockWakeFifoSql = """
        /* grant_workflow_batch */
        WITH timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        ),
        pool_lock AS MATERIALIZED (
            SELECT p.pool,
                   greatest(0, least($2::integer, $3::integer - (p.active_count + (
                       SELECT count(*)::integer FROM (
                           SELECT 1 FROM bifrost_allocation.open_work AS oi
                           WHERE oi.pool = p.pool
                           LIMIT $3
                       ) AS open_rows
                   )))) AS room
            FROM bifrost_allocation.pool AS p
            WHERE p.pool = $1
              AND coalesce(p.virtual_policy, '') = 'fifo:1'
              AND p.relaxed_version = 0
              AND coalesce(p.fairness_pending, 0) = 0
              AND coalesce(p.fairness_concurrency, 0) = 0
            FOR NO KEY UPDATE OF p
        ),
        cand AS MATERIALIZED (
            SELECT wp.tenant, wp.invocation_id, wp.position, wp.dispatch_scope AS scope, wp.dispatch_generation AS generation, i.payload, t.now AS admitted
            FROM bifrost_allocation.workflow_pending AS wp
            JOIN pool_lock AS pl
              ON pl.pool = $1
            CROSS JOIN timing AS t
            JOIN bifrost_allocation.intent AS i
              ON i.tenant = wp.tenant AND i.invocation_id = wp.invocation_id
            WHERE wp.pool = $1
              AND wp.dispatch_stripe = -2
              AND pl.room > 0
              AND wp.dispatch_deadline > t.now
              AND i.admitted_at IS NULL
              AND i.deadline > t.now
              AND (i.first_grant_after IS NULL OR i.first_grant_after <= t.now)
              AND i.external_recheck_at IS NULL
              AND EXISTS (
                  SELECT 1 FROM bifrost_allocation.generation AS g0
                  WHERE g0.tenant = i.tenant AND g0.scope = i.scope AND g0.generation = wp.dispatch_generation)
            ORDER BY wp.position
            LIMIT $2
        ),
        locked_gen AS MATERIALIZED (
            SELECT g.tenant, g.scope, g.generation
            FROM (SELECT DISTINCT c.tenant, c.scope, c.generation FROM cand AS c) AS dg
            JOIN bifrost_allocation.generation AS g
              ON g.tenant = dg.tenant AND g.scope = dg.scope AND g.generation = dg.generation
            ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
            FOR SHARE OF g SKIP LOCKED
        ),
        locked AS MATERIALIZED (
            SELECT c.tenant, c.invocation_id, c.position, c.payload, c.admitted
            FROM cand AS c
            JOIN locked_gen AS lg
              ON lg.tenant = c.tenant AND lg.scope = c.scope AND lg.generation = c.generation
            ORDER BY c.position
        )
        SELECT numbered.tenant,
               numbered.invocation_id,
               bifrost_allocation.work_uuid_v7(numbered.admitted, numbered.ord) AS work_id,
               numbered.admitted AS admitted_at,
               bifrost_allocation.work_uuid_v7(numbered.admitted, 4096 + numbered.ord) AS lease_id,
               numbered.payload,
               numbered.admitted + $4::interval AS lease_expires_at
        FROM (
            SELECT l.tenant, l.invocation_id, l.payload, l.admitted,
                   row_number() OVER (ORDER BY l.position) AS ord
            FROM locked AS l
        ) AS numbered
        CROSS JOIN pool_lock AS pl
        WHERE numbered.ord <= pl.room
        ORDER BY numbered.ord
        """;

    internal const string FinalizeWakeFifoSucceededSql = """
        /* complete_workflow_batch */
        WITH timing AS (SELECT clock_timestamp() AS now),
        retired AS (
            DELETE FROM bifrost_allocation.workflow_pending AS wp
            USING unnest($1::text[], $2::uuid[]) AS u(tn, inv)
            WHERE wp.tenant = u.tn AND wp.invocation_id = u.inv
        ),
        upd AS (
            UPDATE bifrost_allocation.intent AS i
            SET work_id = u.wid,
                admitted_at = u.adm,
                fast_claim = true,
                fast_lease_id = u.lid,
                foreign_leased = true,
                external_recheck_at = NULL,
                outcome_kind = 1,
                revision = 1,
                completed_at = timing.now,
                result_reference = NULLIF(u.res, ''),
                outcome_reason = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                receipt_replay_until = CASE WHEN $7::interval > interval '0' THEN u.adm + $7::interval END
            FROM unnest($1::text[], $2::uuid[], $3::uuid[], $4::uuid[], $5::timestamptz[], $6::text[])
                AS u(tn, inv, wid, lid, adm, res), timing
            WHERE i.tenant = u.tn AND i.invocation_id = u.inv AND i.work_id IS NULL
            RETURNING i.tenant, i.work_id, i.revision, timing.now AS recorded_at
        )
        SELECT tenant, work_id, revision, recorded_at
        FROM upd
        """;

    internal const string FinalizeWakeFifoLeaseSql = """
        WITH retired AS (
            DELETE FROM bifrost_allocation.workflow_pending AS wp
            USING unnest($1::text[], $2::uuid[]) AS u(tn, inv)
            WHERE wp.tenant = u.tn AND wp.invocation_id = u.inv
        )
        UPDATE bifrost_allocation.intent AS i
        SET work_id = u.wid,
            admitted_at = u.adm,
            ever_leased = true,
            foreign_leased = true,
            fast_claim = true,
            fast_lease_id = u.lid,
            external_recheck_at = NULL,
            lease_id = u.lid,
            lease_expires_at = u.exp,
            receipt_replay_until = CASE WHEN $7::interval > interval '0' THEN u.adm + $7::interval END
        FROM unnest($1::text[], $2::uuid[], $3::uuid[], $4::uuid[], $5::timestamptz[], $6::timestamptz[])
            AS u(tn, inv, wid, lid, adm, exp)
        WHERE i.tenant = u.tn AND i.invocation_id = u.inv AND i.work_id IS NULL
        """;

    internal const string CompleteBatchSql = """
        SELECT tenant, work_id, revision, recorded_at
        FROM bifrost_allocation.complete_workflow_batch($1, $2, $3, $4, $5, $6)
        """;

    internal const string CompleteInlineClaimSql = """
        /* complete_workflow_batch */
        WITH timing AS (SELECT clock_timestamp() AS now),
        upd AS MATERIALIZED (
            UPDATE bifrost_allocation.intent AS i
            SET external_recheck_at = NULL,
                outcome_kind = u.kd,
                revision = i.revision + 1,
                lease_id = NULL,
                lease_expires_at = NULL,
                completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN timing.now ELSE i.completed_at END,
                result_reference = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN NULLIF(u.res, '') ELSE i.result_reference END,
                outcome_reason = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN NULLIF(u.rsn, '') ELSE i.outcome_reason END
            FROM unnest($1::text[], $2::uuid[], $3::uuid[], $4::smallint[], $5::text[], $6::text[])
                AS u(tn, wid, lid, kd, res, rsn),
            timing
            WHERE i.tenant = u.tn
              AND i.work_id = u.wid
              AND i.lease_id = u.lid
              AND i.outcome_kind IS NULL
              AND i.lease_expires_at > clock_timestamp()
              AND EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = i.tenant
                    AND g.scope = i.scope
                    AND g.generation = i.generation)
            RETURNING i.tenant, i.work_id, i.revision, u.kd, NULLIF(u.res, '') AS res, NULLIF(u.rsn, '') AS rsn, u.lid, timing.now, i.fast_claim, i.fast_lease_id
        ),
        written AS (
            INSERT INTO bifrost_allocation.outcome
                (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
            SELECT tenant, work_id, revision, kd, res, rsn, lid, now
            FROM upd
            WHERE NOT (fast_claim AND fast_lease_id IS NOT NULL AND revision = 1)
        )
        SELECT tenant, work_id, revision, now AS recorded_at
        FROM upd
        """;

    internal const string HandoffBatchSql = """
        SELECT finished, tenant, invocation_id, work_id, revision, timestamp_utc, lease_id, payload, lease_expires_at
        FROM bifrost_allocation.handoff_workflow_batch(
            $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22)
        """;

    /// <summary>Applies <c>Fifo</c> completions and claims their replacements in position order.</summary>
    /// <remarks>Store migration 36 holds the statement and pins it to a cached generic plan.</remarks>
    internal const string HandoffFastFifoSql = """
        /* handoff_workflow_batch */
        WITH timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        ),
        pool_lock AS MATERIALIZED (
            SELECT p.pool, p.active_count
            FROM bifrost_allocation.pool AS p
            WHERE p.pool = $7
              AND coalesce(p.virtual_policy, '') = 'fifo:1'
              AND p.relaxed_version = 0
              AND coalesce(p.fairness_pending, 0) = 0
              AND coalesce(p.fairness_concurrency, 0) = 0
            FOR NO KEY UPDATE OF p
        ),
        comp_prior AS MATERIALIZED (
            SELECT i.ctid AS intent_tid,
                   i.tenant,
                   i.work_id,
                   i.fast_claim,
                   i.fast_lease_id,
                   u.kd AS kind,
                   NULLIF(u.res, '') AS result_ref,
                   NULLIF(u.rsn, '') AS reason,
                   u.lid AS lease_id
            FROM (
                SELECT DISTINCT ON (a.tn, a.wid)
                    a.tn, a.wid, a.lid, a.kd, a.res, a.rsn
                FROM unnest($1::text[], $2::uuid[], $3::uuid[], $4::smallint[], $5::text[], $6::text[])
                    WITH ORDINALITY AS a(tn, wid, lid, kd, res, rsn, ord)
                WHERE a.lid <> '00000000-0000-0000-0000-000000000000'::uuid
                  AND a.kd IN (1, 2, 4)
                  AND (a.kd = 1) = (NULLIF(a.res, '') IS NOT NULL)
                ORDER BY a.tn, a.wid, a.ord
            ) AS u
            CROSS JOIN timing AS t
            JOIN bifrost_allocation.intent AS i
              ON i.tenant = u.tn AND i.work_id = u.wid
            WHERE i.pool = $7
              AND i.outcome_kind IS NULL
              AND i.lease_id = u.lid
              AND i.lease_expires_at > t.now
              AND EXISTS (
                  SELECT 1 FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation)
            ORDER BY i.tenant, i.work_id
        ),
        grant_room AS MATERIALIZED (
            SELECT CASE
                WHEN (SELECT count(*) FROM comp_prior) = 0 THEN 0
                ELSE greatest(
                    0,
                    least(
                        CASE WHEN $9::boolean
                            THEN least($8::integer, (SELECT count(*)::integer FROM comp_prior))
                            ELSE $8::integer END,
                        $10::integer - greatest(
                            0,
                            coalesce((SELECT pl.active_count FROM pool_lock AS pl), 0)
                            + (SELECT count(*)::integer FROM (
                                SELECT 1 FROM bifrost_allocation.open_work AS oi
                                WHERE oi.pool = $7
                                LIMIT ($10::integer + 128)
                            ) AS open_rows) - (SELECT count(*)::integer FROM comp_prior))))
            END::integer AS room
        ),
        grant_cand AS MATERIALIZED (
            SELECT wp.ctid AS pending_tid,
                   i.ctid AS intent_tid,
                   wp.tenant,
                   wp.dispatch_scope AS scope,
                   wp.dispatch_generation AS generation,
                   wp.invocation_id,
                   wp.position
            FROM bifrost_allocation.workflow_pending AS wp
            JOIN pool_lock AS pl
              ON pl.pool = $7
            CROSS JOIN timing AS t
            CROSS JOIN grant_room AS gr
            JOIN bifrost_allocation.intent AS i
              ON i.tenant = wp.tenant AND i.invocation_id = wp.invocation_id
            WHERE wp.pool = $7
              AND wp.dispatch_stripe = -2
              AND gr.room > 0
              AND wp.dispatch_deadline > t.now
              AND i.admitted_at IS NULL
              AND i.deadline > t.now
              AND (i.first_grant_after IS NULL OR i.first_grant_after <= t.now)
              AND i.external_recheck_at IS NULL
              AND EXISTS (
                  SELECT 1 FROM bifrost_allocation.generation AS g0
                  WHERE g0.tenant = i.tenant AND g0.scope = i.scope AND g0.generation = wp.dispatch_generation)
            ORDER BY wp.position
            LIMIT $8
        ),
        grant_locked_gen AS MATERIALIZED (
            SELECT g.tenant, g.scope, g.generation
            FROM (SELECT DISTINCT gc.tenant, gc.scope, gc.generation FROM grant_cand AS gc) AS dg
            JOIN bifrost_allocation.generation AS g
              ON g.tenant = dg.tenant AND g.scope = dg.scope AND g.generation = dg.generation
            ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
            FOR SHARE OF g SKIP LOCKED
        ),
        grant_locked AS MATERIALIZED (
            SELECT gc.pending_tid,
                   gc.intent_tid,
                   gc.tenant,
                   gc.invocation_id,
                   gc.position
            FROM grant_cand AS gc
            JOIN grant_locked_gen AS lg
              ON lg.tenant = gc.tenant AND lg.scope = gc.scope AND lg.generation = gc.generation
            ORDER BY gc.position
        ),
        grant_numbered AS MATERIALIZED (
            SELECT n.pending_tid,
                   n.intent_tid,
                   n.tenant,
                   n.invocation_id,
                   n.ord,
                   bifrost_allocation.work_uuid_v7(t.now, n.ord) AS wid,
                   gen_random_uuid() AS lid
            FROM (
                SELECT gl.pending_tid,
                       gl.intent_tid,
                       gl.tenant,
                       gl.invocation_id,
                       row_number() OVER (ORDER BY gl.position)::integer AS ord
                FROM grant_locked AS gl
            ) AS n
            CROSS JOIN timing AS t
            CROSS JOIN grant_room AS gr
            WHERE n.ord <= gr.room
        ),
        delta AS MATERIALIZED (
            SELECT true AS op_complete,
                   cp.intent_tid,
                   NULL::tid AS pending_tid,
                   cp.tenant,
                   cp.work_id AS wid,
                   cp.lease_id AS lid,
                   cp.kind,
                   cp.result_ref,
                   cp.reason,
                   cp.fast_claim,
                   cp.fast_lease_id,
                   0 AS ord
            FROM comp_prior AS cp
            UNION ALL
            SELECT false AS op_complete,
                   gn.intent_tid,
                   gn.pending_tid,
                   gn.tenant,
                   gn.wid,
                   gn.lid,
                   NULL::smallint AS kind,
                   NULL::text AS result_ref,
                   NULL::text AS reason,
                   true AS fast_claim,
                   gn.lid AS fast_lease_id,
                   gn.ord
            FROM grant_numbered AS gn
        ),
        all_updated AS MATERIALIZED (
            UPDATE bifrost_allocation.intent AS i
            SET work_id = CASE WHEN d.op_complete THEN i.work_id ELSE d.wid END,
                admitted_at = CASE WHEN d.op_complete THEN i.admitted_at ELSE t.now END,
                ever_leased = CASE WHEN d.op_complete THEN i.ever_leased ELSE true END,
                foreign_leased = CASE WHEN d.op_complete THEN i.foreign_leased ELSE true END,
                supervisor_waiting = CASE WHEN d.op_complete THEN i.supervisor_waiting ELSE false END,
                fast_claim = CASE WHEN d.op_complete THEN i.fast_claim ELSE true END,
                receipt_replay_until = CASE
                    WHEN d.op_complete THEN i.receipt_replay_until
                    WHEN $11::interval > interval '0' THEN t.now + $11::interval
                END,
                external_recheck_at = NULL,
                outcome_kind = CASE WHEN d.op_complete THEN d.kind ELSE i.outcome_kind END,
                revision = CASE WHEN d.op_complete THEN i.revision + 1 ELSE i.revision END,
                lease_id = CASE WHEN d.op_complete THEN NULL ELSE d.lid END,
                fast_lease_id = CASE WHEN d.op_complete THEN i.fast_lease_id ELSE d.lid END,
                lease_expires_at = CASE WHEN d.op_complete THEN NULL ELSE t.now + $12::interval END,
                completed_at = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN t.now ELSE i.completed_at END,
                result_reference = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN d.result_ref ELSE i.result_reference END,
                outcome_reason = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN d.reason ELSE i.outcome_reason END
            FROM delta AS d
            CROSS JOIN timing AS t
            WHERE i.ctid = d.intent_tid
              AND ((d.op_complete AND i.outcome_kind IS NULL) OR (NOT d.op_complete AND i.work_id IS NULL))
            RETURNING d.op_complete, d.pending_tid, i.tenant, i.invocation_id, i.work_id, i.revision,
                      d.kind, d.result_ref, d.reason, d.lid, i.payload, i.lease_expires_at,
                      d.fast_claim, i.fast_lease_id, d.ord
        ),
        written_outcomes AS (
            INSERT INTO bifrost_allocation.outcome
                (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
            SELECT u.tenant, u.work_id, u.revision, u.kind, u.result_ref, u.reason, u.lid, t.now
            FROM all_updated AS u
            CROSS JOIN timing AS t
            WHERE u.op_complete AND NOT (u.fast_claim AND u.fast_lease_id IS NOT NULL AND u.revision = 1)
        ),
        all_journal AS (
            INSERT INTO bifrost_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, lease_fingerprint, outcome_revision)
            SELECT u.tenant, u.work_id, 2, 1, 3, t.now, NULL::bytea, u.revision
            FROM all_updated AS u
            CROSS JOIN timing AS t
            WHERE u.op_complete AND u.fast_claim AND u.fast_lease_id IS NULL
            UNION ALL
            SELECT u.tenant, u.work_id, e.sequence + 1, e.attempt, 3, t.now, NULL::bytea, u.revision
            FROM all_updated AS u
            CROSS JOIN timing AS t
            CROSS JOIN LATERAL (
                SELECT a.sequence, a.attempt, a.lease_fingerprint
                FROM bifrost_allocation.attempt_event AS a
                WHERE a.tenant = u.tenant AND a.work_id = u.work_id
                ORDER BY a.sequence DESC
                LIMIT 1
            ) AS e
            WHERE u.op_complete AND NOT u.fast_claim AND e.lease_fingerprint = sha256(uuid_send(u.lid))
        ),
        retire_pending AS (
            DELETE FROM bifrost_allocation.workflow_pending AS q
            USING all_updated AS u
            WHERE NOT u.op_complete AND q.ctid = u.pending_tid
        )
        SELECT true AS finished, u.tenant, NULL::uuid AS invocation_id, u.work_id, u.revision, t.now AS timestamp_utc,
               NULL::uuid AS lease_id, NULL::text AS payload, NULL::timestamptz AS lease_expires_at
        FROM all_updated AS u
        CROSS JOIN timing AS t
        WHERE u.op_complete
        UNION ALL
        SELECT false AS finished, g.tenant, g.invocation_id, g.work_id, 0::bigint AS revision, t.now AS timestamp_utc,
               g.lid AS lease_id, g.payload, g.lease_expires_at
        FROM (
            SELECT u.tenant, u.invocation_id, u.work_id, u.lid, u.payload, u.lease_expires_at, u.ord
            FROM all_updated AS u
            WHERE NOT u.op_complete
            ORDER BY u.ord
        ) AS g
        CROSS JOIN timing AS t
        """;

    internal const string SweepIdleTurnsSql = """
        SELECT bifrost_allocation.sweep_idle_key_turns($1, 256)
        """;

    internal const string EnsurePoolShardsSql = """
        SELECT bifrost_allocation.ensure_pool_shards($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
        """;

    /// <summary>Read-only check whether any reservation of the pool is still waiting for a grant.</summary>
    internal const string PoolHasPendingSql = """
        SELECT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending WHERE pool = $1)
        """;

    // Sets synchronous_commit for the statement's implicit transaction only. If the planner skips the setting (an empty
    // grant), the statement commits synchronously, which is the safe direction.
    internal static string WithAsynchronousCommit(string grantSql) => $"""
        WITH async_commit AS MATERIALIZED (SELECT set_config('synchronous_commit', 'off', true) AS setting)
        SELECT g.* FROM async_commit CROSS JOIN LATERAL ({grantSql}) AS g
        """;

    internal const string GrantRelaxedShardSql = """
        SELECT tenant, invocation_id, work_id, admitted_at, lease_id, payload, lease_expires_at, dispatch_rank, assigned_shard
        FROM bifrost_allocation.grant_relaxed_shard_batch($1, $2, $3, $4, $5, $6, $7, $8)
        """;

    internal const string CompleteRelaxedShardSql = """
        SELECT tenant, work_id, revision, recorded_at
        FROM bifrost_allocation.complete_relaxed_shard_batch($1, $2, $3, $4, $5, $6, $7)
        """;

    /// <summary>
    /// Sets <c>bifrost.relaxed_collapse</c> for the session to the pool's full stripe range, or clears it. Migration 35
    /// makes the shard grant and handoff read it.
    /// </summary>
    internal const string SetRelaxedCollapseSql = """
        SELECT set_config(
            'bifrost.relaxed_collapse',
            CASE WHEN $2 THEN coalesce($1 || '|' || min(ps.stripe_start)::text || '|' || max(ps.stripe_end)::text, '') ELSE '' END,
            false)
        FROM bifrost_allocation.pool_shard AS ps
        WHERE ps.pool = $1
        """;

    internal const string HandoffRelaxedShardSql = """
        SELECT finished, tenant, invocation_id, work_id, revision, timestamp_utc, lease_id, payload, lease_expires_at, dispatch_rank, assigned_shard
        FROM bifrost_allocation.handoff_relaxed_shard_batch($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
        """;

    /// <summary>Grants up to <paramref name="maxCount"/> eligible workflow reservations in policy order.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="pool">Execution pool.</param>
    /// <param name="maxCount">Maximum allocations to grant.</param>
    /// <param name="limits">Configured pool limits and dispatch policy.</param>
    /// <param name="leaseDuration">Optional initial worker lease duration when claiming together with admission.</param>
    /// <param name="cancellationToken">Cancellation for the batch grant.</param>
    /// <returns>The ordered prefix of granted workflow allocations.</returns>
    public Task<IReadOnlyList<AllocatedWorkGrant>> GrantBatchAsync(
        NpgsqlTransaction transaction,
        string pool,
        int maxCount,
        AllocationLimits limits,
        TimeSpan? leaseDuration = null,
        CancellationToken cancellationToken = default)
    {
        var connection = RequireReadCommittedConnection(transaction);
        return ExecuteGrantBatchAsync(connection, transaction, pool, maxCount, limits, leaseDuration, cancellationToken);
    }

    /// <summary>Grants up to <paramref name="maxCount"/> eligible workflow reservations in a single autocommit round-trip.</summary>
    /// <param name="connection">An open PostgreSQL connection; executes in autocommit mode unless an ambient transaction is already active on the connection.</param>
    /// <param name="pool">Execution pool.</param>
    /// <param name="maxCount">Maximum allocations to grant.</param>
    /// <param name="limits">Configured pool limits and dispatch policy.</param>
    /// <param name="leaseDuration">Optional initial worker lease duration when claiming together with admission.</param>
    /// <param name="cancellationToken">Cancellation for the batch grant.</param>
    /// <returns>The ordered prefix of granted workflow allocations.</returns>
    public Task<IReadOnlyList<AllocatedWorkGrant>> GrantBatchAsync(
        NpgsqlConnection connection,
        string pool,
        int maxCount,
        AllocationLimits limits,
        TimeSpan? leaseDuration = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        return ExecuteGrantBatchAsync(connection, null, pool, maxCount, limits, leaseDuration, cancellationToken);
    }

    /// <summary>Applies a batch of unexpired worker lease completions in one set-based write.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="completions">Candidate worker completions.</param>
    /// <param name="cancellationToken">Cancellation for the batch completion.</param>
    /// <returns>The completions that matched an active generation and unexpired lease.</returns>
    public Task<IReadOnlyList<AppliedOutcomeItem>> CompleteBatchAsync(
        NpgsqlTransaction transaction,
        IReadOnlyList<AllocationCompletionItem> completions,
        CancellationToken cancellationToken = default)
    {
        var connection = RequireReadCommittedConnection(transaction);
        return ExecuteCompleteBatchAsync(connection, transaction, completions, cancellationToken);
    }

    /// <summary>Applies a batch of unexpired worker lease completions in a single round-trip (autocommit unless an ambient transaction is active on <paramref name="connection"/>).</summary>
    /// <param name="connection">An open PostgreSQL connection; joins an active transaction on the connection if one is open.</param>
    /// <param name="completions">Candidate worker completions.</param>
    /// <param name="cancellationToken">Cancellation for the batch completion.</param>
    /// <returns>The completions that matched an active generation and unexpired lease.</returns>
    public Task<IReadOnlyList<AppliedOutcomeItem>> CompleteBatchAsync(
        NpgsqlConnection connection,
        IReadOnlyList<AllocationCompletionItem> completions,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        return ExecuteCompleteBatchAsync(connection, null, completions, cancellationToken);
    }

    /// <summary>Completes finished worker leases and grants replacement workflow allocations in the same commit.</summary>
    /// <param name="transaction">The caller's active read-committed transaction.</param>
    /// <param name="completions">Candidate worker completions for <paramref name="pool"/>.</param>
    /// <param name="pool">Execution pool.</param>
    /// <param name="maxGrants">Upper bound on replacement workflow grants.</param>
    /// <param name="limits">Configured pool limits and dispatch policy.</param>
    /// <param name="leaseDuration">Optional initial worker lease duration for replacement grants.</param>
    /// <param name="replaceAcceptedOnly">When true, caps replacement grants to the number of newly applied completions.</param>
    /// <param name="cancellationToken">Cancellation for the handoff.</param>
    /// <returns>Applied outcomes and replacement workflow grants.</returns>
    public Task<AllocationHandoffResult> HandoffBatchAsync(
        NpgsqlTransaction transaction,
        IReadOnlyList<AllocationCompletionItem> completions,
        string pool,
        int maxGrants,
        AllocationLimits limits,
        TimeSpan? leaseDuration = null,
        bool replaceAcceptedOnly = true,
        CancellationToken cancellationToken = default)
    {
        var connection = RequireReadCommittedConnection(transaction);
        return ExecuteHandoffBatchAsync(
            connection, transaction, completions, pool, maxGrants, limits, leaseDuration, replaceAcceptedOnly, cancellationToken);
    }

    /// <summary>Completes finished worker leases and grants replacement workflow allocations in a single round-trip (autocommit unless an ambient transaction is active on <paramref name="connection"/>).</summary>
    /// <param name="connection">An open PostgreSQL connection; joins an active transaction on the connection if one is open.</param>
    /// <param name="completions">Candidate worker completions for <paramref name="pool"/>.</param>
    /// <param name="pool">Execution pool.</param>
    /// <param name="maxGrants">Upper bound on replacement workflow grants.</param>
    /// <param name="limits">Configured pool limits and dispatch policy.</param>
    /// <param name="leaseDuration">Optional initial worker lease duration for replacement grants.</param>
    /// <param name="replaceAcceptedOnly">When true, caps replacement grants to the number of newly applied completions.</param>
    /// <param name="cancellationToken">Cancellation for the handoff.</param>
    /// <returns>Applied outcomes and replacement workflow grants.</returns>
    public Task<AllocationHandoffResult> HandoffBatchAsync(
        NpgsqlConnection connection,
        IReadOnlyList<AllocationCompletionItem> completions,
        string pool,
        int maxGrants,
        AllocationLimits limits,
        TimeSpan? leaseDuration = null,
        bool replaceAcceptedOnly = true,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        return ExecuteHandoffBatchAsync(
            connection, null, completions, pool, maxGrants, limits, leaseDuration, replaceAcceptedOnly, cancellationToken);
    }

    internal static void ValidateBatchGrantInputs(
        string pool, int maxCount, AllocationLimits limits, TimeSpan? leaseDuration, out RelaxedDispatchTopology? topology)
    {
        ValidateKey(pool, nameof(pool));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);
        ValidateLimits(limits);
        if (leaseDuration is { } duration)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(duration, TimeSpan.FromMicroseconds(1));
        }

        topology = limits.RelaxedPriority?.Bind();
    }

    internal static void PackCompletions(
        IReadOnlyList<AllocationCompletionItem> completions,
        out string[] tenants,
        out Guid[] workIds,
        out Guid[] leaseIds,
        out short[] kinds,
        out string[] results,
        out string[] reasons)
    {
        ArgumentNullException.ThrowIfNull(completions);
        int count = completions.Count;
        tenants = new string[count];
        workIds = new Guid[count];
        leaseIds = new Guid[count];
        kinds = new short[count];
        results = new string[count];
        reasons = new string[count];
        PackCompletionsInto(completions, tenants, workIds, leaseIds, kinds, results, reasons);
    }

    internal static void PackCompletionsInto(
        IReadOnlyList<AllocationCompletionItem> completions,
        Span<string> tenants,
        Span<Guid> workIds,
        Span<Guid> leaseIds,
        Span<short> kinds,
        Span<string> results,
        Span<string> reasons)
    {
        ArgumentNullException.ThrowIfNull(completions);
        if (completions is AllocationCompletionItem[] array)
        {
            PackCompletionsSpan(array, tenants, workIds, leaseIds, kinds, results, reasons);
            return;
        }

        if (completions is List<AllocationCompletionItem> list)
        {
            PackCompletionsSpan(CollectionsMarshal.AsSpan(list), tenants, workIds, leaseIds, kinds, results, reasons);
            return;
        }

        int count = completions.Count;
        for (int i = 0; i < count; i++)
        {
            UnpackAndValidateCompletion(
                completions[i],
                out tenants[i],
                out workIds[i],
                out leaseIds[i],
                out kinds[i],
                out results[i],
                out reasons[i]);
        }
    }

    internal static AllocatedWorkGrant ReadBatchGrantRow(NpgsqlDataReader reader, int offset, bool hasLease)
    {
        string tenant = reader.GetString(offset);
        Guid invocationId = reader.GetGuid(offset + 1);
        Guid workId = reader.GetGuid(offset + 2);
        DateTimeOffset admittedAt = AsUtc(reader.GetDateTime(offset + 3));
        AllocationLease? lease = !hasLease
            ? null
            : new AllocationLease(
                workId,
                reader.GetGuid(offset + 4),
                AsUtc(reader.GetDateTime(offset + 6)),
                reader.GetString(offset + 5));
        return new AllocatedWorkGrant(tenant, invocationId, workId, admittedAt, lease);
    }

    private static void PackCompletionsSpan(
        ReadOnlySpan<AllocationCompletionItem> items,
        Span<string> tenants,
        Span<Guid> workIds,
        Span<Guid> leaseIds,
        Span<short> kinds,
        Span<string> results,
        Span<string> reasons)
    {
        for (int i = 0; i < items.Length; i++)
        {
            UnpackAndValidateCompletion(
                items[i],
                out tenants[i],
                out workIds[i],
                out leaseIds[i],
                out kinds[i],
                out results[i],
                out reasons[i]);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    [SuppressMessage("Usage", "CA2208:Instantiate argument exceptions correctly", Justification = "The parameter name is the public batch argument this private helper validates.")]
    private static void UnpackAndValidateCompletion(
        in AllocationCompletionItem item,
        out string tenant,
        out Guid workId,
        out Guid leaseId,
        out short kind,
        out string result,
        out string reason)
    {
        ValidateKey(item.Tenant, "completions");
        ValidateId(item.WorkId, "completions");
        ValidateId(item.LeaseId, "completions");
        var outcome = item.Outcome;
        ValidateOutcome(outcome);
        if (outcome.Kind is AllocationOutcomeKind.Cancelled or AllocationOutcomeKind.Superseded)
        {
            throw new ArgumentException("Worker leases cannot record cancellation or supersession.", "completions");
        }

        tenant = item.Tenant;
        workId = item.WorkId;
        leaseId = item.LeaseId;
        kind = (short)outcome.Kind;
        result = outcome.ResultReference ?? string.Empty;
        reason = outcome.Reason ?? string.Empty;
    }

    private static NpgsqlConnection RequireReadCommittedConnection(NpgsqlTransaction transaction)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        var connection = transaction.Connection ?? throw new InvalidOperationException("The transaction must be active.");
        if (transaction.IsolationLevel != IsolationLevel.ReadCommitted)
        {
            throw new InvalidOperationException("Allocation requires a read-committed transaction.");
        }

        return connection;
    }

    private static async Task<IReadOnlyList<AllocatedWorkGrant>> ExecuteGrantBatchAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string pool,
        int maxCount,
        AllocationLimits limits,
        TimeSpan? leaseDuration,
        CancellationToken cancellationToken)
    {
        ValidateBatchGrantInputs(pool, maxCount, limits, leaseDuration, out var topology);
        await using var command = new NpgsqlCommand(GrantBatchSql, connection, transaction);
        AddGrantParameters(command, pool, maxCount, limits, topology, leaseDuration);
        try
        {
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            var grants = new List<AllocatedWorkGrant>(Math.Min(maxCount, 64));
            bool hasLease = leaseDuration.HasValue;
            while (await reader.ReadAsync(cancellationToken))
            {
                grants.Add(ReadBatchGrantRow(reader, 0, hasLease));
            }

            return grants;
        }
        catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.RaiseException)
        {
            throw new InvalidOperationException(exception.MessageText, exception);
        }
    }

    private static async Task<IReadOnlyList<AppliedOutcomeItem>> ExecuteCompleteBatchAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        IReadOnlyList<AllocationCompletionItem> completions,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(completions);
        int count = completions.Count;
        if (count == 0)
        {
            return [];
        }

        string[] tenants = ArrayPool<string>.Shared.Rent(count);
        Guid[] workIds = ArrayPool<Guid>.Shared.Rent(count);
        Guid[] leaseIds = ArrayPool<Guid>.Shared.Rent(count);
        short[] kinds = ArrayPool<short>.Shared.Rent(count);
        string[] results = ArrayPool<string>.Shared.Rent(count);
        string[] reasons = ArrayPool<string>.Shared.Rent(count);
        try
        {
            PackCompletionsInto(
                completions,
                tenants.AsSpan(0, count),
                workIds.AsSpan(0, count),
                leaseIds.AsSpan(0, count),
                kinds.AsSpan(0, count),
                results.AsSpan(0, count),
                reasons.AsSpan(0, count));
            await using var command = new NpgsqlCommand(CompleteBatchSql, connection, transaction);
            AddCompletionSegmentParameters(command, count, tenants, workIds, leaseIds, kinds, results, reasons);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            var applied = new List<AppliedOutcomeItem>(count);
            while (await reader.ReadAsync(cancellationToken))
            {
                applied.Add(new AppliedOutcomeItem(
                    reader.GetString(0),
                    reader.GetGuid(1),
                    reader.GetInt64(2),
                    AsUtc(reader.GetDateTime(3))));
            }

            return applied;
        }
        finally
        {
            ReturnPooledCompletionArrays(count, tenants, workIds, leaseIds, kinds, results, reasons);
        }
    }

    private static async Task<AllocationHandoffResult> ExecuteHandoffBatchAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        IReadOnlyList<AllocationCompletionItem> completions,
        string pool,
        int maxGrants,
        AllocationLimits limits,
        TimeSpan? leaseDuration,
        bool replaceAcceptedOnly,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(completions);
        ValidateKey(pool, nameof(pool));
        ArgumentOutOfRangeException.ThrowIfNegative(maxGrants);
        ValidateLimits(limits);
        if (leaseDuration is { } duration)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(duration, TimeSpan.FromMicroseconds(1));
        }

        int count = completions.Count;
        if (count == 0)
        {
            return new AllocationHandoffResult([], []);
        }

        var topology = limits.RelaxedPriority?.Bind();
        string[] tenants = ArrayPool<string>.Shared.Rent(count);
        Guid[] workIds = ArrayPool<Guid>.Shared.Rent(count);
        Guid[] leaseIds = ArrayPool<Guid>.Shared.Rent(count);
        short[] kinds = ArrayPool<short>.Shared.Rent(count);
        string[] results = ArrayPool<string>.Shared.Rent(count);
        string[] reasons = ArrayPool<string>.Shared.Rent(count);
        try
        {
            PackCompletionsInto(
                completions,
                tenants.AsSpan(0, count),
                workIds.AsSpan(0, count),
                leaseIds.AsSpan(0, count),
                kinds.AsSpan(0, count),
                results.AsSpan(0, count),
                reasons.AsSpan(0, count));
            await using var command = new NpgsqlCommand(HandoffBatchSql, connection, transaction);
            AddCompletionSegmentParameters(command, count, tenants, workIds, leaseIds, kinds, results, reasons);
            AddTextParam(command, pool);
            AddIntParam(command, maxGrants);
            AddBoolParam(command, replaceAcceptedOnly);
            AddPoolPolicyParameters(command, limits, topology, leaseDuration);
            try
            {
                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                var completed = new List<AppliedOutcomeItem>(count);
                var granted = new List<AllocatedWorkGrant>(Math.Min(maxGrants, 64));
                bool hasLease = leaseDuration.HasValue;
                while (await reader.ReadAsync(cancellationToken))
                {
                    if (reader.GetBoolean(0))
                    {
                        completed.Add(new AppliedOutcomeItem(
                            reader.GetString(1),
                            reader.GetGuid(3),
                            reader.GetInt64(4),
                            AsUtc(reader.GetDateTime(5))));
                    }
                    else
                    {
                        Guid workId = reader.GetGuid(3);
                        AllocationLease? lease = !hasLease
                            ? null
                            : new AllocationLease(
                                workId,
                                reader.GetGuid(6),
                                AsUtc(reader.GetDateTime(8)),
                                reader.GetString(7));
                        granted.Add(new AllocatedWorkGrant(
                            reader.GetString(1),
                            reader.GetGuid(2),
                            workId,
                            AsUtc(reader.GetDateTime(5)),
                            lease));
                    }
                }

                return new AllocationHandoffResult(completed, granted);
            }
            catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.RaiseException)
            {
                throw new InvalidOperationException(exception.MessageText, exception);
            }
        }
        finally
        {
            ReturnPooledCompletionArrays(count, tenants, workIds, leaseIds, kinds, results, reasons);
        }
    }

    private static void AddGrantParameters(
        NpgsqlCommand command,
        string pool,
        int maxCount,
        AllocationLimits limits,
        RelaxedDispatchTopology? topology,
        TimeSpan? leaseDuration)
    {
        AddTextParam(command, pool);
        AddIntParam(command, maxCount);
        AddPoolPolicyParameters(command, limits, topology, leaseDuration);
    }

    private static void AddPoolPolicyParameters(
        NpgsqlCommand command,
        AllocationLimits limits,
        RelaxedDispatchTopology? topology,
        TimeSpan? leaseDuration)
    {
        AddIntParam(command, limits.Pool);
        AddIntParam(command, limits.PerTenant);
        AddIntParam(command, limits.FairnessKey?.Concurrency ?? 0);
        AddIntParam(command, limits.FairnessKey?.Pending ?? 0);
        AddTextParam(command, limits.OrderingIdentity);
        AddIntParam(command, topology is null ? 0 : RelaxedDispatchTopology.AlgorithmVersion);
        AddIntParam(command, topology?.SizingInput ?? 0);
        AddBoolParam(command, topology?.ExplicitSizing ?? false);
        AddIntParam(command, topology?.StripeCount ?? 0);
        AddIntervalParam(command, limits.ReceiptRetention ?? TimeSpan.Zero);
        AddNullableIntervalParam(command, limits.MaximumAdmissionWindow);
        AddBoolParam(command, leaseDuration.HasValue);
        AddIntervalParam(command, leaseDuration ?? TimeSpan.Zero);
    }

    private static void AddCompletionSegmentParameters(
        NpgsqlCommand command,
        int count,
        string[] tenants,
        Guid[] workIds,
        Guid[] leaseIds,
        short[] kinds,
        string[] results,
        string[] reasons)
    {
        AddArraySegmentParam(command, NpgsqlDbType.Text, new ArraySegment<string>(tenants, 0, count));
        AddArraySegmentParam(command, NpgsqlDbType.Uuid, new ArraySegment<Guid>(workIds, 0, count));
        AddArraySegmentParam(command, NpgsqlDbType.Uuid, new ArraySegment<Guid>(leaseIds, 0, count));
        AddArraySegmentParam(command, NpgsqlDbType.Smallint, new ArraySegment<short>(kinds, 0, count));
        AddArraySegmentParam(command, NpgsqlDbType.Text, new ArraySegment<string>(results, 0, count));
        AddArraySegmentParam(command, NpgsqlDbType.Text, new ArraySegment<string>(reasons, 0, count));
    }

    private static void ReturnPooledCompletionArrays(
        int count,
        string[] tenants,
        Guid[] workIds,
        Guid[] leaseIds,
        short[] kinds,
        string[] results,
        string[] reasons)
    {
        tenants.AsSpan(0, count).Clear();
        results.AsSpan(0, count).Clear();
        reasons.AsSpan(0, count).Clear();
        ArrayPool<string>.Shared.Return(tenants);
        ArrayPool<Guid>.Shared.Return(workIds);
        ArrayPool<Guid>.Shared.Return(leaseIds);
        ArrayPool<short>.Shared.Return(kinds);
        ArrayPool<string>.Shared.Return(results);
        ArrayPool<string>.Shared.Return(reasons);
    }
}
