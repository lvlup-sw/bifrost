// =============================================================================
// <copyright file="20261230000018_TenantTurnWorkflowQueueClaim.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Adds per-tenant partial indexes on <c>bifrost_server.workflow_queue</c>, a resident
/// <c>bifrost_server.workflow_pool_tenant_turn</c> cursor table, and loose-index-scan
/// tenant-turn rotation in <c>claim_queued_leases_v2</c> so claiming a quiet tenant behind
/// thousands of capped noisy-tenant rows does O(active_tenants) B-tree probes (#770 PR 1.2).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261230000018_TenantTurnWorkflowQueueClaim")]
internal sealed class TenantTurnWorkflowQueueClaim : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    private const string SchemaObjects = """
        CREATE INDEX workflow_queue_pool_tenant_ready_idx
            ON bifrost_server.workflow_queue (pool COLLATE "C", tenant COLLATE "C", queued_seq ASC)
            WHERE not_before IS NULL AND queue_kind IN (0, 1, 3);

        CREATE INDEX workflow_queue_pool_tenant_due_idx
            ON bifrost_server.workflow_queue (pool COLLATE "C", tenant COLLATE "C", not_before ASC, queued_seq ASC)
            WHERE not_before IS NOT NULL AND queue_kind IN (0, 1, 3);

        CREATE TABLE bifrost_server.workflow_pool_tenant_turn (
            pool text COLLATE "C" PRIMARY KEY,
            last_served_tenant text COLLATE "C" NOT NULL DEFAULT ''
        ) WITH (fillfactor = 50);
        """;

    private const string ClaimQueuedLeasesV2 = """
        CREATE OR REPLACE FUNCTION bifrost_server.claim_queued_leases_v2(text, integer, integer, integer, integer, interval, integer, text DEFAULT 'fifo:1', boolean DEFAULT false, p_service_schema text DEFAULT NULL, p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (
            o_tenant text, o_workflow_name text, o_workflow_version integer, o_scope text,
            o_work_id uuid, o_invocation_id uuid, o_taken_at timestamptz,
            o_lease_id uuid, o_lease_expires_at timestamptz, o_attempt integer,
            o_deployment_id text, o_graph_digest text, o_generation bigint, o_revision integer,
            o_current_node text, o_effect_scope text, o_state text, o_loops text, o_staged text, o_run_origin text)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_custom_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_room integer;
            v_scan_limit integer;
            v_cursor text := '';
            v_candidate_seqs bigint[];
            v_last_tenant text;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF $7 <= 0
               OR (NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $1 AND wq.not_before IS NULL AND wq.queue_kind IN (0, 1, 3))
                   AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $1 AND wq.not_before IS NOT NULL AND wq.not_before <= clock_timestamp() AND wq.queue_kind IN (0, 1, 3))) THEN
                RETURN;
            END IF;

            PERFORM 1 FROM bifrost_allocation.pool AS p WHERE p.pool = $1 FOR NO KEY UPDATE;

            SELECT least($7::integer, greatest(0, $4::integer - (p.active_count + (
                SELECT count(*)::int FROM (
                    SELECT 1 FROM bifrost_allocation.open_work AS oi
                    WHERE oi.pool = $1::text
                    LIMIT $4::integer
                ) AS po
            ))))
            INTO v_room
            FROM bifrost_allocation.pool AS p
            WHERE p.pool = $1::text
              AND p.workflow_capacity = $2::integer
              AND p.workflow_tenant_capacity = $3::integer
              AND COALESCE(p.virtual_policy, '') = COALESCE($8::text, '')
              AND p.relaxed_version = 0
              AND coalesce(p.fairness_pending, 0) = 0
              AND coalesce(p.fairness_concurrency, 0) = 0
              AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $1::text AND wp.dispatch_stripe = -2)
              AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $1::text AND wp.dispatch_stripe = -1)
              AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $1::text AND wp.dispatch_stripe >= 0);

            IF v_room IS NULL OR v_room <= 0 THEN
                RETURN;
            END IF;

            v_scan_limit := greatest(v_room * 2, 64);

            IF $5::integer < $4::integer THEN
                v_cursor := COALESCE((
                    SELECT tt.last_served_tenant
                    FROM bifrost_server.workflow_pool_tenant_turn AS tt
                    WHERE tt.pool = $1::text), '');

                WITH RECURSIVE
                timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                ),
                ready_after(tenant) AS (
                    (
                        SELECT q.tenant
                        FROM bifrost_server.workflow_queue AS q
                        WHERE q.pool = $1::text AND q.not_before IS NULL AND q.queue_kind IN (0, 1, 3)
                          AND q.tenant > v_cursor
                        ORDER BY q.tenant COLLATE "C" ASC
                        LIMIT 1
                    )
                    UNION ALL
                    SELECT nxt.tenant
                    FROM ready_after AS prev
                    CROSS JOIN LATERAL (
                        SELECT q.tenant
                        FROM bifrost_server.workflow_queue AS q
                        WHERE q.pool = $1::text AND q.not_before IS NULL AND q.queue_kind IN (0, 1, 3)
                          AND q.tenant > prev.tenant
                        ORDER BY q.tenant COLLATE "C" ASC
                        LIMIT 1
                    ) AS nxt
                ),
                ready_before(tenant) AS (
                    (
                        SELECT q.tenant
                        FROM bifrost_server.workflow_queue AS q
                        WHERE q.pool = $1::text AND q.not_before IS NULL AND q.queue_kind IN (0, 1, 3)
                          AND v_cursor <> '' AND q.tenant <= v_cursor
                        ORDER BY q.tenant COLLATE "C" ASC
                        LIMIT 1
                    )
                    UNION ALL
                    SELECT nxt.tenant
                    FROM ready_before AS prev
                    CROSS JOIN LATERAL (
                        SELECT q.tenant
                        FROM bifrost_server.workflow_queue AS q
                        WHERE q.pool = $1::text AND q.not_before IS NULL AND q.queue_kind IN (0, 1, 3)
                          AND q.tenant > prev.tenant AND q.tenant <= v_cursor
                        ORDER BY q.tenant COLLATE "C" ASC
                        LIMIT 1
                    ) AS nxt
                ),
                due_after(tenant) AS (
                    (
                        SELECT q.tenant
                        FROM bifrost_server.workflow_queue AS q
                        WHERE q.pool = $1::text AND q.not_before IS NOT NULL AND q.queue_kind IN (0, 1, 3)
                          AND q.tenant > v_cursor
                        ORDER BY q.tenant COLLATE "C" ASC
                        LIMIT 1
                    )
                    UNION ALL
                    SELECT nxt.tenant
                    FROM due_after AS prev
                    CROSS JOIN LATERAL (
                        SELECT q.tenant
                        FROM bifrost_server.workflow_queue AS q
                        WHERE q.pool = $1::text AND q.not_before IS NOT NULL AND q.queue_kind IN (0, 1, 3)
                          AND q.tenant > prev.tenant
                        ORDER BY q.tenant COLLATE "C" ASC
                        LIMIT 1
                    ) AS nxt
                ),
                due_before(tenant) AS (
                    (
                        SELECT q.tenant
                        FROM bifrost_server.workflow_queue AS q
                        WHERE q.pool = $1::text AND q.not_before IS NOT NULL AND q.queue_kind IN (0, 1, 3)
                          AND v_cursor <> '' AND q.tenant <= v_cursor
                        ORDER BY q.tenant COLLATE "C" ASC
                        LIMIT 1
                    )
                    UNION ALL
                    SELECT nxt.tenant
                    FROM due_before AS prev
                    CROSS JOIN LATERAL (
                        SELECT q.tenant
                        FROM bifrost_server.workflow_queue AS q
                        WHERE q.pool = $1::text AND q.not_before IS NOT NULL AND q.queue_kind IN (0, 1, 3)
                          AND q.tenant > prev.tenant AND q.tenant <= v_cursor
                        ORDER BY q.tenant COLLATE "C" ASC
                        LIMIT 1
                    ) AS nxt
                ),
                distinct_tenants AS MATERIALIZED (
                    SELECT tenant, min(turn_bucket) AS turn_bucket
                    FROM (
                        SELECT tenant, 0 AS turn_bucket FROM ready_after
                        UNION ALL
                        SELECT tenant, 0 AS turn_bucket FROM due_after
                        UNION ALL
                        SELECT tenant, 1 AS turn_bucket FROM ready_before
                        UNION ALL
                        SELECT tenant, 1 AS turn_bucket FROM due_before
                    ) AS u
                    GROUP BY tenant
                ),
                tenants_with_room AS MATERIALIZED (
                    SELECT dt.tenant,
                           dt.turn_bucket,
                           ($5::integer - (
                               coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta
                                         WHERE pta.pool = $1::text AND pta.tenant = dt.tenant), 0)
                               + (SELECT count(*)::int FROM (
                                   SELECT 1 FROM bifrost_allocation.open_work AS ow
                                   WHERE ow.pool = $1::text AND ow.tenant = dt.tenant
                                     AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= t.now)
                                   LIMIT $5::integer) AS active)
                           )) AS tenant_room
                    FROM distinct_tenants AS dt
                    CROSS JOIN timing AS t
                    WHERE (
                        coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta
                                  WHERE pta.pool = $1::text AND pta.tenant = dt.tenant), 0)
                        + (SELECT count(*)::int FROM (
                            SELECT 1 FROM bifrost_allocation.open_work AS ow
                            WHERE ow.pool = $1::text AND ow.tenant = dt.tenant
                              AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= t.now)
                            LIMIT $5::integer) AS active)
                    ) < $5::integer
                ),
                eligible_tenants AS MATERIALIZED (
                    SELECT tr.tenant,
                           row_number() OVER (ORDER BY tr.turn_bucket ASC, tr.tenant COLLATE "C" ASC) AS turn_ord,
                           tr.tenant_room
                    FROM tenants_with_room AS tr
                    CROSS JOIN timing AS t
                    WHERE EXISTS (
                              SELECT 1
                              FROM bifrost_server.workflow_queue AS qr
                              WHERE qr.pool = $1::text
                                AND qr.tenant = tr.tenant
                                AND qr.not_before IS NULL
                                AND qr.queue_kind IN (0, 1, 3)
                                AND ($10 IS NULL OR EXISTS (
                                    SELECT 1
                                    FROM bifrost_server.workflow_run AS wr_r
                                    WHERE wr_r.tenant = qr.tenant
                                      AND wr_r.workflow_name = qr.workflow_name
                                      AND wr_r.workflow_version = qr.workflow_version
                                      AND wr_r.scope >= qr.scope
                                      AND wr_r.scope <= qr.scope
                                      AND wr_r.service_schema = $10
                                    ORDER BY wr_r.tenant COLLATE "C", wr_r.workflow_name COLLATE "C", wr_r.workflow_version, wr_r.scope COLLATE "C"
                                    LIMIT 1))
                              ORDER BY qr.queued_seq ASC
                              LIMIT 1)
                       OR EXISTS (
                              SELECT 1
                              FROM bifrost_server.workflow_queue AS qd
                              WHERE qd.pool = $1::text
                                AND qd.tenant = tr.tenant
                                AND qd.not_before IS NOT NULL
                                AND qd.not_before <= t.now
                                AND qd.queue_kind IN (0, 1, 3)
                                AND ($10 IS NULL OR EXISTS (
                                    SELECT 1
                                    FROM bifrost_server.workflow_run AS wr_d
                                    WHERE wr_d.tenant = qd.tenant
                                      AND wr_d.workflow_name = qd.workflow_name
                                      AND wr_d.workflow_version = qd.workflow_version
                                      AND wr_d.scope >= qd.scope
                                      AND wr_d.scope <= qd.scope
                                      AND wr_d.service_schema = $10
                                    ORDER BY wr_d.tenant COLLATE "C", wr_d.workflow_name COLLATE "C", wr_d.workflow_version, wr_d.scope COLLATE "C"
                                    LIMIT 1))
                              ORDER BY qd.not_before ASC, qd.queued_seq ASC
                              LIMIT 1)
                    ORDER BY tr.turn_bucket ASC, tr.tenant COLLATE "C" ASC
                    LIMIT v_room
                ),
                picked AS (
                    SELECT c.queued_seq, et.turn_ord, c.queue_kind, c.not_before, c.queued_at,
                           row_number() OVER (
                               PARTITION BY et.tenant
                               ORDER BY (CASE WHEN c.queue_kind = 1 THEN 0 ELSE 1 END) ASC,
                                        COALESCE(c.not_before, c.queued_at) ASC,
                                        c.queued_seq ASC) AS tenant_pos
                    FROM eligible_tenants AS et
                    CROSS JOIN LATERAL (
                        (
                            SELECT q1.queued_seq, q1.queue_kind, q1.not_before, q1.queued_at
                            FROM bifrost_server.workflow_queue AS q1
                            CROSS JOIN timing AS t
                            WHERE q1.pool = $1::text
                              AND q1.tenant = et.tenant
                              AND q1.not_before IS NOT NULL
                              AND q1.not_before <= t.now
                              AND q1.queue_kind IN (0, 1, 3)
                              AND ($10 IS NULL OR EXISTS (
                                  SELECT 1
                                  FROM (
                                      SELECT 1
                                      FROM bifrost_server.workflow_run AS wr0
                                      WHERE wr0.tenant = q1.tenant
                                        AND wr0.workflow_name = q1.workflow_name
                                        AND wr0.workflow_version = q1.workflow_version
                                        AND wr0.scope >= q1.scope
                                        AND wr0.scope <= q1.scope
                                        AND wr0.service_schema = $10
                                      ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                                      LIMIT 1
                                  ) AS matching_q1))
                            ORDER BY q1.not_before ASC, q1.queued_seq ASC
                            LIMIT LEAST(v_room, et.tenant_room)
                        )
                        UNION ALL
                        (
                            SELECT q2.queued_seq, q2.queue_kind, q2.not_before, q2.queued_at
                            FROM bifrost_server.workflow_queue AS q2
                            WHERE q2.pool = $1::text
                              AND q2.tenant = et.tenant
                              AND q2.not_before IS NULL
                              AND q2.queue_kind IN (0, 1, 3)
                              AND ($10 IS NULL OR EXISTS (
                                  SELECT 1
                                  FROM (
                                      SELECT 1
                                      FROM bifrost_server.workflow_run AS wr0
                                      WHERE wr0.tenant = q2.tenant
                                        AND wr0.workflow_name = q2.workflow_name
                                        AND wr0.workflow_version = q2.workflow_version
                                        AND wr0.scope >= q2.scope
                                        AND wr0.scope <= q2.scope
                                        AND wr0.service_schema = $10
                                      ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                                      LIMIT 1
                                  ) AS matching_q2))
                            ORDER BY q2.queued_seq ASC
                            LIMIT LEAST(v_room, et.tenant_room)
                        )
                    ) AS c
                )
                SELECT array_agg(p.queued_seq ORDER BY p.tenant_pos ASC, p.turn_ord ASC, (CASE WHEN p.queue_kind = 1 THEN 0 ELSE 1 END) ASC, COALESCE(p.not_before, p.queued_at) ASC, p.queued_seq ASC)
                INTO v_candidate_seqs
                FROM (
                    SELECT p0.queued_seq, p0.tenant_pos, p0.turn_ord, p0.queue_kind, p0.not_before, p0.queued_at
                    FROM picked AS p0
                    ORDER BY p0.tenant_pos ASC, p0.turn_ord ASC, (CASE WHEN p0.queue_kind = 1 THEN 0 ELSE 1 END) ASC, COALESCE(p0.not_before, p0.queued_at) ASC, p0.queued_seq ASC
                    LIMIT v_scan_limit
                ) AS p;
            ELSE
                WITH timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                )
                SELECT array_agg(c.queued_seq ORDER BY (CASE WHEN c.queue_kind = 1 THEN 0 ELSE 1 END) ASC, COALESCE(c.not_before, c.queued_at) ASC, c.queued_seq ASC)
                INTO v_candidate_seqs
                FROM (
                    SELECT c0.queued_seq, c0.not_before, c0.queued_at, c0.queue_kind
                    FROM (
                        (
                            SELECT q1.queued_seq, q1.not_before, q1.queued_at, q1.queue_kind
                            FROM bifrost_server.workflow_queue AS q1
                            CROSS JOIN timing AS t
                            WHERE q1.pool = $1::text
                              AND q1.not_before IS NOT NULL
                              AND q1.not_before <= t.now
                              AND q1.queue_kind IN (0, 1, 3)
                              AND ($10 IS NULL OR EXISTS (
                                  SELECT 1
                                  FROM (
                                      SELECT 1
                                      FROM bifrost_server.workflow_run AS wr0
                                      WHERE wr0.tenant = q1.tenant
                                        AND wr0.workflow_name = q1.workflow_name
                                        AND wr0.workflow_version = q1.workflow_version
                                        AND wr0.scope >= q1.scope
                                        AND wr0.scope <= q1.scope
                                        AND wr0.service_schema = $10
                                      ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                                      LIMIT 1
                                  ) AS matching_q1))
                            ORDER BY q1.not_before ASC, q1.queued_seq ASC
                            LIMIT v_scan_limit
                        )
                        UNION ALL
                        (
                            SELECT q2.queued_seq, q2.not_before, q2.queued_at, q2.queue_kind
                            FROM bifrost_server.workflow_queue AS q2
                            WHERE q2.pool = $1::text
                              AND q2.not_before IS NULL
                              AND q2.queue_kind IN (0, 1, 3)
                              AND ($10 IS NULL OR EXISTS (
                                  SELECT 1
                                  FROM (
                                      SELECT 1
                                      FROM bifrost_server.workflow_run AS wr0
                                      WHERE wr0.tenant = q2.tenant
                                        AND wr0.workflow_name = q2.workflow_name
                                        AND wr0.workflow_version = q2.workflow_version
                                        AND wr0.scope >= q2.scope
                                        AND wr0.scope <= q2.scope
                                        AND wr0.service_schema = $10
                                      ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                                      LIMIT 1
                                  ) AS matching_q2))
                            ORDER BY q2.queued_seq ASC
                            LIMIT v_scan_limit
                        )
                    ) AS c0
                    ORDER BY (CASE WHEN c0.queue_kind = 1 THEN 0 ELSE 1 END) ASC,
                             COALESCE(c0.not_before, c0.queued_at) ASC,
                             c0.queued_seq ASC
                    LIMIT v_scan_limit
                ) AS c;
            END IF;

            IF v_candidate_seqs IS NULL OR cardinality(v_candidate_seqs) = 0 THEN
                RETURN;
            END IF;

            RETURN QUERY
            WITH candidate_seqs AS MATERIALIZED (
                SELECT u.queued_seq, u.cand_ord
                FROM unnest(v_candidate_seqs) WITH ORDINALITY AS u(queued_seq, cand_ord)
            ),
            locked_queue AS MATERIALIZED (
                SELECT q.queued_seq, cs.cand_ord, q.tenant, q.workflow_name, q.workflow_version, q.scope, q.invocation_id, q.queued_at, q.not_before, q.queue_kind
                FROM bifrost_server.workflow_queue AS q
                JOIN candidate_seqs AS cs ON cs.queued_seq = q.queued_seq
                WHERE q.pool = $1::text
                  AND q.queue_kind IN (0, 1, 3)
                  AND (q.not_before IS NULL OR q.not_before <= clock_timestamp())
                  AND ($10 IS NULL OR EXISTS (
                      SELECT 1
                      FROM (
                          SELECT 1
                          FROM bifrost_server.workflow_run AS wr0
                          WHERE wr0.tenant = q.tenant
                            AND wr0.workflow_name = q.workflow_name
                            AND wr0.workflow_version = q.workflow_version
                            AND wr0.scope >= q.scope
                            AND wr0.scope <= q.scope
                            AND wr0.service_schema = $10
                          ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                          LIMIT 1
                      ) AS matching_schema))
                ORDER BY cs.cand_ord ASC
                FOR UPDATE OF q SKIP LOCKED
            ),
            valid_queue AS MATERIALIZED (
                SELECT lq.queued_seq, lq.cand_ord, lq.tenant, lq.workflow_name, lq.workflow_version, lq.scope, lq.invocation_id, lq.queued_at, lq.not_before, lq.queue_kind
                FROM locked_queue AS lq
                CROSS JOIN LATERAL (
                    SELECT 1
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = lq.tenant
                      AND wr.workflow_name = lq.workflow_name
                      AND wr.workflow_version = lq.workflow_version
                      AND wr.scope >= lq.scope
                      AND wr.scope <= lq.scope
                      AND ($10 IS NULL OR wr.service_schema = $10)
                      AND wr.lease_id IS NULL
                      AND (
                          (lq.queue_kind = 0 AND wr.status = 'Running' AND wr.revision = 1 AND wr.active_work_id IS NULL)
                          OR (lq.queue_kind = 1 AND wr.status = 'Waiting' AND wr.revision >= 1 AND wr.active_work_id IS NOT NULL)
                          OR (lq.queue_kind = 3 AND wr.status = 'Running' AND wr.revision >= 1 AND wr.active_work_id IS NULL))
                      AND EXISTS (
                          SELECT 1
                          FROM bifrost_allocation.generation AS g
                          WHERE g.tenant = wr.tenant
                            AND g.scope = CASE WHEN wr.service_schema = '' THEN ('wf:' || wr.workflow_name || '@' || wr.workflow_version::text || ':' || wr.scope) COLLATE "C" ELSE wr.scope END
                            AND g.generation = wr.generation)
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                ) AS ok
            ),
            stale_deleted AS (
                DELETE FROM bifrost_server.workflow_queue AS sq
                USING locked_queue AS lq
                WHERE sq.pool = $1::text
                  AND sq.queued_seq = lq.queued_seq
                  AND NOT EXISTS (
                      SELECT 1
                      FROM valid_queue AS vq
                      WHERE vq.queued_seq = lq.queued_seq)
            ),
            ranked_queue AS (
                SELECT lq.queued_seq, lq.cand_ord, lq.tenant, lq.workflow_name, lq.workflow_version, lq.scope, lq.invocation_id, lq.queued_at, lq.not_before, lq.queue_kind,
                       row_number() OVER (
                           PARTITION BY lq.tenant
                           ORDER BY lq.cand_ord ASC) AS tenant_rank
                FROM valid_queue AS lq
            ),
            tenant_open AS MATERIALIZED (
                SELECT dt.tenant,
                       CASE WHEN $5::integer >= $4::integer THEN 0 ELSE (
                           coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta WHERE pta.pool = $1::text AND pta.tenant = dt.tenant), 0)
                           + (SELECT count(*)::int FROM (
                               SELECT 1 FROM bifrost_allocation.open_work AS ti
                               WHERE ti.pool = $1::text AND ti.tenant = dt.tenant
                                 AND (ti.supervisor_retry_at IS NULL OR ti.supervisor_retry_at <= clock_timestamp())
                               LIMIT $5::integer) AS trows)
                       ) END AS open_cnt
                FROM (SELECT DISTINCT tenant FROM valid_queue) AS dt
            ),
            tenant_eligible AS (
                SELECT rq.queued_seq, rq.cand_ord, rq.tenant, rq.workflow_name, rq.workflow_version, rq.scope, rq.invocation_id, rq.queued_at, rq.not_before, rq.queue_kind,
                       row_number() OVER (ORDER BY rq.cand_ord ASC) AS pool_rank
                FROM ranked_queue AS rq
                JOIN tenant_open AS to_cnt ON to_cnt.tenant = rq.tenant
                WHERE (to_cnt.open_cnt + rq.tenant_rank) <= $5::integer
            ),
            chosen AS MATERIALIZED (
                SELECT te.queued_seq, te.tenant, te.workflow_name, te.workflow_version, te.scope, te.invocation_id, te.queued_at, te.queue_kind,
                       te.pool_rank AS claim_ord,
                       gen_random_uuid() AS work_id, gen_random_uuid() AS lease_id
                FROM tenant_eligible AS te
                WHERE te.pool_rank <= v_room
            ),
            locked_runs AS MATERIALIZED (
                SELECT c.queued_seq, c.tenant, c.workflow_name, c.workflow_version, c.scope, c.invocation_id, c.queued_at, c.queue_kind, c.claim_ord, c.work_id, c.lease_id, t.tid
                FROM (
                    SELECT *
                    FROM chosen
                    ORDER BY tenant COLLATE "C", workflow_name COLLATE "C", workflow_version, scope COLLATE "C"
                    OFFSET 0
                ) AS c
                CROSS JOIN LATERAL (
                    SELECT wr.ctid AS tid
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = c.tenant
                      AND wr.workflow_name = c.workflow_name
                      AND wr.workflow_version = c.workflow_version
                      AND wr.scope >= c.scope
                      AND wr.scope <= c.scope
                      AND ($10 IS NULL OR wr.service_schema = $10)
                      AND wr.lease_id IS NULL
                      AND (
                          (c.queue_kind = 0 AND wr.status = 'Running' AND wr.revision = 1 AND wr.active_work_id IS NULL)
                          OR (c.queue_kind = 1 AND wr.status = 'Waiting' AND wr.revision >= 1 AND wr.active_work_id IS NOT NULL)
                          OR (c.queue_kind = 3 AND wr.status = 'Running' AND wr.revision >= 1 AND wr.active_work_id IS NULL))
                      AND EXISTS (
                          SELECT 1
                          FROM bifrost_allocation.generation AS g
                          WHERE g.tenant = wr.tenant
                            AND g.scope = CASE WHEN wr.service_schema = '' THEN ('wf:' || wr.workflow_name || '@' || wr.workflow_version::text || ':' || wr.scope) COLLATE "C" ELSE wr.scope END
                            AND g.generation = wr.generation)
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE OF wr SKIP LOCKED
                ) AS t
            ),
            decided AS MATERIALIZED (
                SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                FROM (SELECT count(*) AS held FROM locked_runs) AS locks
            ),
            deleted_queue AS (
                DELETE FROM bifrost_server.workflow_queue AS dq
                USING locked_runs AS lr
                WHERE dq.pool = $1::text
                  AND dq.queued_seq = lr.queued_seq
            ),
            updated_runs AS MATERIALIZED (
                UPDATE bifrost_server.workflow_run AS wr
                SET status = 'Running',
                    active_work_id = COALESCE(wr.active_work_id,
                        (SELECT q.reserved_work_id FROM bifrost_server.workflow_queue AS q
                         WHERE q.queued_seq = lr.queued_seq AND q.invocation_id = lr.invocation_id),
                        lr.work_id),
                    lease_id = lr.lease_id,
                    lease_expires_at = t.now + $6::interval,
                    attempt = CASE WHEN lr.queue_kind = 1 THEN wr.attempt ELSE 0 END,
                    updated_at = t.now
                FROM locked_runs AS lr
                CROSS JOIN decided AS t
                WHERE wr.ctid = lr.tid
                  AND wr.lease_id IS NULL
                RETURNING lr.claim_ord, lr.tenant, lr.workflow_name, lr.workflow_version, lr.scope, lr.queue_kind,
                          wr.active_work_id AS work_id, lr.invocation_id,
                          CASE WHEN lr.queue_kind = 1 THEN lr.queued_at ELSE t.now END AS taken_at,
                          t.now AS claimed_at, wr.run_id,
                          wr.lease_id, wr.lease_expires_at, wr.attempt,
                          wr.deployment_id, wr.graph_digest, wr.generation, wr.revision,
                          wr.current_node, wr.current_effect_scope, wr.staged_dispatch::text AS staged_text,
                          wr.run_origin::text AS origin_text
            ),
            retry_events AS (
                INSERT INTO bifrost_server.workflow_attempt_event (tenant, work_id, attempt, recorded_at, run_id, revision)
                SELECT ur.tenant, ur.work_id, 1, ur.taken_at, ur.run_id, ur.revision
                FROM updated_runs AS ur
                WHERE ur.queue_kind = 1
                UNION ALL
                SELECT ur.tenant, ur.work_id, ur.attempt + 1, ur.claimed_at, ur.run_id, ur.revision
                FROM updated_runs AS ur
                WHERE ur.queue_kind = 1 AND ur.attempt >= 1
                ON CONFLICT (tenant, work_id, attempt) DO NOTHING
            ),
            inserted_slots AS MATERIALIZED (
                INSERT INTO bifrost_server.workflow_slot
                    (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                SELECT ur.tenant, ur.work_id, ur.invocation_id, $1::text, ur.workflow_name, ur.workflow_version, ur.scope, ur.taken_at
                FROM updated_runs AS ur
                RETURNING tenant
            ),
            pool_bump AS (
                UPDATE bifrost_allocation.pool AS p
                SET active_count = p.active_count + cnt.total
                FROM (SELECT count(*)::integer AS total FROM inserted_slots HAVING count(*) > 0) AS cnt
                WHERE p.pool = $1::text
            ),
            tenant_bump AS (
                INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                SELECT $1::text, ins.tenant, count(*)::integer
                FROM inserted_slots AS ins
                GROUP BY ins.tenant
                ORDER BY ins.tenant COLLATE "C"
                ON CONFLICT (pool, tenant) DO UPDATE
                SET active_count = bifrost_allocation.pool_tenant_active.active_count + EXCLUDED.active_count
            ),
            turn_advance AS (
                INSERT INTO bifrost_server.workflow_pool_tenant_turn (pool, last_served_tenant)
                SELECT $1::text, last_claimed.tenant
                FROM (
                    SELECT ur.tenant
                    FROM updated_runs AS ur
                    WHERE $5::integer < $4::integer
                    ORDER BY ur.claim_ord DESC
                    LIMIT 1
                ) AS last_claimed
                ON CONFLICT (pool) DO UPDATE
                SET last_served_tenant = EXCLUDED.last_served_tenant
            )
            SELECT ur.tenant, ur.workflow_name, ur.workflow_version, ur.scope,
                   ur.work_id, ur.invocation_id, ur.taken_at,
                   ur.lease_id, ur.lease_expires_at, ur.attempt,
                   ur.deployment_id, ur.graph_digest, ur.generation, ur.revision,
                   ur.current_node, ur.current_effect_scope,
                   COALESCE(cp.state_envelope::text, '{}'),
                   COALESCE(cp.loop_iterations::text, '{}'),
                   ur.staged_text, ur.origin_text
            FROM updated_runs AS ur
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = ur.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            ORDER BY ur.claim_ord ASC;
        END
        $kernel$;
        """;

    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(SchemaObjects);
        migrationBuilder.Sql(ClaimQueuedLeasesV2);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
