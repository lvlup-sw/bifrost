// =============================================================================
// <copyright file="20261204000041_DispatchReviewHardening.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Hardens fast FIFO handoffs against concurrent lease-renewal tuple moves, routes unsharded
/// <c>supervisor_retry_at</c> intents through <c>open_work</c>, counts due shard-held retries
/// against tenant and key limits, and fences <c>workflow_pending</c> retirement ahead of
/// <c>intent</c> updates in <c>grant_workflow_batch</c>.
/// </summary>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000041_DispatchReviewHardening")]
internal sealed class DispatchReviewHardening : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE OR REPLACE FUNCTION bifrost_allocation.handoff_fast_fifo(
                p_tenants text[],
                p_work_ids uuid[],
                p_lease_ids uuid[],
                p_kinds smallint[],
                p_results text[],
                p_reasons text[],
                p_pool text,
                p_max_grants integer,
                p_replace_accepted_only boolean,
                p_pool_size integer,
                p_retention interval,
                p_lease_duration interval)
            RETURNS TABLE (
                finished boolean,
                tenant text,
                invocation_id uuid,
                work_id uuid,
                revision bigint,
                timestamp_utc timestamptz,
                lease_id uuid,
                payload text,
                lease_expires_at timestamptz)
            LANGUAGE plpgsql
            SET plan_cache_mode = force_generic_plan
            SET enable_seqscan = off
            SET enable_mergejoin = off
            SET enable_hashjoin = off
            AS $fn$
            #variable_conflict use_column
            DECLARE
                batch_now timestamptz := clock_timestamp();
            BEGIN
                RETURN QUERY
                /* handoff_workflow_batch */
                WITH pool_lock AS MATERIALIZED (
                    SELECT p.pool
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
                           i.invocation_id,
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
                    JOIN bifrost_allocation.intent AS i
                      ON i.tenant = u.tn AND i.work_id = u.wid
                    JOIN bifrost_allocation.generation AS g
                      ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                    WHERE i.pool = $7
                      AND i.outcome_kind IS NULL
                      AND i.lease_id = u.lid
                      AND i.lease_expires_at > batch_now
                    ORDER BY i.tenant, i.work_id
                    FOR NO KEY UPDATE OF i
                    FOR SHARE OF g
                ),
                grant_room AS (
                    SELECT CASE WHEN accepted = 0 THEN 0
                        ELSE greatest(0, least(
                            CASE WHEN $9::boolean THEN least($8::integer, accepted) ELSE $8::integer END,
                            $10::integer - greatest(0,
                                bifrost_allocation.locked_open_work_count($7, $10::integer + 128) - accepted)))
                    END AS room
                    FROM (SELECT count(*)::integer AS accepted FROM comp_prior) AS settled
                ),
                grant_locked AS MATERIALIZED (
                    SELECT wp.ctid AS pending_tid, eligible.intent_tid, wp.tenant, wp.invocation_id, wp.position
                    FROM bifrost_allocation.workflow_pending AS wp
                    CROSS JOIN LATERAL (
                        SELECT i.ctid AS intent_tid
                        FROM bifrost_allocation.intent AS i
                        JOIN bifrost_allocation.generation AS g
                          ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = wp.dispatch_generation
                        WHERE i.tenant = wp.tenant AND i.invocation_id = wp.invocation_id
                          AND i.admitted_at IS NULL
                          AND i.deadline > batch_now
                          AND (i.first_grant_after IS NULL OR i.first_grant_after <= batch_now)
                          AND i.external_recheck_at IS NULL
                        FOR SHARE OF g SKIP LOCKED
                        FOR UPDATE OF i SKIP LOCKED
                    ) AS eligible
                    WHERE wp.pool = $7
                      AND wp.dispatch_stripe = -2
                      AND wp.dispatch_deadline > batch_now
                    ORDER BY wp.position
                    LIMIT coalesce((SELECT gr.room FROM grant_room AS gr CROSS JOIN pool_lock), 0)
                    FOR UPDATE OF wp SKIP LOCKED
                ),
                grant_numbered AS MATERIALIZED (
                    SELECT n.pending_tid,
                           n.intent_tid,
                           n.tenant,
                           n.invocation_id,
                           n.ord,
                           bifrost_allocation.work_uuid_v7(batch_now, n.ord) AS wid,
                           gen_random_uuid() AS lid
                    FROM (
                        SELECT gl.pending_tid,
                               gl.intent_tid,
                               gl.tenant,
                               gl.invocation_id,
                               row_number() OVER (ORDER BY gl.position)::integer AS ord
                        FROM grant_locked AS gl
                    ) AS n
                ),
                delta AS (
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
                        admitted_at = CASE WHEN d.op_complete THEN i.admitted_at ELSE batch_now END,
                        ever_leased = CASE WHEN d.op_complete THEN i.ever_leased ELSE true END,
                        supervisor_waiting = CASE WHEN d.op_complete THEN i.supervisor_waiting ELSE false END,
                        fast_claim = CASE WHEN d.op_complete THEN i.fast_claim ELSE true END,
                        receipt_replay_until = CASE
                            WHEN d.op_complete THEN i.receipt_replay_until
                            WHEN $11::interval > interval '0' THEN batch_now + $11::interval
                        END,
                        external_recheck_at = NULL,
                        outcome_kind = CASE WHEN d.op_complete THEN d.kind ELSE i.outcome_kind END,
                        revision = CASE WHEN d.op_complete THEN i.revision + 1 ELSE i.revision END,
                        lease_id = CASE WHEN d.op_complete THEN NULL ELSE d.lid END,
                        fast_lease_id = CASE WHEN d.op_complete THEN i.fast_lease_id ELSE d.lid END,
                        lease_expires_at = CASE WHEN d.op_complete THEN NULL ELSE batch_now + $12::interval END,
                        completed_at = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN batch_now ELSE i.completed_at END,
                        result_reference = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN d.result_ref ELSE i.result_reference END,
                        outcome_reason = CASE WHEN d.op_complete AND i.revision = 0 AND d.fast_claim AND i.fast_lease_id IS NOT NULL THEN d.reason ELSE i.outcome_reason END
                    FROM delta AS d
                    WHERE i.ctid = d.intent_tid
                      AND ((d.op_complete AND i.outcome_kind IS NULL) OR (NOT d.op_complete AND i.work_id IS NULL))
                    RETURNING d.op_complete, d.pending_tid, i.tenant, i.invocation_id, i.work_id, i.revision,
                              d.kind, d.result_ref, d.reason, d.lid, i.payload, i.lease_expires_at,
                              d.fast_claim, i.fast_lease_id, d.ord
                ),
                missed_comp AS MATERIALIZED (
                    UPDATE bifrost_allocation.intent AS i
                    SET external_recheck_at = NULL,
                        outcome_kind = cp.kind,
                        revision = i.revision + 1,
                        lease_id = NULL,
                        lease_expires_at = NULL,
                        completed_at = CASE WHEN i.revision = 0 AND cp.fast_claim AND i.fast_lease_id IS NOT NULL THEN batch_now ELSE i.completed_at END,
                        result_reference = CASE WHEN i.revision = 0 AND cp.fast_claim AND i.fast_lease_id IS NOT NULL THEN cp.result_ref ELSE i.result_reference END,
                        outcome_reason = CASE WHEN i.revision = 0 AND cp.fast_claim AND i.fast_lease_id IS NOT NULL THEN cp.reason ELSE i.outcome_reason END
                    FROM comp_prior AS cp
                    WHERE (SELECT count(*) FROM comp_prior) > (SELECT count(*) FILTER (WHERE op_complete) FROM all_updated)
                      AND NOT EXISTS (
                          SELECT 1 FROM all_updated AS au
                          WHERE au.op_complete AND au.tenant = cp.tenant AND au.invocation_id = cp.invocation_id)
                      AND i.tenant = cp.tenant
                      AND i.invocation_id = cp.invocation_id
                      AND i.outcome_kind IS NULL
                      AND i.lease_id = cp.lease_id
                    RETURNING i.tenant, i.work_id, i.revision, cp.kind, cp.result_ref, cp.reason, cp.lease_id AS lid,
                              cp.fast_claim, i.fast_lease_id
                ),
                completed_rows AS (
                    SELECT u.tenant, u.work_id, u.revision, u.kind, u.result_ref, u.reason, u.lid, u.fast_claim, u.fast_lease_id
                    FROM all_updated AS u
                    WHERE u.op_complete
                    UNION ALL
                    SELECT m.tenant, m.work_id, m.revision, m.kind, m.result_ref, m.reason, m.lid, m.fast_claim, m.fast_lease_id
                    FROM missed_comp AS m
                ),
                written_outcomes AS (
                    INSERT INTO bifrost_allocation.outcome
                        (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                    SELECT c.tenant, c.work_id, c.revision, c.kind, c.result_ref, c.reason, c.lid, batch_now
                    FROM completed_rows AS c
                    WHERE NOT (c.fast_claim AND c.fast_lease_id IS NOT NULL AND c.revision = 1)
                ),
                all_journal AS (
                    INSERT INTO bifrost_allocation.attempt_event (tenant, work_id, sequence, attempt, kind, recorded_at, lease_fingerprint, outcome_revision)
                    SELECT c.tenant, c.work_id, 2, 1, 3, batch_now, NULL::bytea, c.revision
                    FROM completed_rows AS c
                    WHERE c.fast_claim AND c.fast_lease_id IS NULL
                    UNION ALL
                    SELECT c.tenant, c.work_id, e.sequence + 1, e.attempt, 3, batch_now, NULL::bytea, c.revision
                    FROM completed_rows AS c
                    CROSS JOIN LATERAL (
                        SELECT a.sequence, a.attempt, a.lease_fingerprint
                        FROM bifrost_allocation.attempt_event AS a
                        WHERE a.tenant = c.tenant AND a.work_id = c.work_id
                        ORDER BY a.sequence DESC
                        LIMIT 1
                    ) AS e
                    WHERE NOT c.fast_claim AND e.lease_fingerprint = sha256(uuid_send(c.lid))
                ),
                retire_pending AS (
                    DELETE FROM bifrost_allocation.workflow_pending AS q
                    USING all_updated AS u
                    WHERE NOT u.op_complete AND q.ctid = u.pending_tid
                )
                SELECT true AS finished, c.tenant, NULL::uuid AS invocation_id, c.work_id, c.revision, batch_now AS timestamp_utc,
                       NULL::uuid AS lease_id, NULL::text AS payload, NULL::timestamptz AS lease_expires_at
                FROM completed_rows AS c
                UNION ALL
                SELECT false AS finished, g.tenant, g.invocation_id, g.work_id, 0::bigint AS revision, batch_now AS timestamp_utc,
                       g.lid AS lease_id, g.payload, g.lease_expires_at
                FROM (
                    SELECT u.tenant, u.invocation_id, u.work_id, u.lid, u.payload, u.lease_expires_at, u.ord
                    FROM all_updated AS u
                    WHERE NOT u.op_complete
                    ORDER BY u.ord
                ) AS g;
            END
            $fn$;
            """);

        migrationBuilder.Sql("""
            LOCK TABLE bifrost_allocation.pool IN SHARE ROW EXCLUSIVE MODE;
            LOCK TABLE bifrost_allocation.pool_tenant_active IN SHARE ROW EXCLUSIVE MODE;
            LOCK TABLE bifrost_allocation.intent IN SHARE ROW EXCLUSIVE MODE;
            LOCK TABLE bifrost_allocation.open_work IN SHARE ROW EXCLUSIVE MODE;

            INSERT INTO bifrost_allocation.open_work (pool, tenant, work_id, invocation_id, fairness_key, supervisor_retry_at)
            SELECT i.pool, i.tenant, i.work_id, i.invocation_id, i.fairness_key, i.supervisor_retry_at
            FROM bifrost_allocation.intent AS i
            WHERE i.work_id IS NOT NULL
              AND i.outcome_kind IS NULL
              AND i.dispatch_shard IS NULL
              AND i.fast_claim
              AND i.fairness_key IS NULL
              AND i.supervisor_retry_at IS NOT NULL
            ON CONFLICT (pool, tenant, work_id) DO UPDATE
            SET supervisor_retry_at = EXCLUDED.supervisor_retry_at;

            UPDATE bifrost_allocation.pool AS p
            SET active_count = greatest(0, p.active_count - d.cnt)
            FROM (
                SELECT i.pool, count(*)::integer AS cnt
                FROM bifrost_allocation.intent AS i
                WHERE i.work_id IS NOT NULL
                  AND i.outcome_kind IS NULL
                  AND i.dispatch_shard IS NULL
                  AND i.fast_claim
                  AND i.fairness_key IS NULL
                  AND i.supervisor_retry_at IS NOT NULL
                GROUP BY i.pool
                ORDER BY i.pool COLLATE "C"
            ) AS d
            WHERE p.pool = d.pool;

            UPDATE bifrost_allocation.pool_tenant_active AS pta
            SET active_count = greatest(0, pta.active_count - d.cnt)
            FROM (
                SELECT i.pool, i.tenant, count(*)::integer AS cnt
                FROM bifrost_allocation.intent AS i
                WHERE i.work_id IS NOT NULL
                  AND i.outcome_kind IS NULL
                  AND i.dispatch_shard IS NULL
                  AND i.fast_claim
                  AND i.fairness_key IS NULL
                  AND i.supervisor_retry_at IS NOT NULL
                GROUP BY i.pool, i.tenant
                ORDER BY i.pool COLLATE "C", i.tenant COLLATE "C"
            ) AS d
            WHERE pta.pool = d.pool AND pta.tenant = d.tenant;

            CREATE OR REPLACE FUNCTION bifrost_allocation.clean_deleted_open_work()
            RETURNS trigger
            LANGUAGE plpgsql
            SET enable_seqscan = off
            SET jit = off
            AS $$
            BEGIN
                IF EXISTS (
                    SELECT 1 FROM old_rows
                    WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL
                      AND fast_claim AND fairness_key IS NULL AND supervisor_retry_at IS NULL) THEN
                    UPDATE bifrost_allocation.pool AS p
                    SET active_count = greatest(0, p.active_count - d.cnt)
                    FROM (
                        SELECT o.pool, count(*)::integer AS cnt
                        FROM old_rows AS o
                        WHERE o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL
                          AND o.fast_claim AND o.fairness_key IS NULL AND o.supervisor_retry_at IS NULL
                        GROUP BY o.pool
                        ORDER BY o.pool COLLATE "C"
                    ) AS d
                    WHERE p.pool = d.pool;

                    UPDATE bifrost_allocation.pool_tenant_active AS pta
                    SET active_count = greatest(0, pta.active_count - d.cnt)
                    FROM (
                        SELECT o.pool, o.tenant, count(*)::integer AS cnt
                        FROM old_rows AS o
                        WHERE o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL
                          AND o.fast_claim AND o.fairness_key IS NULL AND o.supervisor_retry_at IS NULL
                        GROUP BY o.pool, o.tenant
                        ORDER BY o.pool COLLATE "C", o.tenant COLLATE "C"
                    ) AS d
                    WHERE pta.pool = d.pool AND pta.tenant = d.tenant;
                END IF;

                IF EXISTS (
                    SELECT 1 FROM old_rows
                    WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL
                      AND (NOT fast_claim OR fairness_key IS NOT NULL OR supervisor_retry_at IS NOT NULL)) THEN
                    WITH closed AS MATERIALIZED (
                        SELECT DISTINCT o.pool, o.tenant, o.work_id
                        FROM old_rows AS o
                        WHERE o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL
                          AND (NOT o.fast_claim OR o.fairness_key IS NOT NULL OR o.supervisor_retry_at IS NOT NULL)
                    )
                    DELETE FROM bifrost_allocation.open_work AS ow
                    USING closed
                    WHERE ow.pool = closed.pool AND ow.tenant = closed.tenant AND ow.work_id = closed.work_id;
                END IF;

                IF EXISTS (SELECT 1 FROM old_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) THEN
                    WITH closed AS MATERIALIZED (
                        SELECT DISTINCT o.pool, o.tenant, o.work_id
                        FROM old_rows AS o
                        WHERE o.work_id IS NOT NULL AND outcome_kind IS NULL AND o.dispatch_shard IS NOT NULL
                    )
                    DELETE FROM bifrost_allocation.shard_held_work AS sw
                    USING closed
                    WHERE sw.pool = closed.pool AND sw.tenant = closed.tenant AND sw.work_id = closed.work_id;
                END IF;

                RETURN NULL;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.log_inserted_work()
            RETURNS trigger
            LANGUAGE plpgsql
            SET jit = off
            AS $$
            DECLARE
                kernel_counts boolean;
            BEGIN
                kernel_counts := coalesce(current_setting('bifrost.kernel_counts', true), '') = 'on';
                IF kernel_counts AND NOT EXISTS (
                    SELECT 1 FROM new_rows
                    WHERE NOT (work_id IS NOT NULL AND dispatch_shard IS NULL AND fast_claim AND fairness_key IS NULL AND supervisor_retry_at IS NULL)) THEN
                    RETURN NULL;
                END IF;

                IF NOT kernel_counts AND EXISTS (
                    SELECT 1 FROM new_rows
                    WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL
                      AND fast_claim AND fairness_key IS NULL AND supervisor_retry_at IS NULL) THEN
                    INSERT INTO bifrost_allocation.pool (pool, active_count)
                    SELECT d.pool, d.cnt
                    FROM (
                        SELECT n.pool, count(*)::integer AS cnt
                        FROM new_rows AS n
                        WHERE n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL
                          AND n.fast_claim AND n.fairness_key IS NULL AND n.supervisor_retry_at IS NULL
                        GROUP BY n.pool
                        ORDER BY n.pool COLLATE "C"
                    ) AS d
                    ON CONFLICT (pool) DO UPDATE
                    SET active_count = bifrost_allocation.pool.active_count + EXCLUDED.active_count;

                    INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                    SELECT d.pool, d.tenant, d.cnt
                    FROM (
                        SELECT n.pool, n.tenant, count(*)::integer AS cnt
                        FROM new_rows AS n
                        WHERE n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL
                          AND n.fast_claim AND n.fairness_key IS NULL AND n.supervisor_retry_at IS NULL
                        GROUP BY n.pool, n.tenant
                        ORDER BY n.pool COLLATE "C", n.tenant COLLATE "C"
                    ) AS d
                    ON CONFLICT (pool, tenant) DO UPDATE
                    SET active_count = bifrost_allocation.pool_tenant_active.active_count + EXCLUDED.active_count;
                END IF;

                IF EXISTS (
                    SELECT 1 FROM new_rows
                    WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL
                      AND (NOT fast_claim OR fairness_key IS NOT NULL OR supervisor_retry_at IS NOT NULL)) THEN
                    INSERT INTO bifrost_allocation.open_work (pool, tenant, work_id, invocation_id, fairness_key, supervisor_retry_at)
                    SELECT n.pool, n.tenant, n.work_id, n.invocation_id, n.fairness_key, n.supervisor_retry_at
                    FROM new_rows AS n
                    WHERE n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL
                      AND (NOT n.fast_claim OR n.fairness_key IS NOT NULL OR n.supervisor_retry_at IS NOT NULL)
                    ON CONFLICT (pool, tenant, work_id) DO UPDATE
                    SET supervisor_retry_at = EXCLUDED.supervisor_retry_at;
                END IF;

                IF EXISTS (SELECT 1 FROM new_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) THEN
                    INSERT INTO bifrost_allocation.shard_held_work (pool, tenant, work_id, invocation_id)
                    SELECT n.pool, n.tenant, n.work_id, n.invocation_id
                    FROM new_rows AS n
                    WHERE n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NOT NULL
                    ON CONFLICT (pool, tenant, work_id) DO NOTHING;
                END IF;

                IF EXISTS (SELECT 1 FROM new_rows WHERE work_id IS NOT NULL AND NOT fast_claim) THEN
                    INSERT INTO bifrost_allocation.work_history (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission)
                    SELECT n.tenant, n.work_id, 1, 'admitted', n.admitted_at,
                        jsonb_build_object('state', 'pending', 'attempts', 0, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', n.first_grant_after),
                        true
                    FROM new_rows AS n
                    WHERE n.work_id IS NOT NULL AND NOT n.fast_claim;
                END IF;

                RETURN NULL;
            END
            $$;

            CREATE OR REPLACE FUNCTION bifrost_allocation.log_admitted_work()
            RETURNS trigger
            LANGUAGE plpgsql
            SET enable_seqscan = off
            SET jit = off
            AS $$
            DECLARE
                rec record;
                kernel_counts boolean;
            BEGIN
                kernel_counts := coalesce(current_setting('bifrost.kernel_counts', true), '') = 'on';
                IF kernel_counts AND NOT EXISTS (
                    SELECT 1 FROM new_rows
                    WHERE NOT (work_id IS NOT NULL AND dispatch_shard IS NULL AND fast_claim AND fairness_key IS NULL AND supervisor_retry_at IS NULL)) THEN
                    RETURN NULL;
                END IF;

                IF NOT EXISTS (SELECT FROM old_rows WHERE work_id IS NOT NULL)
                   AND NOT EXISTS (SELECT FROM new_rows WHERE NOT fast_claim OR work_id IS NULL
                                   OR outcome_kind IS NULL OR dispatch_shard IS NOT NULL) THEN
                    RETURN NULL;
                END IF;

                IF NOT kernel_counts AND EXISTS (
                    SELECT 1
                    FROM old_rows AS o
                    JOIN new_rows AS n USING (tenant, invocation_id)
                    WHERE (o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND o.fast_claim AND o.fairness_key IS NULL AND o.supervisor_retry_at IS NULL)
                       <> (n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND n.fast_claim AND n.fairness_key IS NULL AND n.supervisor_retry_at IS NULL)) THEN
                    INSERT INTO bifrost_allocation.pool (pool, active_count)
                    SELECT pd.pool, greatest(0, pd.delta)
                    FROM (
                        SELECT n.pool,
                               sum((CASE WHEN n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND n.fast_claim AND n.fairness_key IS NULL AND n.supervisor_retry_at IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND o.fast_claim AND o.fairness_key IS NULL AND o.supervisor_retry_at IS NULL THEN 1 ELSE 0 END))::integer AS delta
                        FROM old_rows AS o
                        JOIN new_rows AS n USING (tenant, invocation_id)
                        GROUP BY n.pool
                        HAVING sum((CASE WHEN n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND n.fast_claim AND n.fairness_key IS NULL AND n.supervisor_retry_at IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND o.fast_claim AND o.fairness_key IS NULL AND o.supervisor_retry_at IS NULL THEN 1 ELSE 0 END)) <> 0
                        ORDER BY n.pool COLLATE "C"
                    ) AS pd
                    ON CONFLICT (pool) DO UPDATE
                    SET active_count = greatest(0, bifrost_allocation.pool.active_count + (
                        SELECT sum((CASE WHEN n2.work_id IS NOT NULL AND n2.outcome_kind IS NULL AND n2.dispatch_shard IS NULL AND n2.fast_claim AND n2.fairness_key IS NULL AND n2.supervisor_retry_at IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o2.work_id IS NOT NULL AND o2.outcome_kind IS NULL AND o2.dispatch_shard IS NULL AND o2.fast_claim AND o2.fairness_key IS NULL AND o2.supervisor_retry_at IS NULL THEN 1 ELSE 0 END))::integer
                        FROM old_rows AS o2
                        JOIN new_rows AS n2 USING (tenant, invocation_id)
                        WHERE n2.pool = EXCLUDED.pool));

                    INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                    SELECT td.pool, td.tenant, greatest(0, td.delta)
                    FROM (
                        SELECT n.pool, n.tenant,
                               sum((CASE WHEN n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND n.fast_claim AND n.fairness_key IS NULL AND n.supervisor_retry_at IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND o.fast_claim AND o.fairness_key IS NULL AND o.supervisor_retry_at IS NULL THEN 1 ELSE 0 END))::integer AS delta
                        FROM old_rows AS o
                        JOIN new_rows AS n USING (tenant, invocation_id)
                        GROUP BY n.pool, n.tenant
                        HAVING sum((CASE WHEN n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND n.fast_claim AND n.fairness_key IS NULL AND n.supervisor_retry_at IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND o.fast_claim AND o.fairness_key IS NULL AND o.supervisor_retry_at IS NULL THEN 1 ELSE 0 END)) <> 0
                        ORDER BY n.pool COLLATE "C", n.tenant COLLATE "C"
                    ) AS td
                    ON CONFLICT (pool, tenant) DO UPDATE
                    SET active_count = greatest(0, bifrost_allocation.pool_tenant_active.active_count + (
                        SELECT sum((CASE WHEN n2.work_id IS NOT NULL AND n2.outcome_kind IS NULL AND n2.dispatch_shard IS NULL AND n2.fast_claim AND n2.fairness_key IS NULL AND n2.supervisor_retry_at IS NULL THEN 1 ELSE 0 END)
                                 - (CASE WHEN o2.work_id IS NOT NULL AND o2.outcome_kind IS NULL AND o2.dispatch_shard IS NULL AND o2.fast_claim AND o2.fairness_key IS NULL AND o2.supervisor_retry_at IS NULL THEN 1 ELSE 0 END))::integer
                        FROM old_rows AS o2
                        JOIN new_rows AS n2 USING (tenant, invocation_id)
                        WHERE n2.pool = EXCLUDED.pool AND n2.tenant = EXCLUDED.tenant));
                END IF;

                IF NOT EXISTS (
                    SELECT FROM old_rows o FULL JOIN new_rows n USING (tenant, invocation_id)
                    WHERE (n.fast_claim AND n.work_id IS NOT NULL AND n.pool = o.pool
                       AND o.outcome_kind IS NULL AND o.fairness_key IS NULL AND n.fairness_key IS NULL
                       AND o.supervisor_retry_at IS NULL AND n.supervisor_retry_at IS NULL
                       AND ((o.work_id IS NULL AND n.outcome_kind IS NULL)
                         OR (o.fast_claim AND o.work_id = n.work_id AND n.outcome_kind IS NOT NULL
                             AND n.dispatch_shard IS NULL))) IS NOT TRUE
                ) THEN
                    IF EXISTS (SELECT FROM new_rows WHERE dispatch_shard IS NOT NULL)
                       OR EXISTS (SELECT FROM old_rows WHERE dispatch_shard IS NOT NULL) THEN
                        INSERT INTO bifrost_allocation.shard_held_work (pool, tenant, work_id, invocation_id)
                        SELECT pool, tenant, work_id, invocation_id FROM new_rows WHERE dispatch_shard IS NOT NULL;

                        DELETE FROM bifrost_allocation.shard_held_work h USING old_rows o
                        WHERE o.dispatch_shard IS NOT NULL AND h.pool = o.pool
                          AND h.tenant = o.tenant AND h.work_id = o.work_id;
                    END IF;

                    RETURN NULL;
                END IF;

                IF EXISTS (
                    SELECT 1 FROM new_rows
                    WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL
                      AND (NOT fast_claim OR fairness_key IS NOT NULL OR supervisor_retry_at IS NOT NULL)) THEN
                    IF EXISTS (
                        SELECT 1
                        FROM (SELECT tenant, invocation_id FROM old_rows
                              WHERE NOT (work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL AND (NOT fast_claim OR fairness_key IS NOT NULL OR supervisor_retry_at IS NOT NULL))) AS o
                        JOIN (SELECT tenant, invocation_id FROM new_rows
                              WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL AND (NOT fast_claim OR fairness_key IS NOT NULL OR supervisor_retry_at IS NOT NULL)) AS n
                            USING (tenant, invocation_id)) THEN
                        INSERT INTO bifrost_allocation.open_work (pool, tenant, work_id, invocation_id, fairness_key, supervisor_retry_at)
                        SELECT n.pool, n.tenant, n.work_id, n.invocation_id, n.fairness_key, n.supervisor_retry_at
                        FROM (SELECT tenant, invocation_id FROM old_rows
                              WHERE NOT (work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL AND (NOT fast_claim OR fairness_key IS NOT NULL OR supervisor_retry_at IS NOT NULL))) AS o
                        JOIN (SELECT pool, tenant, work_id, invocation_id, fairness_key, supervisor_retry_at FROM new_rows
                              WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NULL AND (NOT fast_claim OR fairness_key IS NOT NULL OR supervisor_retry_at IS NOT NULL)) AS n
                            USING (tenant, invocation_id)
                        ON CONFLICT (pool, tenant, work_id) DO UPDATE
                        SET supervisor_retry_at = EXCLUDED.supervisor_retry_at;
                    END IF;
                END IF;

                IF EXISTS (
                    SELECT 1
                    FROM old_rows AS o
                    JOIN new_rows AS n USING (tenant, invocation_id)
                    WHERE o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL
                      AND (NOT o.fast_claim OR o.fairness_key IS NOT NULL OR o.supervisor_retry_at IS NOT NULL)
                      AND n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL
                      AND (NOT n.fast_claim OR n.fairness_key IS NOT NULL OR n.supervisor_retry_at IS NOT NULL)
                      AND o.supervisor_retry_at IS DISTINCT FROM n.supervisor_retry_at) THEN
                    UPDATE bifrost_allocation.open_work AS ow
                    SET supervisor_retry_at = n.supervisor_retry_at
                    FROM old_rows AS o
                    JOIN new_rows AS n USING (tenant, invocation_id)
                    WHERE o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL
                      AND (NOT o.fast_claim OR o.fairness_key IS NOT NULL OR o.supervisor_retry_at IS NOT NULL)
                      AND n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL
                      AND (NOT n.fast_claim OR n.fairness_key IS NOT NULL OR n.supervisor_retry_at IS NOT NULL)
                      AND o.supervisor_retry_at IS DISTINCT FROM n.supervisor_retry_at
                      AND ow.pool = n.pool AND ow.tenant = n.tenant AND ow.work_id = n.work_id;
                END IF;

                IF EXISTS (
                    SELECT 1
                    FROM old_rows AS o
                    JOIN new_rows AS n USING (tenant, invocation_id)
                    WHERE (o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND (NOT o.fast_claim OR o.fairness_key IS NOT NULL OR o.supervisor_retry_at IS NOT NULL))
                      AND NOT (n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND (NOT n.fast_claim OR n.fairness_key IS NOT NULL OR n.supervisor_retry_at IS NOT NULL))) THEN
                    WITH closed AS MATERIALIZED (
                        SELECT DISTINCT o.pool, o.tenant, o.work_id
                        FROM old_rows AS o
                        JOIN new_rows AS n USING (tenant, invocation_id)
                        WHERE (o.work_id IS NOT NULL AND o.outcome_kind IS NULL AND o.dispatch_shard IS NULL AND (NOT o.fast_claim OR o.fairness_key IS NOT NULL OR o.supervisor_retry_at IS NOT NULL))
                          AND NOT (n.work_id IS NOT NULL AND n.outcome_kind IS NULL AND n.dispatch_shard IS NULL AND (NOT n.fast_claim OR n.fairness_key IS NOT NULL OR n.supervisor_retry_at IS NOT NULL))
                    )
                    DELETE FROM bifrost_allocation.open_work AS ow
                    USING closed
                    WHERE ow.pool = closed.pool AND ow.tenant = closed.tenant AND ow.work_id = closed.work_id;
                END IF;

                IF EXISTS (SELECT 1 FROM new_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) THEN
                    INSERT INTO bifrost_allocation.shard_held_work (pool, tenant, work_id, invocation_id)
                    SELECT n.pool, n.tenant, n.work_id, n.invocation_id
                    FROM (SELECT tenant, invocation_id FROM old_rows WHERE work_id IS NULL OR dispatch_shard IS NULL) AS o
                    JOIN (SELECT pool, tenant, work_id, invocation_id FROM new_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) AS n
                        USING (tenant, invocation_id)
                    ON CONFLICT (pool, tenant, work_id) DO NOTHING;
                END IF;

                IF EXISTS (SELECT 1 FROM old_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) THEN
                    WITH released AS MATERIALIZED (
                        SELECT DISTINCT o.pool, o.tenant, o.work_id
                        FROM (SELECT pool, tenant, invocation_id, work_id FROM old_rows WHERE work_id IS NOT NULL AND outcome_kind IS NULL AND dispatch_shard IS NOT NULL) AS o
                        JOIN (SELECT tenant, invocation_id FROM new_rows WHERE outcome_kind IS NOT NULL OR dispatch_shard IS NULL) AS n
                            USING (tenant, invocation_id)
                    )
                    DELETE FROM bifrost_allocation.shard_held_work AS sw
                    USING released
                    WHERE sw.pool = released.pool AND sw.tenant = released.tenant AND sw.work_id = released.work_id;
                END IF;

                IF EXISTS (SELECT 1 FROM new_rows WHERE work_id IS NOT NULL AND NOT fast_claim) THEN
                    IF EXISTS (
                        SELECT 1
                        FROM (SELECT tenant, invocation_id FROM old_rows WHERE work_id IS NULL) AS o
                        JOIN (SELECT tenant, invocation_id FROM new_rows WHERE work_id IS NOT NULL AND NOT fast_claim) AS n
                            USING (tenant, invocation_id)) THEN
                        INSERT INTO bifrost_allocation.work_history (tenant, work_id, revision, kind, recorded_at, snapshot, from_admission)
                        SELECT n.tenant, n.work_id, 1, 'admitted', n.admitted_at,
                            jsonb_build_object('state', 'pending', 'attempts', 0, 'failures', 0, 'waits', 0, 'permit', false, 'eligible', n.first_grant_after),
                            true
                        FROM (SELECT tenant, invocation_id FROM old_rows WHERE work_id IS NULL) AS o
                        JOIN (SELECT * FROM new_rows WHERE work_id IS NOT NULL AND NOT fast_claim) AS n
                            USING (tenant, invocation_id);
                    END IF;

                    FOR rec IN
                        SELECT DISTINCT n.tenant, n.work_id
                        FROM (SELECT tenant, invocation_id FROM old_rows WHERE fast_claim) AS o
                        JOIN (SELECT tenant, invocation_id, work_id FROM new_rows WHERE NOT fast_claim AND work_id IS NOT NULL) AS n
                            USING (tenant, invocation_id)
                    LOOP
                        PERFORM bifrost_allocation.materialize_fast_claim_history(rec.tenant, rec.work_id);
                    END LOOP;
                END IF;

                IF EXISTS (SELECT 1 FROM new_rows WHERE outcome_kind IS NOT NULL AND dispatch_shard IS NOT NULL) THEN
                    IF EXISTS (
                        SELECT 1
                        FROM (SELECT tenant, invocation_id, pool, dispatch_shard FROM old_rows WHERE outcome_kind IS NULL AND dispatch_shard IS NOT NULL) AS o
                        JOIN (SELECT tenant, invocation_id FROM new_rows WHERE outcome_kind IS NOT NULL AND dispatch_shard IS NOT NULL) AS n
                            USING (tenant, invocation_id)) THEN
                        UPDATE bifrost_allocation.pool_shard AS ps
                        SET active_count = greatest(0, ps.active_count - d.cnt)
                        FROM (
                            SELECT o.pool, o.dispatch_shard::integer AS shard, count(*)::integer AS cnt
                            FROM new_rows AS n
                            JOIN old_rows AS o USING (tenant, invocation_id)
                            WHERE o.outcome_kind IS NULL AND n.outcome_kind IS NOT NULL
                              AND o.dispatch_shard IS NOT NULL AND n.dispatch_shard IS NOT NULL
                            GROUP BY o.pool, o.dispatch_shard
                        ) AS d
                        WHERE ps.pool = d.pool AND ps.shard = d.shard;

                        UPDATE bifrost_allocation.pool_shard_key AS psk
                        SET active_count = greatest(0, psk.active_count - d.cnt)
                        FROM (
                            SELECT o.pool, o.dispatch_shard::integer AS shard, o.tenant, coalesce(o.fairness_key, '') AS key, count(*)::integer AS cnt
                            FROM new_rows AS n
                            JOIN old_rows AS o USING (tenant, invocation_id)
                            WHERE o.outcome_kind IS NULL AND n.outcome_kind IS NOT NULL
                              AND o.dispatch_shard IS NOT NULL AND n.dispatch_shard IS NOT NULL
                              AND o.supervisor_retry_at IS NULL
                            GROUP BY o.pool, o.dispatch_shard, o.tenant, coalesce(o.fairness_key, '')
                        ) AS d
                        WHERE psk.pool = d.pool AND psk.shard = d.shard AND psk.tenant = d.tenant AND psk.key = d.key;
                    END IF;
                END IF;

                IF EXISTS (
                    SELECT 1
                    FROM old_rows AS o
                    JOIN new_rows AS n USING (tenant, invocation_id)
                    WHERE o.outcome_kind IS NULL AND n.outcome_kind IS NULL AND o.work_id IS NOT NULL
                      AND o.dispatch_shard IS NOT NULL AND n.dispatch_shard = o.dispatch_shard
                      AND (o.supervisor_retry_at IS NULL) <> (n.supervisor_retry_at IS NULL)) THEN
                    UPDATE bifrost_allocation.pool_shard_key AS psk
                    SET active_count = greatest(0, psk.active_count + d.delta)
                    FROM (
                        SELECT o.pool, o.dispatch_shard::integer AS shard, o.tenant, coalesce(o.fairness_key, '') AS key,
                               sum(CASE WHEN n.supervisor_retry_at IS NULL THEN 1 ELSE -1 END)::integer AS delta
                        FROM old_rows AS o
                        JOIN new_rows AS n USING (tenant, invocation_id)
                        WHERE o.outcome_kind IS NULL AND n.outcome_kind IS NULL AND o.work_id IS NOT NULL
                          AND o.dispatch_shard IS NOT NULL AND n.dispatch_shard = o.dispatch_shard
                          AND (o.supervisor_retry_at IS NULL) <> (n.supervisor_retry_at IS NULL)
                        GROUP BY o.pool, o.dispatch_shard, o.tenant, coalesce(o.fairness_key, '')
                    ) AS d
                    WHERE psk.pool = d.pool AND psk.shard = d.shard AND psk.tenant = d.tenant AND psk.key = d.key
                      AND d.delta <> 0;
                END IF;

                RETURN NULL;
            END
            $$;
            """);

        migrationBuilder.Sql("""
            DO $patch$
            DECLARE
                definition text;
                rewritten text;
                fast_unsharded text := 'AND i.dispatch_shard IS NULL AND i.fast_claim AND i.fairness_key IS NULL';
                psk_scan text := 'UNION ALL\s+SELECT psk\.tenant, psk\.key, true, false\s+'
                    || 'FROM bifrost_allocation\.pool_shard_key AS psk\s+'
                    || 'CROSS JOIN LATERAL generate_series\(1, psk\.active_count\)\s+'
                    || 'WHERE psk\.pool = p_pool AND psk\.active_count > 0';
                psk_with_retries text := 'UNION ALL SELECT psk.tenant, psk.key, true, false '
                    || 'FROM bifrost_allocation.pool_shard_key AS psk '
                    || 'CROSS JOIN LATERAL generate_series(1, psk.active_count) '
                    || 'WHERE psk.pool = p_pool AND psk.active_count > 0 '
                    || 'UNION ALL SELECT i.tenant, coalesce(i.fairness_key, ''''), true, false '
                    || 'FROM bifrost_allocation.shard_held_work AS sw '
                    || 'JOIN bifrost_allocation.intent AS i ON i.tenant = sw.tenant AND i.invocation_id = sw.invocation_id '
                    || 'WHERE sw.pool = p_pool AND i.outcome_kind IS NULL AND i.dispatch_shard IS NOT NULL '
                    || 'AND i.supervisor_retry_at IS NOT NULL AND i.supervisor_retry_at <= clock_timestamp()';
                settle_pattern text := '\),\s*changed AS \(\s*UPDATE bifrost_allocation\.intent AS i\s+'
                    || 'SET work_id = p\.wid,\s+'
                    || 'admitted_at = p\.admitted,\s+'
                    || 'supervisor_waiting = false,\s+'
                    || 'fast_claim = p_claim,\s+'
                    || 'receipt_replay_until = CASE WHEN p_retention > interval ''0'' THEN p\.admitted \+ p_retention END,\s+'
                    || 'external_recheck_at = CASE WHEN p_claim THEN NULL ELSE i\.external_recheck_at END,\s+'
                    || 'lease_id = CASE WHEN p_claim THEN p\.lid ELSE i\.lease_id END,\s+'
                    || 'fast_lease_id = CASE WHEN p_claim THEN p\.lid END,\s+'
                    || 'lease_expires_at = CASE WHEN p_claim THEN p\.admitted \+ p_lease_duration ELSE i\.lease_expires_at END\s+'
                    || 'FROM plan AS p\s+'
                    || 'WHERE i\.tenant = p\.tenant AND i\.invocation_id = p\.vid AND i\.work_id IS NULL AND i\.deadline > p\.admitted\s+'
                    || 'RETURNING i\.tenant, i\.invocation_id, i\.work_id, i\.admitted_at, i\.lease_id, i\.payload, i\.lease_expires_at\s+'
                    || '\),\s*retire AS \(\s*'
                    || 'DELETE FROM bifrost_allocation\.workflow_pending AS q\s+'
                    || 'USING changed AS c\s+'
                    || 'WHERE q\.tenant = c\.tenant AND q\.invocation_id = c\.invocation_id\s+'
                    || '\),\s*rotate AS \(';
                settle_replacement text := '), retire AS ('
                    || E'\n        DELETE FROM bifrost_allocation.workflow_pending AS q'
                    || E'\n        USING plan AS p'
                    || E'\n        WHERE q.tenant = p.tenant AND q.invocation_id = p.vid AND q.pool = p_pool'
                    || E'\n        RETURNING q.tenant, q.invocation_id'
                    || E'\n    ), changed AS ('
                    || E'\n        UPDATE bifrost_allocation.intent AS i'
                    || E'\n        SET work_id = p.wid,'
                    || E'\n            admitted_at = p.admitted,'
                    || E'\n            supervisor_waiting = false,'
                    || E'\n            fast_claim = p_claim,'
                    || E'\n            receipt_replay_until = CASE WHEN p_retention > interval ''0'' THEN p.admitted + p_retention END,'
                    || E'\n            external_recheck_at = CASE WHEN p_claim THEN NULL ELSE i.external_recheck_at END,'
                    || E'\n            lease_id = CASE WHEN p_claim THEN p.lid ELSE i.lease_id END,'
                    || E'\n            fast_lease_id = CASE WHEN p_claim THEN p.lid END,'
                    || E'\n            lease_expires_at = CASE WHEN p_claim THEN p.admitted + p_lease_duration ELSE i.lease_expires_at END'
                    || E'\n        FROM plan AS p'
                    || E'\n        JOIN retire AS r ON r.tenant = p.tenant AND r.invocation_id = p.vid'
                    || E'\n        WHERE i.tenant = p.tenant AND i.invocation_id = p.vid AND i.work_id IS NULL AND i.deadline > p.admitted'
                    || E'\n        RETURNING i.tenant, i.invocation_id, i.work_id, i.admitted_at, i.lease_id, i.payload, i.lease_expires_at'
                    || E'\n    ), rotate AS (';
                bare_unclaimed text := 'WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL)';
                eligible_unclaimed text := 'WHERE i.tenant = p.tenant AND i.invocation_id = p.invocation_id AND i.work_id IS NULL'
                    || ' AND i.deadline > clock_timestamp()'
                    || ' AND (p_max_window IS NULL OR (i.deadline - clock_timestamp()) <= p_max_window)'
                    || ' AND (NOT p_claim OR ((i.first_grant_after IS NULL OR i.first_grant_after <= clock_timestamp()) AND i.external_recheck_at IS NULL)))';
            BEGIN
                definition := pg_get_functiondef('bifrost_allocation.ensure_pool_shards'::regproc);
                IF regexp_count(definition, fast_unsharded, 1, 'q') <> 2 THEN
                    RAISE EXCEPTION 'ensure_pool_shards does not have the expected unsharded fast_claim predicates.';
                END IF;
                rewritten := replace(definition, fast_unsharded, fast_unsharded || ' AND i.supervisor_retry_at IS NULL');
                EXECUTE rewritten;

                definition := pg_get_functiondef('bifrost_allocation.grant_workflow_batch'::regproc);
                IF regexp_count(definition, psk_scan) <> 2 THEN
                    RAISE EXCEPTION 'grant_workflow_batch does not have the expected pool_shard_key occupancy scans.';
                END IF;
                rewritten := regexp_replace(definition, psk_scan, psk_with_retries, 'g');

                IF regexp_count(rewritten, settle_pattern) <> 1 THEN
                    RAISE EXCEPTION 'grant_workflow_batch does not have the expected changed/retire CTE settlement.';
                END IF;
                rewritten := regexp_replace(rewritten, settle_pattern, settle_replacement);

                IF regexp_count(rewritten, bare_unclaimed, 1, 'q') <> 7 THEN
                    RAISE EXCEPTION 'grant_workflow_batch does not have the expected fallback unclaimed predicates.';
                END IF;
                rewritten := replace(rewritten, bare_unclaimed, eligible_unclaimed);
                EXECUTE rewritten;
            END
            $patch$;
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 41,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
