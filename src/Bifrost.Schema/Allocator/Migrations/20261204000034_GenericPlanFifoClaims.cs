// =============================================================================
// <copyright file="20261204000034_GenericPlanFifoClaims.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Allocator.Migrations;

/// <summary>
/// Moves the <c>Fifo</c> lock-wake claim and the <c>Fifo</c> handoff into <c>bifrost_allocation.lock_wake_fifo</c> and
/// <c>bifrost_allocation.handoff_fast_fifo</c>, which run their statements on cached generic plans.
/// </summary>
/// <remarks>
/// <para>
/// Each claim first reads a window of pending rows of the pool from <c>workflow_pending</c> alone, in position order
/// through the <c>(pool, position)</c> index, limited to the claim size plus 4. Then it checks and locks the eligible
/// rows of the window. The tail continues after the window only when the window is full and short of eligible rows,
/// for example behind rows that are not yet due. The window rows come first, so the claim grants the same rows in the
/// same order as one ordered scan. Without the window, a history of finished intents made the planner sort every
/// eligible pending row of the pool on each claim.
/// </para>
/// <para>
/// A generic plan does not know the <c>LIMIT</c> value, so under the default <c>plan_cache_mode</c> its estimate grows
/// with the pending backlog. On a deep backlog the custom plan wins and PostgreSQL plans the whole statement again on
/// every call: a 20,000-job <c>Fifo</c> drain at a window of four spent 2.4 ms planning each four-job batch. The
/// <c>SET</c> clause of each function applies only while the function runs, so the setting never stays on a pooled
/// connection, and the caller sends one statement for each claim. An <c>ANALYZE</c> of a table that a plan reads still
/// replaces the cached plan.
/// </para>
/// </remarks>
[DbContext(typeof(AllocatorContext))]
[Migration("20261204000034_GenericPlanFifoClaims")]
internal sealed class GenericPlanFifoClaims : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE FUNCTION bifrost_allocation.lock_wake_fifo(
                p_pool text,
                p_wanted integer,
                p_pool_size integer,
                p_lease_duration interval)
            RETURNS TABLE (
                tenant text,
                invocation_id uuid,
                work_id uuid,
                admitted_at timestamptz,
                lease_id uuid,
                payload text,
                lease_expires_at timestamptz)
            LANGUAGE plpgsql
            SET plan_cache_mode = force_generic_plan
            AS $fn$
            #variable_conflict use_column
            BEGIN
                RETURN QUERY
                /* grant_workflow_batch */
                WITH timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                ),
                pool_lock AS MATERIALIZED (
                    SELECT p.pool,
                           greatest(0, least($2::integer, $3::integer -
                               bifrost_allocation.locked_open_work_count(p.pool, $3::integer))) AS room
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = $1
                      AND coalesce(p.virtual_policy, '') = 'fifo:1'
                      AND p.relaxed_version = 0
                      AND coalesce(p.fairness_pending, 0) = 0
                      AND coalesce(p.fairness_concurrency, 0) = 0
                    FOR NO KEY UPDATE OF p
                ),
                fifo_window AS MATERIALIZED (
                    SELECT wp.tenant, wp.invocation_id, wp.position
                    FROM bifrost_allocation.workflow_pending AS wp
                    CROSS JOIN timing AS t
                    WHERE wp.pool = $1
                      AND wp.dispatch_stripe = -2
                      AND wp.dispatch_deadline > t.now
                      AND EXISTS (SELECT 1 FROM pool_lock AS gate WHERE gate.room > 0)
                    ORDER BY wp.position
                    LIMIT $2 + 4
                ),
                locked_window AS MATERIALIZED (
                    SELECT wp.tenant, wp.invocation_id, wp.position, i.payload, t.now AS admitted
                    FROM fifo_window AS fw
                    JOIN bifrost_allocation.workflow_pending AS wp
                      ON wp.tenant = fw.tenant AND wp.invocation_id = fw.invocation_id
                    JOIN pool_lock AS pl
                      ON pl.pool = $1
                    CROSS JOIN timing AS t
                    JOIN bifrost_allocation.intent AS i
                      ON i.tenant = wp.tenant AND i.invocation_id = wp.invocation_id
                    JOIN bifrost_allocation.generation AS g
                      ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = wp.dispatch_generation
                    WHERE wp.pool = $1
                      AND wp.dispatch_stripe = -2
                      AND pl.room > 0
                      AND wp.dispatch_deadline > t.now
                      AND i.admitted_at IS NULL
                      AND i.deadline > t.now
                      AND (i.first_grant_after IS NULL OR i.first_grant_after <= t.now)
                      AND i.external_recheck_at IS NULL
                    ORDER BY fw.position
                    LIMIT $2
                    FOR SHARE OF g SKIP LOCKED
                    FOR UPDATE OF i, wp SKIP LOCKED
                ),
                locked_tail AS MATERIALIZED (
                    SELECT wp.tenant, wp.invocation_id, wp.position, i.payload, t.now AS admitted
                    FROM bifrost_allocation.workflow_pending AS wp
                    JOIN pool_lock AS pl
                      ON pl.pool = $1
                    CROSS JOIN timing AS t
                    JOIN bifrost_allocation.intent AS i
                      ON i.tenant = wp.tenant AND i.invocation_id = wp.invocation_id
                    JOIN bifrost_allocation.generation AS g
                      ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = wp.dispatch_generation
                    WHERE (SELECT count(*) FROM fifo_window) = $2 + 4
                      AND (SELECT count(*) FROM locked_window) < $2
                      AND wp.pool = $1
                      AND wp.dispatch_stripe = -2
                      AND wp.position > (SELECT max(fw.position) FROM fifo_window AS fw)
                      AND pl.room > 0
                      AND wp.dispatch_deadline > t.now
                      AND i.admitted_at IS NULL
                      AND i.deadline > t.now
                      AND (i.first_grant_after IS NULL OR i.first_grant_after <= t.now)
                      AND i.external_recheck_at IS NULL
                    ORDER BY wp.position
                    LIMIT greatest(0, $2 - (SELECT count(*) FROM locked_window))
                    FOR SHARE OF g SKIP LOCKED
                    FOR UPDATE OF i, wp SKIP LOCKED
                ),
                locked AS (
                    SELECT lw.tenant, lw.invocation_id, lw.position, lw.payload, lw.admitted FROM locked_window AS lw
                    UNION ALL
                    SELECT lt.tenant, lt.invocation_id, lt.position, lt.payload, lt.admitted FROM locked_tail AS lt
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
                ORDER BY numbered.ord;
            END
            $fn$;

            CREATE FUNCTION bifrost_allocation.handoff_fast_fifo(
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
            AS $fn$
            #variable_conflict use_column
            BEGIN
                RETURN QUERY
                /* handoff_workflow_batch */
                WITH timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                ),
                pool_lock AS MATERIALIZED (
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
                    JOIN bifrost_allocation.generation AS g
                      ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = i.generation
                    WHERE i.pool = $7
                      AND i.outcome_kind IS NULL
                      AND i.lease_id = u.lid
                      AND i.lease_expires_at > t.now
                    ORDER BY i.tenant, i.work_id
                    FOR NO KEY UPDATE OF i
                    FOR SHARE OF g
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
                                    bifrost_allocation.locked_open_work_count($7, $10::integer + 128)
                                        - (SELECT count(*)::integer FROM comp_prior))))
                    END::integer AS room
                ),
                grant_window AS MATERIALIZED (
                    SELECT wp.tenant, wp.invocation_id, wp.position
                    FROM bifrost_allocation.workflow_pending AS wp
                    CROSS JOIN timing AS t
                    CROSS JOIN grant_room AS gr
                    WHERE wp.pool = $7
                      AND wp.dispatch_stripe = -2
                      AND gr.room > 0
                      AND wp.dispatch_deadline > t.now
                    ORDER BY wp.position
                    LIMIT $8 + 4
                ),
                grant_locked_window AS MATERIALIZED (
                    SELECT wp.ctid AS pending_tid,
                           i.ctid AS intent_tid,
                           wp.tenant,
                           wp.invocation_id,
                           wp.position
                    FROM grant_window AS gw
                    JOIN bifrost_allocation.workflow_pending AS wp
                      ON wp.tenant = gw.tenant AND wp.invocation_id = gw.invocation_id
                    JOIN pool_lock AS pl
                      ON pl.pool = $7
                    CROSS JOIN timing AS t
                    CROSS JOIN grant_room AS gr
                    JOIN bifrost_allocation.intent AS i
                      ON i.tenant = wp.tenant AND i.invocation_id = wp.invocation_id
                    JOIN bifrost_allocation.generation AS g
                      ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = wp.dispatch_generation
                    WHERE wp.pool = $7
                      AND wp.dispatch_stripe = -2
                      AND gr.room > 0
                      AND wp.dispatch_deadline > t.now
                      AND i.admitted_at IS NULL
                      AND i.deadline > t.now
                      AND (i.first_grant_after IS NULL OR i.first_grant_after <= t.now)
                      AND i.external_recheck_at IS NULL
                    ORDER BY gw.position
                    LIMIT $8
                    FOR SHARE OF g SKIP LOCKED
                    FOR UPDATE OF i, wp SKIP LOCKED
                ),
                grant_locked_tail AS MATERIALIZED (
                    SELECT wp.ctid AS pending_tid,
                           i.ctid AS intent_tid,
                           wp.tenant,
                           wp.invocation_id,
                           wp.position
                    FROM bifrost_allocation.workflow_pending AS wp
                    JOIN pool_lock AS pl
                      ON pl.pool = $7
                    CROSS JOIN timing AS t
                    CROSS JOIN grant_room AS gr
                    JOIN bifrost_allocation.intent AS i
                      ON i.tenant = wp.tenant AND i.invocation_id = wp.invocation_id
                    JOIN bifrost_allocation.generation AS g
                      ON g.tenant = i.tenant AND g.scope = i.scope AND g.generation = wp.dispatch_generation
                    WHERE (SELECT count(*) FROM grant_window) = $8 + 4
                      AND (SELECT count(*) FROM grant_locked_window) < $8
                      AND wp.position > (SELECT max(gw.position) FROM grant_window AS gw)
                      AND wp.pool = $7
                      AND wp.dispatch_stripe = -2
                      AND gr.room > 0
                      AND wp.dispatch_deadline > t.now
                      AND i.admitted_at IS NULL
                      AND i.deadline > t.now
                      AND (i.first_grant_after IS NULL OR i.first_grant_after <= t.now)
                      AND i.external_recheck_at IS NULL
                    ORDER BY wp.position
                    LIMIT greatest(0, $8 - (SELECT count(*) FROM grant_locked_window))
                    FOR SHARE OF g SKIP LOCKED
                    FOR UPDATE OF i, wp SKIP LOCKED
                ),
                grant_locked AS (
                    SELECT w.pending_tid, w.intent_tid, w.tenant, w.invocation_id, w.position FROM grant_locked_window AS w
                    UNION ALL
                    SELECT t.pending_tid, t.intent_tid, t.tenant, t.invocation_id, t.position FROM grant_locked_tail AS t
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
                CROSS JOIN timing AS t;
            END
            $fn$;
            """);

        migrationBuilder.InsertData(
            table: "migration",
            column: "version",
            columnType: "integer",
            value: 34,
            schema: "bifrost_allocation");
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
