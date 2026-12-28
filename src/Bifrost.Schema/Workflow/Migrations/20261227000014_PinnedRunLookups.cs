// =============================================================================
// <copyright file="20261227000014_PinnedRunLookups.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Pins each lookup of one run by its key to the primary key of <c>workflow_run</c> in the kernel functions that
/// migrations 4, 8 and 12 installed. Only the shape of the lookups changes: arguments, results, locks and settings stay.
/// </summary>
/// <remarks>
/// <para>
/// <b>The defect.</b> On a store without statistics, a lookup by tenant, name, version and scope has the same estimated
/// cost with <c>workflow_run_pkey</c> and with <c>workflow_run_by_workflow_idx</c>, and the planner took the second. That
/// index has no tenant and no scope, so the lookup read each run of the workflow version. A function with
/// <c>force_generic_plan</c> kept that plan until the next <c>ANALYZE</c>.
/// </para>
/// <para>
/// <b>The pin of a read or a lock.</b> As in migration 3, the lookup states the scope as a range of one value, orders by the
/// primary key and takes one row. Only the primary key gives that order without a sort. In an <c>EXISTS</c> the lookup is a
/// subquery in <c>FROM</c>, because the planner drops the order and the limit of the outer query of an <c>EXISTS</c>.
/// </para>
/// <para>
/// <b>The pin of an update.</b> An update has no order, so it uses the tuple id of a row that an earlier statement of the
/// function locked. The update takes its snapshot after the lock, so the tuple id names the current version of the row.
/// For this, <c>claim_expired_leases_v2</c> and <c>release_slot_v2</c> now lock their runs in a statement of their own, in
/// key order. Before, one statement locked and updated by key. A comparison of the four key columns as one row also pins the
/// index, but one lookup then reads a large part of it.
/// </para>
/// </remarks>
[DbContext(typeof(WorkflowContext))]
[Migration("20261227000014_PinnedRunLookups")]
internal sealed class PinnedRunLookups : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    /// <summary>Admits a queued start of the embedded host as a carrier.</summary>
    private const string AdmitQueuedCarrier = """
        CREATE OR REPLACE FUNCTION bifrost_server.admit_queued_carrier_v1(
            p_service_schema text,
            p_pool text,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_expected_gen bigint,
            p_expected_rev integer,
            p_invocation uuid,
            p_carrier jsonb,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL)
        RETURNS smallint
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_gscope text;
            v_gen bigint;
            v_run_gen bigint;
            v_run_rev integer;
            v_status text;
            v_active uuid;
            v_lease uuid;
            v_q_inv uuid;
            v_q_reserved uuid;
            v_now timestamptz;
            v_refusal smallint;
            v_deadline timestamptz;
            v_fkey text;
            v_pool_limit integer;
            v_tenant_limit integer;
            v_key_limit integer;
            v_total_open bigint;
            v_tenant_open bigint;
            v_key_open bigint;
            v_rows integer;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF COALESCE(p_pool, '') = '' OR COALESCE(p_tenant, '') = '' OR COALESCE(p_wf_name, '') = ''
               OR p_wf_ver IS NULL OR COALESCE(p_scope, '') = '' OR p_invocation IS NULL OR p_carrier IS NULL THEN
                RETURN 15;
            END IF;

            v_gscope := CASE WHEN p_service_schema = '' THEN 'wf:' || p_wf_name || '@' || p_wf_ver::text || ':' || p_scope ELSE p_scope END;

            SELECT g.generation INTO v_gen
            FROM bifrost_allocation.generation AS g
            WHERE g.tenant = p_tenant AND g.scope = v_gscope
            FOR KEY SHARE;

            SELECT wr.generation, wr.revision, wr.status, wr.active_work_id, wr.lease_id
            INTO v_run_gen, v_run_rev, v_status, v_active, v_lease
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver
              AND wr.scope >= p_scope AND wr.scope <= p_scope
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE;

            IF NOT FOUND THEN
                RETURN 10;
            END IF;

            SELECT q.invocation_id, q.reserved_work_id INTO v_q_inv, v_q_reserved
            FROM bifrost_server.workflow_queue AS q
            WHERE q.tenant = p_tenant AND q.workflow_name = p_wf_name AND q.workflow_version = p_wf_ver AND q.scope = p_scope
              AND q.pool = p_pool AND q.queue_kind IN (0, 3)
            FOR UPDATE;

            PERFORM 1 FROM bifrost_allocation.pool AS p WHERE p.pool = p_pool FOR NO KEY UPDATE;

            v_now := clock_timestamp();

            IF v_gen IS DISTINCT FROM p_expected_gen OR v_run_gen <> p_expected_gen THEN
                RETURN 11;
            END IF;

            IF v_status <> 'Running' OR v_run_rev <> p_expected_rev OR v_active IS NOT NULL OR v_lease IS NOT NULL
               OR v_q_inv IS DISTINCT FROM p_invocation THEN
                RETURN 6;
            END IF;

            IF v_q_reserved IS NULL THEN
                v_refusal := bifrost_server.kernel_carrier_refusal_v1(p_tenant, v_gscope, p_pool, p_carrier);
                IF v_refusal IS NOT NULL THEN
                    RETURN v_refusal;
                END IF;

                IF NOT bifrost_server.kernel_carrier_write_v1(p_tenant, v_gscope, p_expected_gen, p_pool, p_invocation, p_carrier, v_now) THEN
                    RETURN 8;
                END IF;
            ELSE
                v_refusal := bifrost_server.kernel_carrier_refusal_v1(p_tenant, v_gscope, p_pool, p_carrier, NULL, false);
                IF v_refusal IS NOT NULL THEN
                    RETURN v_refusal;
                END IF;

                v_deadline := v_now + (p_carrier->>'d')::bigint * interval '1 microsecond';
                v_fkey := NULLIF(p_carrier->>'q', '');
                v_pool_limit := COALESCE((p_carrier->>'lp')::integer, 1);
                v_tenant_limit := COALESCE((p_carrier->>'lt')::integer, 1);
                v_key_limit := COALESCE((p_carrier->>'fc')::integer, 0);

                SELECT count(*) FILTER (WHERE counts_pool),
                       count(*) FILTER (WHERE tenant = p_tenant AND (supervisor_retry_at IS NULL OR supervisor_retry_at <= v_now)),
                       count(*) FILTER (WHERE tenant = p_tenant AND fairness_key = v_fkey AND (supervisor_retry_at IS NULL OR supervisor_retry_at <= v_now))
                INTO v_total_open, v_tenant_open, v_key_open
                FROM (
                    SELECT ow.tenant, ow.fairness_key, ow.supervisor_retry_at, true AS counts_pool
                    FROM bifrost_allocation.open_work AS ow
                    WHERE ow.pool = p_pool
                    UNION ALL
                    SELECT pta.tenant, NULL::text AS fairness_key, NULL::timestamptz AS supervisor_retry_at, false AS counts_pool
                    FROM bifrost_allocation.pool_tenant_active AS pta
                    CROSS JOIN LATERAL generate_series(1, pta.active_count)
                    WHERE pta.pool = p_pool AND pta.active_count > 0
                    UNION ALL
                    SELECT NULL::text AS tenant, NULL::text AS fairness_key, NULL::timestamptz AS supervisor_retry_at, true AS counts_pool
                    FROM bifrost_allocation.pool AS pl
                    CROSS JOIN LATERAL generate_series(1, pl.active_count)
                    WHERE pl.pool = p_pool AND pl.active_count > 0
                    UNION ALL
                    SELECT psk.tenant, NULLIF(psk.key, '') AS fairness_key, NULL::timestamptz AS supervisor_retry_at, false AS counts_pool
                    FROM bifrost_allocation.pool_shard_key AS psk
                    CROSS JOIN LATERAL generate_series(1, psk.active_count)
                    WHERE psk.pool = p_pool AND psk.active_count > 0
                    UNION ALL
                    SELECT i.tenant, i.fairness_key, NULL::timestamptz AS supervisor_retry_at, false AS counts_pool
                    FROM bifrost_allocation.shard_held_work AS sw
                    JOIN bifrost_allocation.intent AS i ON i.tenant = sw.tenant AND i.invocation_id = sw.invocation_id
                    WHERE sw.pool = p_pool AND i.outcome_kind IS NULL AND i.dispatch_shard IS NOT NULL
                      AND i.supervisor_retry_at IS NOT NULL AND i.supervisor_retry_at <= v_now
                    UNION ALL
                    SELECT NULL::text AS tenant, NULL::text AS fairness_key, NULL::timestamptz AS supervisor_retry_at, true AS counts_pool
                    FROM bifrost_allocation.pool_shard AS ps
                    CROSS JOIN LATERAL generate_series(1, ps.active_count)
                    WHERE ps.pool = p_pool AND ps.active_count > 0
                ) AS combined_open;

                IF v_total_open >= v_pool_limit
                   OR v_tenant_open >= v_tenant_limit
                   OR (v_fkey IS NOT NULL AND v_key_open >= v_key_limit) THEN
                    RETURN 17;
                END IF;

                INSERT INTO bifrost_allocation.intent
                    (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline,
                     fairness_key, first_grant_after, is_continuation)
                VALUES (p_tenant, p_invocation, v_gscope, p_expected_gen, p_pool, p_carrier->>'o',
                        decode(p_carrier->>'f', 'hex'), p_carrier->>'p', v_deadline,
                        v_fkey,
                        CASE WHEN p_carrier ? 'a' THEN v_now + (p_carrier->>'a')::bigint * interval '1 microsecond' END,
                        COALESCE((p_carrier->>'n')::boolean, false))
                ON CONFLICT DO NOTHING;
                GET DIAGNOSTICS v_rows = ROW_COUNT;
                IF v_rows = 0 THEN
                    RETURN 8;
                END IF;

                UPDATE bifrost_allocation.intent AS i
                SET work_id = v_q_reserved,
                    admitted_at = v_now,
                    supervisor_waiting = false
                WHERE i.tenant = p_tenant AND i.invocation_id = p_invocation AND i.work_id IS NULL;
            END IF;

            DELETE FROM bifrost_server.workflow_queue AS q
            WHERE q.tenant = p_tenant AND q.workflow_name = p_wf_name AND q.workflow_version = p_wf_ver AND q.scope = p_scope;

            RETURN 1;
        END
        $kernel$;
        """;

    /// <summary>Finishes leases, admits starts and queues the rest in one call.</summary>
    private const string AdvanceLeases = """
        CREATE OR REPLACE FUNCTION bifrost_server.advance_leases_v2(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], integer[], text[], text[], integer[], text[], uuid[], text[], text[], text[], text[], text[], text[], text[], text[], text[], boolean[], uuid[], uuid[], uuid[], text, integer, integer, integer, integer, interval, integer, boolean DEFAULT false, text DEFAULT '', text[] DEFAULT NULL, text DEFAULT 'fifo:1', boolean DEFAULT true, p_wait boolean DEFAULT false, p_formats smallint[] DEFAULT NULL, p_side_ord integer[] DEFAULT NULL, p_side_kind smallint[] DEFAULT NULL, p_side_uuid1 uuid[] DEFAULT NULL, p_side_uuid2 uuid[] DEFAULT NULL, p_side_uuid3 uuid[] DEFAULT NULL, p_side_int integer[] DEFAULT NULL, p_side_big bigint[] DEFAULT NULL, p_side_text1 text[] DEFAULT NULL, p_side_text2 text[] DEFAULT NULL, p_side_text3 text[] DEFAULT NULL, p_side_text4 text[] DEFAULT NULL, p_side_text5 text[] DEFAULT NULL, p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_kind smallint, o_ord integer, o_started_at timestamptz, o_admitted_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_fin_ords integer[];
            v_fin_pools text[];
            v_fin_tenants text[];
            v_freed integer := 0;
            v_pool_room integer := 0;
            v_st_ords integer[];
            v_st_started timestamptz[];
            v_st_admitted timestamptz[];
            v_st_tenants text[];
            v_st_rejected boolean[];
            v_net_pools text[];
            v_net_tenants text[];
            v_net_deltas integer[];
            v_fin_run_ids uuid[];
            v_fin_at timestamptz;
            v_busy_ords integer[];
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF p_wait AND cardinality($1) > 0 THEN
                PERFORM 1
                FROM (
                    SELECT u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver, u.scope COLLATE "C" AS scope
                    FROM unnest($2::text[], $3::text[], $4::int[], $5::text[]) AS u(tenant, wf_name, wf_ver, scope)
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT 1
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = k.tenant
                      AND wr0.workflow_name = k.wf_name
                      AND wr0.workflow_version = k.wf_ver
                      AND wr0.scope >= k.scope
                      AND wr0.scope <= k.scope
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE
                ) AS held;
            END IF;

            IF cardinality($1) > 0 THEN
                IF $43 THEN
                    WITH input AS MATERIALIZED (
                        SELECT ord,
                               tenant COLLATE "C" AS tenant,
                               wf_name COLLATE "C" AS wf_name,
                               wf_ver,
                               scope COLLATE "C" AS scope,
                               expected_gen, expected_rev, work_id, prev_lease_id,
                               status, state_json, loops_json
                        FROM unnest(
                            $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[],
                            $8::uuid[], $9::uuid[], $10::text[], $11::text[], $12::text[])
                            AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, work_id, prev_lease_id,
                                 status, state_json, loops_json)
                    ),
                    locked_runs AS MATERIALIZED (
                        SELECT inp.ord, t.tid
                        FROM (
                            SELECT *
                            FROM input
                            ORDER BY tenant COLLATE "C", wf_name COLLATE "C", wf_ver, scope COLLATE "C"
                            OFFSET 0
                        ) AS inp
                        CROSS JOIN LATERAL (
                            SELECT wr0.ctid AS tid
                            FROM bifrost_server.workflow_run AS wr0
                            WHERE wr0.tenant = inp.tenant
                              AND wr0.workflow_name = inp.wf_name
                              AND wr0.workflow_version = inp.wf_ver
                              AND wr0.scope >= inp.scope
                              AND wr0.scope <= inp.scope
                              AND wr0.generation = inp.expected_gen
                              AND wr0.revision = inp.expected_rev
                              AND wr0.status = 'Running'
                              AND wr0.active_work_id = inp.work_id
                              AND wr0.lease_id = inp.prev_lease_id
                            ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                            LIMIT 1
                            FOR NO KEY UPDATE SKIP LOCKED
                        ) AS t
                    ),
                    timing AS MATERIALIZED (
                        SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                        FROM (SELECT count(*) AS held FROM locked_runs) AS locks
                    ),
                    updated_runs AS MATERIALIZED (
                        UPDATE bifrost_server.workflow_run AS wr
                        SET revision = inp.expected_rev + 1,
                            status = inp.status,
                            current_node = NULL,
                            current_effect_scope = NULL,
                            staged_dispatch = NULL,
                            lease_id = NULL,
                            lease_expires_at = NULL,
                            attempt = 0,
                            updated_at = t.now
                        FROM input AS inp
                        JOIN locked_runs AS lr ON lr.ord = inp.ord
                        CROSS JOIN timing AS t
                        WHERE wr.ctid = lr.tid
                          AND wr.generation = inp.expected_gen
                          AND wr.revision = inp.expected_rev
                          AND wr.status = 'Running'
                          AND wr.active_work_id = inp.work_id
                          AND wr.lease_id = inp.prev_lease_id
                          AND wr.lease_expires_at > t.now
                        RETURNING inp.ord, wr.tenant, inp.work_id, wr.run_id, t.now AS finished_at
                    ),
                    finish_checkpoints AS (
                        INSERT INTO bifrost_server.workflow_checkpoint
                            (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                        SELECT ur.run_id, inp.expected_rev + 1, inp.expected_gen, NULL, NULL,
                               inp.state_json::jsonb,
                               CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
                               NULL, ur.finished_at
                        FROM input AS inp
                        JOIN updated_runs AS ur ON ur.ord = inp.ord
                    ),
                    slot_tids AS MATERIALIZED (
                        SELECT ur.ord, st.tid, st.pool, st.tenant, ur.work_id
                        FROM updated_runs AS ur
                        CROSS JOIN LATERAL (
                            SELECT s.ctid AS tid, s.pool, s.tenant
                            FROM bifrost_server.workflow_slot AS s
                            WHERE s.tenant = ur.tenant
                              AND s.work_id = ur.work_id
                            OFFSET 0
                        ) AS st
                    ),
                    freed AS (
                        DELETE FROM bifrost_server.workflow_slot AS s
                        USING slot_tids AS st
                        WHERE s.ctid = st.tid
                          AND s.tenant = st.tenant
                          AND s.work_id = st.work_id
                        RETURNING st.ord, st.pool, st.tenant
                    )
                    SELECT array_agg(ur.ord),
                           array_agg(ur.run_id),
                           min(ur.finished_at),
                           array_agg(f.pool) FILTER (WHERE f.pool IS NOT NULL),
                           array_agg(f.tenant) FILTER (WHERE f.pool IS NOT NULL),
                           COALESCE(count(*) FILTER (WHERE f.pool = $32), 0)::integer
                    INTO v_fin_ords, v_fin_run_ids, v_fin_at, v_fin_pools, v_fin_tenants, v_freed
                    FROM updated_runs AS ur
                    LEFT JOIN freed AS f ON f.ord = ur.ord;
                ELSE
                    WITH input AS MATERIALIZED (
                        SELECT ord,
                               tenant COLLATE "C" AS tenant,
                               wf_name COLLATE "C" AS wf_name,
                               wf_ver,
                               scope COLLATE "C" AS scope,
                               expected_gen, expected_rev, work_id, prev_lease_id,
                               status, state_json, loops_json
                        FROM unnest(
                            $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[],
                            $8::uuid[], $9::uuid[], $10::text[], $11::text[], $12::text[])
                            AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, work_id, prev_lease_id,
                                 status, state_json, loops_json)
                    ),
                    locked_runs AS MATERIALIZED (
                        SELECT inp.ord, t.tid
                        FROM (
                            SELECT *
                            FROM input
                            ORDER BY tenant COLLATE "C", wf_name COLLATE "C", wf_ver, scope COLLATE "C"
                            OFFSET 0
                        ) AS inp
                        CROSS JOIN LATERAL (
                            SELECT wr0.ctid AS tid
                            FROM bifrost_server.workflow_run AS wr0
                            WHERE wr0.tenant = inp.tenant
                              AND wr0.workflow_name = inp.wf_name
                              AND wr0.workflow_version = inp.wf_ver
                              AND wr0.scope >= inp.scope
                              AND wr0.scope <= inp.scope
                              AND wr0.generation = inp.expected_gen
                              AND wr0.revision = inp.expected_rev
                              AND wr0.status = 'Running'
                              AND wr0.active_work_id = inp.work_id
                              AND wr0.lease_id = inp.prev_lease_id
                              AND (
                                  SELECT g.generation
                                  FROM bifrost_allocation.generation AS g
                                  WHERE g.tenant = wr0.tenant
                                    AND g.scope = wr0.scope) = inp.expected_gen
                            ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                            LIMIT 1
                            FOR NO KEY UPDATE SKIP LOCKED
                        ) AS t
                    ),
                    timing AS MATERIALIZED (
                        SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                        FROM (SELECT count(*) AS held FROM locked_runs) AS locks
                    ),
                    updated_runs AS MATERIALIZED (
                        UPDATE bifrost_server.workflow_run AS wr
                        SET revision = inp.expected_rev + 1,
                            status = inp.status,
                            current_node = NULL,
                            current_effect_scope = NULL,
                            staged_dispatch = NULL,
                            lease_id = NULL,
                            lease_expires_at = NULL,
                            attempt = 0,
                            updated_at = t.now
                        FROM input AS inp
                        JOIN locked_runs AS lr ON lr.ord = inp.ord
                        CROSS JOIN timing AS t
                        WHERE wr.ctid = lr.tid
                          AND wr.generation = inp.expected_gen
                          AND wr.revision = inp.expected_rev
                          AND wr.status = 'Running'
                          AND wr.active_work_id = inp.work_id
                          AND wr.lease_id = inp.prev_lease_id
                          AND wr.lease_expires_at > t.now
                        RETURNING inp.ord, wr.tenant, inp.work_id, wr.run_id, t.now AS finished_at
                    ),
                    finish_checkpoints AS (
                        INSERT INTO bifrost_server.workflow_checkpoint
                            (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                        SELECT ur.run_id, inp.expected_rev + 1, inp.expected_gen, NULL, NULL,
                               inp.state_json::jsonb,
                               CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
                               NULL, ur.finished_at
                        FROM input AS inp
                        JOIN updated_runs AS ur ON ur.ord = inp.ord
                    ),
                    slot_tids AS MATERIALIZED (
                        SELECT ur.ord, st.tid, st.pool, st.tenant, ur.work_id
                        FROM updated_runs AS ur
                        CROSS JOIN LATERAL (
                            SELECT s.ctid AS tid, s.pool, s.tenant
                            FROM bifrost_server.workflow_slot AS s
                            WHERE s.tenant = ur.tenant
                              AND s.work_id = ur.work_id
                            OFFSET 0
                        ) AS st
                    ),
                    freed AS (
                        DELETE FROM bifrost_server.workflow_slot AS s
                        USING slot_tids AS st
                        WHERE s.ctid = st.tid
                          AND s.tenant = st.tenant
                          AND s.work_id = st.work_id
                        RETURNING st.ord, st.pool, st.tenant
                    )
                    SELECT array_agg(ur.ord),
                           array_agg(ur.run_id),
                           min(ur.finished_at),
                           array_agg(f.pool) FILTER (WHERE f.pool IS NOT NULL),
                           array_agg(f.tenant) FILTER (WHERE f.pool IS NOT NULL),
                           COALESCE(count(*) FILTER (WHERE f.pool = $32), 0)::integer
                    INTO v_fin_ords, v_fin_run_ids, v_fin_at, v_fin_pools, v_fin_tenants, v_freed
                    FROM updated_runs AS ur
                    LEFT JOIN freed AS f ON f.ord = ur.ord;
                END IF;

                IF NOT p_wait AND COALESCE(cardinality(v_fin_ords), 0) < cardinality($1) THEN
                    SELECT array_agg(u.ord)
                    INTO v_busy_ords
                    FROM unnest($1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[], $8::uuid[], $9::uuid[])
                        AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, work_id, prev_lease_id)
                    WHERE NOT (u.ord = ANY(COALESCE(v_fin_ords, ARRAY[]::integer[])))
                      AND EXISTS (
                          SELECT 1
                          FROM (
                              SELECT 1
                              FROM bifrost_server.workflow_run AS wr0
                              WHERE wr0.tenant = u.tenant COLLATE "C"
                                AND wr0.workflow_name = u.wf_name COLLATE "C"
                                AND wr0.workflow_version = u.wf_ver
                                AND wr0.scope >= u.scope COLLATE "C"
                                AND wr0.scope <= u.scope COLLATE "C"
                                AND wr0.generation = u.expected_gen
                                AND wr0.revision = u.expected_rev
                                AND wr0.status = 'Running'
                                AND wr0.active_work_id = u.work_id
                                AND wr0.lease_id = u.prev_lease_id
                                AND wr0.lease_expires_at > clock_timestamp()
                                AND ($43 OR (
                                    SELECT g.generation
                                    FROM bifrost_allocation.generation AS g
                                    WHERE g.tenant = wr0.tenant
                                      AND g.scope = wr0.scope) = u.expected_gen)
                              ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                              LIMIT 1
                          ) AS busy_run);
                END IF;

                IF p_side_ord IS NOT NULL AND v_fin_ords IS NOT NULL THEN
                    PERFORM bifrost_server.kernel_side_records_v1(
                        v_fin_at, v_fin_ords, v_fin_run_ids, $1, $2, $3, $4, $5, $6, $7,
                        p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big, p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
                END IF;
            END IF;

            IF cardinality($13) > 0 THEN
                IF $38 > 0 OR $39 THEN
                    PERFORM 1
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = $32
                    FOR NO KEY UPDATE;
                END IF;

                IF $38 > 0 THEN
                    SELECT least($38::integer, greatest(0, $35::integer - (p.active_count - v_freed + (
                        SELECT count(*)::int FROM (
                            SELECT 1 FROM bifrost_allocation.open_work AS oi
                            WHERE oi.pool = $32::text
                            LIMIT $35::integer
                        ) AS po
                    ))))
                    INTO v_pool_room
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = $32::text
                      AND p.workflow_capacity = $33::integer
                      AND p.workflow_tenant_capacity = $34::integer
                      AND COALESCE(p.virtual_policy, '') = COALESCE($42::text, '')
                      AND p.relaxed_version = 0
                      AND coalesce(p.fairness_pending, 0) = 0
                      AND coalesce(p.fairness_concurrency, 0) = 0
                      AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.dispatch_stripe = -2)
                      AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.dispatch_stripe = -1)
                      AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.dispatch_stripe >= 0)
                      AND (NOT $39
                           OR (NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $32::text AND wq.not_before IS NULL AND wq.queue_kind IN (0, 1, 3))
                               AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $32::text AND wq.not_before IS NOT NULL AND wq.not_before <= clock_timestamp() AND wq.queue_kind IN (0, 1, 3))));
                    v_pool_room := COALESCE(v_pool_room, 0);
                END IF;

                IF v_pool_room >= cardinality($13) AND $36 >= $35 THEN
                    IF $43 THEN
                        WITH timing AS MATERIALIZED (
                            SELECT clock_timestamp() AS now
                        ),
                        input AS MATERIALIZED (
                            SELECT ord,
                                   tenant COLLATE "C" AS tenant,
                                   wf_name COLLATE "C" AS wf_name,
                                   wf_ver,
                                   scope COLLATE "C" AS scope,
                                   run_id, dep_id, digest, status,
                                   next_node, state_json, loops_json, op_key, effect_scope,
                                   NULLIF(staged_json, '')::jsonb AS staged,
                                   can_direct, step1_inv_id, step1_work_id, step1_lease_id,
                                   NULLIF(origin_json, '')::jsonb AS origin_envelope,
                                   COALESCE(fmt, 0::smallint) AS format
                            FROM unnest(
                                $13::int[], $14::text[], $15::text[], $16::int[], $17::text[], $18::uuid[],
                                $19::text[], $20::text[], $21::text[], $22::text[], $23::text[], $24::text[],
                                $25::text[], $26::text[], $27::text[],
                                $28::bool[], $29::uuid[], $30::uuid[], $31::uuid[],
                                COALESCE($41, array_fill(NULL::text, ARRAY[cardinality($13)])),
                                COALESCE(p_formats, array_fill(NULL::smallint, ARRAY[cardinality($13)])))
                                AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                                     next_node, state_json, loops_json, op_key, effect_scope, staged_json,
                                     can_direct, step1_inv_id, step1_work_id, step1_lease_id, origin_json, fmt)
                        ),
                        gen AS (
                            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                            SELECT d.tenant, d.scope, 1
                            FROM (
                                SELECT DISTINCT inp.tenant,
                                       ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C" AS scope
                                FROM input AS inp
                            ) AS d
                            ORDER BY d.tenant COLLATE "C", d.scope COLLATE "C"
                            ON CONFLICT (tenant, scope) DO NOTHING
                        ),
                        inserted AS MATERIALIZED (
                            INSERT INTO bifrost_server.workflow_run (
                                tenant, workflow_name, workflow_version, scope, run_id,
                                deployment_id, graph_digest, generation, revision, status, current_node,
                                operation_key, current_effect_scope, staged_dispatch, active_work_id,
                                started_at, updated_at, lease_id, lease_expires_at,
                                service_schema, run_origin, format
                            )
                            SELECT inp.tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.run_id,
                                   inp.dep_id, inp.digest, 1, 1, inp.status, NULLIF(inp.next_node, ''),
                                   NULLIF(inp.op_key, ''),
                                   CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                                   inp.staged,
                                   CASE WHEN inp.can_direct THEN inp.step1_work_id END,
                                   t.now, t.now,
                                   CASE WHEN inp.can_direct THEN inp.step1_lease_id END,
                                   CASE WHEN inp.can_direct THEN t.now + $37::interval END,
                                   COALESCE($40, ''),
                                   inp.origin_envelope,
                                   inp.format
                            FROM input AS inp
                            CROSS JOIN timing AS t
                            ORDER BY inp.tenant COLLATE "C", inp.wf_name COLLATE "C", inp.wf_ver, inp.scope COLLATE "C", inp.ord
                            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
                            RETURNING run_id, tenant, workflow_name, workflow_version, scope, started_at, active_work_id, lease_id
                        ),
                        start_checkpoints AS (
                            INSERT INTO bifrost_server.workflow_checkpoint
                                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                            SELECT ins.run_id, 1, 1,
                                   NULLIF(inp.next_node, ''),
                                   CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                                   inp.state_json::jsonb,
                                   CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
                                   inp.staged, ins.started_at
                            FROM input AS inp
                            JOIN inserted AS ins ON ins.run_id = inp.run_id
                        ),
                        slots AS (
                            INSERT INTO bifrost_server.workflow_slot
                                (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                            SELECT ins.tenant, ins.active_work_id, inp.step1_inv_id, $32::text, ins.workflow_name, ins.workflow_version,
                                   ins.scope, ins.started_at
                            FROM inserted AS ins
                            JOIN input AS inp ON inp.run_id = ins.run_id
                            WHERE ins.lease_id IS NOT NULL
                        ),
                        sleep_queued AS (
                            INSERT INTO bifrost_server.workflow_queue
                                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                            SELECT $32::text, ins.tenant, ins.workflow_name, ins.workflow_version, ins.scope, inp.step1_inv_id, ins.started_at,
                                   (inp.staged->>'w')::timestamptz, 2::smallint
                            FROM inserted AS ins
                            JOIN input AS inp ON inp.run_id = ins.run_id
                            WHERE NOT inp.can_direct
                              AND inp.status = 'Waiting'
                              AND inp.staged IS NOT NULL
                              AND inp.staged ? 'w'
                            ORDER BY inp.ord
                            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
                        )
                        SELECT array_agg(inp.ord),
                               array_agg(ins.started_at),
                               array_agg(CASE WHEN ins.lease_id IS NOT NULL THEN ins.started_at END),
                               array_agg(inp.tenant),
                               array_agg(false)
                        INTO v_st_ords, v_st_started, v_st_admitted, v_st_tenants, v_st_rejected
                        FROM input AS inp
                        LEFT JOIN inserted AS ins ON ins.run_id = inp.run_id;
                    ELSE
                        WITH timing AS MATERIALIZED (
                            SELECT clock_timestamp() AS now
                        ),
                        input AS MATERIALIZED (
                            SELECT ord,
                                   tenant COLLATE "C" AS tenant,
                                   wf_name COLLATE "C" AS wf_name,
                                   wf_ver,
                                   scope COLLATE "C" AS scope,
                                   run_id, dep_id, digest, status,
                                   next_node, state_json, loops_json, op_key, effect_scope,
                                   NULLIF(staged_json, '')::jsonb AS staged,
                                   can_direct, step1_inv_id, step1_work_id, step1_lease_id,
                                   NULLIF(origin_json, '')::jsonb AS origin_envelope,
                                   COALESCE(fmt, 0::smallint) AS format
                            FROM unnest(
                                $13::int[], $14::text[], $15::text[], $16::int[], $17::text[], $18::uuid[],
                                $19::text[], $20::text[], $21::text[], $22::text[], $23::text[], $24::text[],
                                $25::text[], $26::text[], $27::text[],
                                $28::bool[], $29::uuid[], $30::uuid[], $31::uuid[],
                                COALESCE($41, array_fill(NULL::text, ARRAY[cardinality($13)])),
                                COALESCE(p_formats, array_fill(NULL::smallint, ARRAY[cardinality($13)])))
                                AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                                     next_node, state_json, loops_json, op_key, effect_scope, staged_json,
                                     can_direct, step1_inv_id, step1_work_id, step1_lease_id, origin_json, fmt)
                        ),
                        gen AS MATERIALIZED (
                            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                            SELECT d.tenant, d.scope, 1
                            FROM (
                                SELECT DISTINCT inp.tenant, inp.scope
                                FROM input AS inp
                            ) AS d
                            ORDER BY d.tenant COLLATE "C", d.scope COLLATE "C"
                            ON CONFLICT (tenant, scope) DO NOTHING
                            RETURNING tenant, scope
                        ),
                        inserted AS MATERIALIZED (
                            INSERT INTO bifrost_server.workflow_run (
                                tenant, workflow_name, workflow_version, scope, run_id,
                                deployment_id, graph_digest, generation, revision, status, current_node,
                                operation_key, current_effect_scope, staged_dispatch, active_work_id,
                                started_at, updated_at, lease_id, lease_expires_at,
                                service_schema, run_origin, format
                            )
                            SELECT inp.tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.run_id,
                                   inp.dep_id, inp.digest, 1, 1, inp.status, NULLIF(inp.next_node, ''),
                                   NULLIF(inp.op_key, ''),
                                   CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                                   inp.staged,
                                   CASE WHEN inp.can_direct THEN inp.step1_work_id END,
                                   t.now, t.now,
                                   CASE WHEN inp.can_direct THEN inp.step1_lease_id END,
                                   CASE WHEN inp.can_direct THEN t.now + $37::interval END,
                                   COALESCE($40, ''),
                                   inp.origin_envelope,
                                   inp.format
                            FROM input AS inp
                            JOIN gen ON gen.tenant = inp.tenant AND gen.scope = inp.scope
                            CROSS JOIN timing AS t
                            ORDER BY inp.tenant COLLATE "C", inp.wf_name COLLATE "C", inp.wf_ver, inp.scope COLLATE "C", inp.ord
                            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
                            RETURNING run_id, tenant, workflow_name, workflow_version, scope, started_at, active_work_id, lease_id
                        ),
                        start_checkpoints AS (
                            INSERT INTO bifrost_server.workflow_checkpoint
                                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                            SELECT ins.run_id, 1, 1,
                                   NULLIF(inp.next_node, ''),
                                   CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                                   inp.state_json::jsonb,
                                   CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
                                   inp.staged, ins.started_at
                            FROM input AS inp
                            JOIN inserted AS ins ON ins.run_id = inp.run_id
                        ),
                        slots AS (
                            INSERT INTO bifrost_server.workflow_slot
                                (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                            SELECT ins.tenant, ins.active_work_id, inp.step1_inv_id, $32::text, ins.workflow_name, ins.workflow_version,
                                   ins.scope, ins.started_at
                            FROM inserted AS ins
                            JOIN input AS inp ON inp.run_id = ins.run_id
                            WHERE ins.lease_id IS NOT NULL
                        ),
                        sleep_queued AS (
                            INSERT INTO bifrost_server.workflow_queue
                                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                            SELECT $32::text, ins.tenant, ins.workflow_name, ins.workflow_version, ins.scope, inp.step1_inv_id, ins.started_at,
                                   (inp.staged->>'w')::timestamptz, 2::smallint
                            FROM inserted AS ins
                            JOIN input AS inp ON inp.run_id = ins.run_id
                            WHERE NOT inp.can_direct
                              AND inp.status = 'Waiting'
                              AND inp.staged IS NOT NULL
                              AND inp.staged ? 'w'
                            ORDER BY inp.ord
                            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
                        )
                        SELECT array_agg(inp.ord),
                               array_agg(ins.started_at),
                               array_agg(CASE WHEN ins.lease_id IS NOT NULL THEN ins.started_at END),
                               array_agg(inp.tenant),
                               array_agg(false)
                        INTO v_st_ords, v_st_started, v_st_admitted, v_st_tenants, v_st_rejected
                        FROM input AS inp
                        LEFT JOIN inserted AS ins ON ins.run_id = inp.run_id;
                    END IF;
                ELSE
                    WITH timing AS MATERIALIZED (
                        SELECT clock_timestamp() AS now
                    ),
                    input AS MATERIALIZED (
                        SELECT ord,
                               tenant COLLATE "C" AS tenant,
                               wf_name COLLATE "C" AS wf_name,
                               wf_ver,
                               scope COLLATE "C" AS scope,
                               run_id, dep_id, digest, status,
                               next_node, state_json, loops_json, op_key, effect_scope,
                               NULLIF(staged_json, '')::jsonb AS staged,
                               can_direct, step1_inv_id, step1_work_id, step1_lease_id,
                               NULLIF(origin_json, '')::jsonb AS origin_envelope,
                                   COALESCE(fmt, 0::smallint) AS format
                        FROM unnest(
                            $13::int[], $14::text[], $15::text[], $16::int[], $17::text[], $18::uuid[],
                            $19::text[], $20::text[], $21::text[], $22::text[], $23::text[], $24::text[],
                            $25::text[], $26::text[], $27::text[],
                            $28::bool[], $29::uuid[], $30::uuid[], $31::uuid[],
                            COALESCE($41, array_fill(NULL::text, ARRAY[cardinality($13)])),
                                COALESCE(p_formats, array_fill(NULL::smallint, ARRAY[cardinality($13)])))
                            AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                                 next_node, state_json, loops_json, op_key, effect_scope, staged_json,
                                 can_direct, step1_inv_id, step1_work_id, step1_lease_id, origin_json, fmt)
                    ),
                    direct_candidates AS (
                        SELECT inp.ord, inp.tenant,
                               row_number() OVER (PARTITION BY inp.tenant ORDER BY inp.ord) AS tenant_rank
                        FROM input AS inp
                        WHERE inp.can_direct
                    ),
                    tenant_open AS MATERIALIZED (
                        SELECT dt.tenant,
                               CASE WHEN $36::integer >= $35::integer THEN 0 ELSE (
                                   coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta WHERE pta.pool = $32::text AND pta.tenant = dt.tenant), 0) - (SELECT count(*)::integer FROM unnest(v_fin_pools, v_fin_tenants) AS freed(pool, tenant) WHERE freed.pool = $32::text AND freed.tenant = dt.tenant)
                                   + (SELECT count(*)::int FROM (
                                       SELECT 1 FROM bifrost_allocation.open_work AS ti
                                       WHERE ti.pool = $32::text AND ti.tenant = dt.tenant
                                         AND (ti.supervisor_retry_at IS NULL OR ti.supervisor_retry_at <= clock_timestamp())
                                       LIMIT $36::integer) AS trows)
                                   + (SELECT count(*)::int FROM (
                                       SELECT 1 FROM bifrost_server.workflow_queue AS tq
                                       WHERE tq.pool = $32::text AND tq.tenant = dt.tenant
                                         AND tq.not_before IS NOT NULL AND tq.not_before <= clock_timestamp()
                                         AND tq.queue_kind = 1
                                       LIMIT $36::integer) AS tdrows)
                               ) END AS open_cnt
                        FROM (SELECT DISTINCT tenant FROM direct_candidates) AS dt
                    ),
                    direct_admitted AS (
                        SELECT dc.ord,
                               row_number() OVER (ORDER BY dc.ord) AS pool_rank
                        FROM direct_candidates AS dc
                        JOIN tenant_open AS to_cnt ON to_cnt.tenant = dc.tenant
                        WHERE v_pool_room > 0
                          AND (to_cnt.open_cnt + dc.tenant_rank) <= $36::integer
                    ),
                    admitted AS MATERIALIZED (
                        SELECT da.ord
                        FROM direct_admitted AS da
                        WHERE da.pool_rank <= v_pool_room
                    ),
                    queue_candidates AS MATERIALIZED (
                        SELECT inp.ord, inp.tenant,
                               row_number() OVER (ORDER BY inp.ord) AS q_pool_rank,
                               row_number() OVER (PARTITION BY inp.tenant ORDER BY inp.ord) AS q_tenant_rank
                        FROM input AS inp
                        LEFT JOIN admitted AS adm ON adm.ord = inp.ord
                        WHERE $39
                          AND inp.can_direct
                          AND adm.ord IS NULL
                          AND NOT EXISTS (
                              SELECT 1
                              FROM (
                                  SELECT 1
                                  FROM bifrost_server.workflow_run AS wr
                                  WHERE wr.tenant = inp.tenant
                                    AND wr.workflow_name = inp.wf_name
                                    AND wr.workflow_version = inp.wf_ver
                                    AND wr.scope >= inp.scope
                                    AND wr.scope <= inp.scope
                                  ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                                  LIMIT 1
                              ) AS existing_run)
                          AND NOT EXISTS (
                              SELECT 1
                              FROM bifrost_allocation.generation AS g
                              WHERE NOT $43
                                AND g.tenant = inp.tenant
                                AND g.scope = inp.scope)
                    ),
                    rejected_full AS MATERIALIZED (
                        SELECT qc.ord
                        FROM queue_candidates AS qc
                        WHERE $39
                          AND (
                              ($33::integer > 0 AND qc.q_pool_rank > greatest(0, $33::integer - (
                                  ((SELECT count(*)::int FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.dispatch_stripe = -2)
                                   + (SELECT count(*)::int FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.dispatch_stripe = -1)
                                   + (SELECT count(*)::int FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.dispatch_stripe >= 0))
                                  + (SELECT count(*)::int FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $32::text AND wq.not_before IS NULL AND wq.queue_kind = 0))))
                              OR ($34::integer > 0 AND qc.q_tenant_rank > greatest(0, $34::integer - (
                                  ((SELECT count(*)::int FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.tenant = qc.tenant AND wp.dispatch_stripe = -2)
                                   + (SELECT count(*)::int FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.tenant = qc.tenant AND wp.dispatch_stripe = -1)
                                   + (SELECT count(*)::int FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.tenant = qc.tenant AND wp.dispatch_stripe >= 0))
                                  + (SELECT count(*)::int FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $32::text AND wq.tenant = qc.tenant AND wq.not_before IS NULL AND wq.queue_kind = 0))))
                          )
                    ),
                    gen AS MATERIALIZED (
                        INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                        SELECT d.tenant, d.scope, 1
                        FROM (
                            SELECT DISTINCT inp.tenant,
                                   CASE WHEN $43 THEN ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C" ELSE inp.scope END AS scope
                            FROM input AS inp
                            LEFT JOIN rejected_full AS rf ON rf.ord = inp.ord
                            WHERE rf.ord IS NULL
                        ) AS d
                        ORDER BY d.tenant COLLATE "C", d.scope COLLATE "C"
                        ON CONFLICT (tenant, scope) DO NOTHING
                        RETURNING tenant, scope
                    ),
                    inserted AS MATERIALIZED (
                        INSERT INTO bifrost_server.workflow_run (
                            tenant, workflow_name, workflow_version, scope, run_id,
                            deployment_id, graph_digest, generation, revision, status, current_node,
                            operation_key, current_effect_scope, staged_dispatch, active_work_id,
                            started_at, updated_at, lease_id, lease_expires_at,
                            service_schema, run_origin, format
                        )
                        SELECT inp.tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.run_id,
                               inp.dep_id, inp.digest, 1, 1, inp.status, NULLIF(inp.next_node, ''),
                               NULLIF(inp.op_key, ''),
                               CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                               inp.staged,
                               CASE WHEN adm.ord IS NOT NULL THEN inp.step1_work_id END,
                               t.now, t.now,
                               CASE WHEN adm.ord IS NOT NULL THEN inp.step1_lease_id END,
                               CASE WHEN adm.ord IS NOT NULL THEN t.now + $37::interval END,
                               COALESCE($40, ''),
                               inp.origin_envelope,
                                   inp.format
                        FROM input AS inp
                        LEFT JOIN admitted AS adm ON adm.ord = inp.ord
                        LEFT JOIN rejected_full AS rf ON rf.ord = inp.ord
                        LEFT JOIN gen
                          ON gen.tenant = inp.tenant
                         AND gen.scope = CASE WHEN $43 THEN ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C" ELSE inp.scope END
                        CROSS JOIN timing AS t
                        WHERE rf.ord IS NULL
                          AND ($43 OR gen.tenant IS NOT NULL)
                        ORDER BY inp.tenant COLLATE "C", inp.wf_name COLLATE "C", inp.wf_ver, inp.scope COLLATE "C", inp.ord
                        ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
                        RETURNING run_id, tenant, workflow_name, workflow_version, scope, started_at, active_work_id, lease_id
                    ),
                    start_checkpoints AS (
                        INSERT INTO bifrost_server.workflow_checkpoint
                            (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                        SELECT ins.run_id, 1, 1,
                               NULLIF(inp.next_node, ''),
                               CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                               inp.state_json::jsonb,
                               CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
                               inp.staged, ins.started_at
                        FROM input AS inp
                        JOIN inserted AS ins ON ins.run_id = inp.run_id
                    ),
                    slots AS (
                        INSERT INTO bifrost_server.workflow_slot
                            (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                        SELECT ins.tenant, ins.active_work_id, inp.step1_inv_id, $32::text, ins.workflow_name, ins.workflow_version,
                               ins.scope, ins.started_at
                        FROM inserted AS ins
                        JOIN input AS inp ON inp.run_id = ins.run_id
                        WHERE ins.lease_id IS NOT NULL
                    ),
                    queued AS (
                        INSERT INTO bifrost_server.workflow_queue
                            (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                        SELECT $32::text,
                               ins.tenant,
                               ins.workflow_name,
                               ins.workflow_version,
                               ins.scope,
                               inp.step1_inv_id,
                               ins.started_at,
                               CASE WHEN NOT inp.can_direct AND inp.status = 'Waiting' AND inp.staged IS NOT NULL AND inp.staged ? 'w'
                                    THEN (inp.staged->>'w')::timestamptz
                                    ELSE NULL::timestamptz END,
                               CASE WHEN NOT inp.can_direct AND inp.status = 'Waiting' AND inp.staged IS NOT NULL AND inp.staged ? 'w'
                                    THEN 2::smallint
                                    ELSE 0::smallint END
                        FROM inserted AS ins
                        JOIN input AS inp ON inp.run_id = ins.run_id
                        WHERE ($39 AND ins.lease_id IS NULL AND inp.can_direct)
                           OR (NOT inp.can_direct AND inp.status = 'Waiting' AND inp.staged IS NOT NULL AND inp.staged ? 'w')
                        ORDER BY inp.ord
                        ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
                    )
                    SELECT array_agg(inp.ord),
                           array_agg(ins.started_at),
                           array_agg(CASE WHEN ins.lease_id IS NOT NULL THEN ins.started_at END),
                           array_agg(inp.tenant),
                           array_agg(rf.ord IS NOT NULL)
                    INTO v_st_ords, v_st_started, v_st_admitted, v_st_tenants, v_st_rejected
                    FROM input AS inp
                    LEFT JOIN inserted AS ins ON ins.run_id = inp.run_id
                    LEFT JOIN rejected_full AS rf ON rf.ord = inp.ord;
                END IF;
            END IF;

            SELECT array_agg(d.pool ORDER BY d.pool COLLATE "C", d.tenant COLLATE "C"),
                   array_agg(d.tenant ORDER BY d.pool COLLATE "C", d.tenant COLLATE "C"),
                   array_agg(d.delta ORDER BY d.pool COLLATE "C", d.tenant COLLATE "C")
            INTO v_net_pools, v_net_tenants, v_net_deltas
            FROM (
                SELECT s.pool, s.tenant, sum(s.change)::integer AS delta
                FROM (
                    SELECT f.pool, f.tenant, -1 AS change
                    FROM unnest(v_fin_pools, v_fin_tenants) AS f(pool, tenant)
                    UNION ALL
                    SELECT $32, a.tenant, 1
                    FROM unnest(v_st_tenants, v_st_admitted) AS a(tenant, admitted_at)
                    WHERE a.admitted_at IS NOT NULL
                ) AS s
                GROUP BY s.pool, s.tenant
                HAVING sum(s.change) <> 0
            ) AS d;

            IF v_net_pools IS NOT NULL THEN
                INSERT INTO bifrost_allocation.pool (pool, active_count)
                SELECT n.pool, greatest(0, sum(n.delta))::integer
                FROM unnest(v_net_pools, v_net_deltas) AS n(pool, delta)
                GROUP BY n.pool
                HAVING sum(n.delta) <> 0
                ORDER BY n.pool COLLATE "C"
                ON CONFLICT (pool) DO UPDATE
                SET active_count = greatest(0, bifrost_allocation.pool.active_count + (
                    SELECT sum(n2.delta)::integer
                    FROM unnest(v_net_pools, v_net_deltas) AS n2(pool, delta)
                    WHERE n2.pool = EXCLUDED.pool));

                INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                SELECT n.pool, n.tenant, greatest(0, n.delta)
                FROM unnest(v_net_pools, v_net_tenants, v_net_deltas) AS n(pool, tenant, delta)
                ORDER BY n.pool COLLATE "C", n.tenant COLLATE "C"
                ON CONFLICT (pool, tenant) DO UPDATE
                SET active_count = greatest(0, bifrost_allocation.pool_tenant_active.active_count + (
                    SELECT n2.delta
                    FROM unnest(v_net_pools, v_net_tenants, v_net_deltas) AS n2(pool, tenant, delta)
                    WHERE n2.pool = EXCLUDED.pool AND n2.tenant = EXCLUDED.tenant));
            END IF;

            RETURN QUERY
            SELECT 1::smallint, f.ord, NULL::timestamptz, NULL::timestamptz
            FROM unnest(v_fin_ords) AS f(ord);

            RETURN QUERY
            SELECT 7::smallint, b.ord, NULL::timestamptz, NULL::timestamptz
            FROM unnest(v_busy_ords) AS b(ord);

            RETURN QUERY
            SELECT CASE WHEN s.rejected THEN 4::smallint ELSE 2::smallint END,
                   s.ord, s.started_at, s.admitted_at
            FROM unnest(v_st_ords, v_st_started, v_st_admitted, v_st_rejected) AS s(ord, started_at, admitted_at, rejected);
        END
        $kernel$;
        """;

    /// <summary>Applies a page of wait inputs: signals, decisions, due timers and parent wakes.</summary>
    private const string ApplyWaitInputs = """
        CREATE OR REPLACE FUNCTION bifrost_server.apply_wait_inputs_v1(
            p_service_schema text,
            p_pool text,
            p_ord integer[],
            p_tenant text[],
            p_wf_name text[],
            p_wf_ver integer[],
            p_scope text[],
            p_expected_gen bigint[],
            p_expected_rev integer[],
            p_kind smallint[],
            p_visit_id uuid[],
            p_input_id text[],
            p_input_name text[],
            p_input_schema text[] DEFAULT NULL,
            p_input_sha text[] DEFAULT NULL,
            p_input_payload text[] DEFAULT NULL,
            p_actor text[] DEFAULT NULL,
            p_adapter_digest text[] DEFAULT NULL,
            p_store boolean[] DEFAULT NULL,
            p_grant_ord integer[] DEFAULT NULL,
            p_grant text[] DEFAULT NULL,
            p_next_status text[] DEFAULT NULL,
            p_next_node text[] DEFAULT NULL,
            p_next_effect_scope text[] DEFAULT NULL,
            p_state text[] DEFAULT NULL,
            p_loops text[] DEFAULT NULL,
            p_staged text[] DEFAULT NULL,
            p_wait_kind smallint[] DEFAULT NULL,
            p_wait_id uuid[] DEFAULT NULL,
            p_wait_name text[] DEFAULT NULL,
            p_wait_schema text[] DEFAULT NULL,
            p_wait_grant text[] DEFAULT NULL,
            p_wait_prompt text[] DEFAULT NULL,
            p_wait_delay interval[] DEFAULT NULL,
            p_wait_deadline timestamptz[] DEFAULT NULL,
            p_wake_token uuid[] DEFAULT NULL,
            p_next_invocation uuid[] DEFAULT NULL,
            p_next_work uuid[] DEFAULT NULL,
            p_next_lease uuid[] DEFAULT NULL,
            p_reserved boolean[] DEFAULT NULL,
            p_next_pool text[] DEFAULT NULL,
            p_workflow_capacity integer DEFAULT 0,
            p_tenant_capacity integer DEFAULT 0,
            p_pool_limit integer DEFAULT 0,
            p_tenant_limit integer DEFAULT 0,
            p_lease interval DEFAULT NULL,
            p_virtual_policy text DEFAULT 'fifo:1',
            p_check_generation boolean DEFAULT true,
            p_wait boolean DEFAULT false,
            p_held_digests text[] DEFAULT NULL,
            p_byte_limit integer DEFAULT 16777216,
            p_side_ord integer[] DEFAULT NULL,
            p_side_kind smallint[] DEFAULT NULL,
            p_side_uuid1 uuid[] DEFAULT NULL,
            p_side_uuid2 uuid[] DEFAULT NULL,
            p_side_uuid3 uuid[] DEFAULT NULL,
            p_side_int integer[] DEFAULT NULL,
            p_side_big bigint[] DEFAULT NULL,
            p_side_text1 text[] DEFAULT NULL,
            p_side_text2 text[] DEFAULT NULL,
            p_side_text3 text[] DEFAULT NULL,
            p_side_text4 text[] DEFAULT NULL,
            p_side_text5 text[] DEFAULT NULL,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL,
            p_next_carrier jsonb[] DEFAULT NULL,
            p_expected_dep text[] DEFAULT NULL,
            p_expected_digest text[] DEFAULT NULL)
        RETURNS TABLE (
            o_ord integer,
            o_code smallint,
            o_generation bigint,
            o_revision integer,
            o_now timestamptz,
            o_admitted boolean,
            o_lease_expires_at timestamptz,
            o_status text,
            o_node text,
            o_effect_scope text,
            o_state text,
            o_loops text,
            o_staged text,
            o_origin text,
            o_deployment_id text,
            o_graph_digest text,
            o_format smallint,
            o_visit_id uuid,
            o_visit_deadline timestamptz,
            o_visit_wake_token uuid,
            o_input_id text,
            o_input_name text,
            o_input_payload text,
            o_input_actor text,
            o_input_at timestamptz,
            o_program bytea,
            o_visit_opened_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            it record;
            v_now timestamptz;
            v_g_pos bigint[];
            v_g_gens bigint[];
            v_r_pos bigint[];
            v_at integer;
            v_gscope text;
            v_gen bigint;
            v_tid tid;
            v_run_id uuid;
            v_rgen bigint;
            v_rrev integer;
            v_status text;
            v_node text;
            v_escope text;
            v_staged text;
            v_origin text;
            v_dep text;
            v_digest text;
            v_format smallint;
            v_snap boolean;
            v_advance boolean;
            v_at_visit boolean;
            v_proposal boolean;
            v_review boolean;
            v_visit uuid;
            v_deadline timestamptz;
            v_token uuid;
            v_vschema text;
            v_vopened timestamptz;
            v_vname text;
            v_live boolean;
            v_older boolean;
            v_sig_exists boolean;
            v_sig_schema text;
            v_sig_sha text;
            v_sig_cursor uuid;
            v_sig_consumed boolean;
            v_sig_name text;
            v_sig_seq bigint;
            v_wa bifrost_server.workflow_approval%ROWTYPE;
            v_tm bifrost_server.workflow_timer%ROWTYPE;
            v_sc bifrost_server.workflow_signal_cursor%ROWTYPE;
            v_jb bifrost_server.workflow_join_barrier%ROWTYPE;
            v_ready integer;
            v_links integer;
            v_admit boolean;
            v_expires timestamptz;
            v_bytes bigint;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF COALESCE(cardinality(p_ord), 0) = 0 THEN
                RETURN;
            END IF;

            IF cardinality(p_ord) > 128 THEN
                RAISE EXCEPTION 'A wait-input batch has at most 128 items.' USING ERRCODE = 'BFK01';
            END IF;

            SELECT COALESCE(sum(octet_length(u.payload)), 0) + COALESCE(sum(octet_length(u.state)), 0)
            INTO v_bytes
            FROM unnest(p_input_payload, p_state) AS u(payload, state);
            IF v_bytes > p_byte_limit THEN
                RAISE EXCEPTION 'A wait-input batch is over its byte limit.' USING ERRCODE = 'BFK02';
            END IF;

            IF p_wait THEN
                IF p_check_generation THEN
                    PERFORM 1
                    FROM (
                        SELECT DISTINCT u.tenant COLLATE "C" AS tenant,
                               (CASE WHEN p_service_schema = '' THEN 'wf:' || u.wf_name || '@' || u.wf_ver::text || ':' || u.scope ELSE u.scope END) COLLATE "C" AS gscope
                        FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) AS u(tenant, wf_name, wf_ver, scope)
                        ORDER BY 1, 2
                        OFFSET 0
                    ) AS k
                    CROSS JOIN LATERAL (
                        SELECT 1 FROM bifrost_allocation.generation AS g0
                        WHERE g0.tenant = k.tenant AND g0.scope = k.gscope
                        FOR SHARE
                    ) AS g;
                END IF;

                PERFORM 1
                FROM (
                    SELECT DISTINCT u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver, u.scope COLLATE "C" AS scope
                    FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) AS u(tenant, wf_name, wf_ver, scope)
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT 1 FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = k.tenant AND wr0.workflow_name = k.wf_name AND wr0.workflow_version = k.wf_ver
                      AND wr0.scope >= k.scope AND wr0.scope <= k.scope
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE
                ) AS r;
            END IF;

            IF p_check_generation THEN
                SELECT array_agg(k.pos), array_agg(g.generation)
                INTO v_g_pos, v_g_gens
                FROM (
                    SELECT u.pos, u.tenant COLLATE "C" AS tenant,
                           (CASE WHEN p_service_schema = '' THEN 'wf:' || u.wf_name || '@' || u.wf_ver::text || ':' || u.scope ELSE u.scope END) COLLATE "C" AS gscope
                    FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) WITH ORDINALITY AS u(tenant, wf_name, wf_ver, scope, pos)
                    ORDER BY 2, 3, 1
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT g0.generation FROM bifrost_allocation.generation AS g0
                    WHERE g0.tenant = k.tenant AND g0.scope = k.gscope
                    FOR SHARE SKIP LOCKED
                ) AS g;
            END IF;

            SELECT array_agg(k.pos)
            INTO v_r_pos
            FROM (
                SELECT u.pos, u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver, u.scope COLLATE "C" AS scope
                FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) WITH ORDINALITY AS u(tenant, wf_name, wf_ver, scope, pos)
                ORDER BY 2, 3, 4, 5, 1
                OFFSET 0
            ) AS k
            CROSS JOIN LATERAL (
                SELECT 1 FROM bifrost_server.workflow_run AS wr0
                WHERE wr0.tenant = k.tenant AND wr0.workflow_name = k.wf_name AND wr0.workflow_version = k.wf_ver
                  AND wr0.scope >= k.scope AND wr0.scope <= k.scope
                ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                LIMIT 1
                FOR NO KEY UPDATE SKIP LOCKED
            ) AS r;

            IF 1 = ANY(p_kind) OR 3 = ANY(p_kind) THEN
                PERFORM 1
                FROM bifrost_server.workflow_timer AS t
                WHERE t.timer_id IN (
                    SELECT u.visit_id
                    FROM unnest(p_kind, p_input_name, p_visit_id) WITH ORDINALITY AS u(kind, name, visit_id, pos)
                    WHERE u.pos = ANY(v_r_pos) AND u.kind = 3 AND u.name = 'Sleep')
                ORDER BY t.timer_id
                FOR UPDATE;

                PERFORM 1
                FROM bifrost_server.workflow_approval AS wa
                WHERE wa.approval_id IN (
                    SELECT u.visit_id
                    FROM unnest(p_kind, p_input_name, p_visit_id) WITH ORDINALITY AS u(kind, name, visit_id, pos)
                    WHERE u.pos = ANY(v_r_pos) AND (u.kind = 1 OR (u.kind = 3 AND u.name = 'ApprovalTimeout')))
                ORDER BY wa.approval_id
                FOR UPDATE;
            END IF;

            IF 2 = ANY(p_kind) OR 3 = ANY(p_kind) THEN
                PERFORM 1
                FROM bifrost_server.workflow_signal_cursor AS sc
                WHERE sc.cursor_id IN (
                    SELECT u.visit_id
                    FROM unnest(p_kind, p_input_name, p_visit_id) WITH ORDINALITY AS u(kind, name, visit_id, pos)
                    WHERE u.pos = ANY(v_r_pos) AND u.kind = 3 AND u.name = 'SignalTimeout'
                    UNION ALL
                    SELECT sc0.cursor_id
                    FROM unnest(p_kind, p_tenant, p_wf_name, p_wf_ver, p_scope, p_input_name)
                         WITH ORDINALITY AS u(kind, tenant, wf_name, wf_ver, scope, name, pos)
                    CROSS JOIN LATERAL (
                        SELECT wr0.tenant, wr0.workflow_name, wr0.workflow_version, wr0.scope, wr0.generation, wr0.revision
                        FROM bifrost_server.workflow_run AS wr0
                        WHERE wr0.tenant = u.tenant AND wr0.workflow_name = u.wf_name AND wr0.workflow_version = u.wf_ver
                          AND wr0.scope >= u.scope AND wr0.scope <= u.scope
                        ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                        LIMIT 1
                    ) AS wr
                    JOIN bifrost_server.workflow_signal_cursor AS sc0
                      ON sc0.tenant = wr.tenant AND sc0.workflow_name = wr.workflow_name AND sc0.workflow_version = wr.workflow_version
                     AND sc0.scope = wr.scope AND sc0.generation = wr.generation AND sc0.revision = wr.revision
                     AND sc0.signal_name = u.name AND sc0.status = 'Pending'
                    WHERE u.pos = ANY(v_r_pos) AND u.kind = 2)
                ORDER BY sc.cursor_id
                FOR UPDATE;
            END IF;

            IF 4 = ANY(p_kind) THEN
                PERFORM 1
                FROM bifrost_server.workflow_child_link AS l
                WHERE l.call_id IN (
                    SELECT l0.call_id
                    FROM unnest(p_kind, p_input_name, p_visit_id, p_tenant, p_wf_name, p_wf_ver, p_scope)
                         WITH ORDINALITY AS u(kind, name, visit_id, tenant, wf_name, wf_ver, scope, pos)
                    CROSS JOIN LATERAL (
                        SELECT wr0.run_id
                        FROM bifrost_server.workflow_run AS wr0
                        WHERE wr0.tenant = u.tenant AND wr0.workflow_name = u.wf_name AND wr0.workflow_version = u.wf_ver
                          AND wr0.scope >= u.scope AND wr0.scope <= u.scope
                        ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                        LIMIT 1
                    ) AS wr
                    JOIN bifrost_server.workflow_child_link AS l0
                      ON l0.parent_run_id = wr.run_id AND (l0.wait_id = u.visit_id OR l0.call_id = u.visit_id)
                    WHERE u.pos = ANY(v_r_pos) AND u.kind = 4 AND u.name = 'Child')
                ORDER BY l.call_id
                FOR UPDATE;

                PERFORM 1
                FROM bifrost_server.workflow_join_barrier AS b
                WHERE b.barrier_id IN (
                    SELECT u.visit_id
                    FROM unnest(p_kind, p_input_name, p_visit_id) WITH ORDINALITY AS u(kind, name, visit_id, pos)
                    WHERE u.pos = ANY(v_r_pos) AND u.kind = 4 AND u.name = 'Join')
                ORDER BY b.barrier_id
                FOR UPDATE;
            END IF;

            IF 2 = ANY(p_kind) OR 5 = ANY(p_kind) THEN
                PERFORM 1
                FROM bifrost_server.workflow_signal AS s
                WHERE (s.tenant, s.workflow_name, s.workflow_version, s.scope, s.deduplication_id) IN (
                    SELECT u.tenant, u.wf_name, u.wf_ver, u.scope, u.input_id
                    FROM unnest(p_kind, p_tenant, p_wf_name, p_wf_ver, p_scope, p_input_id)
                         WITH ORDINALITY AS u(kind, tenant, wf_name, wf_ver, scope, input_id, pos)
                    WHERE u.pos = ANY(v_r_pos) AND u.kind IN (2, 5))
                ORDER BY s.tenant, s.workflow_name, s.workflow_version, s.scope, s.deduplication_id
                FOR UPDATE;
            END IF;

            IF p_next_carrier IS NOT NULL OR p_reserved IS NOT NULL THEN
                PERFORM 1
                FROM (
                    SELECT DISTINCT COALESCE(u.next_pool, p_pool) COLLATE "C" AS pool
                    FROM unnest(
                        p_expected_rev, p_kind, p_next_status, p_next_node, p_next_work, p_next_lease, p_reserved, p_next_pool)
                        WITH ORDINALITY AS u(
                            expected_rev, kind, next_status, next_node, next_work, next_lease, reserved, next_pool, pos)
                    WHERE u.pos = ANY(v_r_pos)
                      AND u.expected_rev IS NOT NULL
                      AND u.kind IS DISTINCT FROM 5
                      AND u.next_status = 'Running'
                      AND COALESCE(u.next_node, '') <> ''
                      AND ((p_next_carrier IS NOT NULL AND p_next_carrier[u.pos::integer] IS NOT NULL)
                           OR (COALESCE(u.reserved, false)
                               AND COALESCE(u.next_pool, p_pool) = p_pool
                               AND u.next_work IS NOT NULL
                               AND u.next_lease IS NOT NULL))
                    ORDER BY 1
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT 1 FROM bifrost_allocation.pool AS p WHERE p.pool = k.pool FOR NO KEY UPDATE
                ) AS held;
            END IF;

            v_now := clock_timestamp();

            FOR it IN
                SELECT u.*
                FROM unnest(
                    p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev, p_kind, p_visit_id, p_input_id,
                    p_input_name, p_input_schema, p_input_sha, p_input_payload, p_actor, p_adapter_digest, p_store,
                    p_next_status, p_next_node, p_next_effect_scope, p_state, p_loops, p_staged,
                    p_wait_kind, p_wait_id, p_wait_name, p_wait_schema, p_wait_grant, p_wait_prompt, p_wait_delay, p_wait_deadline,
                    p_wake_token, p_next_invocation, p_next_work, p_next_lease, p_reserved, p_next_pool,
                    p_expected_dep, p_expected_digest)
                    WITH ORDINALITY AS u(
                        ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, kind, visit_id, input_id,
                        input_name, input_schema, input_sha, input_payload, actor, adapter_digest, store,
                        next_status, next_node, next_effect_scope, state, loops, staged,
                        wait_kind, wait_id, wait_name, wait_schema, wait_grant, wait_prompt, wait_delay, wait_deadline,
                        wake_token, next_invocation, next_work, next_lease, reserved, next_pool,
                        expected_dep, expected_digest, pos)
                ORDER BY u.tenant COLLATE "C", u.wf_name COLLATE "C", u.wf_ver, u.scope COLLATE "C", u.pos
            LOOP
                o_ord := it.ord; o_code := NULL; o_generation := NULL; o_revision := NULL; o_now := v_now;
                o_admitted := false; o_lease_expires_at := NULL; o_status := NULL; o_node := NULL; o_effect_scope := NULL;
                o_state := NULL; o_loops := NULL; o_staged := NULL; o_origin := NULL; o_deployment_id := NULL;
                o_graph_digest := NULL; o_format := NULL; o_visit_id := NULL; o_visit_deadline := NULL;
                o_visit_wake_token := NULL; o_input_id := NULL; o_input_name := NULL; o_input_payload := NULL;
                o_input_actor := NULL; o_input_at := NULL; o_program := NULL; o_visit_opened_at := NULL;
                v_snap := false; v_advance := false;
                v_proposal := it.expected_rev IS NOT NULL;
                v_review := v_proposal AND it.next_status = 'ReviewRequired';

                IF it.kind IS NULL OR it.kind NOT IN (1, 2, 3, 4, 5)
                   OR it.tenant IS NULL OR it.wf_name IS NULL OR it.wf_ver IS NULL OR it.scope IS NULL
                   OR (it.kind = 2 AND (COALESCE(it.input_id, '') = '' OR COALESCE(it.input_name, '') = ''
                                        OR it.input_payload IS NULL OR NOT pg_input_is_valid(it.input_payload, 'jsonb')))
                   OR (it.kind = 1 AND (it.visit_id IS NULL OR it.input_name IS NULL OR it.input_name NOT IN ('Approved', 'Rejected')
                                        OR it.input_id IS NULL OR NOT pg_input_is_valid(it.input_id, 'uuid')))
                   OR (it.kind IN (3, 4) AND (it.visit_id IS NULL OR it.input_name IS NULL))
                   OR (it.kind = 3 AND it.input_name NOT IN ('Sleep', 'SignalTimeout', 'ApprovalTimeout'))
                   OR (it.kind = 4 AND it.input_name NOT IN ('Child', 'Join'))
                   OR (it.kind = 4 AND it.input_id IS NOT NULL AND NOT pg_input_is_valid(it.input_id, 'uuid'))
                   OR (it.kind = 5 AND COALESCE(it.input_id, '') = '')
                   OR (v_proposal AND it.kind <> 5 AND (
                           it.next_status IS NULL
                           OR it.state IS NULL OR NOT pg_input_is_valid(it.state, 'jsonb')
                           OR NOT pg_input_is_valid(COALESCE(it.loops, '{}'), 'jsonb')
                           OR (COALESCE(it.staged, '') <> '' AND NOT pg_input_is_valid(it.staged, 'jsonb'))
                           OR (it.next_status = 'Waiting' AND (it.wait_kind IS NULL OR it.wait_kind NOT IN (2, 4, 5) OR it.wait_id IS NULL))
                           OR (it.next_status = 'Waiting' AND it.wait_kind = 2 AND it.wait_delay IS NULL AND it.wait_deadline IS NULL)
                           OR (it.next_status = 'Waiting' AND it.wait_kind = 4 AND COALESCE(it.wait_name, '') = '')
                           OR (it.next_status = 'Running' AND COALESCE(it.next_node, '') <> '' AND it.next_invocation IS NULL)))
                   OR (p_next_carrier IS NOT NULL AND p_next_carrier[it.pos::integer] IS NOT NULL
                       AND (NOT v_proposal OR it.next_status IS DISTINCT FROM 'Running' OR COALESCE(it.next_node, '') = ''
                            OR COALESCE(it.reserved, false))) THEN
                    o_code := 15;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                v_gscope := CASE WHEN p_service_schema = '' THEN 'wf:' || it.wf_name || '@' || it.wf_ver::text || ':' || it.scope ELSE it.scope END;
                IF p_check_generation THEN
                    v_at := array_position(v_g_pos, it.pos);
                    IF v_at IS NULL THEN
                        o_code := CASE WHEN EXISTS (
                            SELECT 1 FROM bifrost_allocation.generation AS g WHERE g.tenant = it.tenant AND g.scope = v_gscope)
                            THEN 7 ELSE 10 END;
                    ELSE
                        v_gen := v_g_gens[v_at];
                    END IF;
                END IF;

                IF o_code IS NULL AND array_position(v_r_pos, it.pos) IS NULL THEN
                    o_code := CASE WHEN EXISTS (
                        SELECT 1
                        FROM (
                            SELECT 1
                            FROM bifrost_server.workflow_run AS wr
                            WHERE wr.tenant = it.tenant AND wr.workflow_name = it.wf_name AND wr.workflow_version = it.wf_ver
                              AND wr.scope >= it.scope AND wr.scope <= it.scope
                            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                            LIMIT 1
                        ) AS held_run)
                        THEN 7 ELSE 10 END;
                END IF;

                IF o_code = 7 AND it.kind = 2 THEN
                    SELECT s.payload_schema, s.payload_sha256, s.cursor_id, s.consumed, s.signal_name
                    INTO v_sig_schema, v_sig_sha, v_sig_cursor, v_sig_consumed, v_sig_name
                    FROM bifrost_server.workflow_signal AS s
                    WHERE s.tenant = it.tenant AND s.workflow_name = it.wf_name AND s.workflow_version = it.wf_ver
                      AND s.scope = it.scope AND s.deduplication_id = it.input_id;
                    IF FOUND THEN
                        IF v_sig_name <> it.input_name
                           OR (v_sig_schema <> '' AND COALESCE(it.input_schema, '') <> '' AND v_sig_schema <> it.input_schema)
                           OR (v_sig_sha <> '' AND COALESCE(it.input_sha, '') <> '' AND v_sig_sha <> it.input_sha) THEN
                            o_code := 8;
                        ELSIF v_sig_consumed THEN
                            o_code := 2;
                            o_visit_id := v_sig_cursor;
                        END IF;
                    END IF;
                END IF;

                IF o_code IS NOT NULL THEN
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                SELECT wr.ctid, wr.run_id, wr.generation, wr.revision, wr.status, wr.current_node, wr.current_effect_scope,
                       wr.staged_dispatch::text, wr.run_origin::text, wr.deployment_id, wr.graph_digest, wr.format
                INTO v_tid, v_run_id, v_rgen, v_rrev, v_status, v_node, v_escope, v_staged, v_origin, v_dep, v_digest, v_format
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = it.tenant AND wr.workflow_name = it.wf_name AND wr.workflow_version = it.wf_ver
                  AND wr.scope >= it.scope AND wr.scope <= it.scope
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                LIMIT 1;

                o_generation := v_rgen;
                o_revision := v_rrev;
                v_visit := NULL; v_deadline := NULL; v_token := NULL; v_vopened := NULL;

                IF it.kind = 2 THEN
                    IF (it.expected_dep IS NOT NULL AND v_dep <> it.expected_dep)
                       OR (it.expected_digest IS NOT NULL AND v_digest <> it.expected_digest) THEN
                        o_code := 11;
                        RETURN NEXT;
                        CONTINUE;
                    END IF;

                    SELECT s.payload_schema, s.payload_sha256, s.cursor_id, s.consumed, s.signal_name, s.signal_sequence
                    INTO v_sig_schema, v_sig_sha, v_sig_cursor, v_sig_consumed, v_sig_name, v_sig_seq
                    FROM bifrost_server.workflow_signal AS s
                    WHERE s.tenant = it.tenant AND s.workflow_name = it.wf_name AND s.workflow_version = it.wf_ver
                      AND s.scope = it.scope AND s.deduplication_id = it.input_id
                    FOR UPDATE;
                    v_sig_exists := FOUND;

                    IF v_sig_exists AND (v_sig_name <> it.input_name
                        OR (v_sig_schema <> '' AND COALESCE(it.input_schema, '') <> '' AND v_sig_schema <> it.input_schema)
                        OR (v_sig_sha <> '' AND COALESCE(it.input_sha, '') <> '' AND v_sig_sha <> it.input_sha)) THEN
                        o_code := 8;
                    ELSIF v_sig_exists AND v_sig_consumed THEN
                        o_code := 2;
                        o_visit_id := v_sig_cursor;
                    ELSIF v_status IN ('Completed', 'Succeeded', 'Failed', 'Cancelled') THEN
                        o_code := 12;
                    ELSIF it.expected_gen IS NOT NULL AND (v_rgen <> it.expected_gen OR (p_check_generation AND v_gen <> it.expected_gen)) THEN
                        o_code := 11;
                    ELSE
                        IF v_status = 'Waiting' THEN
                            SELECT sc.cursor_id, sc.timeout_at, sc.wake_token, sc.payload_schema, sc.opened_at
                            INTO v_visit, v_deadline, v_token, v_vschema, v_vopened
                            FROM bifrost_server.workflow_signal_cursor AS sc
                            WHERE sc.tenant = it.tenant AND sc.workflow_name = it.wf_name AND sc.workflow_version = it.wf_ver
                              AND sc.scope = it.scope AND sc.generation = v_rgen AND sc.revision = v_rrev
                              AND sc.signal_name = it.input_name
                              AND (sc.payload_schema = '' OR COALESCE(it.input_schema, '') = '' OR sc.payload_schema = it.input_schema)
                              AND sc.status = 'Pending'
                            ORDER BY sc.opened_at DESC
                            LIMIT 1
                            FOR UPDATE;
                        END IF;

                        v_live := v_visit IS NOT NULL AND (v_deadline IS NULL OR v_now < v_deadline);
                        v_older := v_visit IS NOT NULL AND EXISTS (
                            SELECT 1
                            FROM bifrost_server.workflow_signal AS s
                            WHERE s.tenant = it.tenant AND s.workflow_name = it.wf_name AND s.workflow_version = it.wf_ver
                              AND s.scope = it.scope AND s.signal_name = it.input_name
                              AND NOT s.consumed
                              AND s.deduplication_id <> it.input_id
                              AND (NOT v_sig_exists OR s.signal_sequence < v_sig_seq)
                              AND (s.payload_schema = '' OR v_vschema = '' OR s.payload_schema = v_vschema)
                              AND (s.awakeable_generation IS NULL OR s.awakeable_generation = v_rgen));
                        o_visit_id := v_visit; o_visit_deadline := v_deadline; o_visit_wake_token := v_token; o_visit_opened_at := v_vopened;

                        IF NOT v_proposal THEN
                            IF v_live AND NOT v_older AND NOT COALESCE(it.store, false) THEN
                                o_code := 5;
                                v_snap := true;
                            ELSE
                                IF NOT v_sig_exists THEN
                                    INSERT INTO bifrost_server.workflow_signal
                                        (tenant, workflow_name, workflow_version, scope, deduplication_id, signal_name, payload,
                                         awakeable_generation, recorded_at, service_schema, payload_schema, payload_sha256, actor, adapter_digest,
                                         history_rev, history_key)
                                    VALUES (it.tenant, it.wf_name, it.wf_ver, it.scope, it.input_id, it.input_name, it.input_payload::jsonb,
                                            it.expected_gen, v_now, p_service_schema, COALESCE(it.input_schema, ''), COALESCE(it.input_sha, ''),
                                            it.actor, it.adapter_digest, v_rrev, nextval('bifrost_server.workflow_history_key'));
                                END IF;

                                IF v_status = 'Waiting' THEN
                                    PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev, v_now);
                                END IF;

                                o_code := CASE WHEN v_sig_exists THEN 2 ELSE 4 END;
                            END IF;
                        ELSIF v_rrev <> it.expected_rev OR v_status <> 'Waiting' OR v_visit IS NULL
                              OR (it.visit_id IS NOT NULL AND it.visit_id <> v_visit) OR v_older THEN
                            o_code := 6;
                            v_snap := true;
                        ELSIF NOT v_live THEN
                            o_code := 13;
                            v_snap := true;
                        ELSE
                            IF v_review THEN
                                IF NOT v_sig_exists THEN
                                    INSERT INTO bifrost_server.workflow_signal
                                        (tenant, workflow_name, workflow_version, scope, deduplication_id, signal_name, payload,
                                         awakeable_generation, recorded_at, service_schema, payload_schema, payload_sha256, actor, adapter_digest,
                                         history_rev, history_key)
                                    VALUES (it.tenant, it.wf_name, it.wf_ver, it.scope, it.input_id, it.input_name, it.input_payload::jsonb,
                                            it.expected_gen, v_now, p_service_schema, COALESCE(it.input_schema, ''), COALESCE(it.input_sha, ''),
                                            it.actor, it.adapter_digest, v_rrev, nextval('bifrost_server.workflow_history_key'));
                                END IF;
                            ELSE
                                INSERT INTO bifrost_server.workflow_signal AS s
                                    (tenant, workflow_name, workflow_version, scope, deduplication_id, signal_name, payload,
                                     awakeable_generation, recorded_at, service_schema, payload_schema, payload_sha256, actor, adapter_digest,
                                     consumed, consumed_revision, cursor_id, consumed_at)
                                VALUES (it.tenant, it.wf_name, it.wf_ver, it.scope, it.input_id, it.input_name, it.input_payload::jsonb,
                                        it.expected_gen, v_now, p_service_schema, COALESCE(it.input_schema, ''), COALESCE(it.input_sha, ''),
                                        it.actor, it.adapter_digest, true, v_rrev + 1, v_visit, v_now)
                                ON CONFLICT (tenant, workflow_name, workflow_version, scope, deduplication_id) DO UPDATE
                                SET consumed = true,
                                    consumed_revision = EXCLUDED.consumed_revision,
                                    cursor_id = EXCLUDED.cursor_id,
                                    consumed_at = EXCLUDED.consumed_at,
                                    adapter_digest = COALESCE(EXCLUDED.adapter_digest, s.adapter_digest);

                                UPDATE bifrost_server.workflow_signal_cursor AS sc
                                SET status = 'Signaled',
                                    delivery_id = it.input_id,
                                    actor = it.actor,
                                    resolved_at = v_now,
                                    successor_invocation = it.next_invocation,
                                    history_key = nextval('bifrost_server.workflow_history_key')
                                WHERE sc.cursor_id = v_visit;
                            END IF;

                            v_advance := true;
                        END IF;
                    END IF;
                ELSIF it.kind = 1 THEN
                    SELECT wa.* INTO v_wa
                    FROM bifrost_server.workflow_approval AS wa
                    WHERE wa.approval_id = it.visit_id
                    FOR UPDATE;

                    IF NOT FOUND OR v_wa.tenant <> it.tenant OR v_wa.workflow_name <> it.wf_name
                       OR v_wa.workflow_version <> it.wf_ver OR v_wa.scope <> it.scope THEN
                        o_code := 10;
                    ELSIF v_wa.required_grant <> '' AND NOT EXISTS (
                        SELECT 1 FROM unnest(p_grant_ord, p_grant) AS g(ord, name) WHERE g.ord = it.ord AND g.name = v_wa.required_grant) THEN
                        o_code := 9;
                    ELSE
                        v_at_visit := v_rgen = v_wa.generation AND v_rrev = v_wa.revision AND v_status = 'Waiting';
                        o_visit_id := v_wa.approval_id; o_visit_deadline := v_wa.timeout_at; o_visit_wake_token := v_wa.wake_token;
                        IF v_wa.status <> 'Pending' THEN
                            o_input_id := v_wa.decision_id::text; o_input_name := v_wa.status;
                            o_input_actor := v_wa.actor; o_input_at := v_wa.decided_at;
                            IF v_wa.status = 'TimedOut' THEN
                                o_code := 13;
                            ELSIF v_wa.status NOT IN ('Approved', 'Rejected') THEN
                                o_code := 11;
                            ELSIF v_wa.status <> it.input_name THEN
                                o_code := 8;
                            ELSIF NOT v_at_visit THEN
                                o_code := 2;
                            ELSIF v_proposal AND it.expected_rev = v_rrev AND v_wa.decision_id = it.input_id::uuid THEN
                                v_advance := true;
                            ELSE
                                o_code := 3;
                                v_snap := true;
                            END IF;
                        ELSIF v_rgen <> v_wa.generation OR (it.expected_gen IS NOT NULL AND v_wa.generation <> it.expected_gen)
                              OR (p_check_generation AND v_gen <> v_wa.generation) THEN
                            o_code := 11;
                        ELSIF NOT v_at_visit THEN
                            o_code := 6;
                            v_snap := true;
                        ELSIF v_wa.timeout_at IS NOT NULL AND v_now >= v_wa.timeout_at THEN
                            o_code := 13;
                        ELSIF NOT v_proposal THEN
                            o_code := 5;
                            v_snap := true;
                        ELSIF it.expected_rev <> v_rrev THEN
                            o_code := 6;
                            v_snap := true;
                        ELSE
                            UPDATE bifrost_server.workflow_approval AS wa
                            SET status = it.input_name,
                                decision_id = it.input_id::uuid,
                                actor = it.actor,
                                decided_at = v_now,
                                successor_invocation = it.next_invocation,
                                history_key = nextval('bifrost_server.workflow_history_key')
                            WHERE wa.approval_id = it.visit_id;
                            v_advance := true;
                        END IF;
                    END IF;
                ELSIF it.kind = 3 AND it.input_name = 'Sleep' THEN
                    SELECT t.* INTO v_tm
                    FROM bifrost_server.workflow_timer AS t
                    WHERE t.timer_id = it.visit_id
                    FOR UPDATE;

                    IF NOT FOUND OR v_tm.tenant <> it.tenant OR v_tm.workflow_name <> it.wf_name
                       OR v_tm.workflow_version <> it.wf_ver OR v_tm.scope <> it.scope THEN
                        o_code := 10;
                    ELSE
                        o_visit_id := v_tm.timer_id; o_visit_deadline := v_tm.due_at;
                        IF v_tm.status <> 'Pending' THEN
                            o_code := 2;
                        ELSIF NOT (v_rgen = v_tm.generation AND v_rrev = v_tm.revision AND v_status = 'Waiting') THEN
                            o_code := 6;
                            v_snap := true;
                        ELSIF v_tm.due_at > v_now THEN
                            o_code := 14;
                            PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev, v_now);
                        ELSIF NOT v_proposal THEN
                            o_code := 5;
                            v_snap := true;
                        ELSIF it.expected_rev <> v_rrev THEN
                            o_code := 6;
                            v_snap := true;
                        ELSE
                            UPDATE bifrost_server.workflow_timer AS t
                            SET status = 'Fired', resolved_at = v_now,
                                history_key = nextval('bifrost_server.workflow_history_key')
                            WHERE t.timer_id = it.visit_id;
                            v_advance := true;
                        END IF;
                    END IF;
                ELSIF it.kind = 3 AND it.input_name = 'SignalTimeout' THEN
                    SELECT sc.* INTO v_sc
                    FROM bifrost_server.workflow_signal_cursor AS sc
                    WHERE sc.cursor_id = it.visit_id
                    FOR UPDATE;

                    IF NOT FOUND OR v_sc.tenant <> it.tenant OR v_sc.workflow_name <> it.wf_name
                       OR v_sc.workflow_version <> it.wf_ver OR v_sc.scope <> it.scope THEN
                        o_code := 10;
                    ELSE
                        o_visit_id := v_sc.cursor_id; o_visit_deadline := v_sc.timeout_at; o_visit_wake_token := v_sc.wake_token;
                        IF v_sc.status <> 'Pending' THEN
                            o_code := 2;
                        ELSIF v_sc.timeout_at IS NULL THEN
                            o_code := 15;
                        ELSIF NOT (v_rgen = v_sc.generation AND v_rrev = v_sc.revision AND v_status = 'Waiting')
                              OR (it.input_id IS NOT NULL AND v_sc.wake_token::text IS DISTINCT FROM it.input_id) THEN
                            o_code := 6;
                            v_snap := true;
                        ELSIF v_sc.timeout_at > v_now THEN
                            o_code := 14;
                            PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev, v_now);
                        ELSIF NOT v_proposal THEN
                            o_code := 5;
                            v_snap := true;
                        ELSIF it.expected_rev <> v_rrev THEN
                            o_code := 6;
                            v_snap := true;
                        ELSE
                            UPDATE bifrost_server.workflow_signal_cursor AS sc
                            SET status = 'TimedOut', resolved_at = v_now, successor_invocation = it.next_invocation,
                                history_key = nextval('bifrost_server.workflow_history_key')
                            WHERE sc.cursor_id = it.visit_id;
                            v_advance := true;
                        END IF;
                    END IF;
                ELSIF it.kind = 3 THEN
                    SELECT wa.* INTO v_wa
                    FROM bifrost_server.workflow_approval AS wa
                    WHERE wa.approval_id = it.visit_id
                    FOR UPDATE;

                    IF NOT FOUND OR v_wa.tenant <> it.tenant OR v_wa.workflow_name <> it.wf_name
                       OR v_wa.workflow_version <> it.wf_ver OR v_wa.scope <> it.scope THEN
                        o_code := 10;
                    ELSE
                        v_at_visit := v_rgen = v_wa.generation AND v_rrev = v_wa.revision AND v_status = 'Waiting';
                        o_visit_id := v_wa.approval_id; o_visit_deadline := v_wa.timeout_at; o_visit_wake_token := v_wa.wake_token;
                        IF v_wa.status <> 'Pending' THEN
                            o_input_id := v_wa.decision_id::text; o_input_name := v_wa.status;
                            o_input_actor := v_wa.actor; o_input_at := v_wa.decided_at;
                            IF NOT v_at_visit THEN
                                o_code := 2;
                            ELSIF v_wa.status = 'TimedOut' AND v_proposal AND it.expected_rev = v_rrev THEN
                                v_advance := true;
                            ELSE
                                o_code := 3;
                                v_snap := true;
                            END IF;
                        ELSIF v_wa.timeout_at IS NULL THEN
                            o_code := 15;
                        ELSIF NOT v_at_visit OR (it.input_id IS NOT NULL AND v_wa.wake_token::text IS DISTINCT FROM it.input_id) THEN
                            o_code := 6;
                            v_snap := true;
                        ELSIF v_wa.timeout_at > v_now THEN
                            o_code := 14;
                            PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev, v_now);
                        ELSIF NOT v_proposal THEN
                            o_code := 5;
                            v_snap := true;
                        ELSIF it.expected_rev <> v_rrev THEN
                            o_code := 6;
                            v_snap := true;
                        ELSE
                            UPDATE bifrost_server.workflow_approval AS wa
                            SET status = 'TimedOut',
                                decision_id = COALESCE(wa.wake_token, gen_random_uuid()),
                                decided_at = v_now,
                                successor_invocation = it.next_invocation,
                                history_key = nextval('bifrost_server.workflow_history_key')
                            WHERE wa.approval_id = it.visit_id;
                            v_advance := true;
                        END IF;
                    END IF;
                ELSIF it.kind = 4 AND it.input_name = 'Join' THEN
                    SELECT b.* INTO v_jb
                    FROM bifrost_server.workflow_join_barrier AS b
                    WHERE b.barrier_id = it.visit_id
                    FOR UPDATE;

                    IF NOT FOUND OR v_jb.parent_run_id <> v_run_id THEN
                        o_code := 10;
                    ELSE
                        o_visit_id := v_jb.barrier_id;
                        IF v_jb.joined THEN
                            o_code := 2;
                        ELSIF NOT (v_rgen = v_jb.generation AND v_rrev = v_jb.parent_revision AND v_status = 'Waiting') THEN
                            o_code := 6;
                            v_snap := true;
                        ELSIF v_jb.remaining_arms > 0 THEN
                            o_code := 14;
                            PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev, v_now);
                        ELSIF NOT v_proposal THEN
                            o_code := 5;
                            v_snap := true;
                        ELSIF it.expected_rev <> v_rrev THEN
                            o_code := 6;
                            v_snap := true;
                        ELSE
                            PERFORM bifrost_server.stamp_settlements_v1(v_run_id, v_rrev);
                            UPDATE bifrost_server.workflow_join_barrier AS b
                            SET joined = true, joined_at = v_now,
                                history_rev = v_rrev,
                                history_key = nextval('bifrost_server.workflow_history_key')
                            WHERE b.barrier_id = it.visit_id;
                            v_advance := true;
                        END IF;
                    END IF;
                ELSIF it.kind = 4 THEN
                    SELECT count(*)::integer, (count(*) FILTER (WHERE l.terminal_outcome IS NOT NULL AND l.consumed_by_wait_id IS NULL))::integer
                    INTO v_links, v_ready
                    FROM (
                        SELECT l0.terminal_outcome, l0.consumed_by_wait_id
                        FROM bifrost_server.workflow_child_link AS l0
                        WHERE l0.parent_run_id = v_run_id
                          AND (l0.wait_id = it.visit_id OR l0.call_id = it.visit_id)
                          AND l0.parent_generation = v_rgen
                          AND l0.parent_revision = v_rrev
                          AND (it.input_id IS NULL OR l0.call_id = it.input_id::uuid)
                        ORDER BY l0.call_id
                        FOR UPDATE
                    ) AS l;

                    o_visit_id := it.visit_id;
                    IF v_links = 0 THEN
                        o_code := CASE WHEN EXISTS (
                            SELECT 1 FROM bifrost_server.workflow_child_link AS l0
                            WHERE l0.parent_run_id = v_run_id AND (l0.wait_id = it.visit_id OR l0.call_id = it.visit_id))
                            THEN 6 ELSE 10 END;
                        v_snap := o_code = 6;
                    ELSIF v_status <> 'Waiting' THEN
                        o_code := 6;
                        v_snap := true;
                    ELSIF v_ready = 0 THEN
                        o_code := 14;
                        PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev, v_now);
                    ELSIF NOT v_proposal THEN
                        o_code := 5;
                        v_snap := true;
                    ELSIF it.expected_rev <> v_rrev THEN
                        o_code := 6;
                        v_snap := true;
                    ELSE
                        PERFORM bifrost_server.stamp_settlements_v1(v_run_id, v_rrev);
                        UPDATE bifrost_server.workflow_child_link AS l
                        SET consumed_by_wait_id = it.visit_id,
                            select_rev = v_rrev,
                            select_key = nextval('bifrost_server.workflow_history_key')
                        WHERE l.parent_run_id = v_run_id
                          AND (l.wait_id = it.visit_id OR l.call_id = it.visit_id)
                          AND l.parent_generation = v_rgen
                          AND l.parent_revision = v_rrev
                          AND (it.input_id IS NULL OR l.call_id = it.input_id::uuid)
                          AND l.terminal_outcome IS NOT NULL
                          AND l.consumed_by_wait_id IS NULL;

                        UPDATE bifrost_server.workflow_child_wait AS w
                        SET winner_call_id = COALESCE(it.input_id::uuid, w.winner_call_id),
                            resolved_at = v_now
                        WHERE w.wait_id = it.visit_id
                          AND w.resolved_at IS NULL;
                        v_advance := true;
                    END IF;
                ELSE
                    UPDATE bifrost_server.workflow_signal AS s
                    SET consumed = true,
                        disposition = 1,
                        consumed_at = v_now,
                        consumed_revision = v_rrev
                    WHERE s.tenant = it.tenant AND s.workflow_name = it.wf_name AND s.workflow_version = it.wf_ver
                      AND s.scope = it.scope AND s.deduplication_id = it.input_id
                      AND NOT s.consumed;
                    IF FOUND THEN
                        o_code := 1;
                        IF v_status = 'Waiting' THEN
                            PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev, v_now);
                        END IF;
                    ELSE
                        o_code := 2;
                    END IF;
                END IF;

                IF v_advance THEN
                    IF v_review THEN
                        PERFORM bifrost_server.close_visits_v1(it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_now);
                    END IF;

                    SELECT a.o_admitted, a.o_lease_expires_at
                    INTO v_admit, v_expires
                    FROM bifrost_server.kernel_advance_waiting_v1(
                        p_service_schema, v_run_id, v_tid, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev,
                        it.next_status, COALESCE(it.next_node, ''), it.next_effect_scope, it.state, COALESCE(it.loops, '{}'), it.staged,
                        it.wait_kind, it.wait_id, COALESCE(it.wait_deadline, v_now + it.wait_delay), it.wake_token,
                        it.wait_name, it.wait_schema, it.wait_grant, it.wait_prompt,
                        COALESCE(it.next_pool, p_pool), it.next_invocation, it.next_work, it.next_lease,
                        COALESCE(it.reserved, false) AND COALESCE(it.next_pool, p_pool) = p_pool AND it.next_work IS NOT NULL AND it.next_lease IS NOT NULL,
                        p_workflow_capacity, p_tenant_capacity, p_pool_limit, p_tenant_limit, p_lease, p_virtual_policy, v_now,
                        CASE WHEN p_next_carrier IS NULL OR v_review THEN NULL ELSE p_next_carrier[it.pos::integer] END) AS a;

                    IF p_side_ord IS NOT NULL THEN
                        PERFORM bifrost_server.kernel_side_records_v1(
                            v_now, ARRAY[it.ord], ARRAY[v_run_id], ARRAY[it.ord], ARRAY[it.tenant], ARRAY[it.wf_name], ARRAY[it.wf_ver],
                            ARRAY[it.scope], ARRAY[v_rgen], ARRAY[v_rrev],
                            p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                            p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
                    END IF;

                    o_code := 1;
                    o_revision := v_rrev + 1;
                    o_admitted := v_admit;
                    o_lease_expires_at := v_expires;
                    o_input_id := NULL; o_input_name := NULL; o_input_actor := NULL; o_input_at := NULL;
                    IF it.next_status = 'Waiting' AND it.wait_kind = 4 THEN
                        o_visit_id := it.wait_id;
                        o_visit_deadline := COALESCE(it.wait_deadline, v_now + it.wait_delay);
                        SELECT s.deduplication_id, s.signal_name, s.payload::text, s.actor, s.recorded_at
                        INTO o_input_id, o_input_name, o_input_payload, o_input_actor, o_input_at
                        FROM bifrost_server.workflow_signal AS s
                        WHERE s.tenant = it.tenant AND s.workflow_name = it.wf_name AND s.workflow_version = it.wf_ver
                          AND s.scope = it.scope AND s.signal_name = it.wait_name
                          AND NOT s.consumed
                          AND (s.payload_schema = '' OR COALESCE(it.wait_schema, '') = '' OR s.payload_schema = it.wait_schema)
                          AND (s.awakeable_generation IS NULL OR s.awakeable_generation = v_rgen)
                        ORDER BY s.signal_sequence ASC
                        LIMIT 1;
                    END IF;
                END IF;

                IF v_snap THEN
                    o_status := v_status; o_node := v_node; o_effect_scope := v_escope; o_staged := v_staged;
                    o_origin := v_origin; o_deployment_id := v_dep; o_graph_digest := v_digest; o_format := v_format;
                    SELECT wc.state_envelope::text, wc.loop_iterations::text
                    INTO o_state, o_loops
                    FROM bifrost_server.workflow_checkpoint AS wc
                    WHERE wc.run_id = v_run_id
                    ORDER BY wc.revision DESC
                    LIMIT 1;

                    IF it.kind = 2 AND v_visit IS NOT NULL THEN
                        SELECT s.deduplication_id, s.signal_name, s.payload::text, s.actor, s.recorded_at
                        INTO o_input_id, o_input_name, o_input_payload, o_input_actor, o_input_at
                        FROM bifrost_server.workflow_signal AS s
                        WHERE s.tenant = it.tenant AND s.workflow_name = it.wf_name AND s.workflow_version = it.wf_ver
                          AND s.scope = it.scope AND s.signal_name = it.input_name
                          AND NOT s.consumed
                          AND (s.payload_schema = '' OR v_vschema = '' OR s.payload_schema = v_vschema)
                          AND (s.awakeable_generation IS NULL OR s.awakeable_generation = v_rgen)
                        ORDER BY s.signal_sequence ASC
                        LIMIT 1;
                    END IF;

                    IF NOT (v_digest = ANY(COALESCE(p_held_digests, ARRAY[]::text[]))) THEN
                        SELECT pp.program INTO o_program
                        FROM bifrost_server.portable_program AS pp
                        WHERE pp.tenant = it.tenant AND pp.graph_digest = v_digest;
                    END IF;
                END IF;

                RETURN NEXT;
            END LOOP;
        END
        $kernel$;
        """;

    /// <summary>Claims the leases that expired, and frees the slots that no run holds.</summary>
    private const string ClaimExpiredLeases = """
        CREATE OR REPLACE FUNCTION bifrost_server.claim_expired_leases_v2(text, interval, integer, text DEFAULT NULL, text DEFAULT NULL, integer DEFAULT NULL, text DEFAULT NULL, boolean DEFAULT false, p_service_schema text DEFAULT NULL, p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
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
            v_pools text[];
            v_tenants text[];
            v_tids tid[];
            v_work_ids uuid[];
            v_invocation_ids uuid[];
            v_taken_at timestamptz[];
            v_now timestamptz;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            -- A row lock can follow an update beyond the statement snapshot.
            -- So each update by tuple id is a statement of its own, with a snapshot from after the locks.
            IF $4 IS NULL THEN
                IF $8 THEN
                    SELECT array_agg(t.tid)
                    INTO v_tids
                    FROM (
                        SELECT s.tenant, s.workflow_name, s.workflow_version, s.scope, s.work_id
                        FROM bifrost_server.workflow_slot AS s
                        WHERE s.pool = $1
                        ORDER BY s.tenant COLLATE "C", s.workflow_name COLLATE "C", s.workflow_version, s.scope COLLATE "C"
                        OFFSET 0
                    ) AS s
                    CROSS JOIN LATERAL (
                        SELECT wr0.ctid AS tid
                        FROM bifrost_server.workflow_run AS wr0
                        WHERE wr0.tenant = s.tenant
                          AND wr0.workflow_name = s.workflow_name
                          AND wr0.workflow_version = s.workflow_version
                          AND wr0.scope >= s.scope
                          AND wr0.scope <= s.scope
                          AND wr0.active_work_id = s.work_id
                          AND wr0.status = 'Running'
                          AND wr0.lease_expires_at <= clock_timestamp()
                          AND ($9 IS NULL OR wr0.service_schema = $9)
                          AND NOT EXISTS (
                              SELECT 1
                              FROM bifrost_allocation.generation AS g
                              WHERE g.tenant = wr0.tenant
                                AND g.scope = CASE WHEN wr0.service_schema = '' THEN ('wf:' || wr0.workflow_name || '@' || wr0.workflow_version::text || ':' || wr0.scope) COLLATE "C" ELSE wr0.scope END
                                AND g.generation = wr0.generation)
                        ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                        LIMIT 1
                        FOR NO KEY UPDATE
                    ) AS t;

                    UPDATE bifrost_server.workflow_run AS wr
                    SET lease_id = NULL,
                        lease_expires_at = NULL,
                        active_work_id = NULL
                    WHERE wr.ctid = ANY(v_tids);
                END IF;

                WITH gone AS (
                    DELETE FROM bifrost_server.workflow_slot AS s
                    WHERE s.pool = $1
                      AND NOT EXISTS (
                          SELECT 1
                          FROM (
                              SELECT 1
                              FROM bifrost_server.workflow_run AS wr
                              WHERE wr.tenant = s.tenant
                                AND wr.workflow_name = s.workflow_name
                                AND wr.workflow_version = s.workflow_version
                                AND wr.scope >= s.scope
                                AND wr.scope <= s.scope
                                AND wr.active_work_id = s.work_id
                                AND wr.status = 'Running'
                                AND wr.lease_expires_at IS NOT NULL
                              ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                              LIMIT 1
                          ) AS live_run)
                    RETURNING s.pool, s.tenant
                )
                SELECT array_agg(g.pool), array_agg(g.tenant)
                INTO v_pools, v_tenants
                FROM gone AS g;

                IF v_pools IS NOT NULL THEN
                    PERFORM bifrost_server.lower_pool_counts_v1(v_pools, v_tenants);
                END IF;
            END IF;

            SELECT array_agg(due.tid), array_agg(due.work_id), array_agg(due.invocation_id), array_agg(due.taken_at)
            INTO v_tids, v_work_ids, v_invocation_ids, v_taken_at
            FROM (
                SELECT t.tid, s.work_id, s.invocation_id, s.taken_at
                FROM (
                    SELECT s0.tenant, s0.workflow_name, s0.workflow_version, s0.scope, s0.work_id, s0.invocation_id, s0.taken_at
                    FROM bifrost_server.workflow_slot AS s0
                    WHERE s0.pool = $1
                      AND ($4 IS NULL OR (s0.tenant COLLATE "C", s0.workflow_name COLLATE "C", s0.workflow_version, s0.scope COLLATE "C") > ($4 COLLATE "C", $5 COLLATE "C", $6, $7 COLLATE "C"))
                    ORDER BY s0.tenant COLLATE "C", s0.workflow_name COLLATE "C", s0.workflow_version, s0.scope COLLATE "C"
                    OFFSET 0
                ) AS s
                CROSS JOIN LATERAL (
                    SELECT wr.ctid AS tid
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = s.tenant
                      AND wr.workflow_name = s.workflow_name
                      AND wr.workflow_version = s.workflow_version
                      AND wr.scope >= s.scope
                      AND wr.scope <= s.scope
                      AND wr.active_work_id = s.work_id
                      AND wr.status = 'Running'
                      AND wr.lease_expires_at <= clock_timestamp()
                      AND ($9 IS NULL OR wr.service_schema = $9)
                      AND (NOT $8 OR EXISTS (
                          SELECT 1
                          FROM bifrost_allocation.generation AS g
                          WHERE g.tenant = wr.tenant
                            AND g.scope = CASE WHEN wr.service_schema = '' THEN ('wf:' || wr.workflow_name || '@' || wr.workflow_version::text || ':' || wr.scope) COLLATE "C" ELSE wr.scope END
                            AND g.generation = wr.generation))
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE OF wr SKIP LOCKED
                ) AS t
                LIMIT $3
            ) AS due;

            v_now := clock_timestamp();

            RETURN QUERY
            WITH claimed AS MATERIALIZED (
                UPDATE bifrost_server.workflow_run AS wr
                SET lease_id = gen_random_uuid(),
                    lease_expires_at = v_now + $2,
                    attempt = wr.attempt + 1
                FROM unnest(v_tids, v_work_ids, v_invocation_ids, v_taken_at) AS d(tid, work_id, invocation_id, taken_at)
                WHERE wr.ctid = d.tid
                  AND wr.active_work_id = d.work_id
                  AND wr.lease_expires_at <= v_now
                RETURNING wr.tenant, wr.workflow_name, wr.workflow_version, wr.scope,
                          d.work_id, d.invocation_id, d.taken_at, wr.run_id,
                          wr.lease_id, wr.lease_expires_at, wr.attempt,
                          wr.deployment_id, wr.graph_digest, wr.generation, wr.revision,
                          wr.current_node, wr.current_effect_scope, wr.staged_dispatch::text AS staged_text, wr.run_origin::text AS origin_text
            )
            SELECT c.tenant, c.workflow_name, c.workflow_version, c.scope,
                   c.work_id, c.invocation_id, c.taken_at,
                   c.lease_id, c.lease_expires_at, c.attempt,
                   c.deployment_id, c.graph_digest, c.generation, c.revision,
                   c.current_node, c.current_effect_scope,
                   COALESCE(cp.state_envelope::text, '{}'),
                   COALESCE(cp.loop_iterations::text, '{}'),
                   c.staged_text, c.origin_text
            FROM claimed AS c
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = c.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE;
        END
        $kernel$;
        """;

    /// <summary>Commits one transition of a run that holds no lease.</summary>
    private const string CommitTransition = """
        CREATE OR REPLACE FUNCTION bifrost_server.commit_transition_v1(
            p_service_schema text,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_expected_gen bigint,
            p_expected_rev integer,
            p_work_id uuid,
            p_lease_id uuid,
            p_from_succeeded boolean,
            p_close_kind smallint,
            p_close_id uuid,
            p_status text,
            p_node text,
            p_effect_scope text,
            p_state text,
            p_loops text,
            p_staged text,
            p_pool text,
            p_invocation uuid,
            p_retry_delay interval,
            p_rb_id uuid,
            p_rb_actor text,
            p_rb_reason text,
            p_rb_final text,
            p_rb_step bigint,
            p_rb_invocation uuid,
            p_rb_attempt integer,
            p_rb_completed boolean,
            p_side_ord integer[] DEFAULT NULL,
            p_side_kind smallint[] DEFAULT NULL,
            p_side_uuid1 uuid[] DEFAULT NULL,
            p_side_uuid2 uuid[] DEFAULT NULL,
            p_side_uuid3 uuid[] DEFAULT NULL,
            p_side_int integer[] DEFAULT NULL,
            p_side_big bigint[] DEFAULT NULL,
            p_side_text1 text[] DEFAULT NULL,
            p_side_text2 text[] DEFAULT NULL,
            p_side_text3 text[] DEFAULT NULL,
            p_side_text4 text[] DEFAULT NULL,
            p_side_text5 text[] DEFAULT NULL,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL,
            p_stop_work uuid DEFAULT NULL,
            p_stop_decision uuid DEFAULT NULL,
            p_stop_actor text DEFAULT NULL,
            p_stop_reason text DEFAULT NULL,
            p_stop_meta text DEFAULT NULL,
            p_stop_attempt integer DEFAULT NULL,
            p_lapsed_invocation uuid DEFAULT NULL,
            p_source_carrier boolean DEFAULT false,
            p_carrier jsonb DEFAULT NULL)
        RETURNS TABLE (o_code smallint, o_revision integer, o_now timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_gscope text;
            v_gen bigint;
            v_tid tid;
            v_run_id uuid;
            v_run_gen bigint;
            v_run_rev integer;
            v_status text;
            v_active uuid;
            v_lease uuid;
            v_expires timestamptz;
            v_slot_pool text;
            v_close_ok boolean := true;
            v_now timestamptz;
            v_node text := NULLIF(p_node, '');
            v_stop boolean := p_stop_decision IS NOT NULL;
            v_lapsed boolean := p_lapsed_invocation IS NOT NULL;
            v_lapsed_work uuid;
            v_lapsed_outcome smallint;
            v_lapsed_gen bigint;
            v_lapsed_scope text;
            v_lapsed_deadline timestamptz;
            v_lapsed_pending boolean := false;
            v_src boolean := COALESCE(p_source_carrier, false);
            v_si_lease uuid;
            v_si_expires timestamptz;
            v_si_scope text;
            v_si_gen bigint;
            v_si_pool text;
            v_i_rev bigint;
            v_i_fast boolean;
            v_refusal smallint;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF NOT pg_input_is_valid(p_state, 'jsonb')
               OR NOT pg_input_is_valid(COALESCE(p_loops, '{}'), 'jsonb')
               OR (COALESCE(p_staged, '') <> '' AND NOT pg_input_is_valid(p_staged, 'jsonb'))
               OR COALESCE(p_status, '') = ''
               OR p_close_kind NOT IN (0, 7, 8)
               OR (p_close_kind <> 0 AND p_close_id IS NULL)
               OR ((p_work_id IS NULL) <> (p_lease_id IS NULL))
               OR (v_node IS NOT NULL AND (p_invocation IS NULL OR COALESCE(p_pool, '') = ''))
               OR (v_stop AND (p_stop_work IS NULL OR p_work_id IS NOT NULL OR p_close_kind <> 0 OR p_from_succeeded
                               OR COALESCE(p_stop_actor, '') = '' OR p_stop_reason IS NULL))
               OR (NOT v_stop AND p_stop_work IS NOT NULL)
               OR (v_lapsed AND (v_stop OR p_work_id IS NOT NULL OR p_close_kind <> 0 OR p_from_succeeded OR p_rb_id IS NOT NULL))
               OR (v_src AND (p_work_id IS NULL OR v_stop OR v_lapsed OR p_close_kind <> 0 OR p_from_succeeded))
               OR (p_carrier IS NOT NULL AND (v_node IS NULL OR p_retry_delay IS NOT NULL OR v_stop)) THEN
                RETURN QUERY SELECT 15::smallint, NULL::integer, NULL::timestamptz;
                RETURN;
            END IF;

            v_gscope := CASE WHEN p_service_schema = '' THEN 'wf:' || p_wf_name || '@' || p_wf_ver::text || ':' || p_scope ELSE p_scope END;

            IF v_stop THEN
                SELECT g.generation INTO v_gen
                FROM bifrost_allocation.generation AS g
                WHERE g.tenant = p_tenant AND g.scope = v_gscope
                FOR NO KEY UPDATE;
            ELSE
                SELECT g.generation INTO v_gen
                FROM bifrost_allocation.generation AS g
                WHERE g.tenant = p_tenant AND g.scope = v_gscope
                FOR SHARE;
            END IF;

            SELECT wr.ctid, wr.run_id, wr.generation, wr.revision, wr.status, wr.active_work_id, wr.lease_id, wr.lease_expires_at
            INTO v_tid, v_run_id, v_run_gen, v_run_rev, v_status, v_active, v_lease, v_expires
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver
              AND wr.scope >= p_scope AND wr.scope <= p_scope
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE;

            IF v_tid IS NULL THEN
                RETURN QUERY SELECT 10::smallint, NULL::integer, NULL::timestamptz;
                RETURN;
            END IF;

            IF p_close_kind = 7 THEN
                PERFORM 1 FROM bifrost_server.workflow_child_link AS l WHERE l.call_id = p_close_id FOR UPDATE;
            ELSIF p_close_kind = 8 THEN
                PERFORM 1 FROM bifrost_server.workflow_join_barrier AS b WHERE b.barrier_id = p_close_id FOR UPDATE;
            END IF;

            IF v_active IS NOT NULL THEN
                SELECT s.pool INTO v_slot_pool
                FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = p_tenant AND s.work_id = v_active
                FOR UPDATE;
            END IF;

            IF v_lapsed THEN
                SELECT i.work_id, i.outcome_kind, i.generation, i.scope
                INTO v_lapsed_work, v_lapsed_outcome, v_lapsed_gen, v_lapsed_scope
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant = p_tenant AND i.invocation_id = p_lapsed_invocation
                FOR UPDATE;

                SELECT true, p.dispatch_deadline INTO v_lapsed_pending, v_lapsed_deadline
                FROM bifrost_allocation.workflow_pending AS p
                WHERE p.tenant = p_tenant AND p.invocation_id = p_lapsed_invocation
                FOR UPDATE;
            END IF;

            IF v_src THEN
                SELECT i.lease_id, i.lease_expires_at, i.scope, i.generation, i.pool
                INTO v_si_lease, v_si_expires, v_si_scope, v_si_gen, v_si_pool
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant = p_tenant AND i.work_id = p_work_id AND i.outcome_kind IS NULL
                FOR NO KEY UPDATE;
            END IF;

            IF p_carrier IS NOT NULL THEN
                PERFORM 1
                FROM (
                    SELECT DISTINCT u.pool COLLATE "C" AS pool
                    FROM unnest(ARRAY[p_pool, v_slot_pool, v_si_pool]) AS u(pool)
                    WHERE u.pool IS NOT NULL
                    ORDER BY 1
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT 1 FROM bifrost_allocation.pool AS p WHERE p.pool = k.pool FOR NO KEY UPDATE
                ) AS held;
            END IF;

            v_now := clock_timestamp();

            IF v_gen IS DISTINCT FROM p_expected_gen OR v_run_gen <> p_expected_gen THEN
                RETURN QUERY SELECT 11::smallint, v_run_rev, v_now;
                RETURN;
            END IF;

            IF v_status IN ('Completed', 'Failed', 'Cancelled') OR (v_status = 'Succeeded' AND NOT p_from_succeeded) THEN
                RETURN QUERY SELECT 12::smallint, v_run_rev, v_now;
                RETURN;
            END IF;

            IF v_run_rev <> p_expected_rev THEN
                RETURN QUERY SELECT 6::smallint, v_run_rev, v_now;
                RETURN;
            END IF;

            IF v_stop THEN
                IF v_status NOT IN ('Running', 'Waiting') OR v_active IS DISTINCT FROM p_stop_work THEN
                    RETURN QUERY SELECT 6::smallint, v_run_rev, v_now;
                    RETURN;
                END IF;
            ELSIF v_src THEN
                IF v_status <> 'Running' OR v_lease IS NOT NULL OR (v_active IS NOT NULL AND v_active <> p_work_id)
                   OR v_si_lease IS DISTINCT FROM p_lease_id OR v_si_expires IS NULL OR v_si_expires <= v_now
                   OR v_si_scope IS DISTINCT FROM v_gscope OR v_si_gen IS DISTINCT FROM p_expected_gen THEN
                    RETURN QUERY SELECT 6::smallint, v_run_rev, v_now;
                    RETURN;
                END IF;
            ELSIF p_work_id IS NOT NULL THEN
                IF v_status <> 'Running' OR v_active IS DISTINCT FROM p_work_id OR v_lease IS DISTINCT FROM p_lease_id
                   OR v_expires IS NULL OR v_expires <= v_now THEN
                    RETURN QUERY SELECT 6::smallint, v_run_rev, v_now;
                    RETURN;
                END IF;
            ELSIF v_lease IS NOT NULL AND v_expires > v_now THEN
                RETURN QUERY SELECT 7::smallint, v_run_rev, v_now;
                RETURN;
            ELSIF v_status NOT IN ('Running', 'Waiting', 'Succeeded') THEN
                RETURN QUERY SELECT 6::smallint, v_run_rev, v_now;
                RETURN;
            END IF;

            IF v_lapsed AND (v_status <> 'Running' OR v_active IS NOT NULL OR v_lease IS NOT NULL
                             OR v_lapsed_scope IS DISTINCT FROM v_gscope OR v_lapsed_gen IS DISTINCT FROM p_expected_gen
                             OR v_lapsed_work IS NOT NULL OR v_lapsed_outcome IS NOT NULL
                             OR NOT COALESCE(v_lapsed_pending, false) OR v_lapsed_deadline > v_now) THEN
                RETURN QUERY SELECT 6::smallint, v_run_rev, v_now;
                RETURN;
            END IF;

            IF p_close_kind = 7 THEN
                v_close_ok := EXISTS (
                    SELECT 1 FROM bifrost_server.workflow_child_link AS l
                    WHERE l.call_id = p_close_id AND l.parent_run_id = v_run_id
                      AND l.terminal_outcome IS NOT NULL AND l.consumed_by_wait_id IS NULL);
            ELSIF p_close_kind = 8 THEN
                v_close_ok := EXISTS (
                    SELECT 1 FROM bifrost_server.workflow_join_barrier AS b
                    WHERE b.barrier_id = p_close_id AND b.parent_run_id = v_run_id AND NOT b.joined AND b.remaining_arms = 0);
            END IF;

            IF NOT v_close_ok THEN
                RETURN QUERY SELECT 6::smallint, v_run_rev, v_now;
                RETURN;
            END IF;

            IF p_carrier IS NOT NULL THEN
                v_refusal := bifrost_server.kernel_carrier_refusal_v1(p_tenant, v_gscope, p_pool, p_carrier, p_lapsed_invocation);
                IF v_refusal IS NOT NULL THEN
                    RETURN QUERY SELECT v_refusal, v_run_rev, v_now;
                    RETURN;
                END IF;
            END IF;

            IF p_close_kind IN (7, 8) THEN
                PERFORM bifrost_server.stamp_settlements_v1(v_run_id, p_expected_rev);
            END IF;

            IF p_close_kind = 7 THEN
                UPDATE bifrost_server.workflow_child_link AS l
                SET consumed_by_wait_id = l.call_id,
                    select_rev = p_expected_rev,
                    select_key = nextval('bifrost_server.workflow_history_key')
                WHERE l.call_id = p_close_id;
            ELSIF p_close_kind = 8 THEN
                UPDATE bifrost_server.workflow_join_barrier AS b
                SET joined = true, joined_at = v_now,
                    history_rev = p_expected_rev,
                    history_key = nextval('bifrost_server.workflow_history_key')
                WHERE b.barrier_id = p_close_id;
            END IF;

            IF v_lapsed THEN
                DELETE FROM bifrost_allocation.workflow_pending AS p
                WHERE p.tenant = p_tenant AND p.invocation_id = p_lapsed_invocation;
            END IF;

            IF v_slot_pool IS NOT NULL THEN
                DELETE FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = p_tenant AND s.work_id = v_active;
                PERFORM bifrost_server.lower_pool_counts_v1(ARRAY[v_slot_pool], ARRAY[p_tenant]);
            END IF;

            IF v_src THEN
                UPDATE bifrost_allocation.intent AS i
                SET external_recheck_at = NULL,
                    outcome_kind = 1,
                    revision = i.revision + 1,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN v_now ELSE i.completed_at END,
                    outcome_reason = NULL
                WHERE i.tenant = p_tenant AND i.work_id = p_work_id AND i.lease_id = p_lease_id AND i.outcome_kind IS NULL
                RETURNING i.revision, (i.fast_claim AND i.fast_lease_id IS NOT NULL)
                INTO v_i_rev, v_i_fast;

                IF NOT (v_i_fast AND v_i_rev = 1) THEN
                    INSERT INTO bifrost_allocation.outcome
                        (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                    VALUES (p_tenant, p_work_id, v_i_rev, 1, NULL, NULL, p_lease_id, v_now);
                END IF;
            END IF;

            UPDATE bifrost_server.workflow_run AS wr
            SET revision = p_expected_rev + 1,
                status = p_status,
                current_node = v_node,
                current_effect_scope = NULLIF(p_effect_scope, ''),
                staged_dispatch = NULLIF(p_staged, '')::jsonb,
                active_work_id = CASE WHEN v_stop AND v_node IS NULL THEN v_active END,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = CASE WHEN v_stop AND v_node IS NULL THEN COALESCE(p_stop_attempt, 0) ELSE 0 END,
                stop_decision_id = CASE WHEN v_stop THEN p_stop_decision ELSE wr.stop_decision_id END,
                updated_at = v_now
            WHERE wr.ctid = v_tid;

            IF v_stop THEN
                IF v_node IS NULL THEN
                    UPDATE bifrost_allocation.generation AS g
                    SET generation = p_expected_gen + 1
                    WHERE g.tenant = p_tenant AND g.scope = v_gscope;
                END IF;

                INSERT INTO bifrost_server.workflow_operator_event
                    (tenant, workflow_name, workflow_version, scope, action, actor, reason, prior_generation, new_generation, revision,
                     target_node, target_deployment_id, recorded_at)
                VALUES (p_tenant, p_wf_name, p_wf_ver, p_scope, 'WorkStop', p_stop_actor, p_stop_reason, p_expected_gen,
                        CASE WHEN v_node IS NULL THEN p_expected_gen + 1 ELSE p_expected_gen END, p_expected_rev,
                        replace(p_stop_work::text, '-', ''), p_stop_meta, v_now);
            END IF;

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (v_run_id, p_expected_rev + 1, p_expected_gen, v_node, NULLIF(p_effect_scope, ''), p_state::jsonb,
                    CASE WHEN COALESCE(p_loops, '{}') = '{}' THEN '{}'::jsonb ELSE p_loops::jsonb END, NULLIF(p_staged, '')::jsonb, v_now);

            IF v_node IS NOT NULL AND p_carrier IS NOT NULL THEN
                DELETE FROM bifrost_server.workflow_queue AS q
                WHERE q.tenant = p_tenant AND q.workflow_name = p_wf_name AND q.workflow_version = p_wf_ver AND q.scope = p_scope;
                IF NOT bifrost_server.kernel_carrier_write_v1(p_tenant, v_gscope, p_expected_gen, p_pool, p_invocation, p_carrier, v_now) THEN
                    RAISE EXCEPTION 'The intent of the successor exists already.' USING ERRCODE = 'BFK03';
                END IF;
            ELSIF v_node IS NOT NULL THEN
                INSERT INTO bifrost_server.workflow_queue AS q
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                VALUES (p_pool, p_tenant, p_wf_name, p_wf_ver, p_scope, p_invocation, v_now, v_now + p_retry_delay,
                        CASE WHEN p_expected_rev = 0 THEN 0 ELSE 3 END::smallint)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = EXCLUDED.queued_at,
                    not_before = EXCLUDED.not_before,
                    queue_kind = EXCLUDED.queue_kind;
            ELSE
                DELETE FROM bifrost_server.workflow_queue AS q
                WHERE q.tenant = p_tenant AND q.workflow_name = p_wf_name AND q.workflow_version = p_wf_ver AND q.scope = p_scope;
            END IF;

            IF p_rb_id IS NOT NULL THEN
                INSERT INTO bifrost_server.workflow_rollback AS rb
                    (run_id, service_schema, tenant, workflow_name, workflow_version, scope, generation,
                     rollback_id, actor, reason, final_outcome, quiescing_fork_id, active_step_ord,
                     active_comp_invocation_id, active_attempt, completed, started_at, completed_at)
                VALUES (v_run_id, p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen,
                        p_rb_id, p_rb_actor, COALESCE(p_rb_reason, ''), COALESCE(p_rb_final, 'Cancelled'), NULL, p_rb_step,
                        p_rb_invocation, COALESCE(p_rb_attempt, 0), COALESCE(p_rb_completed, false), v_now,
                        CASE WHEN p_rb_completed THEN v_now END)
                ON CONFLICT (run_id) DO UPDATE
                SET quiescing_fork_id = NULL,
                    active_step_ord = EXCLUDED.active_step_ord,
                    active_comp_invocation_id = EXCLUDED.active_comp_invocation_id,
                    active_attempt = EXCLUDED.active_attempt,
                    completed = EXCLUDED.completed,
                    completed_at = CASE WHEN EXCLUDED.completed THEN v_now ELSE rb.completed_at END;
            END IF;

            IF p_side_ord IS NOT NULL THEN
                PERFORM bifrost_server.kernel_side_records_v1(
                    v_now, ARRAY[0], ARRAY[v_run_id], ARRAY[0], ARRAY[p_tenant], ARRAY[p_wf_name], ARRAY[p_wf_ver], ARRAY[p_scope],
                    ARRAY[p_expected_gen], ARRAY[p_expected_rev],
                    p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                    p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
            END IF;

            RETURN QUERY SELECT 1::smallint, p_expected_rev + 1, v_now;
        END
        $kernel$;
        """;

    /// <summary>Moves a page of runs to the queue or to a slot of another pool.</summary>
    private const string HandOffCrossPool = """
        CREATE OR REPLACE FUNCTION bifrost_server.hand_off_cross_pool_v1(
            p_ord integer[],
            p_tenant text[],
            p_wf_name text[],
            p_wf_ver integer[],
            p_scope text[],
            p_expected_gen bigint[],
            p_expected_rev integer[],
            p_work_id uuid[],
            p_prev_lease_id uuid[],
            p_next_node text[],
            p_state text[],
            p_loops text[],
            p_next_effect_scope text[],
            p_staged text[],
            p_source_pool text[],
            p_target_pool text[],
            p_reserved boolean[],
            p_next_work_id uuid[],
            p_next_lease_id uuid[],
            p_next_invocation_id uuid[],
            p_workflow_capacity integer[],
            p_tenant_capacity integer[],
            p_pool_limit integer[],
            p_tenant_limit integer[],
            p_lease interval,
            p_check_generation boolean DEFAULT true,
            p_wait boolean DEFAULT false,
            p_side_ord integer[] DEFAULT NULL,
            p_side_kind smallint[] DEFAULT NULL,
            p_side_uuid1 uuid[] DEFAULT NULL,
            p_side_uuid2 uuid[] DEFAULT NULL,
            p_side_uuid3 uuid[] DEFAULT NULL,
            p_side_int integer[] DEFAULT NULL,
            p_side_big bigint[] DEFAULT NULL,
            p_side_text1 text[] DEFAULT NULL,
            p_side_text2 text[] DEFAULT NULL,
            p_side_text3 text[] DEFAULT NULL,
            p_side_text4 text[] DEFAULT NULL,
            p_side_text5 text[] DEFAULT NULL,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL,
            p_source_carrier boolean[] DEFAULT NULL,
            p_carrier jsonb[] DEFAULT NULL)
        RETURNS TABLE (o_ord integer, o_code smallint, o_admitted boolean, o_committed_at timestamptz, o_lease_expires_at timestamptz, o_carried boolean)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            it record;
            v_now timestamptz;
            v_r_pos bigint[];
            v_tid tid;
            v_run_id uuid;
            v_rgen bigint;
            v_rrev integer;
            v_status text;
            v_active uuid;
            v_lease uuid;
            v_expires timestamptz;
            v_schema text;
            v_freed text;
            v_admit boolean;
            v_room integer;
            v_tenant_open integer;
            v_next_expires timestamptz;
            v_g_pos bigint[];
            v_gscope text;
            v_src_carrier boolean;
            v_carrier jsonb;
            v_i_lease uuid;
            v_i_expires timestamptz;
            v_i_scope text;
            v_i_gen bigint;
            v_i_pool text;
            v_i_rev bigint;
            v_i_fast boolean;
            v_rows integer;
            v_vt bigint;
            v_deadline timestamptz;
            v_refusal smallint;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF COALESCE(cardinality(p_ord), 0) = 0 THEN
                RETURN;
            END IF;

            IF p_carrier IS NOT NULL THEN
                IF p_wait THEN
                    SELECT array_agg(k.pos)
                    INTO v_g_pos
                    FROM (
                        SELECT u.pos, u.tenant COLLATE "C" AS tenant, (u.carrier->>'s') COLLATE "C" AS gscope
                        FROM unnest(p_tenant, p_carrier) WITH ORDINALITY AS u(tenant, carrier, pos)
                        WHERE u.carrier IS NOT NULL
                        ORDER BY 2, 3, 1
                        OFFSET 0
                    ) AS k
                    CROSS JOIN LATERAL (
                        SELECT 1
                        FROM bifrost_allocation.generation AS g0
                        WHERE g0.tenant = k.tenant AND g0.scope = k.gscope
                        FOR KEY SHARE
                    ) AS g;
                ELSE
                    SELECT array_agg(k.pos)
                    INTO v_g_pos
                    FROM (
                        SELECT u.pos, u.tenant COLLATE "C" AS tenant, (u.carrier->>'s') COLLATE "C" AS gscope
                        FROM unnest(p_tenant, p_carrier) WITH ORDINALITY AS u(tenant, carrier, pos)
                        WHERE u.carrier IS NOT NULL
                        ORDER BY 2, 3, 1
                        OFFSET 0
                    ) AS k
                    CROSS JOIN LATERAL (
                        SELECT 1
                        FROM bifrost_allocation.generation AS g0
                        WHERE g0.tenant = k.tenant AND g0.scope = k.gscope
                        FOR KEY SHARE SKIP LOCKED
                    ) AS g;
                END IF;
            END IF;

            IF p_wait THEN
                PERFORM 1
                FROM (
                    SELECT u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver, u.scope COLLATE "C" AS scope
                    FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) AS u(tenant, wf_name, wf_ver, scope)
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT 1
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = k.tenant AND wr0.workflow_name = k.wf_name AND wr0.workflow_version = k.wf_ver
                      AND wr0.scope >= k.scope AND wr0.scope <= k.scope
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE
                ) AS held;
            END IF;

            SELECT array_agg(k.pos)
            INTO v_r_pos
            FROM (
                SELECT u.pos, u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver, u.scope COLLATE "C" AS scope
                FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) WITH ORDINALITY AS u(tenant, wf_name, wf_ver, scope, pos)
                ORDER BY 2, 3, 4, 5, 1
                OFFSET 0
            ) AS k
            CROSS JOIN LATERAL (
                SELECT 1
                FROM bifrost_server.workflow_run AS wr0
                WHERE wr0.tenant = k.tenant AND wr0.workflow_name = k.wf_name AND wr0.workflow_version = k.wf_ver
                  AND wr0.scope >= k.scope AND wr0.scope <= k.scope
                ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                LIMIT 1
                FOR NO KEY UPDATE SKIP LOCKED
            ) AS r;

            PERFORM 1
            FROM bifrost_server.workflow_slot AS s
            WHERE (s.tenant, s.work_id) IN (
                SELECT u.tenant, u.work_id
                FROM unnest(p_tenant, p_work_id) WITH ORDINALITY AS u(tenant, work_id, pos)
                WHERE u.pos = ANY(v_r_pos))
            ORDER BY s.tenant, s.work_id
            FOR UPDATE;

            IF p_source_carrier IS NOT NULL THEN
                PERFORM 1
                FROM bifrost_allocation.intent AS i
                WHERE (i.tenant, i.work_id) IN (
                    SELECT u.tenant, u.work_id
                    FROM unnest(p_tenant, p_work_id, p_source_carrier) WITH ORDINALITY AS u(tenant, work_id, src, pos)
                    WHERE u.src AND u.pos = ANY(v_r_pos))
                  AND i.outcome_kind IS NULL
                ORDER BY i.tenant, i.work_id
                FOR NO KEY UPDATE;
            END IF;

            PERFORM 1
            FROM bifrost_allocation.pool AS p
            WHERE p.pool IN (
                SELECT x.pool
                FROM unnest(p_source_pool, p_target_pool) WITH ORDINALITY AS u(source_pool, target_pool, pos)
                CROSS JOIN LATERAL (VALUES (u.source_pool), (u.target_pool)) AS x(pool)
                WHERE u.pos = ANY(v_r_pos))
            ORDER BY p.pool COLLATE "C"
            FOR NO KEY UPDATE;

            v_now := clock_timestamp();

            FOR it IN
                SELECT u.*
                FROM unnest(
                    p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev, p_work_id, p_prev_lease_id,
                    p_next_node, p_state, p_loops, p_next_effect_scope, p_staged, p_source_pool, p_target_pool, p_reserved,
                    p_next_work_id, p_next_lease_id, p_next_invocation_id, p_workflow_capacity, p_tenant_capacity, p_pool_limit, p_tenant_limit)
                    WITH ORDINALITY AS u(
                        ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, work_id, prev_lease_id,
                        next_node, state, loops, next_effect_scope, staged, source_pool, target_pool, reserved,
                        next_work_id, next_lease_id, next_invocation_id, workflow_capacity, tenant_capacity, pool_limit, tenant_limit, pos)
                ORDER BY u.tenant COLLATE "C", u.wf_name COLLATE "C", u.wf_ver, u.scope COLLATE "C", u.pos
            LOOP
                o_ord := it.ord; o_code := NULL; o_admitted := false; o_committed_at := NULL; o_lease_expires_at := NULL; o_carried := false;
                v_src_carrier := COALESCE(p_source_carrier[it.pos::integer], false);
                v_carrier := CASE WHEN p_carrier IS NULL THEN NULL ELSE p_carrier[it.pos::integer] END;

                IF it.state IS NULL OR NOT pg_input_is_valid(it.state, 'jsonb')
                   OR NOT pg_input_is_valid(COALESCE(it.loops, '{}'), 'jsonb')
                   OR (COALESCE(it.staged, '') <> '' AND NOT pg_input_is_valid(it.staged, 'jsonb'))
                   OR COALESCE(it.next_node, '') = '' OR COALESCE(it.target_pool, '') = '' OR it.next_invocation_id IS NULL
                   OR (v_carrier IS NOT NULL AND (
                       jsonb_typeof(v_carrier) <> 'object'
                       OR COALESCE(v_carrier->>'s', '') = '' OR COALESCE(v_carrier->>'o', '') = '' OR v_carrier->>'p' IS NULL
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'d', ''), 'bigint')
                       OR NOT COALESCE(v_carrier->>'f', '') ~ '^[0-9a-f]{64}$'
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'r', ''), 'integer')
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'t', ''), 'integer')
                       OR (v_carrier ? 'v' AND NOT pg_input_is_valid(COALESCE(v_carrier->>'v', ''), 'bigint'))
                       OR (v_carrier ? 'a' AND NOT pg_input_is_valid(COALESCE(v_carrier->>'a', ''), 'bigint'))
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'cp', ''), 'integer')
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'ct', ''), 'integer')
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'fp', ''), 'integer')
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'fc', ''), 'integer')
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'rv', ''), 'integer')
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'rs', ''), 'integer')
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'re', ''), 'boolean')
                       OR NOT pg_input_is_valid(COALESCE(v_carrier->>'rn', ''), 'integer')
                       OR (v_carrier->>'vp') IS NULL
                       OR (v_carrier->>'d')::bigint <= 0
                       OR (v_carrier ? 'a' AND (v_carrier->>'a')::bigint < 0)
                       OR (v_carrier->>'cp')::integer <= 0 OR (v_carrier->>'ct')::integer <= 0)) THEN
                    o_code := 15;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                IF array_position(v_r_pos, it.pos) IS NULL THEN
                    o_code := CASE WHEN EXISTS (
                        SELECT 1
                        FROM (
                            SELECT 1
                            FROM bifrost_server.workflow_run AS wr
                            WHERE wr.tenant = it.tenant AND wr.workflow_name = it.wf_name AND wr.workflow_version = it.wf_ver
                              AND wr.scope >= it.scope AND wr.scope <= it.scope
                            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                            LIMIT 1
                        ) AS held_run)
                        THEN 7 ELSE 10 END;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                SELECT wr.ctid, wr.run_id, wr.generation, wr.revision, wr.status, wr.active_work_id, wr.lease_id, wr.lease_expires_at, wr.service_schema
                INTO v_tid, v_run_id, v_rgen, v_rrev, v_status, v_active, v_lease, v_expires, v_schema
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = it.tenant AND wr.workflow_name = it.wf_name AND wr.workflow_version = it.wf_ver
                  AND wr.scope >= it.scope AND wr.scope <= it.scope
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                LIMIT 1;

                IF v_rgen <> it.expected_gen OR (p_check_generation AND NOT EXISTS (
                        SELECT 1
                        FROM bifrost_allocation.generation AS g
                        WHERE g.tenant = it.tenant
                          AND g.scope = CASE WHEN v_schema = '' THEN 'wf:' || it.wf_name || '@' || it.wf_ver::text || ':' || it.scope ELSE it.scope END
                          AND g.generation = it.expected_gen)) THEN
                    o_code := 11;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                v_gscope := CASE WHEN v_schema = '' THEN 'wf:' || it.wf_name || '@' || it.wf_ver::text || ':' || it.scope ELSE it.scope END;
                IF v_carrier IS NOT NULL THEN
                    IF v_carrier->>'s' IS DISTINCT FROM v_gscope THEN
                        o_code := 15;
                        RETURN NEXT;
                        CONTINUE;
                    END IF;

                    IF array_position(v_g_pos, it.pos) IS NULL THEN
                        o_code := CASE WHEN EXISTS (
                            SELECT 1 FROM bifrost_allocation.generation AS g
                            WHERE g.tenant = it.tenant AND g.scope = v_gscope) THEN 7 ELSE 11 END;
                        RETURN NEXT;
                        CONTINUE;
                    END IF;
                END IF;

                IF v_src_carrier THEN
                    v_i_lease := NULL; v_i_expires := NULL; v_i_scope := NULL; v_i_gen := NULL; v_i_pool := NULL;
                    SELECT i.lease_id, i.lease_expires_at, i.scope, i.generation, i.pool
                    INTO v_i_lease, v_i_expires, v_i_scope, v_i_gen, v_i_pool
                    FROM bifrost_allocation.intent AS i
                    WHERE i.tenant = it.tenant AND i.work_id = it.work_id AND i.outcome_kind IS NULL;

                    IF v_rrev <> it.expected_rev OR v_status <> 'Running' OR v_lease IS NOT NULL
                       OR (v_active IS NOT NULL AND v_active <> it.work_id)
                       OR v_i_lease IS DISTINCT FROM it.prev_lease_id OR v_i_expires IS NULL OR v_i_expires <= v_now
                       OR v_i_scope IS DISTINCT FROM v_gscope OR v_i_gen IS DISTINCT FROM it.expected_gen THEN
                        o_code := 6;
                        RETURN NEXT;
                        CONTINUE;
                    END IF;

                    IF v_i_pool IS DISTINCT FROM it.source_pool THEN
                        o_code := 15;
                        RETURN NEXT;
                        CONTINUE;
                    END IF;
                ELSIF v_rrev <> it.expected_rev OR v_status <> 'Running' OR v_active IS DISTINCT FROM it.work_id
                   OR v_lease IS DISTINCT FROM it.prev_lease_id OR v_expires IS NULL OR v_expires <= v_now THEN
                    o_code := 6;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                IF v_carrier IS NOT NULL THEN
                    v_refusal := CASE
                        WHEN NOT EXISTS (
                            SELECT 1
                            FROM bifrost_allocation.pool AS cp
                            WHERE cp.pool = it.target_pool
                              AND cp.workflow_capacity = it.workflow_capacity
                              AND cp.workflow_tenant_capacity = it.tenant_capacity
                              AND COALESCE(cp.virtual_policy, '') = v_carrier->>'vp'
                              AND (cp.relaxed_version, cp.relaxed_sizing_input, cp.relaxed_explicit, cp.relaxed_stripes)
                                  = ((v_carrier->>'rv')::integer, (v_carrier->>'rs')::integer, (v_carrier->>'re')::boolean, (v_carrier->>'rn')::integer)
                              AND COALESCE(cp.fairness_pending, 0) = (v_carrier->>'fp')::integer
                              AND COALESCE(cp.fairness_concurrency, 0) = (v_carrier->>'fc')::integer) THEN 16::smallint
                        WHEN (SELECT count(*) FROM (
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.dispatch_stripe = -2 LIMIT (v_carrier->>'cp')::integer)
                                UNION ALL
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.dispatch_stripe = -1 LIMIT (v_carrier->>'cp')::integer)
                                UNION ALL
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.dispatch_stripe >= 0 LIMIT (v_carrier->>'cp')::integer)) AS c1) >= (v_carrier->>'cp')::integer
                          OR (SELECT count(*) FROM (
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.tenant = it.tenant AND wp.dispatch_stripe = -2 LIMIT (v_carrier->>'ct')::integer)
                                UNION ALL
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.tenant = it.tenant AND wp.dispatch_stripe = -1 LIMIT (v_carrier->>'ct')::integer)
                                UNION ALL
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.tenant = it.tenant AND wp.dispatch_stripe >= 0 LIMIT (v_carrier->>'ct')::integer)) AS c2) >= (v_carrier->>'ct')::integer
                          OR (v_carrier ? 'q' AND (SELECT count(*) FROM (
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.tenant = it.tenant AND wp.dispatch_key = COALESCE(v_carrier->>'k', '') AND wp.dispatch_stripe = -2 LIMIT (v_carrier->>'fp')::integer)
                                UNION ALL
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.tenant = it.tenant AND wp.dispatch_key = COALESCE(v_carrier->>'k', '') AND wp.dispatch_stripe = -1 LIMIT (v_carrier->>'fp')::integer)
                                UNION ALL
                                (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.tenant = it.tenant AND wp.dispatch_key = COALESCE(v_carrier->>'k', '') AND wp.dispatch_stripe >= 0 LIMIT (v_carrier->>'fp')::integer)) AS c3) >= (v_carrier->>'fp')::integer) THEN 17::smallint
                    END;
                    IF v_refusal IS NOT NULL THEN
                        o_code := v_refusal;
                        RETURN NEXT;
                        CONTINUE;
                    END IF;

                    v_deadline := v_now + (v_carrier->>'d')::bigint * interval '1 microsecond';
                    INSERT INTO bifrost_allocation.intent
                        (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline,
                         fairness_key, first_grant_after, is_continuation)
                    VALUES (it.tenant, it.next_invocation_id, v_gscope, it.expected_gen, it.target_pool, v_carrier->>'o',
                            decode(v_carrier->>'f', 'hex'), v_carrier->>'p', v_deadline,
                            NULLIF(v_carrier->>'q', ''),
                            CASE WHEN v_carrier ? 'a' THEN v_now + (v_carrier->>'a')::bigint * interval '1 microsecond' END,
                            COALESCE((v_carrier->>'n')::boolean, false))
                    ON CONFLICT DO NOTHING;
                    GET DIAGNOSTICS v_rows = ROW_COUNT;
                    IF v_rows = 0 THEN
                        o_code := 8;
                        RETURN NEXT;
                        CONTINUE;
                    END IF;

                    v_vt := CASE WHEN v_carrier ? 'v' THEN (EXTRACT(EPOCH FROM v_now) * 1000000)::bigint + (v_carrier->>'v')::bigint END;
                    INSERT INTO bifrost_allocation.workflow_pending
                        (tenant, invocation_id, pool, priority, virtual_time, dispatch_key, dispatch_stripe, dispatch_rank,
                         dispatch_scope, dispatch_generation, dispatch_deadline)
                    VALUES (it.tenant, it.next_invocation_id, it.target_pool, (v_carrier->>'r')::integer,
                            CASE WHEN COALESCE((v_carrier->>'c')::boolean, false) THEN (EXTRACT(EPOCH FROM v_now) * 1000000)::bigint ELSE v_vt END,
                            COALESCE(v_carrier->>'k', ''), (v_carrier->>'t')::integer, COALESCE(v_vt, -((v_carrier->>'r')::bigint)),
                            v_gscope, it.expected_gen, v_deadline);
                END IF;

                IF v_src_carrier THEN
                    UPDATE bifrost_allocation.intent AS i
                    SET external_recheck_at = NULL,
                        outcome_kind = 1,
                        revision = i.revision + 1,
                        lease_id = NULL,
                        lease_expires_at = NULL,
                        completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN v_now ELSE i.completed_at END,
                        outcome_reason = NULL
                    WHERE i.tenant = it.tenant AND i.work_id = it.work_id AND i.lease_id = it.prev_lease_id AND i.outcome_kind IS NULL
                    RETURNING i.revision, (i.fast_claim AND i.fast_lease_id IS NOT NULL)
                    INTO v_i_rev, v_i_fast;

                    IF NOT (v_i_fast AND v_i_rev = 1) THEN
                        INSERT INTO bifrost_allocation.outcome
                            (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                        VALUES (it.tenant, it.work_id, v_i_rev, 1, NULL, NULL, it.prev_lease_id, v_now);
                    END IF;
                ELSE
                    DELETE FROM bifrost_server.workflow_slot AS s
                    WHERE s.tenant = it.tenant AND s.work_id = it.work_id
                    RETURNING s.pool INTO v_freed;
                    IF v_freed IS NOT NULL THEN
                        PERFORM bifrost_server.lower_pool_counts_v1(ARRAY[v_freed], ARRAY[it.tenant]);
                    END IF;
                END IF;

                v_admit := false;
                v_next_expires := NULL;
                IF v_carrier IS NULL AND COALESCE(it.reserved, false) AND it.next_work_id IS NOT NULL AND it.next_lease_id IS NOT NULL THEN
                    SELECT greatest(0, it.pool_limit - (p.active_count + (
                        SELECT count(*)::int FROM (
                            SELECT 1 FROM bifrost_allocation.open_work AS oi
                            WHERE oi.pool = it.target_pool
                            LIMIT it.pool_limit
                        ) AS po
                    )))
                    INTO v_room
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = it.target_pool
                      AND p.workflow_capacity = it.workflow_capacity
                      AND p.workflow_tenant_capacity = it.tenant_capacity
                      AND p.relaxed_version = 0
                      AND coalesce(p.fairness_pending, 0) = 0
                      AND coalesce(p.fairness_concurrency, 0) = 0
                      AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.dispatch_stripe = -2)
                      AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.dispatch_stripe = -1)
                      AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = it.target_pool AND wp.dispatch_stripe >= 0)
                      AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = it.target_pool AND wq.not_before IS NULL AND wq.queue_kind IN (0, 1, 3))
                      AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = it.target_pool AND wq.not_before IS NOT NULL AND wq.not_before <= v_now AND wq.queue_kind IN (0, 1, 3));

                    IF COALESCE(v_room, 0) > 0 THEN
                        v_tenant_open := 0;
                        IF it.tenant_limit < it.pool_limit THEN
                            SELECT coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta WHERE pta.pool = it.target_pool AND pta.tenant = it.tenant), 0)
                                   + (SELECT count(*)::int FROM (
                                       SELECT 1 FROM bifrost_allocation.open_work AS ti
                                       WHERE ti.pool = it.target_pool AND ti.tenant = it.tenant
                                         AND (ti.supervisor_retry_at IS NULL OR ti.supervisor_retry_at <= v_now)
                                       LIMIT it.tenant_limit) AS trows)
                            INTO v_tenant_open;
                        END IF;

                        IF v_tenant_open < it.tenant_limit THEN
                            v_admit := true;
                            v_next_expires := v_now + p_lease;
                        END IF;
                    END IF;
                END IF;

                UPDATE bifrost_server.workflow_run AS wr
                SET revision = it.expected_rev + 1,
                    status = 'Running',
                    current_node = it.next_node,
                    current_effect_scope = it.next_effect_scope,
                    staged_dispatch = NULLIF(it.staged, '')::jsonb,
                    active_work_id = CASE WHEN v_admit THEN it.next_work_id END,
                    lease_id = CASE WHEN v_admit THEN it.next_lease_id END,
                    lease_expires_at = v_next_expires,
                    attempt = 0,
                    updated_at = v_now
                WHERE wr.ctid = v_tid;

                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                VALUES (v_run_id, it.expected_rev + 1, it.expected_gen, it.next_node, it.next_effect_scope, it.state::jsonb,
                        CASE WHEN COALESCE(it.loops, '{}') = '{}' THEN '{}'::jsonb ELSE it.loops::jsonb END,
                        NULLIF(it.staged, '')::jsonb, v_now);

                IF v_admit THEN
                    INSERT INTO bifrost_server.workflow_slot
                        (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                    VALUES (it.tenant, it.next_work_id, it.next_invocation_id, it.target_pool, it.wf_name, it.wf_ver, it.scope, v_now);

                    UPDATE bifrost_allocation.pool AS p
                    SET active_count = p.active_count + 1
                    WHERE p.pool = it.target_pool;

                    INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                    VALUES (it.target_pool, it.tenant, 1)
                    ON CONFLICT (pool, tenant) DO UPDATE
                    SET active_count = bifrost_allocation.pool_tenant_active.active_count + 1;
                ELSIF v_carrier IS NULL THEN
                    INSERT INTO bifrost_server.workflow_queue
                        (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                    VALUES (it.target_pool, it.tenant, it.wf_name, it.wf_ver, it.scope, it.next_invocation_id, v_now, NULL, 3)
                    ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                    SET pool = EXCLUDED.pool,
                        invocation_id = EXCLUDED.invocation_id,
                        queued_at = EXCLUDED.queued_at,
                        not_before = NULL,
                        queue_kind = 3;
                END IF;

                IF p_side_ord IS NOT NULL THEN
                    PERFORM bifrost_server.kernel_side_records_v1(
                        v_now, ARRAY[it.ord], ARRAY[v_run_id], ARRAY[it.ord], ARRAY[it.tenant], ARRAY[it.wf_name], ARRAY[it.wf_ver],
                        ARRAY[it.scope], ARRAY[it.expected_gen], ARRAY[it.expected_rev],
                        p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                        p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
                END IF;

                o_code := 1;
                o_admitted := v_admit;
                o_committed_at := v_now;
                o_lease_expires_at := v_next_expires;
                o_carried := v_carrier IS NOT NULL;
                RETURN NEXT;
            END LOOP;
        END
        $kernel$;
        """;

    /// <summary>Moves a page of leased runs to their next step in the same pool.</summary>
    private const string HandOffLease = """
        CREATE OR REPLACE FUNCTION bifrost_server.hand_off_lease_v2(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[], text[], uuid[], interval, boolean DEFAULT false, p_wait boolean DEFAULT false, p_side_ord integer[] DEFAULT NULL, p_side_kind smallint[] DEFAULT NULL, p_side_uuid1 uuid[] DEFAULT NULL, p_side_uuid2 uuid[] DEFAULT NULL, p_side_uuid3 uuid[] DEFAULT NULL, p_side_int integer[] DEFAULT NULL, p_side_big bigint[] DEFAULT NULL, p_side_text1 text[] DEFAULT NULL, p_side_text2 text[] DEFAULT NULL, p_side_text3 text[] DEFAULT NULL, p_side_text4 text[] DEFAULT NULL, p_side_text5 text[] DEFAULT NULL, p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_ord integer, o_code smallint, o_rotated_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_ords integer[];
            v_run_ids uuid[];
            v_times timestamptz[];
            v_busy_ords integer[];
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF p_wait AND cardinality($1) > 0 THEN
                PERFORM 1
                FROM (
                    SELECT u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver, u.scope COLLATE "C" AS scope
                    FROM unnest($2::text[], $3::text[], $4::int[], $5::text[]) AS u(tenant, wf_name, wf_ver, scope)
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT 1
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = k.tenant
                      AND wr0.workflow_name = k.wf_name
                      AND wr0.workflow_version = k.wf_ver
                      AND wr0.scope >= k.scope
                      AND wr0.scope <= k.scope
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE
                ) AS held;
            END IF;

            IF NOT $17 THEN
                WITH input AS MATERIALIZED (
                    SELECT ord,
                           tenant COLLATE "C" AS tenant,
                           wf_name COLLATE "C" AS wf_name,
                           wf_ver,
                           scope COLLATE "C" AS scope,
                           expected_gen, expected_rev, work_id, prev_lease_id,
                           next_node, state_json, loops_json, next_effect_scope,
                           staged_json::jsonb AS staged, next_lease_id
                    FROM unnest(
                        $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[],
                        $8::uuid[], $9::uuid[],
                        $10::text[], $11::text[], $12::text[], $13::text[], $14::text[],
                        $15::uuid[])
                        AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, work_id, prev_lease_id,
                             next_node, state_json, loops_json, next_effect_scope, staged_json, next_lease_id)
                ),
                locked_runs AS MATERIALIZED (
                    SELECT inp.ord, t.tid
                    FROM (
                        SELECT *
                        FROM input
                        ORDER BY tenant COLLATE "C", wf_name COLLATE "C", wf_ver, scope COLLATE "C"
                        OFFSET 0
                    ) AS inp
                    CROSS JOIN LATERAL (
                        SELECT wr0.ctid AS tid
                        FROM bifrost_server.workflow_run AS wr0
                        WHERE wr0.tenant = inp.tenant
                          AND wr0.workflow_name = inp.wf_name
                          AND wr0.workflow_version = inp.wf_ver
                          AND wr0.scope >= inp.scope
                          AND wr0.scope <= inp.scope
                          AND wr0.generation = inp.expected_gen
                          AND wr0.revision = inp.expected_rev
                          AND wr0.status = 'Running'
                          AND wr0.active_work_id = inp.work_id
                          AND wr0.lease_id = inp.prev_lease_id
                        ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                        LIMIT 1
                        FOR NO KEY UPDATE SKIP LOCKED
                    ) AS t
                ),
                timing AS MATERIALIZED (
                    SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                    FROM (SELECT count(*) AS held FROM locked_runs) AS locks
                ),
                updated_runs AS MATERIALIZED (
                    UPDATE bifrost_server.workflow_run AS wr
                    SET revision = inp.expected_rev + 1,
                        current_node = inp.next_node,
                        current_effect_scope = inp.next_effect_scope,
                        staged_dispatch = inp.staged,
                        lease_id = inp.next_lease_id,
                        lease_expires_at = t.now + $16::interval,
                        attempt = 0,
                        updated_at = t.now
                    FROM input AS inp
                    JOIN locked_runs AS lr ON lr.ord = inp.ord
                    CROSS JOIN timing AS t
                    WHERE wr.ctid = lr.tid
                      AND wr.generation = inp.expected_gen
                      AND wr.revision = inp.expected_rev
                      AND wr.status = 'Running'
                      AND wr.active_work_id = inp.work_id
                      AND wr.lease_id = inp.prev_lease_id
                      AND wr.lease_expires_at > t.now
                    RETURNING inp.ord, wr.run_id, t.now AS rotated_at
                ),
                handoff_checkpoints AS (
                    INSERT INTO bifrost_server.workflow_checkpoint
                        (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                    SELECT ur.run_id, inp.expected_rev + 1, inp.expected_gen, inp.next_node,
                           inp.next_effect_scope,
                           inp.state_json::jsonb,
                           CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
                           inp.staged, ur.rotated_at
                    FROM input AS inp
                    JOIN updated_runs AS ur ON ur.ord = inp.ord
                )
                SELECT array_agg(ur.ord), array_agg(ur.run_id), array_agg(ur.rotated_at)
                INTO v_ords, v_run_ids, v_times
                FROM updated_runs AS ur;
            ELSE
                WITH input AS MATERIALIZED (
                    SELECT ord,
                           tenant COLLATE "C" AS tenant,
                           wf_name COLLATE "C" AS wf_name,
                           wf_ver,
                           scope COLLATE "C" AS scope,
                           expected_gen, expected_rev, work_id, prev_lease_id,
                           next_node, state_json, loops_json, next_effect_scope,
                           staged_json::jsonb AS staged, next_lease_id
                    FROM unnest(
                        $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[],
                        $8::uuid[], $9::uuid[],
                        $10::text[], $11::text[], $12::text[], $13::text[], $14::text[],
                        $15::uuid[])
                        AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, work_id, prev_lease_id,
                             next_node, state_json, loops_json, next_effect_scope, staged_json, next_lease_id)
                ),
                locked_runs AS MATERIALIZED (
                    SELECT inp.ord, t.tid
                    FROM (
                        SELECT *
                        FROM input
                        ORDER BY tenant COLLATE "C", wf_name COLLATE "C", wf_ver, scope COLLATE "C"
                        OFFSET 0
                    ) AS inp
                    CROSS JOIN LATERAL (
                        SELECT wr0.ctid AS tid
                        FROM bifrost_server.workflow_run AS wr0
                        WHERE wr0.tenant = inp.tenant
                          AND wr0.workflow_name = inp.wf_name
                          AND wr0.workflow_version = inp.wf_ver
                          AND wr0.scope >= inp.scope
                          AND wr0.scope <= inp.scope
                          AND wr0.generation = inp.expected_gen
                          AND wr0.revision = inp.expected_rev
                          AND wr0.status = 'Running'
                          AND wr0.active_work_id = inp.work_id
                          AND wr0.lease_id = inp.prev_lease_id
                          AND (
                              SELECT g.generation
                              FROM bifrost_allocation.generation AS g
                              WHERE g.tenant = wr0.tenant
                                AND g.scope = wr0.scope) = inp.expected_gen
                        ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                        LIMIT 1
                        FOR NO KEY UPDATE SKIP LOCKED
                    ) AS t
                ),
                timing AS MATERIALIZED (
                    SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                    FROM (SELECT count(*) AS held FROM locked_runs) AS locks
                ),
                updated_runs AS MATERIALIZED (
                    UPDATE bifrost_server.workflow_run AS wr
                    SET revision = inp.expected_rev + 1,
                        current_node = inp.next_node,
                        current_effect_scope = inp.next_effect_scope,
                        staged_dispatch = inp.staged,
                        lease_id = inp.next_lease_id,
                        lease_expires_at = t.now + $16::interval,
                        attempt = 0,
                        updated_at = t.now
                    FROM input AS inp
                    JOIN locked_runs AS lr ON lr.ord = inp.ord
                    CROSS JOIN timing AS t
                    WHERE wr.ctid = lr.tid
                      AND wr.generation = inp.expected_gen
                      AND wr.revision = inp.expected_rev
                      AND wr.status = 'Running'
                      AND wr.active_work_id = inp.work_id
                      AND wr.lease_id = inp.prev_lease_id
                      AND wr.lease_expires_at > t.now
                    RETURNING inp.ord, wr.run_id, t.now AS rotated_at
                ),
                handoff_checkpoints AS (
                    INSERT INTO bifrost_server.workflow_checkpoint
                        (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                    SELECT ur.run_id, inp.expected_rev + 1, inp.expected_gen, inp.next_node,
                           inp.next_effect_scope,
                           inp.state_json::jsonb,
                           CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
                           inp.staged, ur.rotated_at
                    FROM input AS inp
                    JOIN updated_runs AS ur ON ur.ord = inp.ord
                )
                SELECT array_agg(ur.ord), array_agg(ur.run_id), array_agg(ur.rotated_at)
                INTO v_ords, v_run_ids, v_times
                FROM updated_runs AS ur;
            END IF;

            IF NOT p_wait AND COALESCE(cardinality(v_ords), 0) < cardinality($1) THEN
                SELECT array_agg(u.ord)
                INTO v_busy_ords
                FROM unnest($1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[], $8::uuid[], $9::uuid[])
                    AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, work_id, prev_lease_id)
                WHERE NOT (u.ord = ANY(COALESCE(v_ords, ARRAY[]::integer[])))
                  AND EXISTS (
                      SELECT 1
                      FROM (
                          SELECT 1
                          FROM bifrost_server.workflow_run AS wr0
                          WHERE wr0.tenant = u.tenant COLLATE "C"
                            AND wr0.workflow_name = u.wf_name COLLATE "C"
                            AND wr0.workflow_version = u.wf_ver
                            AND wr0.scope >= u.scope COLLATE "C"
                            AND wr0.scope <= u.scope COLLATE "C"
                            AND wr0.generation = u.expected_gen
                            AND wr0.revision = u.expected_rev
                            AND wr0.status = 'Running'
                            AND wr0.active_work_id = u.work_id
                            AND wr0.lease_id = u.prev_lease_id
                            AND wr0.lease_expires_at > clock_timestamp()
                            AND (NOT $17 OR (
                                SELECT g.generation
                                FROM bifrost_allocation.generation AS g
                                WHERE g.tenant = wr0.tenant
                                  AND g.scope = wr0.scope) = u.expected_gen)
                          ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                          LIMIT 1
                      ) AS busy_run);
            END IF;

            IF p_side_ord IS NOT NULL AND v_ords IS NOT NULL THEN
                PERFORM bifrost_server.kernel_side_records_v1(
                    v_times[1], v_ords, v_run_ids, $1, $2, $3, $4, $5, $6, $7,
                    p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                    p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
            END IF;

            RETURN QUERY
            SELECT r.ord, 1::smallint, r.rotated_at
            FROM unnest(v_ords, v_times) AS r(ord, rotated_at)
            ORDER BY r.ord;

            RETURN QUERY
            SELECT busy.ord, 7::smallint, NULL::timestamptz
            FROM unnest(v_busy_ords) AS busy(ord);

            RETURN QUERY
            SELECT stale.ord, 6::smallint, NULL::timestamptz
            FROM unnest($1::int[]) AS stale(ord)
            WHERE NOT (stale.ord = ANY(COALESCE(v_ords, ARRAY[]::integer[])))
              AND NOT (stale.ord = ANY(COALESCE(v_busy_ords, ARRAY[]::integer[])));
        END
        $kernel$;
        """;

    /// <summary>Takes a run out of its step and stores its next position.</summary>
    private const string KernelLeaveStep = """
        CREATE OR REPLACE FUNCTION bifrost_server.kernel_leave_step_v1(
            p_service_schema text,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_expected_gen bigint,
            p_expected_rev integer,
            p_work_id uuid,
            p_lease_id uuid,
            p_status text,
            p_node text,
            p_effect_scope text,
            p_state text,
            p_loops text,
            p_staged text,
            p_check_generation boolean,
            p_wait boolean,
            p_carrier_pools text[] DEFAULT NULL,
            p_lapsed_invocation uuid DEFAULT NULL)
        RETURNS TABLE (o_code smallint, o_run_id uuid, o_revision integer, o_now timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        SET bifrost.kernel_counts = 'on'
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_gscope text;
            v_gen bigint;
            v_tid tid;
            v_run_id uuid;
            v_run_gen bigint;
            v_run_rev integer;
            v_status text;
            v_active uuid;
            v_lease uuid;
            v_expires timestamptz;
            v_now timestamptz;
            v_slot_pool text;
            v_carrier boolean := false;
            v_intent_expires timestamptz;
            v_i_rev bigint;
            v_i_fast boolean;
            v_i_pool text;
            v_i_counted boolean;
            v_intent_pool text;
            v_lapsed boolean := p_lapsed_invocation IS NOT NULL;
            v_lapsed_work uuid;
            v_lapsed_outcome smallint;
            v_lapsed_gen bigint;
            v_lapsed_scope text;
            v_lapsed_deadline timestamptz;
            v_lapsed_pending boolean := false;
        BEGIN
            IF NOT pg_input_is_valid(p_state, 'jsonb')
               OR NOT pg_input_is_valid(p_loops, 'jsonb')
               OR (COALESCE(p_staged, '') <> '' AND NOT pg_input_is_valid(p_staged, 'jsonb'))
               OR (v_lapsed AND (p_work_id IS NOT NULL OR p_lease_id IS NOT NULL)) THEN
                RETURN QUERY SELECT 15::smallint, NULL::uuid, NULL::integer, NULL::timestamptz;
                RETURN;
            END IF;

            v_gscope := CASE WHEN p_service_schema = '' THEN 'wf:' || p_wf_name || '@' || p_wf_ver::text || ':' || p_scope ELSE p_scope END;

            IF p_check_generation THEN
                IF p_wait THEN
                    SELECT g.generation INTO v_gen
                    FROM bifrost_allocation.generation AS g
                    WHERE g.tenant = p_tenant AND g.scope = v_gscope
                    FOR SHARE;
                ELSE
                    SELECT g.generation INTO v_gen
                    FROM bifrost_allocation.generation AS g
                    WHERE g.tenant = p_tenant AND g.scope = v_gscope
                    FOR SHARE SKIP LOCKED;
                    IF NOT FOUND AND EXISTS (
                        SELECT 1 FROM bifrost_allocation.generation AS g WHERE g.tenant = p_tenant AND g.scope = v_gscope) THEN
                        RETURN QUERY SELECT 7::smallint, NULL::uuid, NULL::integer, NULL::timestamptz;
                        RETURN;
                    END IF;
                END IF;

                IF v_gen IS DISTINCT FROM p_expected_gen THEN
                    RETURN QUERY SELECT 11::smallint, NULL::uuid, NULL::integer, NULL::timestamptz;
                    RETURN;
                END IF;
            END IF;

            IF p_wait THEN
                SELECT wr.ctid, wr.run_id, wr.generation, wr.revision, wr.status, wr.active_work_id, wr.lease_id, wr.lease_expires_at
                INTO v_tid, v_run_id, v_run_gen, v_run_rev, v_status, v_active, v_lease, v_expires
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver
                  AND wr.scope >= p_scope AND wr.scope <= p_scope
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                LIMIT 1
                FOR NO KEY UPDATE;
            ELSE
                SELECT wr.ctid, wr.run_id, wr.generation, wr.revision, wr.status, wr.active_work_id, wr.lease_id, wr.lease_expires_at
                INTO v_tid, v_run_id, v_run_gen, v_run_rev, v_status, v_active, v_lease, v_expires
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver
                  AND wr.scope >= p_scope AND wr.scope <= p_scope
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                LIMIT 1
                FOR NO KEY UPDATE SKIP LOCKED;
            END IF;

            IF v_tid IS NULL THEN
                RETURN QUERY SELECT CASE WHEN NOT p_wait AND EXISTS (
                    SELECT 1
                    FROM (
                        SELECT 1
                        FROM bifrost_server.workflow_run AS wr
                        WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver
                          AND wr.scope >= p_scope AND wr.scope <= p_scope
                        ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                        LIMIT 1
                    ) AS held_run)
                    THEN 7::smallint ELSE 10::smallint END, NULL::uuid, NULL::integer, NULL::timestamptz;
                RETURN;
            END IF;

            IF p_work_id IS NOT NULL THEN
                SELECT s.pool INTO v_slot_pool
                FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = p_tenant AND s.work_id = p_work_id
                FOR UPDATE;

                IF v_lease IS NULL THEN
                    SELECT i.lease_expires_at, i.pool INTO v_intent_expires, v_intent_pool
                    FROM bifrost_allocation.intent AS i
                    WHERE i.tenant = p_tenant AND i.work_id = p_work_id AND i.lease_id = p_lease_id AND i.outcome_kind IS NULL
                      AND i.scope = v_gscope
                    FOR NO KEY UPDATE;
                    v_carrier := FOUND;
                END IF;
            ELSIF v_lapsed THEN
                SELECT i.work_id, i.outcome_kind, i.generation, i.scope
                INTO v_lapsed_work, v_lapsed_outcome, v_lapsed_gen, v_lapsed_scope
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant = p_tenant AND i.invocation_id = p_lapsed_invocation
                FOR UPDATE;

                SELECT true, p.dispatch_deadline INTO v_lapsed_pending, v_lapsed_deadline
                FROM bifrost_allocation.workflow_pending AS p
                WHERE p.tenant = p_tenant AND p.invocation_id = p_lapsed_invocation
                FOR UPDATE;
            END IF;

            IF p_carrier_pools IS NOT NULL THEN
                PERFORM 1
                FROM (
                    SELECT DISTINCT u.pool COLLATE "C" AS pool
                    FROM unnest(array_append(array_append(p_carrier_pools, v_slot_pool), v_intent_pool)) AS u(pool)
                    WHERE u.pool IS NOT NULL
                    ORDER BY 1
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT 1 FROM bifrost_allocation.pool AS p WHERE p.pool = k.pool FOR NO KEY UPDATE
                ) AS held;
            END IF;

            v_now := clock_timestamp();

            IF v_run_gen <> p_expected_gen THEN
                RETURN QUERY SELECT 11::smallint, v_run_id, v_run_rev, v_now;
                RETURN;
            END IF;

            IF v_status IN ('Completed', 'Succeeded', 'Failed', 'Cancelled') THEN
                RETURN QUERY SELECT 12::smallint, v_run_id, v_run_rev, v_now;
                RETURN;
            END IF;

            IF v_run_rev <> p_expected_rev THEN
                RETURN QUERY SELECT 6::smallint, v_run_id, v_run_rev, v_now;
                RETURN;
            END IF;

            IF p_work_id IS NOT NULL THEN
                IF v_status <> 'Running'
                   OR (v_carrier AND (v_intent_expires <= v_now OR (v_active IS NOT NULL AND v_active <> p_work_id)))
                   OR (NOT v_carrier AND (v_active IS DISTINCT FROM p_work_id OR v_lease IS DISTINCT FROM p_lease_id
                                          OR v_expires IS NULL OR v_expires <= v_now)) THEN
                    RETURN QUERY SELECT 6::smallint, v_run_id, v_run_rev, v_now;
                    RETURN;
                END IF;
            ELSIF v_lapsed THEN
                IF v_status <> 'Running' OR v_active IS NOT NULL OR v_lease IS NOT NULL
                   OR v_lapsed_scope IS DISTINCT FROM v_gscope OR v_lapsed_gen IS DISTINCT FROM p_expected_gen
                   OR v_lapsed_work IS NOT NULL OR v_lapsed_outcome IS NOT NULL
                   OR NOT COALESCE(v_lapsed_pending, false) OR v_lapsed_deadline > v_now THEN
                    RETURN QUERY SELECT 6::smallint, v_run_id, v_run_rev, v_now;
                    RETURN;
                END IF;
            ELSIF v_lease IS NOT NULL OR v_status NOT IN ('Running', 'Waiting') THEN
                RETURN QUERY SELECT 6::smallint, v_run_id, v_run_rev, v_now;
                RETURN;
            END IF;

            IF v_lapsed THEN
                DELETE FROM bifrost_allocation.workflow_pending AS p
                WHERE p.tenant = p_tenant AND p.invocation_id = p_lapsed_invocation;
            END IF;

            IF v_carrier THEN
                UPDATE bifrost_allocation.intent AS i
                SET external_recheck_at = NULL,
                    outcome_kind = 1,
                    revision = i.revision + 1,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN v_now ELSE i.completed_at END,
                    outcome_reason = NULL
                WHERE i.tenant = p_tenant AND i.work_id = p_work_id AND i.lease_id = p_lease_id AND i.outcome_kind IS NULL
                RETURNING i.revision, (i.fast_claim AND i.fast_lease_id IS NOT NULL), i.pool,
                          (i.work_id IS NOT NULL AND i.dispatch_shard IS NULL AND i.fast_claim AND i.fairness_key IS NULL)
                INTO v_i_rev, v_i_fast, v_i_pool, v_i_counted;

                IF NOT (v_i_fast AND v_i_rev = 1) THEN
                    INSERT INTO bifrost_allocation.outcome
                        (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                    VALUES (p_tenant, p_work_id, v_i_rev, 1, NULL, NULL, p_lease_id, v_now);
                END IF;

                IF v_i_counted THEN
                    PERFORM bifrost_server.lower_pool_counts_v1(ARRAY[v_i_pool], ARRAY[p_tenant]);
                END IF;
            END IF;

            IF v_slot_pool IS NOT NULL THEN
                DELETE FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = p_tenant AND s.work_id = p_work_id;
                PERFORM bifrost_server.lower_pool_counts_v1(ARRAY[v_slot_pool], ARRAY[p_tenant]);
            END IF;

            UPDATE bifrost_server.workflow_run AS wr
            SET revision = p_expected_rev + 1,
                status = p_status,
                current_node = NULLIF(p_node, ''),
                current_effect_scope = NULLIF(p_effect_scope, ''),
                staged_dispatch = NULLIF(p_staged, '')::jsonb,
                active_work_id = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0,
                updated_at = v_now
            WHERE wr.ctid = v_tid;

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (v_run_id, p_expected_rev + 1, p_expected_gen, NULLIF(p_node, ''), NULLIF(p_effect_scope, ''), p_state::jsonb,
                    CASE WHEN p_loops = '{}' THEN '{}'::jsonb ELSE p_loops::jsonb END, NULLIF(p_staged, '')::jsonb, v_now);

            RETURN QUERY SELECT 1::smallint, v_run_id, p_expected_rev + 1, v_now;
        END
        $kernel$;
        """;

    /// <summary>Locks a run and its generation for an operator verb.</summary>
    private const string KernelLockForOperator = """
        CREATE OR REPLACE FUNCTION bifrost_server.kernel_lock_for_operator_v1(
            p_service_schema text,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_expected_gen bigint,
            p_expected_rev integer)
        RETURNS TABLE (
            o_code smallint,
            o_tid tid,
            o_run_id uuid,
            o_now timestamptz,
            o_gscope text,
            o_work_id uuid,
            o_digest text,
            o_state jsonb,
            o_loops jsonb)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_gscope text;
            v_gen bigint;
            v_tid tid;
            v_run_id uuid;
            v_rgen bigint;
            v_rrev integer;
            v_status text;
            v_active uuid;
            v_lease uuid;
            v_expires timestamptz;
            v_digest text;
            v_now timestamptz;
            v_code smallint := 1;
            v_state jsonb;
            v_loops jsonb;
            v_intent_expires timestamptz;
        BEGIN
            v_gscope := CASE WHEN p_service_schema = '' THEN 'wf:' || p_wf_name || '@' || p_wf_ver::text || ':' || p_scope ELSE p_scope END;

            SELECT g.generation INTO v_gen
            FROM bifrost_allocation.generation AS g
            WHERE g.tenant = p_tenant AND g.scope = v_gscope
            FOR UPDATE;

            SELECT wr.ctid, wr.run_id, wr.generation, wr.revision, wr.status, wr.active_work_id, wr.lease_id, wr.lease_expires_at, wr.graph_digest
            INTO v_tid, v_run_id, v_rgen, v_rrev, v_status, v_active, v_lease, v_expires, v_digest
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver
              AND wr.scope >= p_scope AND wr.scope <= p_scope
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE;

            IF v_tid IS NOT NULL AND v_active IS NOT NULL THEN
                PERFORM 1
                FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = p_tenant AND s.work_id = v_active
                FOR UPDATE;

                SELECT i.lease_expires_at INTO v_intent_expires
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant = p_tenant AND i.work_id = v_active AND i.outcome_kind IS NULL
                FOR NO KEY UPDATE;
            END IF;

            v_now := clock_timestamp();

            IF v_tid IS NULL THEN
                v_code := 10;
            ELSIF v_gen IS DISTINCT FROM p_expected_gen OR v_rgen <> p_expected_gen THEN
                v_code := 11;
            ELSIF v_status IN ('Completed', 'Succeeded', 'Failed', 'Cancelled') THEN
                v_code := 12;
            ELSIF v_rrev <> p_expected_rev THEN
                v_code := 6;
            ELSIF v_status <> 'ReviewRequired' THEN
                v_code := 8;
            ELSIF (v_lease IS NOT NULL AND v_expires > v_now) OR (v_intent_expires IS NOT NULL AND v_intent_expires > v_now) THEN
                v_code := 7;
            ELSE
                SELECT wc.state_envelope, wc.loop_iterations
                INTO v_state, v_loops
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = v_run_id
                ORDER BY wc.revision DESC
                LIMIT 1;
            END IF;

            RETURN QUERY SELECT v_code, v_tid, v_run_id, v_now, v_gscope, v_active, v_digest,
                COALESCE(v_state, '{}'::jsonb), COALESCE(v_loops, '{}'::jsonb);
        END
        $kernel$;
        """;

    /// <summary>Writes the side records of the applied items of a page.</summary>
    private const string KernelSideRecords = """
        CREATE OR REPLACE FUNCTION bifrost_server.kernel_side_records_v1(
            p_now timestamptz,
            p_applied_ords integer[],
            p_applied_run_ids uuid[],
            p_ords integer[],
            p_tenants text[],
            p_wf_names text[],
            p_wf_vers integer[],
            p_scopes text[],
            p_gens bigint[],
            p_prev_revs integer[],
            p_side_ord integer[],
            p_side_kind smallint[],
            p_side_uuid1 uuid[],
            p_side_uuid2 uuid[],
            p_side_uuid3 uuid[],
            p_side_int integer[],
            p_side_big bigint[],
            p_side_text1 text[],
            p_side_text2 text[],
            p_side_text3 text[],
            p_side_text4 text[],
            p_side_text5 text[])
        RETURNS void
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_idx integer[];
            v_kind smallint[];
            v_run uuid[];
            v_tenant text[];
            v_name text[];
            v_ver integer[];
            v_scope text[];
            v_gen bigint[];
            v_rev integer[];
            v_schema text[];
            v_digest text[];
            v_u1 uuid[];
            v_u2 uuid[];
            v_u3 uuid[];
            v_int integer[];
            v_big bigint[];
            v_t1 text[];
            v_t2 text[];
            v_t3 text[];
            v_t4 text[];
            v_t5 text[];
            v_held uuid[];
            v_held_rev integer[];
        BEGIN
            IF p_side_ord IS NULL OR p_applied_ords IS NULL THEN
                RETURN;
            END IF;

            SELECT array_agg(s.idx::integer ORDER BY s.idx), array_agg(s.kind ORDER BY s.idx), array_agg(a.run_id ORDER BY s.idx),
                   array_agg(i.tenant ORDER BY s.idx), array_agg(i.wf_name ORDER BY s.idx), array_agg(i.wf_ver ORDER BY s.idx),
                   array_agg(i.scope ORDER BY s.idx), array_agg(i.gen ORDER BY s.idx), array_agg(i.prev_rev + 1 ORDER BY s.idx),
                   array_agg(COALESCE(wr.service_schema, '') ORDER BY s.idx), array_agg(COALESCE(wr.graph_digest, '') ORDER BY s.idx),
                   array_agg(s.u1 ORDER BY s.idx), array_agg(s.u2 ORDER BY s.idx), array_agg(s.u3 ORDER BY s.idx),
                   array_agg(s.i1 ORDER BY s.idx), array_agg(s.b1 ORDER BY s.idx),
                   array_agg(s.t1 ORDER BY s.idx), array_agg(s.t2 ORDER BY s.idx), array_agg(s.t3 ORDER BY s.idx),
                   array_agg(s.t4 ORDER BY s.idx), array_agg(s.t5 ORDER BY s.idx)
            INTO v_idx, v_kind, v_run, v_tenant, v_name, v_ver, v_scope, v_gen, v_rev, v_schema, v_digest,
                 v_u1, v_u2, v_u3, v_int, v_big, v_t1, v_t2, v_t3, v_t4, v_t5
            FROM unnest(p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                        p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5)
                 WITH ORDINALITY AS s(ord, kind, u1, u2, u3, i1, b1, t1, t2, t3, t4, t5, idx)
            JOIN unnest(p_applied_ords, p_applied_run_ids) AS a(ord, run_id) ON a.ord = s.ord
            JOIN unnest(p_ords, p_tenants, p_wf_names, p_wf_vers, p_scopes, p_gens, p_prev_revs)
                 AS i(ord, tenant, wf_name, wf_ver, scope, gen, prev_rev) ON i.ord = s.ord
            LEFT JOIN LATERAL (
                SELECT wr0.service_schema, wr0.graph_digest
                FROM bifrost_server.workflow_run AS wr0
                WHERE wr0.tenant = i.tenant
                  AND wr0.workflow_name = i.wf_name
                  AND wr0.workflow_version = i.wf_ver
                  AND wr0.scope >= i.scope
                  AND wr0.scope <= i.scope
                ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                LIMIT 1
            ) AS wr ON TRUE;

            IF v_idx IS NULL THEN
                RETURN;
            END IF;

            IF 1 = ANY(v_kind) THEN
                INSERT INTO bifrost_server.workflow_compensation_ledger
                    (run_id, step_ord, service_schema, tenant, workflow_name, workflow_version, scope, generation,
                     node_key, invocation_id, work_id, outcome_revision, effect_id, fork_id, arm_index, recorded_at)
                SELECT s.run_id,
                       COALESCE((SELECT max(l.step_ord) FROM bifrost_server.workflow_compensation_ledger AS l WHERE l.run_id = s.run_id), 0)
                           + row_number() OVER (PARTITION BY s.run_id ORDER BY s.idx),
                       s.svc, s.tenant, s.wf_name, s.wf_ver, s.scope, s.gen,
                       COALESCE(s.t1, ''), s.u1, s.u2, COALESCE(s.b1, s.rev::bigint), COALESCE(s.t2, ''), s.u3, s.i1, p_now
                FROM unnest(v_idx, v_kind, v_run, v_tenant, v_name, v_ver, v_scope, v_gen, v_rev, v_schema, v_u1, v_u2, v_u3, v_int, v_big, v_t1, v_t2)
                     AS s(idx, kind, run_id, tenant, wf_name, wf_ver, scope, gen, rev, svc, u1, u2, u3, i1, b1, t1, t2)
                WHERE s.kind = 1
                ON CONFLICT (run_id, invocation_id) DO NOTHING;
            END IF;

            IF 6 = ANY(v_kind) THEN
                UPDATE bifrost_server.workflow_compensation_ledger AS l
                SET rolled_back = true,
                    rolled_back_at = p_now
                FROM unnest(v_kind, v_run, v_u1, v_big) AS s(kind, run_id, u1, b1)
                WHERE s.kind = 6
                  AND l.run_id = COALESCE(s.u1, s.run_id)
                  AND l.step_ord = s.b1
                  AND NOT l.rolled_back;
            END IF;

            IF 2 = ANY(v_kind) THEN
                PERFORM 1
                FROM bifrost_server.workflow_child_link AS l
                WHERE l.call_id IN (SELECT s.u1 FROM unnest(v_kind, v_u1) AS s(kind, u1) WHERE s.kind = 2)
                ORDER BY l.call_id
                FOR UPDATE;

                SELECT array_agg(p.run_id), array_agg(p.revision)
                INTO v_held, v_held_rev
                FROM (
                    SELECT DISTINCT l.parent_tenant COLLATE "C" AS tenant, l.parent_workflow_name COLLATE "C" AS wf_name,
                           l.parent_workflow_version AS wf_ver, l.parent_scope COLLATE "C" AS scope
                    FROM bifrost_server.workflow_child_link AS l
                    WHERE l.call_id IN (SELECT s.u1 FROM unnest(v_kind, v_u1) AS s(kind, u1) WHERE s.kind = 2)
                      AND l.terminal_outcome IS NULL
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT wr.run_id, wr.revision
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = k.tenant AND wr.workflow_name = k.wf_name AND wr.workflow_version = k.wf_ver
                      AND wr.scope >= k.scope AND wr.scope <= k.scope
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE SKIP LOCKED
                ) AS p;

                WITH settled AS (
                    UPDATE bifrost_server.workflow_child_link AS l
                    SET terminal_outcome = s.t1,
                        final_revision = s.rev,
                        completed_at = p_now,
                        settle_rev = v_held_rev[array_position(v_held, l.parent_run_id)],
                        settle_key = CASE WHEN l.parent_run_id = ANY(COALESCE(v_held, ARRAY[]::uuid[]))
                                          THEN nextval('bifrost_server.workflow_history_key') END,
                        terminal_sequence = COALESCE((
                            SELECT max(x.terminal_sequence)
                            FROM bifrost_server.workflow_child_link AS x
                            WHERE x.parent_run_id = l.parent_run_id), 0) + s.rn
                    FROM (
                        SELECT s0.u1, s0.t1, s0.rev, row_number() OVER (ORDER BY s0.idx) AS rn
                        FROM unnest(v_idx, v_kind, v_rev, v_u1, v_t1) AS s0(idx, kind, rev, u1, t1)
                        WHERE s0.kind = 2
                    ) AS s
                    WHERE l.call_id = s.u1
                      AND l.terminal_outcome IS NULL
                    RETURNING l.parent_tenant, l.parent_workflow_name, l.parent_workflow_version, l.parent_scope, l.parent_pool,
                              COALESCE(l.wait_id, l.call_id) AS visit_id,
                              (l.wait_id IS NULL OR EXISTS (
                                  SELECT 1 FROM bifrost_server.workflow_child_wait AS w
                                  WHERE w.wait_id = l.wait_id AND l.call_id = ANY(w.eligible_ids))) AS eligible
                )
                INSERT INTO bifrost_server.workflow_queue AS q
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                SELECT d.parent_pool, d.parent_tenant, d.parent_workflow_name, d.parent_workflow_version, d.parent_scope,
                       d.visit_id, p_now, p_now, 6::smallint
                FROM (
                    SELECT DISTINCT ON (st.parent_tenant, st.parent_workflow_name, st.parent_workflow_version, st.parent_scope) st.*
                    FROM settled AS st
                    WHERE st.parent_pool <> ''
                      AND st.eligible
                    ORDER BY st.parent_tenant, st.parent_workflow_name, st.parent_workflow_version, st.parent_scope
                ) AS d
                ORDER BY d.parent_tenant COLLATE "C", d.parent_workflow_name COLLATE "C", d.parent_workflow_version, d.parent_scope COLLATE "C"
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = EXCLUDED.queued_at,
                    not_before = EXCLUDED.not_before,
                    queue_kind = 6
                WHERE q.queue_kind IN (4, 5);
            END IF;

            IF 3 = ANY(v_kind) THEN
                PERFORM 1
                FROM bifrost_server.workflow_join_barrier AS b
                WHERE b.barrier_id IN (SELECT s.u1 FROM unnest(v_kind, v_u1) AS s(kind, u1) WHERE s.kind = 3)
                ORDER BY b.barrier_id
                FOR UPDATE;

                SELECT array_agg(p.run_id), array_agg(p.revision)
                INTO v_held, v_held_rev
                FROM (
                    SELECT DISTINCT b.tenant COLLATE "C" AS tenant, b.workflow_name COLLATE "C" AS wf_name,
                           b.workflow_version AS wf_ver, b.scope COLLATE "C" AS scope
                    FROM bifrost_server.workflow_join_barrier AS b
                    WHERE b.barrier_id IN (SELECT s.u1 FROM unnest(v_kind, v_u1) AS s(kind, u1) WHERE s.kind = 3)
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT wr.run_id, wr.revision
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = k.tenant AND wr.workflow_name = k.wf_name AND wr.workflow_version = k.wf_ver
                      AND wr.scope >= k.scope AND wr.scope <= k.scope
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE SKIP LOCKED
                ) AS p;

                WITH arms AS (
                    INSERT INTO bifrost_server.workflow_arm_outcome
                        (barrier_id, arm_index, run_id, outcome, final_revision, settled_at, history_rev, history_key)
                    SELECT s.u1, s.i1, s.run_id, s.t1, s.rev, p_now,
                           v_held_rev[array_position(v_held, b.parent_run_id)],
                           CASE WHEN b.parent_run_id = ANY(COALESCE(v_held, ARRAY[]::uuid[]))
                                THEN nextval('bifrost_server.workflow_history_key') END
                    FROM unnest(v_kind, v_run, v_rev, v_u1, v_int, v_t1) AS s(kind, run_id, rev, u1, i1, t1)
                    LEFT JOIN bifrost_server.workflow_join_barrier AS b ON b.barrier_id = s.u1
                    WHERE s.kind = 3
                    ON CONFLICT (barrier_id, arm_index) DO NOTHING
                    RETURNING barrier_id, outcome
                ),
                counted AS (
                    SELECT a.barrier_id, count(*)::integer AS settled,
                           min(a.outcome) FILTER (WHERE a.outcome <> 'Completed') AS failure
                    FROM arms AS a
                    GROUP BY a.barrier_id
                ),
                barriers AS (
                    UPDATE bifrost_server.workflow_join_barrier AS b
                    SET remaining_arms = greatest(0, b.remaining_arms - c.settled),
                        failed_reason = COALESCE(b.failed_reason, c.failure)
                    FROM counted AS c
                    WHERE b.barrier_id = c.barrier_id
                      AND NOT b.joined
                    RETURNING b.tenant, b.workflow_name, b.workflow_version, b.scope, b.pool, b.barrier_id,
                              b.remaining_arms, b.failed_reason
                )
                INSERT INTO bifrost_server.workflow_queue AS q
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                SELECT b.pool, b.tenant, b.workflow_name, b.workflow_version, b.scope, b.barrier_id, p_now, p_now, 6::smallint
                FROM barriers AS b
                WHERE b.pool <> ''
                  AND b.remaining_arms = 0
                ORDER BY b.tenant COLLATE "C", b.workflow_name COLLATE "C", b.workflow_version, b.scope COLLATE "C"
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = EXCLUDED.queued_at,
                    not_before = EXCLUDED.not_before,
                    queue_kind = 6
                WHERE q.queue_kind IN (4, 5);
            END IF;

            IF 4 = ANY(v_kind) THEN
                INSERT INTO bifrost_server.workflow_emission_receipt
                    (service_schema, emission_id, tenant, scope, generation, workflow_name, workflow_version, end_node, revision,
                     message_schema, message_version, codec_digest, payload_digest, payload, recorded_at, relay_state)
                SELECT s.svc, s.u1, s.tenant, s.scope, s.gen, s.wf_name, s.wf_ver, COALESCE(s.t1, ''), s.rev,
                       COALESCE(s.t2, ''), COALESCE(s.i1, 1), COALESCE(s.t3, ''), COALESCE(s.t4, ''), s.t5::jsonb, p_now, 0
                FROM unnest(v_kind, v_tenant, v_name, v_ver, v_scope, v_gen, v_rev, v_schema, v_u1, v_int, v_t1, v_t2, v_t3, v_t4, v_t5)
                     AS s(kind, tenant, wf_name, wf_ver, scope, gen, rev, svc, u1, i1, t1, t2, t3, t4, t5)
                WHERE s.kind = 4
                ON CONFLICT (service_schema, emission_id) DO NOTHING;
            END IF;

            IF 5 = ANY(v_kind) THEN
                INSERT INTO bifrost_server.workflow_decision_failure
                    (run_id, revision, service_schema, tenant, workflow_name, workflow_version, scope, generation,
                     reason, program_digest, node_key, input_kind, input_id, evidence, recorded_at)
                SELECT s.run_id, s.rev, s.svc, s.tenant, s.wf_name, s.wf_ver, s.scope, s.gen,
                       COALESCE(s.t1, ''), s.digest, COALESCE(s.t2, ''), COALESCE(s.i1, 0)::smallint, COALESCE(s.t3, ''),
                       NULLIF(s.t5, '')::jsonb, p_now
                FROM unnest(v_kind, v_run, v_tenant, v_name, v_ver, v_scope, v_gen, v_rev, v_schema, v_digest, v_int, v_t1, v_t2, v_t3, v_t5)
                     AS s(kind, run_id, tenant, wf_name, wf_ver, scope, gen, rev, svc, digest, i1, t1, t2, t3, t5)
                WHERE s.kind = 5
                ON CONFLICT (run_id, revision) DO NOTHING;
            END IF;
        END
        $kernel$;
        """;

    /// <summary>Turns a slot of the server lane into an allocator intent.</summary>
    private const string MaterializeCarrier = """
        CREATE OR REPLACE FUNCTION bifrost_server.materialize_carrier_v2(text, uuid, bigint, uuid, uuid, p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS boolean
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET bifrost.kernel_counts = 'on'
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_run bifrost_server.workflow_run%ROWTYPE;
            v_pool text;
            v_taken_at timestamptz;
            v_wf_name text;
            v_wf_ver integer;
            v_scope text;
            v_now timestamptz;
            v_operation_key text;
            v_deadline_text text;
            v_deadline timestamptz;
            v_rows integer;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            SELECT s.pool, s.taken_at, s.workflow_name, s.workflow_version, s.scope
            INTO v_pool, v_taken_at, v_wf_name, v_wf_ver, v_scope
            FROM bifrost_server.workflow_slot AS s
            WHERE s.tenant = $1
              AND s.work_id = $4
              AND s.invocation_id = $2;
            IF NOT FOUND THEN
                RETURN false;
            END IF;

            SELECT wr.*
            INTO v_run
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = $1
              AND wr.workflow_name = v_wf_name
              AND wr.workflow_version = v_wf_ver
              AND wr.scope >= v_scope
              AND wr.scope <= v_scope
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE OF wr;
            IF NOT FOUND THEN
                RETURN false;
            END IF;

            v_now := clock_timestamp();
            IF v_run.active_work_id IS DISTINCT FROM $4
               OR v_run.generation <> $3
               OR v_run.status <> 'Running'
               OR v_run.lease_id IS DISTINCT FROM $5
               OR v_run.lease_expires_at IS NULL
               OR v_run.lease_expires_at <= v_now THEN
                RETURN false;
            END IF;

            v_operation_key := coalesce(v_run.staged_dispatch->>'k', v_run.staged_dispatch->>'operationKey', replace(v_run.staged_dispatch->>'i', '-', ''), $2::text)
                || CASE WHEN v_run.generation > 1 THEN ':g' || v_run.generation::text ELSE '' END;
            v_deadline_text := coalesce(v_run.staged_dispatch->>'u', v_run.staged_dispatch->>'deadlineUtc');
            v_deadline := CASE
                WHEN v_deadline_text IS NOT NULL AND pg_input_is_valid(v_deadline_text, 'timestamptz') THEN v_deadline_text::timestamptz
                ELSE v_now + interval '1 hour' END;

            INSERT INTO bifrost_allocation.intent (
                tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                deadline, work_id, admitted_at, lease_id, lease_expires_at, ever_leased, fast_claim, fast_lease_id, foreign_leased)
            VALUES (
                v_run.tenant, $2, 'wf:' || v_run.workflow_name || '@' || v_run.workflow_version::text || ':' || v_run.scope,
                v_run.generation, v_pool, v_operation_key,
                sha256(''::bytea), '',
                v_deadline, $4, v_taken_at, $5, v_run.lease_expires_at, TRUE, TRUE, $5, TRUE)
            ON CONFLICT DO NOTHING;
            GET DIAGNOSTICS v_rows = ROW_COUNT;
            IF v_rows = 0 THEN
                RETURN false;
            END IF;

            DELETE FROM bifrost_server.workflow_slot AS s
            WHERE s.tenant = $1
              AND s.work_id = $4;

            UPDATE bifrost_server.workflow_run AS wr
            SET lease_id = NULL,
                lease_expires_at = NULL
            WHERE wr.ctid = (
                SELECT wr0.ctid
                FROM bifrost_server.workflow_run AS wr0
                WHERE wr0.tenant = v_run.tenant
                  AND wr0.workflow_name = v_run.workflow_name
                  AND wr0.workflow_version = v_run.workflow_version
                  AND wr0.scope >= v_run.scope
                  AND wr0.scope <= v_run.scope
                ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                LIMIT 1);

            RETURN true;
        END
        $kernel$;
        """;

    /// <summary>Parks the carrier of a step for the delay of a retry.</summary>
    private const string ParkCarrier = """
        CREATE OR REPLACE FUNCTION bifrost_server.park_carrier_v1(
            p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_generation bigint, p_revision integer,
            p_carrier_work_id uuid, p_lease_id uuid, p_delay interval,
            p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_code integer, o_parked_at timestamptz, o_due_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_tid tid;
            v_run_id uuid;
            v_attempt integer;
            v_expires timestamptz;
            v_intent_scope text;
            v_now timestamptz;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF p_delay IS NULL OR p_delay <= interval '0' THEN
                RETURN QUERY SELECT 15, NULL::timestamptz, NULL::timestamptz;
                RETURN;
            END IF;

            SELECT wr.ctid, wr.run_id, wr.attempt
            INTO v_tid, v_run_id, v_attempt
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver
              AND wr.scope >= p_scope AND wr.scope <= p_scope
              AND wr.generation = p_generation AND wr.revision = p_revision AND wr.status = 'Running' AND wr.lease_id IS NULL
              AND (wr.active_work_id IS NULL OR wr.active_work_id = p_carrier_work_id)
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE OF wr;
            IF NOT FOUND THEN
                RETURN QUERY SELECT 6, NULL::timestamptz, NULL::timestamptz;
                RETURN;
            END IF;

            SELECT i.lease_expires_at, i.scope
            INTO v_expires, v_intent_scope
            FROM bifrost_allocation.intent AS i
            WHERE i.tenant = p_tenant AND i.work_id = p_carrier_work_id AND i.generation = p_generation
              AND i.outcome_kind IS NULL AND i.lease_id = p_lease_id
            FOR NO KEY UPDATE OF i;
            IF NOT FOUND THEN
                RETURN QUERY SELECT 6, NULL::timestamptz, NULL::timestamptz;
                RETURN;
            END IF;

            v_now := clock_timestamp();
            IF v_expires IS NULL OR v_expires <= v_now OR NOT EXISTS (
                SELECT 1 FROM bifrost_allocation.generation AS g
                WHERE g.tenant = p_tenant AND g.scope = v_intent_scope AND g.generation = p_generation) THEN
                RETURN QUERY SELECT 6, NULL::timestamptz, NULL::timestamptz;
                RETURN;
            END IF;

            UPDATE bifrost_allocation.intent AS i
            SET lease_id = NULL,
                lease_expires_at = NULL,
                external_recheck_at = v_now + p_delay,
                supervisor_retry_at = v_now + p_delay,
                supervisor_waiting = false
            WHERE i.tenant = p_tenant AND i.work_id = p_carrier_work_id;

            UPDATE bifrost_server.workflow_run AS wr
            SET attempt = v_attempt + 1,
                updated_at = v_now
            WHERE wr.ctid = v_tid;

            INSERT INTO bifrost_server.workflow_attempt_event (tenant, work_id, attempt, recorded_at, run_id, revision)
            VALUES (p_tenant, p_carrier_work_id, v_attempt + 2, v_now + p_delay, v_run_id, p_revision)
            ON CONFLICT (tenant, work_id, attempt) DO NOTHING;

            RETURN QUERY SELECT 1, v_now, v_now + p_delay;
        END
        $kernel$;
        """;

    /// <summary>Reads the wake plan of a deployment. Migration 12 installed it.</summary>
    private const string ReadWakePlan = """
        CREATE OR REPLACE FUNCTION bifrost_server.read_wake_plan_v1(
            service_key text, pools text[], pool_slots integer[], tenant_slots integer[],
            queues text[], schedule_service text DEFAULT NULL, supervisor_budget text DEFAULT NULL,
            checkpoint_grace interval DEFAULT interval '2 seconds')
        RETURNS TABLE(observed_at timestamptz, wake_at timestamptz)
        LANGUAGE plpgsql STABLE SECURITY INVOKER
        SET search_path = pg_catalog, pg_temp
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $wake$
        DECLARE
            sampled CONSTANT timestamptz := statement_timestamp();
            next_wake timestamptz;
            calendar_wake timestamptz;
        BEGIN
            IF pg_is_in_recovery() OR service_key IS NULL OR coalesce(cardinality(pools), 0) = 0
               OR queues IS NULL OR array_position(pools, NULL) IS NOT NULL
               OR array_position(queues, NULL) IS NOT NULL OR '' = ANY(pools)
               OR array_ndims(pools) IS DISTINCT FROM 1 OR array_ndims(pool_slots) IS DISTINCT FROM 1
               OR array_ndims(tenant_slots) IS DISTINCT FROM 1
               OR cardinality(pools) <> (SELECT count(DISTINCT name) FROM unnest(pools) AS names(name))
               OR EXISTS (SELECT FROM unnest(pools, pool_slots, tenant_slots) AS limits(name, slots, per_tenant)
                          WHERE nullif(btrim(name), '') IS NULL OR coalesce(slots, 0) < 1 OR coalesce(per_tenant, 0) < 1)
               OR checkpoint_grace IS NULL OR checkpoint_grace NOT BETWEEN interval '250 milliseconds' AND interval '2 seconds'
               OR schedule_service = '' OR supervisor_budget = '' THEN
                RAISE EXCEPTION 'A wake plan needs the primary and a complete deployment scope';
            END IF;

            -- A single-store owner cannot certify cross-domain progress.
            -- Reject an unfinished transfer even after a configuration change.
            IF (service_key = '' AND EXISTS (
                    SELECT FROM bifrost_server.domain_invocation_outbox WHERE state = 0))
               OR EXISTS (SELECT FROM bifrost_allocation.capacity_transfer_outbox
                          WHERE pool = ANY(pools) AND acked_at IS NULL) THEN
                RAISE EXCEPTION 'Pending cross-domain work requires a resident relay owner';
            END IF;

            -- Eligibility is advisory. A claimant samples its own clock under lock.
            -- Do not filter out the caller's leases or skip locked rows. Separate
            -- probes preserve the three partial indexes even with a generic plan.
            WITH capacity AS MATERIALIZED (
                -- The claimant takes slots from AllocationLimits. workflow_capacity
                -- and workflow_tenant_capacity only bound the pending queue.
                SELECT limits.pool, CASE WHEN limits.per_tenant < limits.slots
                                         THEN limits.per_tenant END AS tenant_cap,
                       coalesce(p.active_count, 0) +
                         (SELECT count(*) FROM (SELECT FROM bifrost_allocation.open_work ow
                            WHERE ow.pool = limits.pool LIMIT limits.slots) occupied) < limits.slots AS room
                FROM unnest(pools, pool_slots, tenant_slots) AS limits(pool, slots, per_tenant)
                LEFT JOIN bifrost_allocation.pool p ON p.pool = limits.pool
            ), candidates AS (
                SELECT least(
                    (SELECT sampled FROM bifrost_server.workflow_queue q
                     WHERE q.pool = c.pool AND q.not_before IS NULL AND q.queue_kind IN (0,1,3)
                       AND c.room AND (c.tenant_cap IS NULL OR
                          coalesce((SELECT a.active_count FROM bifrost_allocation.pool_tenant_active a
                                    WHERE a.pool=c.pool AND a.tenant=q.tenant), 0)
                          + (SELECT count(*) FROM bifrost_allocation.open_work ow
                             WHERE ow.pool=c.pool AND ow.tenant=q.tenant
                               AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= sampled)) < c.tenant_cap)
                       AND EXISTS (SELECT FROM (
                                SELECT * FROM bifrost_server.workflow_run AS k
                                WHERE k.tenant = q.tenant AND k.workflow_name = q.workflow_name
                                  AND k.workflow_version = q.workflow_version
                                  AND k.scope >= q.scope
                                  AND k.scope <= q.scope
                                ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                                LIMIT 1) AS r
                           WHERE r.service_schema = service_key
                             AND r.lease_id IS NULL AND r.revision >= 1
                             AND EXISTS (SELECT FROM bifrost_allocation.generation g
                                 WHERE g.tenant = r.tenant AND g.generation = r.generation
                                   AND g.scope = CASE WHEN service_key = ''
                                       THEN ('wf:' || r.workflow_name || '@' || r.workflow_version::text || ':' || r.scope) COLLATE "C"
                                       ELSE r.scope END)
                             AND ((q.queue_kind = 0 AND r.status = 'Running' AND r.revision = 1 AND r.active_work_id IS NULL)
                               OR (q.queue_kind = 1 AND r.status = 'Waiting' AND r.active_work_id IS NOT NULL)
                               OR (q.queue_kind = 3 AND r.status = 'Running' AND r.active_work_id IS NULL)))
                     ORDER BY q.queued_seq LIMIT 1),
                    (SELECT q.not_before FROM bifrost_server.workflow_queue q
                     WHERE q.pool = c.pool AND q.not_before IS NOT NULL AND q.queue_kind IN (0,1,3)
                       AND c.room AND (c.tenant_cap IS NULL OR
                          coalesce((SELECT a.active_count FROM bifrost_allocation.pool_tenant_active a
                                    WHERE a.pool=c.pool AND a.tenant=q.tenant), 0)
                          + (SELECT count(*) FROM bifrost_allocation.open_work ow
                             WHERE ow.pool=c.pool AND ow.tenant=q.tenant
                               AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= sampled)) < c.tenant_cap)
                       AND EXISTS (SELECT FROM (
                                SELECT * FROM bifrost_server.workflow_run AS k
                                WHERE k.tenant = q.tenant AND k.workflow_name = q.workflow_name
                                  AND k.workflow_version = q.workflow_version
                                  AND k.scope >= q.scope
                                  AND k.scope <= q.scope
                                ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                                LIMIT 1) AS r
                           WHERE r.service_schema = service_key
                             AND r.lease_id IS NULL AND r.revision >= 1
                             AND EXISTS (SELECT FROM bifrost_allocation.generation g
                                 WHERE g.tenant = r.tenant AND g.generation = r.generation
                                   AND g.scope = CASE WHEN service_key = ''
                                       THEN ('wf:' || r.workflow_name || '@' || r.workflow_version::text || ':' || r.scope) COLLATE "C"
                                       ELSE r.scope END)
                             AND ((q.queue_kind = 0 AND r.status = 'Running' AND r.revision = 1 AND r.active_work_id IS NULL)
                               OR (q.queue_kind = 1 AND r.status = 'Waiting' AND r.active_work_id IS NOT NULL)
                               OR (q.queue_kind = 3 AND r.status = 'Running' AND r.active_work_id IS NULL)))
                     ORDER BY q.not_before, q.queued_seq LIMIT 1),
                    (SELECT q.not_before FROM bifrost_server.workflow_queue q
                     WHERE q.pool = c.pool AND q.not_before IS NOT NULL AND q.queue_kind IN (2,4,5,6)
                       AND EXISTS (SELECT FROM (
                                SELECT * FROM bifrost_server.workflow_run AS k
                                WHERE k.tenant = q.tenant AND k.workflow_name = q.workflow_name
                                  AND k.workflow_version = q.workflow_version
                                  AND k.scope >= q.scope
                                  AND k.scope <= q.scope
                                ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                                LIMIT 1) AS r
                           WHERE r.service_schema = service_key AND r.status = 'Waiting'
                             AND r.lease_id IS NULL AND r.current_node IS NOT NULL
                             AND (service_key = '' OR EXISTS (SELECT FROM bifrost_allocation.generation g
                                 WHERE g.tenant=r.tenant AND g.scope=r.scope AND g.generation=r.generation)))
                     ORDER BY q.not_before, q.queued_seq LIMIT 1),
                    -- The first recovery page frees orphaned capacity across this pool.
                    -- Only live leases have an owner whose service must match.
                    (SELECT min(CASE WHEN r.active_work_id IS NULL THEN sampled
                                     WHEN r.service_schema = service_key THEN r.lease_expires_at END)
                     FROM bifrost_server.workflow_slot s
                     LEFT JOIN LATERAL (
                            SELECT * FROM bifrost_server.workflow_run AS k
                            WHERE k.tenant = s.tenant AND k.workflow_name = s.workflow_name
                              AND k.workflow_version = s.workflow_version
                              AND k.scope >= s.scope
                              AND k.scope <= s.scope
                            ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                            LIMIT 1) AS r
                       ON r.active_work_id = s.work_id
                      AND r.status = 'Running' AND r.lease_expires_at IS NOT NULL
                     WHERE s.pool = c.pool),
                    (SELECT min(CASE WHEN c.room AND (c.tenant_cap IS NULL OR
                          coalesce((SELECT a.active_count FROM bifrost_allocation.pool_tenant_active a
                                    WHERE a.pool=c.pool AND a.tenant=w.tenant), 0)
                          + (SELECT count(*) FROM bifrost_allocation.open_work ow
                             WHERE ow.pool=c.pool AND ow.tenant=w.tenant
                               AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= sampled)) < c.tenant_cap) THEN sampled ELSE w.dispatch_deadline END)
                     FROM bifrost_allocation.workflow_pending w WHERE w.pool = c.pool)
                ) AS due
                FROM capacity c
                UNION ALL
                -- As in ReadSupervisionCandidatesAsync, both the indexed open-work
                -- sets and fast carriers have to be covered on a cold process.
                SELECT min(greatest(sampled, i.lease_expires_at, i.external_recheck_at,
                           CASE WHEN NOT i.ever_leased THEN i.first_grant_after END))
                FROM (
                    SELECT tenant, invocation_id FROM bifrost_allocation.open_work WHERE pool = ANY(pools)
                    UNION ALL
                    SELECT tenant, invocation_id FROM bifrost_allocation.shard_held_work WHERE pool = ANY(pools)
                    UNION ALL
                    SELECT f.tenant, f.invocation_id
                    FROM bifrost_allocation.pool_tenant_active a
                    JOIN bifrost_allocation.intent f ON f.tenant = a.tenant AND f.pool = a.pool
                    WHERE a.pool = ANY(pools) AND a.active_count > 0 AND f.fast_claim
                      AND f.pruned_at IS NULL AND f.dispatch_shard IS NULL AND f.fairness_key IS NULL
                      AND f.supervisor_retry_at IS NULL
                ) AS work
                JOIN bifrost_allocation.intent i USING (tenant, invocation_id)
                JOIN bifrost_allocation.generation g USING (tenant, scope, generation)
                WHERE i.outcome_kind IS NULL
                UNION ALL
                SELECT min(greatest(not_before, lease_until))
                FROM bifrost_allocation.internal_message
                WHERE service_schema = service_key AND queue_name = ANY(queues)
                UNION ALL
                SELECT min(coalesce(relay_claimed_until, sampled))
                FROM bifrost_server.workflow_emission_receipt
                WHERE service_schema = service_key AND relay_state = 0
                UNION ALL
                SELECT least(min(check_at), min(cleanup_at))
                FROM bifrost_allocation.batch_group WHERE service_schema = service_key
            )
            SELECT min(due) INTO next_wake FROM candidates;

            -- A server can lose its process between committing the checkpoint and
            -- admitting its dispatch. Match ScanUnadmittedCheckpointsSql, including
            -- the latest checkpoint fallback and the active/latest intent rule.
            IF service_key = '' AND (next_wake IS NULL OR next_wake > sampled) THEN
                SELECT least(next_wake, min(r.updated_at) + checkpoint_grace) INTO next_wake
                FROM bifrost_server.workflow_run r
                WHERE r.status = 'Running' AND r.service_schema = ''
                  AND NOT EXISTS (SELECT FROM bifrost_server.workflow_slot s
                                  WHERE s.tenant = r.tenant AND s.work_id = r.active_work_id)
                  AND NOT EXISTS (SELECT FROM bifrost_server.workflow_queue q
                                  WHERE (q.tenant, q.workflow_name, q.workflow_version, q.scope) =
                                        (r.tenant, r.workflow_name, r.workflow_version, r.scope))
                  AND (r.staged_dispatch IS NOT NULL OR (
                      SELECT wc.staged_dispatch IS NOT NULL
                      FROM bifrost_server.workflow_checkpoint wc
                      WHERE wc.run_id = r.run_id
                      ORDER BY wc.revision DESC LIMIT 1))
                  AND (SELECT i.outcome_kind IS NULL
                       FROM bifrost_allocation.intent i
                       WHERE i.tenant = r.tenant
                         AND i.scope = ('wf:' || r.workflow_name || '@' || r.workflow_version::text || ':' || r.scope) COLLATE "C"
                         AND i.generation = r.generation AND i.pool = ANY(pools)
                         AND i.pruned_at IS NULL
                         AND (i.work_id IS NOT NULL
                           OR EXISTS (SELECT FROM bifrost_allocation.workflow_pending wp
                                      WHERE wp.tenant = i.tenant AND wp.invocation_id = i.invocation_id AND wp.pool = i.pool))
                       ORDER BY (i.work_id = r.active_work_id) DESC NULLS LAST, i.admitted_at DESC
                       LIMIT 1) IS NOT TRUE;
            END IF;

            -- A saturated pool can still expire a pending admission. Drive the
            -- lookup from the pool's queue, then use the run's primary key.
            -- This avoids rewriting runs or indexing a frequently changed payload.
            IF service_key <> '' AND (next_wake IS NULL OR next_wake > sampled) THEN
                SELECT least(next_wake, min((
                    SELECT (wr.staged_dispatch->>'u')::timestamptz
                    FROM (
                        SELECT * FROM bifrost_server.workflow_run AS k
                        WHERE k.tenant = q.tenant AND k.workflow_name = q.workflow_name
                          AND k.workflow_version = q.workflow_version
                          AND k.scope >= q.scope
                          AND k.scope <= q.scope
                        ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                        LIMIT 1) AS wr
                    WHERE wr.service_schema = service_key AND wr.status = 'Running'
                      AND wr.active_work_id IS NULL AND wr.lease_id IS NULL
                      AND wr.generation >= 1 AND wr.revision >= 1
                ))) INTO next_wake
                FROM bifrost_server.workflow_queue q
                WHERE q.pool = ANY(pools) AND q.queue_kind IN (0, 3);
            END IF;

            -- A retired launch may still own capacity and spend. Match ReadRetiredAsync
            -- even when no open intent remains in the current generation.
            IF supervisor_budget IS NOT NULL AND (next_wake IS NULL OR next_wake > sampled) AND EXISTS (
                SELECT FROM bifrost_allocation.supervisor_launch l
                JOIN bifrost_allocation.intent i USING (tenant, scope, invocation_id, work_id, generation)
                JOIN bifrost_allocation.generation g ON g.tenant = i.tenant AND g.scope = i.scope
                WHERE l.service_schema = service_key AND l.budget_id = supervisor_budget AND l.phase <> 2
                  AND (g.generation > i.generation OR (i.revision > 0 AND EXISTS (
                      SELECT FROM bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) o
                      WHERE o.revision = i.revision AND o.outcome_kind IS NOT NULL)))) THEN
                next_wake := sampled;
            END IF;

            -- An embedded parent can finish before its last child or arm gets a history
            -- key. The pending-deadline sweeper stamps these rows even without a queue item.
            IF service_key <> '' AND (next_wake IS NULL OR next_wake > sampled) AND EXISTS (
                SELECT FROM bifrost_server.workflow_child_link l
                CROSS JOIN LATERAL (
                        SELECT * FROM bifrost_server.workflow_run AS k
                        WHERE k.tenant = l.parent_tenant AND k.workflow_name = l.parent_workflow_name
                          AND k.workflow_version = l.parent_workflow_version
                          AND k.scope >= l.parent_scope
                          AND k.scope <= l.parent_scope
                        ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                        LIMIT 1) AS r
                WHERE r.service_schema = service_key AND l.terminal_outcome IS NOT NULL AND l.settle_key IS NULL
                UNION ALL
                SELECT FROM bifrost_server.workflow_arm_outcome o
                JOIN bifrost_server.workflow_join_barrier b USING (barrier_id)
                CROSS JOIN LATERAL (
                        SELECT * FROM bifrost_server.workflow_run AS k
                        WHERE k.tenant = b.tenant AND k.workflow_name = b.workflow_name
                          AND k.workflow_version = b.workflow_version
                          AND k.scope >= b.scope
                          AND k.scope <= b.scope
                        ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                        LIMIT 1) AS r
                WHERE r.service_schema = service_key AND o.history_key IS NULL) THEN
                next_wake := sampled;
            END IF;

            -- A held successor has infinite delivery clocks. Its owner, not the
            -- next calendar tick, determines when the journal can release it.
            IF schedule_service IS NOT NULL THEN
                SELECT least(
                    (SELECT min(next_at) FROM bifrost_schedule.schedule WHERE service = schedule_service),
                    (SELECT min(greatest(lease_expires_at, least(available_at, deadline)))
                     FROM bifrost_schedule.occurrence WHERE service = schedule_service AND disposition = 0
                       AND reason IS DISTINCT FROM 'OverlapPending'),
                    (SELECT sampled FROM bifrost_schedule.occurrence o
                     JOIN bifrost_schedule.schedule s USING (service, tenant, schedule_key)
                     WHERE o.service = schedule_service AND (
                        (o.workflow_owner IS NOT NULL AND (
                            o.disposition NOT IN (0, 1, 2)
                            OR (o.disposition = 1 AND NOT o.workflow_owner AND EXISTS (
                                SELECT FROM bifrost_allocation.intent i
                                JOIN LATERAL bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) r
                                  ON r.revision = i.revision
                                WHERE i.tenant = o.tenant AND i.work_id = o.work_id
                                  AND r.outcome_kind IN (1, 2, 3, 5)))
                            OR (o.disposition = 1 AND o.workflow_owner AND EXISTS (
                                SELECT FROM (
                                    SELECT * FROM bifrost_server.workflow_run AS k
                                    WHERE k.tenant = o.tenant AND k.workflow_name = o.body->'Job'->>'Name'
                                      AND k.workflow_version = (o.body->'Job'->>'Version')::integer
                                      AND k.scope >= ('schedule-' || o.schedule_key || '-' || o.id) COLLATE "C"
                                      AND k.scope <= ('schedule-' || o.schedule_key || '-' || o.id) COLLATE "C"
                                    ORDER BY k.tenant COLLATE "C", k.workflow_name COLLATE "C", k.workflow_version, k.scope COLLATE "C"
                                    LIMIT 1) AS r
                                WHERE r.service_schema = service_key AND r.status IN ('Succeeded','Failed','Cancelled','Stopped','Superseded',
                                                   'ReviewRequired','TimedOut','Rejected')))))
                        OR (o.workflow_owner IS NULL AND o.disposition = 0 AND o.reason = 'OverlapPending'
                            AND coalesce((s.body->>'Lifecycle')::integer, 0) = 0
                            AND NOT EXISTS (SELECT FROM bifrost_schedule.occurrence active
                                WHERE active.service = o.service AND active.tenant = o.tenant
                                  AND active.schedule_key = o.schedule_key AND active.workflow_owner IS NOT NULL)))
                     LIMIT 1))
                INTO calendar_wake;
            END IF;
            RETURN QUERY SELECT sampled, least(next_wake, calendar_wake);
        END
        $wake$;
        """;

    /// <summary>Reads the runs of a page with their visits, signals and children.</summary>
    private const string ReadWorkflowSnapshots = """
        CREATE OR REPLACE FUNCTION bifrost_server.read_workflow_snapshots_v1(
            p_tenant text[],
            p_wf_name text[],
            p_wf_ver integer[],
            p_scope text[],
            p_held_digests text[] DEFAULT NULL,
            p_byte_limit integer DEFAULT 16777216)
        RETURNS TABLE (
            o_kind smallint,
            o_ord integer,
            o_index integer,
            o_run_id uuid,
            o_generation bigint,
            o_revision integer,
            o_status text,
            o_node text,
            o_effect_scope text,
            o_origin text,
            o_deployment_id text,
            o_graph_digest text,
            o_format smallint,
            o_state text,
            o_loops text,
            o_staged text,
            o_visit_kind smallint,
            o_visit_id uuid,
            o_visit_status text,
            o_visit_deadline timestamptz,
            o_visit_wake_token uuid,
            o_visit_name text,
            o_input_id text,
            o_input_name text,
            o_input_payload text,
            o_input_actor text,
            o_input_at timestamptz,
            o_outcome text,
            o_program bytea,
            o_now timestamptz,
            o_truncated boolean,
            o_updated_at timestamptz)
        LANGUAGE plpgsql
        STABLE
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_now timestamptz := clock_timestamp();
        BEGIN
            RETURN QUERY
            WITH RECURSIVE input AS MATERIALIZED (
                SELECT u.pos::integer AS ord,
                       u.tenant COLLATE "C" AS tenant,
                       u.wf_name COLLATE "C" AS wf_name,
                       u.wf_ver,
                       u.scope COLLATE "C" AS scope
                FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) WITH ORDINALITY AS u(tenant, wf_name, wf_ver, scope, pos)
            ),
            runs AS MATERIALIZED (
                SELECT inp.ord, inp.tenant, inp.wf_name, inp.wf_ver, inp.scope,
                       wr.run_id, wr.generation, wr.revision, wr.status, wr.current_node, wr.current_effect_scope,
                       wr.run_origin::text AS origin, wr.deployment_id, wr.graph_digest, wr.format,
                       wr.staged_dispatch::text AS staged, wr.updated_at,
                       cp.state, cp.loops
                FROM input AS inp
                CROSS JOIN LATERAL (
                    SELECT wr0.*
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = inp.tenant
                      AND wr0.workflow_name = inp.wf_name
                      AND wr0.workflow_version = inp.wf_ver
                      AND wr0.scope >= inp.scope
                      AND wr0.scope <= inp.scope
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                ) AS wr
                LEFT JOIN LATERAL (
                    SELECT wc.state_envelope::text AS state, wc.loop_iterations::text AS loops
                    FROM bifrost_server.workflow_checkpoint AS wc
                    WHERE wc.run_id = wr.run_id
                    ORDER BY wc.revision DESC
                    LIMIT 1
                ) AS cp ON TRUE
            ),
            visits AS MATERIALIZED (
                SELECT r.ord, v.*
                FROM runs AS r
                CROSS JOIN LATERAL (
                    SELECT every.* FROM (
                    (SELECT 4::smallint AS visit_kind, sc.cursor_id AS visit_id, sc.status AS visit_status, sc.timeout_at AS deadline,
                            sc.wake_token, sc.signal_name AS visit_name, sc.payload_schema AS visit_schema,
                            NULL::text AS saved_id, NULL::text AS saved_actor, NULL::timestamptz AS saved_at
                     FROM bifrost_server.workflow_signal_cursor AS sc
                     WHERE r.status = 'Waiting'
                       AND sc.tenant = r.tenant AND sc.workflow_name = r.wf_name AND sc.workflow_version = r.wf_ver
                       AND sc.scope = r.scope AND sc.generation = r.generation AND sc.revision = r.revision
                       AND sc.status = 'Pending'
                     ORDER BY sc.opened_at DESC
                     LIMIT 1)
                    UNION ALL
                    (SELECT 5::smallint, wa.approval_id, wa.status, wa.timeout_at, wa.wake_token, wa.required_grant, ''::text,
                            wa.decision_id::text, wa.actor, wa.decided_at
                     FROM bifrost_server.workflow_approval AS wa
                     WHERE r.status = 'Waiting'
                       AND wa.tenant = r.tenant AND wa.workflow_name = r.wf_name AND wa.workflow_version = r.wf_ver
                       AND wa.scope = r.scope AND wa.generation = r.generation AND wa.revision = r.revision)
                    UNION ALL
                    (SELECT 2::smallint, t.timer_id, t.status, t.due_at, NULL::uuid, ''::text, ''::text,
                            NULL::text, NULL::text, NULL::timestamptz
                     FROM bifrost_server.workflow_timer AS t
                     WHERE r.status = 'Waiting'
                       AND t.tenant = r.tenant AND t.workflow_name = r.wf_name AND t.workflow_version = r.wf_ver
                       AND t.scope = r.scope AND t.generation = r.generation AND t.revision = r.revision
                       AND t.status = 'Pending'
                     LIMIT 1)
                    UNION ALL
                    (SELECT 8::smallint, b.barrier_id,
                            CASE WHEN b.remaining_arms > 0 THEN 'Pending' WHEN b.quiescing THEN 'Quiescing'
                                 WHEN b.failed_reason IS NOT NULL THEN 'Failed' ELSE 'Ready' END,
                            NULL::timestamptz, NULL::uuid, b.join_node, ''::text, NULL::text, NULL::text, NULL::timestamptz
                     FROM bifrost_server.workflow_join_barrier AS b
                     WHERE r.status = 'Waiting'
                       AND b.parent_run_id = r.run_id AND b.parent_revision = r.revision AND b.generation = r.generation
                       AND NOT b.joined
                     LIMIT 1)
                    UNION ALL
                    (SELECT 7::smallint, COALESCE(l.wait_id, l.call_id), 'Pending'::text,
                            NULL::timestamptz, NULL::uuid, l.parent_node, ''::text, NULL::text, NULL::text, NULL::timestamptz
                     FROM bifrost_server.workflow_child_link AS l
                     WHERE r.status = 'Waiting'
                       AND l.parent_run_id = r.run_id AND l.parent_generation = r.generation AND l.parent_revision = r.revision
                     ORDER BY l.call_id
                     LIMIT 1)
                    ) AS every
                    LIMIT 1
                ) AS v
            ),
            signals AS MATERIALIZED (
                SELECT v.ord, s.*
                FROM visits AS v
                JOIN runs AS r ON r.ord = v.ord
                CROSS JOIN LATERAL (
                    SELECT s0.deduplication_id, s0.signal_name, s0.payload::text AS payload, s0.actor, s0.recorded_at
                    FROM bifrost_server.workflow_signal AS s0
                    WHERE v.visit_kind = 4
                      AND s0.tenant = r.tenant AND s0.workflow_name = r.wf_name AND s0.workflow_version = r.wf_ver
                      AND s0.scope = r.scope AND s0.signal_name = v.visit_name
                      AND NOT s0.consumed
                      AND (s0.payload_schema = '' OR v.visit_schema = '' OR s0.payload_schema = v.visit_schema)
                      AND (s0.awakeable_generation IS NULL OR s0.awakeable_generation = r.generation)
                    ORDER BY s0.signal_sequence ASC
                    LIMIT 1
                ) AS s
            ),
            children AS MATERIALIZED (
                SELECT v.ord, (row_number() OVER (PARTITION BY v.ord ORDER BY (l.terminal_outcome IS NULL), l.terminal_sequence, l.call_id))::integer AS idx,
                       l.call_id, l.terminal_outcome, l.item_key, l.final_revision,
                       CASE WHEN l.terminal_outcome IS NOT NULL THEN COALESCE(l.terminal_state::text, cc.state) END AS state,
                       cr.run_id AS child_run_id,
                       CASE WHEN l.wait_id IS NULL OR EXISTS (
                               SELECT 1 FROM bifrost_server.workflow_child_wait AS w
                               WHERE w.wait_id = l.wait_id AND l.call_id = ANY(w.eligible_ids))
                            THEN 'Eligible' ELSE 'Owned' END AS member
                FROM visits AS v
                JOIN runs AS r ON r.ord = v.ord
                JOIN bifrost_server.workflow_child_link AS l
                  ON l.parent_run_id = r.run_id
                 AND l.parent_generation = r.generation
                 AND l.parent_revision = r.revision
                 AND (l.terminal_outcome IS NOT NULL OR l.wait_id IS NOT NULL)
                 AND l.consumed_by_wait_id IS NULL
                LEFT JOIN LATERAL (
                    SELECT cr0.run_id
                    FROM bifrost_server.workflow_run AS cr0
                    WHERE cr0.tenant = l.parent_tenant
                      AND cr0.workflow_name = l.child_workflow_name
                      AND cr0.workflow_version = l.child_workflow_version
                      AND cr0.scope >= l.child_scope
                      AND cr0.scope <= l.child_scope
                    ORDER BY cr0.tenant COLLATE "C", cr0.workflow_name COLLATE "C", cr0.workflow_version, cr0.scope COLLATE "C"
                    LIMIT 1
                ) AS cr ON TRUE
                LEFT JOIN LATERAL (
                    SELECT wc.state_envelope::text AS state
                    FROM bifrost_server.workflow_checkpoint AS wc
                    WHERE wc.run_id = cr.run_id
                      AND (l.final_revision IS NULL OR wc.revision = l.final_revision)
                    ORDER BY wc.revision DESC
                    LIMIT 1
                ) AS cc ON TRUE
                WHERE v.visit_kind = 7
            ),
            arms AS MATERIALIZED (
                SELECT v.ord, a.arm_index, a.run_id, a.outcome, wc.state_envelope::text AS state, v.visit_id AS barrier_id
                FROM visits AS v
                JOIN bifrost_server.workflow_arm_outcome AS a ON a.barrier_id = v.visit_id
                LEFT JOIN bifrost_server.workflow_checkpoint AS wc ON wc.run_id = a.run_id AND wc.revision = a.final_revision
                WHERE v.visit_kind = 8
            ),
            owners (ord, run_id) AS (
                SELECT r.ord, r.run_id
                FROM runs AS r
                WHERE EXISTS (SELECT 1 FROM visits AS v WHERE v.ord = r.ord AND v.visit_kind IN (7, 8))
                   OR EXISTS (SELECT 1 FROM bifrost_server.workflow_rollback AS rb WHERE rb.run_id = r.run_id AND NOT rb.completed)
                UNION
                SELECT o.ord, a.run_id
                FROM owners AS o
                JOIN bifrost_server.workflow_join_barrier AS b ON b.parent_run_id = o.run_id
                JOIN bifrost_server.workflow_arm_outcome AS a ON a.barrier_id = b.barrier_id
            ),
            ledger AS MATERIALIZED (
                SELECT src.ord, l.run_id, l.step_ord, l.node_key, l.invocation_id, l.work_id, l.outcome_revision, l.effect_id,
                       l.fork_id, l.arm_index, l.recorded_at, l.rolled_back
                FROM owners AS src
                JOIN bifrost_server.workflow_compensation_ledger AS l ON l.run_id = src.run_id
            ),
            programs AS MATERIALIZED (
                SELECT d.ord, pp.graph_digest, pp.program, pp.format
                FROM (
                    SELECT min(r.ord) AS ord, r.tenant, r.graph_digest
                    FROM runs AS r
                    WHERE NOT (r.graph_digest = ANY(COALESCE(p_held_digests, ARRAY[]::text[])))
                    GROUP BY r.tenant, r.graph_digest
                ) AS d
                JOIN bifrost_server.portable_program AS pp ON pp.tenant = d.tenant AND pp.graph_digest = d.graph_digest
            ),
            rows AS (
                SELECT 1::smallint AS kind, r.ord, 0 AS idx, r.run_id, r.generation, r.revision, r.status, r.current_node AS node,
                       r.current_effect_scope AS effect_scope, r.origin, r.deployment_id, r.graph_digest, r.format,
                       r.state, r.loops, r.staged,
                       v.visit_kind, v.visit_id, v.visit_status, v.deadline, v.wake_token, v.visit_name,
                       COALESCE(s.deduplication_id, v.saved_id) AS input_id, s.signal_name AS input_name, s.payload AS input_payload,
                       COALESCE(s.actor, v.saved_actor) AS input_actor, COALESCE(s.recorded_at, v.saved_at) AS input_at,
                       NULL::text AS outcome, NULL::bytea AS program, r.updated_at
                FROM runs AS r
                LEFT JOIN visits AS v ON v.ord = r.ord
                LEFT JOIN signals AS s ON s.ord = r.ord
                UNION ALL
                SELECT 2::smallint, p.ord, 0, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, p.graph_digest, p.format,
                       NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, p.program, NULL
                FROM programs AS p
                UNION ALL
                SELECT 3::smallint, c.ord, c.idx, c.child_run_id, NULL, c.final_revision, c.member, NULL, NULL, NULL, NULL, NULL, NULL,
                       c.state, NULL, NULL, NULL, c.call_id, NULL, NULL, NULL, c.item_key, NULL, NULL, NULL, NULL, NULL,
                       c.terminal_outcome, NULL, NULL
                FROM children AS c
                UNION ALL
                SELECT 4::smallint, a.ord, a.arm_index, a.run_id, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
                       a.state, NULL, NULL, NULL, a.barrier_id, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, a.outcome, NULL, NULL
                FROM arms AS a
                UNION ALL
                SELECT 5::smallint, l.ord, l.arm_index, l.run_id, l.step_ord, l.outcome_revision::integer, NULL, l.node_key, l.effect_id,
                       NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, l.invocation_id, NULL, NULL, l.work_id, NULL,
                       l.fork_id::text, NULL, NULL, NULL, l.recorded_at,
                       CASE WHEN l.rolled_back THEN 'RolledBack' ELSE 'Recorded' END, NULL, NULL
                FROM ledger AS l
            ),
            sized AS (
                SELECT x.*,
                       row_number() OVER w AS rn,
                       sum(COALESCE(octet_length(x.state), 0) + COALESCE(octet_length(x.program), 0)
                           + COALESCE(octet_length(x.input_payload), 0)) OVER w AS total
                FROM rows AS x
                WINDOW w AS (ORDER BY x.ord, x.kind, x.idx, x.run_id, x.generation ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
            )
            SELECT z.kind, z.ord, z.idx, z.run_id, z.generation, z.revision, z.status, z.node, z.effect_scope, z.origin,
                   z.deployment_id, z.graph_digest, z.format,
                   CASE WHEN z.rn = 1 OR z.total <= p_byte_limit THEN z.state END,
                   z.loops, z.staged, z.visit_kind, z.visit_id, z.visit_status, z.deadline, z.wake_token, z.visit_name,
                   z.input_id, z.input_name,
                   CASE WHEN z.rn = 1 OR z.total <= p_byte_limit THEN z.input_payload END,
                   z.input_actor, z.input_at, z.outcome,
                   CASE WHEN z.rn = 1 OR z.total <= p_byte_limit THEN z.program END,
                   v_now,
                   NOT (z.rn = 1 OR z.total <= p_byte_limit),
                   z.updated_at
            FROM sized AS z
            ORDER BY z.ord, z.kind, z.idx;
        END
        $kernel$;
        """;

    /// <summary>Gives back the slots of runs that the host no longer executes.</summary>
    private const string ReleaseSlot = """
        CREATE OR REPLACE FUNCTION bifrost_server.release_slot_v2(text[], uuid[], uuid[], boolean, p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS integer
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_pools text[];
            v_tenants text[];
            v_tids tid[];
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            SELECT array_agg(r.tid)
            INTO v_tids
            FROM (
                SELECT s.tenant, s.workflow_name, s.workflow_version, s.scope, s.work_id, u.lease_id
                FROM unnest($1::text[], $2::uuid[], $3::uuid[]) AS u(tenant, work_id, lease_id)
                JOIN bifrost_server.workflow_slot AS s
                  ON s.tenant = u.tenant
                 AND s.work_id = u.work_id
                ORDER BY s.tenant COLLATE "C", s.workflow_name COLLATE "C", s.workflow_version, s.scope COLLATE "C"
                OFFSET 0
            ) AS k
            CROSS JOIN LATERAL (
                SELECT wr.ctid AS tid
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = k.tenant AND wr.workflow_name = k.workflow_name AND wr.workflow_version = k.workflow_version
                  AND wr.scope >= k.scope AND wr.scope <= k.scope
                  AND wr.active_work_id = k.work_id
                  AND ($4 OR wr.lease_id = k.lease_id)
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                LIMIT 1
                FOR NO KEY UPDATE
            ) AS r;

            -- The rows are locked, and this statement has a new snapshot, so each tuple id names the current version.
            UPDATE bifrost_server.workflow_run AS wr
            SET lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0
            WHERE wr.ctid = ANY(v_tids);

            WITH gone AS (
                DELETE FROM bifrost_server.workflow_slot AS s
                USING unnest($1::text[], $2::uuid[]) AS u(tenant, work_id)
                WHERE s.tenant = u.tenant
                  AND s.work_id = u.work_id
                  AND NOT EXISTS (
                      SELECT 1
                      FROM (
                          SELECT 1
                          FROM bifrost_server.workflow_run AS wr
                          WHERE wr.tenant = s.tenant
                            AND wr.workflow_name = s.workflow_name
                            AND wr.workflow_version = s.workflow_version
                            AND wr.scope >= s.scope
                            AND wr.scope <= s.scope
                            AND wr.active_work_id = s.work_id
                            AND wr.status = 'Running'
                            AND wr.lease_expires_at IS NOT NULL
                          ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                          LIMIT 1
                      ) AS live_run)
                RETURNING s.pool, s.tenant
            )
            SELECT array_agg(g.pool), array_agg(g.tenant)
            INTO v_pools, v_tenants
            FROM gone AS g;

            IF v_pools IS NULL THEN
                RETURN 0;
            END IF;

            PERFORM bifrost_server.lower_pool_counts_v1(v_pools, v_tenants);
            RETURN cardinality(v_pools);
        END
        $kernel$;
        """;

    /// <summary>Renews a page of leases.</summary>
    private const string RenewLeases = """
        CREATE OR REPLACE FUNCTION bifrost_server.renew_leases_v1(
            p_tenant text[],
            p_wf_name text[],
            p_wf_ver integer[],
            p_scope text[],
            p_work_id uuid[],
            p_lease_id uuid[],
            p_lease interval,
            p_check_generation boolean DEFAULT true,
            p_wait boolean DEFAULT false,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_ord integer, o_code smallint, o_lease_expires_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_ords integer[];
            v_expires timestamptz[];
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF COALESCE(cardinality(p_tenant), 0) = 0 THEN
                RETURN;
            END IF;

            IF p_wait THEN
                PERFORM 1
                FROM (
                    SELECT u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver, u.scope COLLATE "C" AS scope
                    FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) AS u(tenant, wf_name, wf_ver, scope)
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT 1
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = k.tenant AND wr0.workflow_name = k.wf_name AND wr0.workflow_version = k.wf_ver
                      AND wr0.scope >= k.scope AND wr0.scope <= k.scope
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE
                ) AS held;
            END IF;

            WITH input AS MATERIALIZED (
                SELECT u.pos::integer AS ord,
                       u.tenant COLLATE "C" AS tenant,
                       u.wf_name COLLATE "C" AS wf_name,
                       u.wf_ver,
                       u.scope COLLATE "C" AS scope,
                       u.work_id, u.lease_id
                FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope, p_work_id, p_lease_id)
                    WITH ORDINALITY AS u(tenant, wf_name, wf_ver, scope, work_id, lease_id, pos)
            ),
            locked_runs AS MATERIALIZED (
                SELECT inp.ord, t.tid
                FROM (
                    SELECT *
                    FROM input
                    ORDER BY tenant COLLATE "C", wf_name COLLATE "C", wf_ver, scope COLLATE "C"
                    OFFSET 0
                ) AS inp
                CROSS JOIN LATERAL (
                    SELECT wr0.ctid AS tid
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = inp.tenant
                      AND wr0.workflow_name = inp.wf_name
                      AND wr0.workflow_version = inp.wf_ver
                      AND wr0.scope >= inp.scope
                      AND wr0.scope <= inp.scope
                      AND wr0.status = 'Running'
                      AND wr0.active_work_id = inp.work_id
                      AND wr0.lease_id = inp.lease_id
                      AND (NOT p_check_generation OR EXISTS (
                          SELECT 1
                          FROM bifrost_allocation.generation AS g
                          WHERE g.tenant = wr0.tenant
                            AND g.scope = CASE WHEN wr0.service_schema = '' THEN ('wf:' || wr0.workflow_name || '@' || wr0.workflow_version::text || ':' || wr0.scope) COLLATE "C" ELSE wr0.scope END
                            AND g.generation = wr0.generation))
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE SKIP LOCKED
                ) AS t
            ),
            timing AS MATERIALIZED (
                SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                FROM (SELECT count(*) AS held FROM locked_runs) AS locks
            ),
            renewed AS (
                UPDATE bifrost_server.workflow_run AS wr
                SET lease_expires_at = greatest(wr.lease_expires_at, t.now + p_lease)
                FROM input AS inp
                JOIN locked_runs AS lr ON lr.ord = inp.ord
                CROSS JOIN timing AS t
                WHERE wr.ctid = lr.tid
                  AND wr.status = 'Running'
                  AND wr.active_work_id = inp.work_id
                  AND wr.lease_id = inp.lease_id
                  AND wr.lease_expires_at > t.now
                RETURNING inp.ord, wr.lease_expires_at
            )
            SELECT array_agg(r.ord), array_agg(r.lease_expires_at)
            INTO v_ords, v_expires
            FROM renewed AS r;

            RETURN QUERY
            SELECT r.ord, 1::smallint, r.expires
            FROM unnest(v_ords, v_expires) AS r(ord, expires);

            RETURN QUERY
            SELECT u.pos::integer,
                   CASE WHEN NOT p_wait AND EXISTS (
                       SELECT 1
                       FROM (
                           SELECT 1
                           FROM bifrost_server.workflow_run AS wr0
                           WHERE wr0.tenant = u.tenant COLLATE "C"
                             AND wr0.workflow_name = u.wf_name COLLATE "C"
                             AND wr0.workflow_version = u.wf_ver
                             AND wr0.scope >= u.scope COLLATE "C"
                             AND wr0.scope <= u.scope COLLATE "C"
                             AND wr0.status = 'Running'
                             AND wr0.active_work_id = u.work_id
                             AND wr0.lease_id = u.lease_id
                             AND wr0.lease_expires_at > clock_timestamp()
                           ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                           LIMIT 1
                       ) AS busy_run) THEN 7::smallint ELSE 6::smallint END,
                   NULL::timestamptz
            FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope, p_work_id, p_lease_id)
                WITH ORDINALITY AS u(tenant, wf_name, wf_ver, scope, work_id, lease_id, pos)
            WHERE NOT (u.pos::integer = ANY(COALESCE(v_ords, ARRAY[]::integer[])));
        END
        $kernel$;
        """;

    /// <summary>Gives the carrier of a step a new lease for its next attempt.</summary>
    private const string RotateCarrier = """
        CREATE OR REPLACE FUNCTION bifrost_server.rotate_carrier_v1(
            p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_generation bigint, p_revision integer,
            p_carrier_work_id uuid, p_lease_id uuid, p_next_lease_id uuid, p_duration interval,
            p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_code integer, o_lease_expires_at timestamptz, o_attempt integer)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_tid tid;
            v_run_id uuid;
            v_attempt integer;
            v_expires timestamptz;
            v_intent_scope text;
            v_now timestamptz;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            SELECT wr.ctid, wr.run_id, wr.attempt
            INTO v_tid, v_run_id, v_attempt
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver
              AND wr.scope >= p_scope AND wr.scope <= p_scope
              AND wr.generation = p_generation AND wr.revision = p_revision AND wr.status = 'Running' AND wr.lease_id IS NULL
              AND (wr.active_work_id IS NULL OR wr.active_work_id = p_carrier_work_id)
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE OF wr;
            IF NOT FOUND THEN
                RETURN QUERY SELECT 6, NULL::timestamptz, NULL::integer;
                RETURN;
            END IF;

            SELECT i.lease_expires_at, i.scope
            INTO v_expires, v_intent_scope
            FROM bifrost_allocation.intent AS i
            WHERE i.tenant = p_tenant AND i.work_id = p_carrier_work_id AND i.generation = p_generation
              AND i.outcome_kind IS NULL AND i.lease_id = p_lease_id
            FOR NO KEY UPDATE OF i;
            IF NOT FOUND THEN
                RETURN QUERY SELECT 6, NULL::timestamptz, NULL::integer;
                RETURN;
            END IF;

            v_now := clock_timestamp();
            IF v_expires IS NULL OR v_expires <= v_now OR NOT EXISTS (
                SELECT 1 FROM bifrost_allocation.generation AS g
                WHERE g.tenant = p_tenant AND g.scope = v_intent_scope AND g.generation = p_generation) THEN
                RETURN QUERY SELECT 6, NULL::timestamptz, NULL::integer;
                RETURN;
            END IF;

            UPDATE bifrost_allocation.intent AS i
            SET lease_id = p_next_lease_id,
                fast_lease_id = CASE WHEN i.fast_claim AND i.fast_lease_id IS NOT NULL THEN p_next_lease_id ELSE i.fast_lease_id END,
                lease_expires_at = v_now + p_duration
            WHERE i.tenant = p_tenant AND i.work_id = p_carrier_work_id;

            UPDATE bifrost_server.workflow_run AS wr
            SET attempt = v_attempt + 1,
                updated_at = v_now
            WHERE wr.ctid = v_tid;

            INSERT INTO bifrost_server.workflow_attempt_event (tenant, work_id, attempt, recorded_at, run_id, revision)
            VALUES (p_tenant, p_carrier_work_id, v_attempt + 2, v_now, v_run_id, p_revision)
            ON CONFLICT (tenant, work_id, attempt) DO NOTHING;

            RETURN QUERY SELECT 1, v_now + p_duration, v_attempt + 1;
        END
        $kernel$;
        """;

    /// <summary>Gives a history key to the settlements whose parent was held.</summary>
    private const string StampHeldSettlements = """
        CREATE OR REPLACE FUNCTION bifrost_server.stamp_held_settlements_v1(
            p_limit integer,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL)
        RETURNS integer
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_custom_plan
        AS $kernel$
        DECLARE
            v_parent record;
            v_count integer := 0;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            FOR v_parent IN
                SELECT p.run_id, p.revision
                FROM (
                    SELECT DISTINCT u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver,
                           u.scope COLLATE "C" AS scope
                    FROM (
                        (SELECT l.parent_tenant AS tenant, l.parent_workflow_name AS wf_name,
                                l.parent_workflow_version AS wf_ver, l.parent_scope AS scope
                         FROM bifrost_server.workflow_child_link AS l
                         WHERE l.terminal_outcome IS NOT NULL AND l.settle_key IS NULL
                         LIMIT p_limit)
                        UNION ALL
                        (SELECT b.tenant, b.workflow_name, b.workflow_version, b.scope
                         FROM bifrost_server.workflow_arm_outcome AS o
                         JOIN bifrost_server.workflow_join_barrier AS b ON b.barrier_id = o.barrier_id
                         WHERE o.history_key IS NULL
                         LIMIT p_limit)) AS u
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT wr.run_id, wr.revision
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = k.tenant AND wr.workflow_name = k.wf_name AND wr.workflow_version = k.wf_ver
                      AND wr.scope >= k.scope AND wr.scope <= k.scope
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE SKIP LOCKED
                ) AS p
            LOOP
                PERFORM bifrost_server.stamp_settlements_v1(v_parent.run_id, v_parent.revision);
                v_count := v_count + 1;
            END LOOP;

            RETURN v_count;
        END
        $kernel$;
        """;

    /// <summary>Starts a run whose first step already has a carrier.</summary>
    private const string StartCarried = """
        CREATE OR REPLACE FUNCTION bifrost_server.start_carried_v1(
            p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_run_id uuid,
            p_deployment_id text, p_graph_digest text, p_next_node text, p_state text, p_loops text,
            p_operation_key text, p_effect_scope text, p_staged text, p_origin text, p_service_schema text,
            p_pool text, p_workflow_capacity integer, p_tenant_capacity integer, p_invocation_id uuid, p_carrier jsonb,
            p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_code integer, o_started_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_now timestamptz;
            v_gscope text;
            v_deadline timestamptz;
            v_vt bigint;
            v_rows integer;
            v_refusal integer;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            v_gscope := CASE WHEN COALESCE(p_service_schema, '') = '' THEN 'wf:' || p_wf_name || '@' || p_wf_ver::text || ':' || p_scope ELSE p_scope END;
            IF p_state IS NULL OR NOT pg_input_is_valid(p_state, 'jsonb')
               OR NOT pg_input_is_valid(COALESCE(p_loops, '{}'), 'jsonb')
               OR (COALESCE(p_staged, '') <> '' AND NOT pg_input_is_valid(p_staged, 'jsonb'))
               OR (COALESCE(p_origin, '') <> '' AND NOT pg_input_is_valid(p_origin, 'jsonb'))
               OR COALESCE(p_next_node, '') = '' OR COALESCE(p_pool, '') = '' OR p_invocation_id IS NULL OR p_run_id IS NULL
               OR COALESCE(p_effect_scope, '') = ''
               OR p_carrier IS NULL OR jsonb_typeof(p_carrier) <> 'object'
               OR p_carrier->>'s' IS DISTINCT FROM v_gscope
               OR COALESCE(p_carrier->>'o', '') = '' OR p_carrier->>'p' IS NULL
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'d', ''), 'bigint')
               OR NOT COALESCE(p_carrier->>'f', '') ~ '^[0-9a-f]{64}$'
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'r', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'t', ''), 'integer')
               OR (p_carrier ? 'v' AND NOT pg_input_is_valid(COALESCE(p_carrier->>'v', ''), 'bigint'))
               OR (p_carrier ? 'a' AND NOT pg_input_is_valid(COALESCE(p_carrier->>'a', ''), 'bigint'))
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'cp', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'ct', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'fp', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'fc', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'rv', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'rs', ''), 'integer')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'re', ''), 'boolean')
               OR NOT pg_input_is_valid(COALESCE(p_carrier->>'rn', ''), 'integer')
               OR (p_carrier->>'vp') IS NULL
               OR (p_carrier->>'d')::bigint <= 0
               OR (p_carrier ? 'a' AND (p_carrier->>'a')::bigint < 0)
               OR (p_carrier->>'cp')::integer <= 0 OR (p_carrier->>'ct')::integer <= 0 THEN
                RETURN QUERY SELECT 15, NULL::timestamptz;
                RETURN;
            END IF;

            PERFORM 1
            FROM bifrost_allocation.pool AS p
            WHERE p.pool = p_pool
            FOR NO KEY UPDATE;

            v_now := clock_timestamp();

            v_refusal := CASE
                WHEN NOT EXISTS (
                    SELECT 1
                    FROM bifrost_allocation.pool AS cp
                    WHERE cp.pool = p_pool
                      AND cp.workflow_capacity = p_workflow_capacity
                      AND cp.workflow_tenant_capacity = p_tenant_capacity
                      AND COALESCE(cp.virtual_policy, '') = p_carrier->>'vp'
                      AND (cp.relaxed_version, cp.relaxed_sizing_input, cp.relaxed_explicit, cp.relaxed_stripes)
                          = ((p_carrier->>'rv')::integer, (p_carrier->>'rs')::integer, (p_carrier->>'re')::boolean, (p_carrier->>'rn')::integer)
                      AND COALESCE(cp.fairness_pending, 0) = (p_carrier->>'fp')::integer
                      AND COALESCE(cp.fairness_concurrency, 0) = (p_carrier->>'fc')::integer) THEN 16
                WHEN (SELECT count(*) FROM (
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.dispatch_stripe = -2 LIMIT (p_carrier->>'cp')::integer)
                        UNION ALL
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.dispatch_stripe = -1 LIMIT (p_carrier->>'cp')::integer)
                        UNION ALL
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.dispatch_stripe >= 0 LIMIT (p_carrier->>'cp')::integer)) AS c1) >= (p_carrier->>'cp')::integer
                  OR (SELECT count(*) FROM (
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_stripe = -2 LIMIT (p_carrier->>'ct')::integer)
                        UNION ALL
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_stripe = -1 LIMIT (p_carrier->>'ct')::integer)
                        UNION ALL
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_stripe >= 0 LIMIT (p_carrier->>'ct')::integer)) AS c2) >= (p_carrier->>'ct')::integer
                  OR (p_carrier ? 'q' AND (SELECT count(*) FROM (
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_key = COALESCE(p_carrier->>'k', '') AND wp.dispatch_stripe = -2 LIMIT (p_carrier->>'fp')::integer)
                        UNION ALL
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_key = COALESCE(p_carrier->>'k', '') AND wp.dispatch_stripe = -1 LIMIT (p_carrier->>'fp')::integer)
                        UNION ALL
                        (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.tenant = p_tenant AND wp.dispatch_key = COALESCE(p_carrier->>'k', '') AND wp.dispatch_stripe >= 0 LIMIT (p_carrier->>'fp')::integer)) AS c3) >= (p_carrier->>'fp')::integer) THEN 17
            END;
            IF v_refusal IS NOT NULL THEN
                RETURN QUERY SELECT v_refusal, NULL::timestamptz;
                RETURN;
            END IF;

            IF EXISTS (
                SELECT 1
                FROM (
                    SELECT 1
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver
                      AND wr.scope >= p_scope AND wr.scope <= p_scope
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                ) AS held_run)
               OR EXISTS (
                SELECT 1 FROM bifrost_allocation.intent AS i
                WHERE i.tenant = p_tenant AND i.invocation_id = p_invocation_id)
               OR EXISTS (
                SELECT 1 FROM bifrost_allocation.intent AS i
                WHERE i.tenant = p_tenant AND i.pool = p_pool AND i.scope = v_gscope AND i.operation_key = p_carrier->>'o') THEN
                RETURN QUERY SELECT 8, NULL::timestamptz;
                RETURN;
            END IF;

            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES (p_tenant, v_gscope, 1)
            ON CONFLICT (tenant, scope) DO NOTHING;
            GET DIAGNOSTICS v_rows = ROW_COUNT;
            IF v_rows = 0 AND COALESCE(p_service_schema, '') <> '' THEN
                RETURN QUERY SELECT 8, NULL::timestamptz;
                RETURN;
            END IF;

            INSERT INTO bifrost_server.workflow_run (
                tenant, workflow_name, workflow_version, scope, run_id,
                deployment_id, graph_digest, generation, revision, status, current_node,
                operation_key, current_effect_scope, staged_dispatch, active_work_id,
                started_at, updated_at, lease_id, lease_expires_at,
                service_schema, run_origin, format)
            VALUES (
                p_tenant, p_wf_name, p_wf_ver, p_scope, p_run_id,
                p_deployment_id, p_graph_digest, 1, 1, 'Running', p_next_node,
                NULLIF(p_operation_key, ''), p_effect_scope, NULLIF(p_staged, '')::jsonb, NULL,
                v_now, v_now, NULL, NULL,
                COALESCE(p_service_schema, ''), NULLIF(p_origin, '')::jsonb, 0::smallint);

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (p_run_id, 1, 1, p_next_node, p_effect_scope, p_state::jsonb,
                    CASE WHEN COALESCE(p_loops, '{}') = '{}' THEN '{}'::jsonb ELSE p_loops::jsonb END,
                    NULLIF(p_staged, '')::jsonb, v_now);

            v_deadline := v_now + (p_carrier->>'d')::bigint * interval '1 microsecond';
            INSERT INTO bifrost_allocation.intent
                (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline,
                 fairness_key, first_grant_after, is_continuation)
            VALUES (p_tenant, p_invocation_id, v_gscope, 1, p_pool, p_carrier->>'o',
                    decode(p_carrier->>'f', 'hex'), p_carrier->>'p', v_deadline,
                    NULLIF(p_carrier->>'q', ''),
                    CASE WHEN p_carrier ? 'a' THEN v_now + (p_carrier->>'a')::bigint * interval '1 microsecond' END,
                    COALESCE((p_carrier->>'n')::boolean, false));

            v_vt := CASE WHEN p_carrier ? 'v' THEN (EXTRACT(EPOCH FROM v_now) * 1000000)::bigint + (p_carrier->>'v')::bigint END;
            INSERT INTO bifrost_allocation.workflow_pending
                (tenant, invocation_id, pool, priority, virtual_time, dispatch_key, dispatch_stripe, dispatch_rank,
                 dispatch_scope, dispatch_generation, dispatch_deadline)
            VALUES (p_tenant, p_invocation_id, p_pool, (p_carrier->>'r')::integer,
                    CASE WHEN COALESCE((p_carrier->>'c')::boolean, false) THEN (EXTRACT(EPOCH FROM v_now) * 1000000)::bigint ELSE v_vt END,
                    COALESCE(p_carrier->>'k', ''), (p_carrier->>'t')::integer, COALESCE(v_vt, -((p_carrier->>'r')::bigint)),
                    v_gscope, 1, v_deadline);

            RETURN QUERY SELECT 1, v_now;
        END
        $kernel$;
        """;

    /// <summary>Starts the children or the arms of a run.</summary>
    private const string StartChildren = """
        CREATE OR REPLACE FUNCTION bifrost_server.start_children_v1(
            p_service_schema text,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_expected_gen bigint,
            p_expected_rev integer,
            p_work_id uuid,
            p_lease_id uuid,
            p_wait_kind smallint,
            p_wait_id uuid,
            p_node text,
            p_state text,
            p_loops text,
            p_staged text,
            p_pool text,
            p_join_node text,
            p_eligible_ids uuid[],
            p_child_call_id uuid[],
            p_child_index integer[],
            p_child_item_key text[],
            p_child_wf_name text[],
            p_child_wf_ver integer[],
            p_child_scope text[],
            p_child_run_id uuid[],
            p_child_deployment_id text[],
            p_child_digest text[],
            p_child_format smallint[],
            p_child_node text[],
            p_child_effect_scope text[],
            p_child_state text[],
            p_child_staged text[],
            p_child_origin text[],
            p_child_invocation_id uuid[],
            p_child_pool text[],
            p_child_state_schema text[],
            p_check_generation boolean DEFAULT true,
            p_wait boolean DEFAULT true,
            p_side_ord integer[] DEFAULT NULL,
            p_side_kind smallint[] DEFAULT NULL,
            p_side_uuid1 uuid[] DEFAULT NULL,
            p_side_uuid2 uuid[] DEFAULT NULL,
            p_side_uuid3 uuid[] DEFAULT NULL,
            p_side_int integer[] DEFAULT NULL,
            p_side_big bigint[] DEFAULT NULL,
            p_side_text1 text[] DEFAULT NULL,
            p_side_text2 text[] DEFAULT NULL,
            p_side_text3 text[] DEFAULT NULL,
            p_side_text4 text[] DEFAULT NULL,
            p_side_text5 text[] DEFAULT NULL,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL,
            p_child_loops text[] DEFAULT NULL,
            p_consume_call_id uuid DEFAULT NULL,
            p_members text DEFAULT NULL,
            p_child_carrier jsonb[] DEFAULT NULL,
            p_lapsed_invocation uuid DEFAULT NULL)
        RETURNS TABLE (o_code smallint, o_revision integer, o_now timestamptz, o_started integer)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_code smallint;
            v_run_id uuid;
            v_rev integer;
            v_now timestamptz;
            v_count integer := COALESCE(cardinality(p_child_run_id), 0);
            v_started integer;
            v_set boolean;
            v_prev_wait uuid;
            v_win_seq bigint;
            v_win_outcome text;
            v_carrier_pools text[];
            v_c record;
            v_cscope text;
            v_refusal smallint;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF p_wait_kind NOT IN (7, 8) OR p_wait_id IS NULL OR COALESCE(p_pool, '') = ''
               OR (v_count = 0 AND p_consume_call_id IS NULL)
               OR (p_consume_call_id IS NOT NULL AND (p_wait_kind <> 7 OR p_work_id IS NOT NULL OR p_lease_id IS NOT NULL OR p_lapsed_invocation IS NOT NULL))
               OR (p_members IS NOT NULL AND NOT pg_input_is_valid(p_members, 'jsonb'))
               OR (p_wait_kind = 8 AND COALESCE(p_join_node, '') = '')
               OR EXISTS (
                   SELECT 1
                   FROM unnest(p_child_run_id, p_child_wf_name, p_child_wf_ver, p_child_scope, p_child_state, p_child_staged,
                               p_child_origin, p_child_invocation_id, p_child_pool, p_child_call_id, p_child_index, p_child_loops)
                        AS c(run_id, wf_name, wf_ver, scope, state, staged, origin, invocation_id, pool, call_id, idx, loops)
                   WHERE c.run_id IS NULL OR c.wf_name IS NULL OR c.wf_ver IS NULL OR c.scope IS NULL OR c.invocation_id IS NULL
                      OR COALESCE(c.pool, '') = ''
                      OR c.state IS NULL OR NOT pg_input_is_valid(c.state, 'jsonb')
                      OR (COALESCE(c.loops, '') <> '' AND NOT pg_input_is_valid(c.loops, 'jsonb'))
                      OR (COALESCE(c.staged, '') <> '' AND NOT pg_input_is_valid(c.staged, 'jsonb'))
                      OR (COALESCE(c.origin, '') <> '' AND NOT pg_input_is_valid(c.origin, 'jsonb'))
                      OR (p_wait_kind = 7 AND c.call_id IS NULL)
                      OR (p_wait_kind = 8 AND c.idx IS NULL))
               OR (p_child_carrier IS NOT NULL AND (
                       cardinality(p_child_carrier) <> v_count
                       OR EXISTS (
                           SELECT 1
                           FROM unnest(p_child_node, p_child_carrier) AS c(node, carrier)
                           WHERE c.carrier IS NOT NULL AND (COALESCE(c.node, '') = '' OR jsonb_typeof(c.carrier) <> 'object')))) THEN
                RETURN QUERY SELECT 15::smallint, NULL::integer, NULL::timestamptz, 0;
                RETURN;
            END IF;

            IF p_child_carrier IS NOT NULL THEN
                SELECT array_agg(c.pool)
                INTO v_carrier_pools
                FROM unnest(p_child_pool, p_child_carrier) AS c(pool, carrier)
                WHERE c.carrier IS NOT NULL;
            END IF;

            IF EXISTS (
                SELECT 1
                FROM unnest(p_child_wf_name, p_child_wf_ver, p_child_scope) AS c(wf_name, wf_ver, scope)
                CROSS JOIN LATERAL (
                    SELECT 1
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = p_tenant AND wr.workflow_name = c.wf_name AND wr.workflow_version = c.wf_ver
                      AND wr.scope >= c.scope AND wr.scope <= c.scope
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                ) AS existing_run) THEN
                RETURN QUERY SELECT 8::smallint, NULL::integer, NULL::timestamptz, 0;
                RETURN;
            END IF;

            SELECT k.o_code, k.o_run_id, k.o_revision, k.o_now
            INTO v_code, v_run_id, v_rev, v_now
            FROM bifrost_server.kernel_leave_step_v1(
                p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev, p_work_id, p_lease_id,
                'Waiting', p_node, replace(p_wait_id::text, '-', ''), p_state, p_loops, p_staged, p_check_generation, p_wait,
                p_carrier_pools => v_carrier_pools,
                p_lapsed_invocation => p_lapsed_invocation) AS k;

            IF v_code <> 1 THEN
                RETURN QUERY SELECT v_code, v_rev, v_now, 0;
                RETURN;
            END IF;

            IF p_wait_kind = 8 THEN
                INSERT INTO bifrost_server.workflow_join_barrier
                    (barrier_id, service_schema, parent_run_id, tenant, workflow_name, workflow_version, scope, generation,
                     parent_revision, fork_node, join_node, seed_state, loop_iterations, total_arms, remaining_arms, arm_states,
                     opened_at, pool)
                VALUES (p_wait_id, p_service_schema, v_run_id, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen,
                        v_rev, p_node, p_join_node, p_state::jsonb, p_loops::jsonb, v_count, v_count, '[]'::jsonb, v_now, p_pool);
            ELSE
                v_set := v_count > 1 OR p_eligible_ids IS NOT NULL OR p_consume_call_id IS NOT NULL;
                IF p_consume_call_id IS NOT NULL THEN
                    PERFORM 1
                    FROM bifrost_server.workflow_child_link AS l
                    WHERE l.parent_run_id = v_run_id
                      AND l.parent_generation = p_expected_gen
                      AND l.parent_revision = p_expected_rev
                      AND l.consumed_by_wait_id IS NULL
                    ORDER BY l.call_id
                    FOR UPDATE;

                    UPDATE bifrost_server.workflow_child_wait AS w
                    SET winner_call_id = p_consume_call_id,
                        successor_cursor_id = p_wait_id,
                        resolved_at = v_now
                    WHERE w.parent_run_id = v_run_id
                      AND w.parent_revision = p_expected_rev
                      AND w.parent_generation = p_expected_gen
                      AND w.resolved_at IS NULL
                      AND p_consume_call_id = ANY(w.eligible_ids)
                    RETURNING w.wait_id INTO v_prev_wait;

                    PERFORM bifrost_server.stamp_settlements_v1(v_run_id, p_expected_rev);

                    IF v_prev_wait IS NOT NULL THEN
                        UPDATE bifrost_server.workflow_child_link AS l
                        SET consumed_by_wait_id = v_prev_wait,
                            select_rev = p_expected_rev,
                            select_key = nextval('bifrost_server.workflow_history_key')
                        WHERE l.call_id = p_consume_call_id
                          AND l.parent_run_id = v_run_id
                          AND l.wait_id = v_prev_wait
                          AND l.terminal_outcome IS NOT NULL
                          AND l.consumed_by_wait_id IS NULL
                        RETURNING l.terminal_sequence, l.terminal_outcome INTO v_win_seq, v_win_outcome;
                    END IF;

                    IF v_win_outcome IS NULL THEN
                        RAISE EXCEPTION 'The child that this transition consumes is not a settled member of the open set.' USING ERRCODE = 'BFK04';
                    END IF;

                    UPDATE bifrost_server.workflow_child_wait AS w
                    SET winner_sequence = v_win_seq,
                        winner_outcome = v_win_outcome
                    WHERE w.wait_id = v_prev_wait;

                    UPDATE bifrost_server.workflow_child_link AS l
                    SET wait_id = p_wait_id,
                        parent_revision = v_rev
                    WHERE l.parent_run_id = v_run_id
                      AND l.wait_id = v_prev_wait
                      AND l.consumed_by_wait_id IS NULL;
                END IF;

                IF v_set THEN
                    INSERT INTO bifrost_server.workflow_child_wait
                        (wait_id, service_schema, parent_run_id, parent_tenant, parent_workflow_name, parent_workflow_version,
                         parent_scope, parent_generation, parent_node, parent_revision, members_json, eligible_ids, opened_at, pool)
                    VALUES (p_wait_id, p_service_schema, v_run_id, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_node,
                            v_rev, COALESCE(p_members::jsonb, '[]'::jsonb), COALESCE(p_eligible_ids, ARRAY[]::uuid[]), v_now, p_pool);
                END IF;

                INSERT INTO bifrost_server.workflow_child_link
                    (call_id, service_schema, parent_run_id, parent_tenant, parent_workflow_name, parent_workflow_version, parent_scope,
                     parent_generation, parent_revision, parent_node, wait_id, item_key, child_workflow_name, child_workflow_version,
                     child_scope, child_generation, child_state_schema, created_at, parent_pool)
                SELECT c.call_id, p_service_schema, v_run_id, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, v_rev, p_node,
                       CASE WHEN v_set THEN p_wait_id END, c.item_key, c.wf_name, c.wf_ver, c.scope, 1, COALESCE(c.state_schema, ''),
                       v_now, p_pool
                FROM unnest(p_child_call_id, p_child_item_key, p_child_wf_name, p_child_wf_ver, p_child_scope, p_child_state_schema)
                     AS c(call_id, item_key, wf_name, wf_ver, scope, state_schema)
                ORDER BY c.call_id;
            END IF;

            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            SELECT p_tenant, d.gscope, 1
            FROM (
                SELECT DISTINCT (CASE WHEN p_service_schema = '' THEN 'wf:' || c.wf_name || '@' || c.wf_ver::text || ':' || c.scope ELSE c.scope END) COLLATE "C" AS gscope
                FROM unnest(p_child_wf_name, p_child_wf_ver, p_child_scope) AS c(wf_name, wf_ver, scope)
            ) AS d
            ORDER BY d.gscope
            ON CONFLICT (tenant, scope) DO NOTHING;

            WITH input AS MATERIALIZED (
                SELECT c.pos, c.wf_name COLLATE "C" AS wf_name, c.wf_ver, c.scope COLLATE "C" AS scope, c.run_id, c.deployment_id, c.digest,
                       COALESCE(c.format, 0::smallint) AS format, NULLIF(c.node, '') AS node, c.effect_scope, c.state,
                       NULLIF(c.staged, '')::jsonb AS staged, NULLIF(c.origin, '')::jsonb AS origin, c.invocation_id, c.pool,
                       COALESCE(NULLIF(c.loops, '')::jsonb, '{}'::jsonb) AS loops, c.carrier
                FROM unnest(p_child_wf_name, p_child_wf_ver, p_child_scope, p_child_run_id, p_child_deployment_id, p_child_digest,
                            p_child_format, p_child_node, p_child_effect_scope, p_child_state, p_child_staged, p_child_origin,
                            p_child_invocation_id, p_child_pool, p_child_loops, p_child_carrier)
                     WITH ORDINALITY AS c(wf_name, wf_ver, scope, run_id, deployment_id, digest, format, node, effect_scope, state,
                                          staged, origin, invocation_id, pool, loops, carrier, pos)
                WHERE c.run_id IS NOT NULL
            ),
            inserted AS MATERIALIZED (
                INSERT INTO bifrost_server.workflow_run (
                    tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest, generation, revision, status,
                    current_node, current_effect_scope, staged_dispatch, started_at, updated_at, service_schema, run_origin, format)
                SELECT p_tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.run_id, COALESCE(inp.deployment_id, ''), COALESCE(inp.digest, ''),
                       1, 1, 'Running', inp.node, CASE WHEN inp.node IS NOT NULL THEN inp.effect_scope END, inp.staged,
                       v_now, v_now, p_service_schema, inp.origin, inp.format
                FROM input AS inp
                ORDER BY inp.wf_name, inp.wf_ver, inp.scope, inp.pos
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
                RETURNING run_id
            ),
            checkpoints AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT ins.run_id, 1, 1, inp.node, CASE WHEN inp.node IS NOT NULL THEN inp.effect_scope END, inp.state::jsonb,
                       inp.loops, inp.staged, v_now
                FROM inserted AS ins
                JOIN input AS inp ON inp.run_id = ins.run_id
            ),
            queued AS (
                INSERT INTO bifrost_server.workflow_queue
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                SELECT inp.pool, p_tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.invocation_id, v_now, NULL, 0
                FROM inserted AS ins
                JOIN input AS inp ON inp.run_id = ins.run_id
                WHERE inp.carrier IS NULL
                ORDER BY inp.wf_name, inp.wf_ver, inp.scope
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
            )
            SELECT count(*)::integer INTO v_started FROM inserted;

            IF v_started <> v_count THEN
                RAISE EXCEPTION 'A child run of this transition exists already.' USING ERRCODE = 'BFK03';
            END IF;

            IF v_carrier_pools IS NOT NULL THEN
                FOR v_c IN
                    SELECT c.wf_name, c.wf_ver, c.scope, c.pool, c.invocation_id, c.carrier
                    FROM unnest(p_child_wf_name, p_child_wf_ver, p_child_scope, p_child_pool, p_child_invocation_id, p_child_carrier)
                         WITH ORDINALITY AS c(wf_name, wf_ver, scope, pool, invocation_id, carrier, pos)
                    WHERE c.carrier IS NOT NULL
                    ORDER BY c.pos
                LOOP
                    v_cscope := CASE WHEN p_service_schema = '' THEN 'wf:' || v_c.wf_name || '@' || v_c.wf_ver::text || ':' || v_c.scope ELSE v_c.scope END;
                    v_refusal := bifrost_server.kernel_carrier_refusal_v1(p_tenant, v_cscope, v_c.pool, v_c.carrier);
                    IF v_refusal IS NOT NULL THEN
                        RAISE EXCEPTION 'The pool of a child refused its carrier with code %.', v_refusal USING ERRCODE = 'BFK05';
                    END IF;

                    IF NOT bifrost_server.kernel_carrier_write_v1(p_tenant, v_cscope, 1, v_c.pool, v_c.invocation_id, v_c.carrier, v_now) THEN
                        RAISE EXCEPTION 'The intent of a child exists already.' USING ERRCODE = 'BFK03';
                    END IF;
                END LOOP;
            END IF;

            IF p_consume_call_id IS NOT NULL THEN
                PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, v_rev, v_now);
            END IF;

            IF p_side_ord IS NOT NULL THEN
                PERFORM bifrost_server.kernel_side_records_v1(
                    v_now, ARRAY[0], ARRAY[v_run_id], ARRAY[0], ARRAY[p_tenant], ARRAY[p_wf_name], ARRAY[p_wf_ver], ARRAY[p_scope],
                    ARRAY[p_expected_gen], ARRAY[p_expected_rev],
                    p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                    p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
            END IF;

            RETURN QUERY SELECT 1::smallint, v_rev, v_now, v_started;
        END
        $kernel$;
        """;

    /// <summary>Gives back the lease of a carrier until its next check.</summary>
    private const string YieldCarrier = """
        CREATE OR REPLACE FUNCTION bifrost_server.yield_carrier_v1(
            p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_generation bigint, p_revision integer,
            p_carrier_work_id uuid, p_lease_id uuid, p_recheck_after interval,
            p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_code integer, o_recheck_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_expires timestamptz;
            v_intent_scope text;
            v_now timestamptz;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            PERFORM 1
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = p_tenant AND wr.workflow_name = p_wf_name AND wr.workflow_version = p_wf_ver
              AND wr.scope >= p_scope AND wr.scope <= p_scope
              AND wr.generation = p_generation AND wr.revision = p_revision AND wr.status = 'Running' AND wr.lease_id IS NULL
              AND (wr.active_work_id IS NULL OR wr.active_work_id = p_carrier_work_id)
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE OF wr;
            IF NOT FOUND THEN
                RETURN QUERY SELECT 6, NULL::timestamptz;
                RETURN;
            END IF;

            SELECT i.lease_expires_at, i.scope
            INTO v_expires, v_intent_scope
            FROM bifrost_allocation.intent AS i
            WHERE i.tenant = p_tenant AND i.work_id = p_carrier_work_id AND i.generation = p_generation
              AND i.outcome_kind IS NULL AND i.lease_id = p_lease_id
            FOR NO KEY UPDATE OF i;
            IF NOT FOUND THEN
                RETURN QUERY SELECT 6, NULL::timestamptz;
                RETURN;
            END IF;

            v_now := clock_timestamp();
            IF v_expires IS NULL OR v_expires <= v_now OR NOT EXISTS (
                SELECT 1 FROM bifrost_allocation.generation AS g
                WHERE g.tenant = p_tenant AND g.scope = v_intent_scope AND g.generation = p_generation) THEN
                RETURN QUERY SELECT 6, NULL::timestamptz;
                RETURN;
            END IF;

            UPDATE bifrost_allocation.intent AS i
            SET lease_id = NULL,
                lease_expires_at = NULL,
                external_recheck_at = v_now + GREATEST(p_recheck_after, interval '0')
            WHERE i.tenant = p_tenant AND i.work_id = p_carrier_work_id;

            RETURN QUERY SELECT 1, v_now + GREATEST(p_recheck_after, interval '0');
        END
        $kernel$;
        """;

    /// <summary>
    /// Locks the parents of a shared composition flush in strict key order (<c>runs</c> with <c>SKIP LOCKED</c>, then
    /// <c>slots</c>, then <c>pools</c>) and records the locked ordinals in transaction-local <c>bifrost.children_locked</c>.
    /// </summary>
    private const string LockChildrenParents = """
        CREATE OR REPLACE FUNCTION bifrost_server.lock_children_parents_v1(
            p_ord integer[],
            p_tenant text[],
            p_wf_name text[],
            p_wf_ver integer[],
            p_scope text[],
            p_work_id uuid[])
        RETURNS bigint
        LANGUAGE plpgsql
        VOLATILE
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_pools bigint;
        BEGIN
            WITH requested AS MATERIALIZED (
                SELECT ord,
                       tenant COLLATE "C" AS tenant,
                       name COLLATE "C" AS name,
                       version,
                       scope COLLATE "C" AS scope,
                       work_id
                FROM unnest(p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope, p_work_id)
                    AS q(ord, tenant, name, version, scope, work_id)
                ORDER BY tenant COLLATE "C", name COLLATE "C", version, scope COLLATE "C"
            ),
            locked AS MATERIALIZED (
                SELECT r.ord, r.tenant, r.work_id
                FROM requested AS r
                CROSS JOIN LATERAL (
                    SELECT 1
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = r.tenant
                      AND wr.workflow_name = r.name
                      AND wr.workflow_version = r.version
                      AND wr.scope >= r.scope
                      AND wr.scope <= r.scope
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE OF wr SKIP LOCKED
                ) AS held
            ),
            slots AS MATERIALIZED (
                SELECT s.pool
                FROM locked AS l
                JOIN bifrost_server.workflow_slot AS s ON s.tenant = l.tenant AND s.work_id = l.work_id
                ORDER BY s.tenant COLLATE "C", s.work_id
                FOR UPDATE OF s
            ),
            pools AS MATERIALIZED (
                SELECT 1
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = ANY(ARRAY(SELECT s.pool FROM slots AS s))
                ORDER BY p.pool COLLATE "C"
                FOR NO KEY UPDATE OF p
            ),
            marked AS MATERIALIZED (
                SELECT set_config(
                    'bifrost.children_locked',
                    ',' || COALESCE((SELECT string_agg(l.ord::text, ',') FROM locked AS l), '') || ',',
                    true)
            )
            SELECT (SELECT count(*) FROM pools)
            INTO v_pools
            FROM marked;

            RETURN v_pools;
        END
        $kernel$;
        """;

    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(AdmitQueuedCarrier);
        migrationBuilder.Sql(AdvanceLeases);
        migrationBuilder.Sql(ApplyWaitInputs);
        migrationBuilder.Sql(ClaimExpiredLeases);
        migrationBuilder.Sql(CommitTransition);
        migrationBuilder.Sql(HandOffCrossPool);
        migrationBuilder.Sql(HandOffLease);
        migrationBuilder.Sql(KernelLeaveStep);
        migrationBuilder.Sql(KernelLockForOperator);
        migrationBuilder.Sql(KernelSideRecords);
        migrationBuilder.Sql(LockChildrenParents);
        migrationBuilder.Sql(MaterializeCarrier);
        migrationBuilder.Sql(ParkCarrier);
        migrationBuilder.Sql(ReadWakePlan);
        migrationBuilder.Sql(ReadWorkflowSnapshots);
        migrationBuilder.Sql(ReleaseSlot);
        migrationBuilder.Sql(RenewLeases);
        migrationBuilder.Sql(RotateCarrier);
        migrationBuilder.Sql(StampHeldSettlements);
        migrationBuilder.Sql(StartCarried);
        migrationBuilder.Sql(StartChildren);
        migrationBuilder.Sql(YieldCarrier);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
