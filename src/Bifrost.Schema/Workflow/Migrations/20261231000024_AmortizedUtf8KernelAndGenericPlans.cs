// =============================================================================
// <copyright file="20261231000024_AmortizedUtf8KernelAndGenericPlans.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Converts hot workflow envelope and payload columns to UTF-8 <c>text COLLATE "C"</c>,
/// splits <c>operations_workflow_run_written</c> with a SQL <c>WHEN</c> guard (<c>PG014</c>),
/// collapses redundant <c>workflow_pending</c> stripe probes, replaces retired scalar/v1 functions
/// with set-based <c>UNNEST</c> batch functions (<c>PG015</c>, <c>PG016</c>), and pins
/// <c>plan_cache_mode = force_generic_plan</c> across hot OLTP kernel functions (<c>PG006</c>).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261231000024_AmortizedUtf8KernelAndGenericPlans")]
internal sealed class AmortizedUtf8KernelAndGenericPlans : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    /// <summary>Normalize pending dispatches in the same heap rewrite. Keep the request outside null stripping.</summary>
    private const string StagedDispatchText = """
        CASE WHEN staged_dispatch ? 'jobName' AND NOT (staged_dispatch ? 'j') THEN
            jsonb_strip_nulls(jsonb_build_object(
                'j', staged_dispatch->'jobName', 'v', NULLIF(staged_dispatch->'jobVersion', '1'::jsonb),
                'k', staged_dispatch->'operationKey', 's', staged_dispatch->'requestSchemaId',
                'u', staged_dispatch->'deadlineUtc', 'f', staged_dispatch->'fairnessKey', 'o', staged_dispatch->'pool'))
            || jsonb_build_object('q', staged_dispatch->'request')
        ELSE staged_dispatch END::text
        """;

    private const string SchemaDdlAndTriggerSplit = $$"""
        DROP INDEX IF EXISTS bifrost_server.workflow_run_delivery_idx;

        ALTER TABLE bifrost_server.workflow_checkpoint
            ALTER COLUMN state_envelope TYPE text COLLATE "C" USING state_envelope::text,
            ALTER COLUMN loop_iterations TYPE text COLLATE "C" USING loop_iterations::text,
            ALTER COLUMN staged_dispatch TYPE text COLLATE "C" USING {{StagedDispatchText}};

        ALTER TABLE bifrost_server.workflow_run
            ALTER COLUMN staged_dispatch TYPE text COLLATE "C" USING {{StagedDispatchText}},
            ALTER COLUMN run_origin TYPE text COLLATE "C" USING run_origin::text;

        ALTER TABLE bifrost_server.workflow_signal
            ALTER COLUMN payload TYPE text COLLATE "C" USING payload::text;

        ALTER TABLE bifrost_server.workflow_join_barrier
            ALTER COLUMN loop_iterations DROP DEFAULT,
            ALTER COLUMN seed_state TYPE text COLLATE "C" USING seed_state::text,
            ALTER COLUMN loop_iterations TYPE text COLLATE "C" USING loop_iterations::text,
            ALTER COLUMN arm_states TYPE text COLLATE "C" USING arm_states::text,
            ALTER COLUMN loop_iterations SET DEFAULT '{}';

        ALTER TABLE bifrost_server.workflow_child_wait
            ALTER COLUMN members_json DROP DEFAULT,
            ALTER COLUMN members_json TYPE text COLLATE "C" USING members_json::text,
            ALTER COLUMN members_json SET DEFAULT '[]';

        CREATE INDEX workflow_run_delivery_idx
            ON bifrost_server.workflow_run (((NULLIF(run_origin, '')::jsonb->>'d') COLLATE "C"))
            WHERE run_origin IS NOT NULL AND (NULLIF(run_origin, '')::jsonb->>'d') IS NOT NULL;

        CREATE OR REPLACE FUNCTION bifrost_server.capture_operations_workflow_run() RETURNS trigger
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $capture$
        BEGIN
          IF TG_OP = 'DELETE' THEN
            UPDATE bifrost_allocation.operations_run
              SET retired = pg_current_xact_id(), retired_at = clock_timestamp()
              WHERE service_schema = OLD.service_schema
                AND tenant = OLD.tenant
                AND run_id = OLD.run_id
                AND retired IS NULL;
          ELSE
            IF TG_OP = 'UPDATE' AND NEW.run_id IS DISTINCT FROM OLD.run_id THEN
              UPDATE bifrost_allocation.operations_run
                SET retired = pg_current_xact_id(), retired_at = clock_timestamp()
                WHERE service_schema = OLD.service_schema
                  AND tenant = OLD.tenant
                  AND run_id = OLD.run_id
                  AND retired IS NULL;
            END IF;
            IF (TG_OP = 'INSERT' OR NEW.status IS DISTINCT FROM OLD.status OR NEW.run_id IS DISTINCT FROM OLD.run_id)
                AND EXISTS (SELECT FROM bifrost_allocation.operations_index WHERE service_schema = NEW.service_schema) THEN
              PERFORM bifrost_allocation.project_operations_workflow_run(
                NEW.service_schema, NEW.tenant, NEW.run_id, NEW.workflow_name, NEW.scope,
                NEW.started_at, NEW.status, NEW.operation_key, NULLIF(NEW.run_origin, '')::jsonb, false);
            END IF;
          END IF;
          RETURN NULL;
        END
        $capture$;

        DROP TRIGGER IF EXISTS operations_workflow_run_written ON bifrost_server.workflow_run;

        CREATE TRIGGER operations_workflow_run_inserted
            AFTER INSERT ON bifrost_server.workflow_run
            FOR EACH ROW EXECUTE FUNCTION bifrost_server.capture_operations_workflow_run();

        CREATE TRIGGER operations_workflow_run_status_changed
            AFTER UPDATE OF status, run_id ON bifrost_server.workflow_run
            FOR EACH ROW
            WHEN (NEW.status IS DISTINCT FROM OLD.status OR NEW.run_id IS DISTINCT FROM OLD.run_id)
            EXECUTE FUNCTION bifrost_server.capture_operations_workflow_run();

        ALTER FUNCTION bifrost_server.lower_pool_counts_v1(text[], text[])
            SET enable_seqscan = off SET jit = off SET plan_cache_mode = force_generic_plan;
        ALTER FUNCTION bifrost_server.close_visits_v1(p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_generation bigint, p_now timestamp with time zone)
            SET enable_seqscan = off SET jit = off SET plan_cache_mode = force_generic_plan;
        ALTER FUNCTION bifrost_server.kernel_carrier_refusal_v1(p_tenant text, p_gscope text, p_pool text, p_carrier jsonb, p_exclude_pending uuid, p_check_pending boolean)
            SET enable_seqscan = off SET jit = off SET plan_cache_mode = force_generic_plan;
        ALTER FUNCTION bifrost_server.kernel_carrier_write_v1(p_tenant text, p_gscope text, p_generation bigint, p_pool text, p_invocation uuid, p_carrier jsonb, p_now timestamp with time zone)
            SET enable_seqscan = off SET jit = off SET plan_cache_mode = force_generic_plan;
        ALTER FUNCTION bifrost_server.notify_pool_place_release_v1()
            SET enable_seqscan = off SET jit = off SET plan_cache_mode = force_generic_plan;
        ALTER FUNCTION bifrost_server.open_visit_v1(p_service_schema text, p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_generation bigint, p_revision integer, p_node text, p_pool text, p_wait_kind smallint, p_wait_id uuid, p_deadline timestamp with time zone, p_wake_token uuid, p_signal_name text, p_payload_schema text, p_required_grant text, p_prompt text, p_now timestamp with time zone)
            SET enable_seqscan = off SET jit = off SET plan_cache_mode = force_generic_plan;
        ALTER FUNCTION bifrost_server.publish_adapter_v1(p_tenant text, p_source_digest text, p_target_digest text, p_adapter bytea, p_adapter_digest text, p_publisher text)
            SET enable_seqscan = off SET jit = off SET plan_cache_mode = force_generic_plan;
        ALTER FUNCTION bifrost_server.raise_catalog_epoch_v1(p_tenant text)
            SET enable_seqscan = off SET jit = off SET plan_cache_mode = force_generic_plan;
        ALTER FUNCTION bifrost_server.require_recovery_epoch_v1(p_installation text, p_epoch bigint)
            SET enable_seqscan = off SET jit = off SET plan_cache_mode = force_generic_plan;
        ALTER FUNCTION bifrost_server.retire_program_v1(p_tenant text, p_graph_digest text)
            SET enable_seqscan = off SET jit = off SET plan_cache_mode = force_generic_plan;
        ALTER FUNCTION bifrost_server.stamp_settlements_v1(p_run_id uuid, p_revision integer)
            SET enable_seqscan = off SET jit = off SET plan_cache_mode = force_generic_plan;
        ALTER FUNCTION bifrost_server.sync_wait_queue_v1(p_run_id uuid, p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_generation bigint, p_revision integer, p_now timestamp with time zone)
            SET enable_seqscan = off SET jit = off SET plan_cache_mode = force_generic_plan;
        ALTER FUNCTION bifrost_server.sync_workflow_parked_run_v1()
            SET enable_seqscan = off SET jit = off SET plan_cache_mode = force_generic_plan;
        ALTER FUNCTION bifrost_server.sync_workflow_queue_pending_counts_del_v1()
            SET enable_seqscan = off SET jit = off SET plan_cache_mode = force_generic_plan;
        ALTER FUNCTION bifrost_server.sync_workflow_queue_pending_counts_ins_v1()
            SET enable_seqscan = off SET jit = off SET plan_cache_mode = force_generic_plan;
        ALTER FUNCTION bifrost_server.sync_workflow_queue_pending_counts_upd_v1()
            SET enable_seqscan = off SET jit = off SET plan_cache_mode = force_generic_plan;
        """;

    private const string DropRetiredFunctions = """
        DROP FUNCTION IF EXISTS bifrost_server.advance_leases_v1;
        DROP FUNCTION IF EXISTS bifrost_server.hand_off_v1;
        DROP FUNCTION IF EXISTS bifrost_server.hand_off_lease_v1;
        DROP FUNCTION IF EXISTS bifrost_server.finish_carriers_v1;
        DROP FUNCTION IF EXISTS bifrost_server.release_slot_v1;
        DROP FUNCTION IF EXISTS bifrost_server.claim_expired_leases_v1;
        DROP FUNCTION IF EXISTS bifrost_server.claim_queued_leases_v1;
        DROP FUNCTION IF EXISTS bifrost_server.claim_due_waits_v1(text, interval, integer, boolean, text, text, bigint);
        DROP FUNCTION IF EXISTS bifrost_server.register_wait_v1(text, text, text, integer, text, bigint, integer, uuid, uuid, smallint, uuid, text, text, text, text, text, interval, timestamptz, uuid, text, text, text, text, boolean, boolean, integer[], smallint[], uuid[], uuid[], uuid[], integer[], bigint[], text[], text[], text[], text[], text[], text, bigint, uuid);
        DROP FUNCTION IF EXISTS bifrost_server.start_children_v1(text, text, text, integer, text, bigint, integer, uuid, uuid, smallint, uuid, text, text, text, text, text, text, uuid[], uuid[], integer[], text[], text[], integer[], text[], uuid[], text[], text[], smallint[], text[], text[], text[], text[], text[], uuid[], text[], text[], boolean, boolean, integer[], smallint[], uuid[], uuid[], uuid[], integer[], bigint[], text[], text[], text[], text[], text[], text, bigint, text[], uuid, text, jsonb[], uuid);
        DROP FUNCTION IF EXISTS bifrost_server.deliver_signal_and_claim_v1(text, text, text, text, integer, text, bigint, integer, uuid, text, text, text, text, text, text, text, text, text, text, text, text, uuid, uuid, uuid, boolean, interval, integer, integer, text, bigint);
        DROP FUNCTION IF EXISTS bifrost_server.record_approval_and_claim_v1(text, text, text, integer, text, bigint, integer, uuid, uuid, text, text, text, text, text, text, text, text, text, uuid, uuid, uuid, boolean, interval, integer, integer, text, bigint);
        DROP FUNCTION IF EXISTS bifrost_server.finish_parallel_arm_and_fold_join_v1(text, text, text, integer, text, bigint, integer, uuid, uuid, text, text, text, uuid, integer, uuid, uuid, interval, text, bigint);
        DROP FUNCTION IF EXISTS bifrost_server.advance_leases_v2(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], integer[], text[], text[], integer[], text[], uuid[], text[], text[], text[], text[], text[], text[], text[], text[], text[], boolean[], uuid[], uuid[], uuid[], text, integer, integer, integer, integer, interval, integer, boolean, text, text[], text, boolean, boolean, smallint[], integer[], smallint[], uuid[], uuid[], uuid[], integer[], bigint[], text[], text[], text[], text[], text[], text, bigint);
        DROP FUNCTION IF EXISTS bifrost_server.kernel_lock_for_operator_v1(text, text, text, integer, text, bigint, integer);
        """;

    private const string AdvanceLeasesV2 = """
        CREATE OR REPLACE FUNCTION bifrost_server.advance_leases_v2(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], integer[], text[], text[], integer[], text[], uuid[], text[], text[], text[], text[], text[], text[], text[], text[], text[], boolean[], uuid[], uuid[], uuid[], text, integer, integer, integer, integer, interval, integer, boolean DEFAULT false, text DEFAULT ''::text, text[] DEFAULT NULL::text[], text DEFAULT 'fifo:1'::text, boolean DEFAULT true, p_wait boolean DEFAULT false, p_formats smallint[] DEFAULT NULL::smallint[], p_side_ord integer[] DEFAULT NULL::integer[], p_side_kind smallint[] DEFAULT NULL::smallint[], p_side_uuid1 uuid[] DEFAULT NULL::uuid[], p_side_uuid2 uuid[] DEFAULT NULL::uuid[], p_side_uuid3 uuid[] DEFAULT NULL::uuid[], p_side_int integer[] DEFAULT NULL::integer[], p_side_big bigint[] DEFAULT NULL::bigint[], p_side_text1 text[] DEFAULT NULL::text[], p_side_text2 text[] DEFAULT NULL::text[], p_side_text3 text[] DEFAULT NULL::text[], p_side_text4 text[] DEFAULT NULL::text[], p_side_text5 text[] DEFAULT NULL::text[], p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint, p_wake_at timestamp with time zone[] DEFAULT NULL::timestamp with time zone[])
         RETURNS TABLE(o_kind smallint, o_ord integer, o_started_at timestamp with time zone, o_admitted_at timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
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
            v_pool_pending integer := 0;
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
                               inp.state_json,
                               COALESCE(NULLIF(inp.loops_json, ''), '{}'),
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
                               inp.state_json,
                               COALESCE(NULLIF(inp.loops_json, ''), '{}'),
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
                                   NULLIF(staged_json, '') AS staged,
                                   can_direct, step1_inv_id, step1_work_id, step1_lease_id,
                                   NULLIF(origin_json, '') AS origin_envelope,
                                   COALESCE(fmt, 0::smallint) AS format, wake_at
                            FROM unnest(
                                $13::int[], $14::text[], $15::text[], $16::int[], $17::text[], $18::uuid[],
                                $19::text[], $20::text[], $21::text[], $22::text[], $23::text[], $24::text[],
                                $25::text[], $26::text[], $27::text[],
                                $28::bool[], $29::uuid[], $30::uuid[], $31::uuid[],
                                COALESCE($41, array_fill(NULL::text, ARRAY[cardinality($13)])),
                                COALESCE(p_formats, array_fill(NULL::smallint, ARRAY[cardinality($13)])),
                                COALESCE(p_wake_at, array_fill(NULL::timestamptz, ARRAY[cardinality($13)])))
                                AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                                     next_node, state_json, loops_json, op_key, effect_scope, staged_json,
                                     can_direct, step1_inv_id, step1_work_id, step1_lease_id, origin_json, fmt, wake_at)
                        ),
                        gen AS MATERIALIZED (
                            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                            SELECT d.tenant, d.scope, 1
                            FROM (
                                SELECT DISTINCT inp.tenant,
                                       ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C" AS scope
                                FROM input AS inp
                            ) AS d
                            ORDER BY d.tenant COLLATE "C", d.scope COLLATE "C"
                            ON CONFLICT (tenant, scope) DO NOTHING
                            RETURNING tenant, scope
                        ),
                        gen_existing AS MATERIALIZED (
                            SELECT g.tenant, g.scope
                            FROM (
                                SELECT DISTINCT inp.tenant,
                                       ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C" AS scope
                                FROM input AS inp
                            ) AS d
                            LEFT JOIN gen ON gen.tenant = d.tenant AND gen.scope = d.scope
                            JOIN bifrost_allocation.generation AS g
                              ON g.tenant = d.tenant AND g.scope = d.scope
                            WHERE gen.tenant IS NULL
                              AND g.generation = 1
                            ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
                            FOR SHARE OF g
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
                            LEFT JOIN gen
                              ON gen.tenant = inp.tenant
                             AND gen.scope = ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C"
                            LEFT JOIN gen_existing AS ge
                              ON ge.tenant = inp.tenant
                             AND ge.scope = ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C"
                            CROSS JOIN timing AS t
                            WHERE gen.tenant IS NOT NULL OR ge.tenant IS NOT NULL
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
                                   inp.state_json,
                                   COALESCE(NULLIF(inp.loops_json, ''), '{}'),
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
                                   inp.wake_at, 2::smallint
                            FROM inserted AS ins
                            JOIN input AS inp ON inp.run_id = ins.run_id
                            WHERE NOT inp.can_direct
                              AND inp.status = 'Waiting'
                              AND inp.wake_at IS NOT NULL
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
                                   NULLIF(staged_json, '') AS staged,
                                   can_direct, step1_inv_id, step1_work_id, step1_lease_id,
                                   NULLIF(origin_json, '') AS origin_envelope,
                                   COALESCE(fmt, 0::smallint) AS format, wake_at
                            FROM unnest(
                                $13::int[], $14::text[], $15::text[], $16::int[], $17::text[], $18::uuid[],
                                $19::text[], $20::text[], $21::text[], $22::text[], $23::text[], $24::text[],
                                $25::text[], $26::text[], $27::text[],
                                $28::bool[], $29::uuid[], $30::uuid[], $31::uuid[],
                                COALESCE($41, array_fill(NULL::text, ARRAY[cardinality($13)])),
                                COALESCE(p_formats, array_fill(NULL::smallint, ARRAY[cardinality($13)])),
                                COALESCE(p_wake_at, array_fill(NULL::timestamptz, ARRAY[cardinality($13)])))
                                AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                                     next_node, state_json, loops_json, op_key, effect_scope, staged_json,
                                     can_direct, step1_inv_id, step1_work_id, step1_lease_id, origin_json, fmt, wake_at)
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
                                   inp.state_json,
                                   COALESCE(NULLIF(inp.loops_json, ''), '{}'),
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
                                   inp.wake_at, 2::smallint
                            FROM inserted AS ins
                            JOIN input AS inp ON inp.run_id = ins.run_id
                            WHERE NOT inp.can_direct
                              AND inp.status = 'Waiting'
                              AND inp.wake_at IS NOT NULL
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
                    v_pool_pending := 0;
                    IF $39 AND $33 > 0 AND $33 < 2147483647 THEN
                        v_pool_pending := greatest(0, COALESCE((
                            SELECT sum(pc.pending_count)::integer
                            FROM bifrost_server.workflow_pool_pending_count AS pc
                            WHERE pc.pool = $32::text), 0));
                        IF v_pool_pending < $33 THEN
                            v_pool_pending := v_pool_pending + (
                                SELECT count(*)::int FROM (
                                    (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.dispatch_stripe = -2 LIMIT $33::integer)
                                    UNION ALL
                                    (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.dispatch_stripe = -1 LIMIT $33::integer)
                                    UNION ALL
                                    (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.dispatch_stripe >= 0 LIMIT $33::integer)
                                ) AS wp_lim);
                        END IF;
                    END IF;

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
                               NULLIF(staged_json, '') AS staged,
                               can_direct, step1_inv_id, step1_work_id, step1_lease_id,
                               NULLIF(origin_json, '') AS origin_envelope,
                                   COALESCE(fmt, 0::smallint) AS format, wake_at
                        FROM unnest(
                            $13::int[], $14::text[], $15::text[], $16::int[], $17::text[], $18::uuid[],
                            $19::text[], $20::text[], $21::text[], $22::text[], $23::text[], $24::text[],
                            $25::text[], $26::text[], $27::text[],
                            $28::bool[], $29::uuid[], $30::uuid[], $31::uuid[],
                            COALESCE($41, array_fill(NULL::text, ARRAY[cardinality($13)])),
                                COALESCE(p_formats, array_fill(NULL::smallint, ARRAY[cardinality($13)])),
                                COALESCE(p_wake_at, array_fill(NULL::timestamptz, ARRAY[cardinality($13)])))
                            AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                                 next_node, state_json, loops_json, op_key, effect_scope, staged_json,
                                 can_direct, step1_inv_id, step1_work_id, step1_lease_id, origin_json, fmt, wake_at)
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
                    tenant_pending AS MATERIALIZED (
                        SELECT dt.tenant,
                               greatest(0, COALESCE((
                                   SELECT sum(ptc.pending_count)::integer
                                   FROM bifrost_server.workflow_pool_tenant_pending_count AS ptc
                                   WHERE ptc.pool = $32::text AND ptc.tenant = dt.tenant), 0))
                               + (SELECT count(*)::int FROM (
                                   (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.tenant = dt.tenant AND wp.dispatch_stripe = -2 LIMIT $34::integer)
                                   UNION ALL
                                   (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.tenant = dt.tenant AND wp.dispatch_stripe = -1 LIMIT $34::integer)
                                   UNION ALL
                                   (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.tenant = dt.tenant AND wp.dispatch_stripe >= 0 LIMIT $34::integer)
                               ) AS wpt_lim) AS pending_cnt
                        FROM (
                            SELECT DISTINCT qc.tenant
                            FROM queue_candidates AS qc
                            WHERE $39 AND $34 > 0 AND $34 < 2147483647
                        ) AS dt
                    ),
                    rejected_full AS MATERIALIZED (
                        SELECT qc.ord
                        FROM queue_candidates AS qc
                        LEFT JOIN tenant_pending AS tp ON tp.tenant = qc.tenant
                        WHERE $39
                          AND (
                              ($33::integer > 0 AND $33::integer < 2147483647 AND qc.q_pool_rank > greatest(0, $33::integer - v_pool_pending))
                              OR ($34::integer > 0 AND $34::integer < 2147483647 AND qc.q_tenant_rank > greatest(0, $34::integer - COALESCE(tp.pending_cnt, 0)))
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
                    gen_existing AS MATERIALIZED (
                        SELECT g.tenant, g.scope
                        FROM (
                            SELECT DISTINCT inp.tenant,
                                   ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C" AS scope
                            FROM input AS inp
                            LEFT JOIN rejected_full AS rf ON rf.ord = inp.ord
                            WHERE $43 AND rf.ord IS NULL
                        ) AS d
                        LEFT JOIN gen ON gen.tenant = d.tenant AND gen.scope = d.scope
                        JOIN bifrost_allocation.generation AS g
                          ON g.tenant = d.tenant AND g.scope = d.scope
                        WHERE gen.tenant IS NULL
                          AND g.generation = 1
                        ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
                        FOR SHARE OF g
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
                        LEFT JOIN gen_existing AS ge
                          ON $43
                         AND ge.tenant = inp.tenant
                         AND ge.scope = ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C"
                        CROSS JOIN timing AS t
                        WHERE rf.ord IS NULL
                          AND (gen.tenant IS NOT NULL OR ($43 AND ge.tenant IS NOT NULL))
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
                               inp.state_json,
                               COALESCE(NULLIF(inp.loops_json, ''), '{}'),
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
                               CASE WHEN NOT inp.can_direct AND inp.status = 'Waiting' AND inp.wake_at IS NOT NULL
                                    THEN inp.wake_at
                                    ELSE NULL::timestamptz END,
                               CASE WHEN NOT inp.can_direct AND inp.status = 'Waiting' AND inp.wake_at IS NOT NULL
                                    THEN 2::smallint
                                    ELSE 0::smallint END
                        FROM inserted AS ins
                        JOIN input AS inp ON inp.run_id = ins.run_id
                        WHERE ($39 AND ins.lease_id IS NULL AND inp.can_direct)
                           OR (NOT inp.can_direct AND inp.status = 'Waiting' AND inp.wake_at IS NOT NULL)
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
        $function$;
        """;

    /// <summary>
    /// Scalar eligibility probes retain the tenant restriction and the ordered limit. PostgreSQL can turn a
    /// correlated EXISTS into a hash of the entire pool, including tenants that have no capacity.
    /// </summary>
    private const string ClaimQueuedLeasesV2 = """
        CREATE OR REPLACE FUNCTION bifrost_server.claim_queued_leases_v2(text, integer, integer, integer, integer, interval, integer, text DEFAULT 'fifo:1'::text, boolean DEFAULT false, p_service_schema text DEFAULT NULL::text, p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS TABLE(o_tenant text, o_workflow_name text, o_workflow_version integer, o_scope text, o_work_id uuid, o_invocation_id uuid, o_taken_at timestamp with time zone, o_lease_id uuid, o_lease_expires_at timestamp with time zone, o_attempt integer, o_deployment_id text, o_graph_digest text, o_generation bigint, o_revision integer, o_current_node text, o_effect_scope text, o_state text, o_loops text, o_staged text, o_run_origin text)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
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
                    WHERE (
                              SELECT true
                              FROM bifrost_server.workflow_queue AS qr
                              WHERE qr.pool = $1::text
                                AND qr.tenant = tr.tenant
                                AND qr.not_before IS NULL
                                AND qr.queue_kind IN (0, 1, 3)
                                AND ($10 IS NULL OR (
                                    SELECT true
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
                       OR (
                              SELECT true
                              FROM bifrost_server.workflow_queue AS qd
                              WHERE qd.pool = $1::text
                                AND qd.tenant = tr.tenant
                                AND qd.not_before IS NOT NULL
                                AND qd.not_before <= t.now
                                AND qd.queue_kind IN (0, 1, 3)
                                AND ($10 IS NULL OR (
                                    SELECT true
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
        $function$;
        """;

    private const string ClaimExpiredLeasesV2 = """
        CREATE OR REPLACE FUNCTION bifrost_server.claim_expired_leases_v2(text, interval, integer, text DEFAULT NULL::text, text DEFAULT NULL::text, integer DEFAULT NULL::integer, text DEFAULT NULL::text, boolean DEFAULT false, p_service_schema text DEFAULT NULL::text, p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS TABLE(o_tenant text, o_workflow_name text, o_workflow_version integer, o_scope text, o_work_id uuid, o_invocation_id uuid, o_taken_at timestamp with time zone, o_lease_id uuid, o_lease_expires_at timestamp with time zone, o_attempt integer, o_deployment_id text, o_graph_digest text, o_generation bigint, o_revision integer, o_current_node text, o_effect_scope text, o_state text, o_loops text, o_staged text, o_run_origin text)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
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
        $function$;
        """;

    private const string ClaimDueWaitsV2 = """
        CREATE OR REPLACE FUNCTION bifrost_server.claim_due_waits_v2(p_pool text, p_claim_duration interval, p_limit integer DEFAULT 256, p_check_generation boolean DEFAULT false, p_service_schema text DEFAULT ''::text, p_own_work uuid[] DEFAULT '{}'::uuid[], p_own_leases uuid[] DEFAULT '{}'::uuid[], p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS TABLE(o_is_horizon boolean, o_queue_kind smallint, o_tenant text, o_wf_name text, o_wf_ver integer, o_scope text, o_invocation_id uuid, o_deployment_id text, o_graph_digest text, o_generation bigint, o_revision integer, o_current_node text, o_effect_scope text, o_state_json text, o_loops_json text, o_staged_json text, o_origin_json text, o_next_due_at timestamp with time zone, o_earliest_lease_expires_at timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
        #variable_conflict use_column
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            RETURN QUERY
            WITH timing AS MATERIALIZED (
                SELECT clock_timestamp() AS now
            ),
            locked_queue AS MATERIALIZED (
                SELECT wq.queued_seq,
                       wq.queue_kind,
                       wq.tenant,
                       wq.workflow_name,
                       wq.workflow_version,
                       wq.scope,
                       wq.invocation_id
                FROM bifrost_server.workflow_queue AS wq
                CROSS JOIN timing AS t
                WHERE wq.pool = p_pool
                  AND wq.not_before IS NOT NULL
                  AND wq.not_before <= t.now
                  AND wq.queue_kind IN (2, 4, 5, 6)
                  AND (p_service_schema = '' OR EXISTS (
                      SELECT 1
                      FROM (
                          SELECT 1
                          FROM bifrost_server.workflow_run AS wr0
                          WHERE wr0.tenant = wq.tenant
                            AND wr0.workflow_name = wq.workflow_name
                            AND wr0.workflow_version = wq.workflow_version
                            AND wr0.scope >= wq.scope
                            AND wr0.scope <= wq.scope
                            AND wr0.service_schema = p_service_schema
                          ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                          LIMIT 1
                      ) AS matching_wait_schema))
                ORDER BY wq.not_before ASC, wq.queued_seq ASC
                LIMIT p_limit
                FOR UPDATE SKIP LOCKED
            ),
            valid_waits AS MATERIALIZED (
                SELECT lq.queued_seq,
                       lq.queue_kind,
                       lq.tenant,
                       lq.workflow_name,
                       lq.workflow_version,
                       lq.scope,
                       lq.invocation_id,
                       wr.run_id,
                       wr.deployment_id,
                       wr.graph_digest,
                       wr.generation,
                       wr.revision,
                       wr.current_node,
                       wr.current_effect_scope,
                       wr.staged_dispatch::text AS staged_text,
                       wr.run_origin::text AS origin_text
                FROM (
                    SELECT *
                    FROM locked_queue
                    ORDER BY tenant COLLATE "C", workflow_name COLLATE "C", workflow_version, scope COLLATE "C"
                    OFFSET 0
                ) AS lq
                CROSS JOIN LATERAL (
                    SELECT wr0.*
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = lq.tenant
                      AND wr0.workflow_name = lq.workflow_name
                      AND wr0.workflow_version = lq.workflow_version
                      AND wr0.scope >= lq.scope
                      AND wr0.scope <= lq.scope
                      AND wr0.status = 'Waiting'
                      AND wr0.lease_id IS NULL
                      AND wr0.current_node IS NOT NULL
                      AND (p_service_schema = '' OR wr0.service_schema = p_service_schema)
                      AND (NOT p_check_generation OR EXISTS (
                          SELECT 1
                          FROM bifrost_allocation.generation AS g
                          WHERE g.tenant = wr0.tenant
                            AND g.scope = CASE WHEN wr0.service_schema = '' THEN ('wf:' || wr0.workflow_name || '@' || wr0.workflow_version::text || ':' || wr0.scope) COLLATE "C" ELSE wr0.scope END
                            AND g.generation = wr0.generation))
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                ) AS wr
            ),
            dropped_stale AS MATERIALIZED (
                DELETE FROM bifrost_server.workflow_queue AS dq
                USING locked_queue AS lq
                WHERE dq.pool = p_pool
                  AND dq.queued_seq = lq.queued_seq
                  AND NOT EXISTS (
                      SELECT 1
                      FROM valid_waits AS vw
                      WHERE vw.queued_seq = lq.queued_seq)
            ),
            decided AS MATERIALIZED (
                SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                FROM (SELECT count(*) AS held FROM locked_queue) AS locks
            ),
            leased_queue AS MATERIALIZED (
                UPDATE bifrost_server.workflow_queue AS uq
                SET not_before = t.now + p_claim_duration
                FROM valid_waits AS vw
                CROSS JOIN decided AS t
                WHERE uq.pool = p_pool
                  AND uq.queued_seq = vw.queued_seq
                RETURNING vw.queued_seq
            ),
            horizon AS MATERIALIZED (
                SELECT (
                    SELECT wq.not_before
                    FROM bifrost_server.workflow_queue AS wq
                    WHERE wq.pool = p_pool
                      AND wq.not_before IS NOT NULL
                      AND NOT EXISTS (SELECT 1 FROM locked_queue AS lq WHERE lq.queued_seq = wq.queued_seq)
                      AND (p_service_schema = '' OR EXISTS (
                          SELECT 1
                          FROM bifrost_server.workflow_run AS wrh
                          WHERE wrh.tenant = wq.tenant
                            AND wrh.workflow_name = wq.workflow_name
                            AND wrh.workflow_version = wq.workflow_version
                            AND wrh.scope >= wq.scope
                            AND wrh.scope <= wq.scope
                            AND wrh.service_schema = p_service_schema
                          ORDER BY wrh.tenant COLLATE "C", wrh.workflow_name COLLATE "C", wrh.workflow_version, wrh.scope COLLATE "C"
                          LIMIT 1))
                    ORDER BY wq.not_before ASC, wq.queued_seq ASC
                    LIMIT 1
                ) AS next_due_at,
                (
                    SELECT min(wr.lease_expires_at)
                    FROM bifrost_server.workflow_slot AS s
                    CROSS JOIN LATERAL (
                        SELECT wr0.lease_expires_at, wr0.lease_id
                        FROM bifrost_server.workflow_run AS wr0
                        WHERE wr0.tenant = s.tenant
                          AND wr0.workflow_name = s.workflow_name
                          AND wr0.workflow_version = s.workflow_version
                          AND wr0.scope >= s.scope
                          AND wr0.scope <= s.scope
                          AND wr0.active_work_id = s.work_id
                          AND wr0.status = 'Running'
                          AND wr0.lease_expires_at IS NOT NULL
                          AND (p_service_schema = '' OR wr0.service_schema = p_service_schema)
                        ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                        LIMIT 1
                    ) AS wr
                    WHERE s.pool = p_pool
                      AND NOT EXISTS (
                          SELECT 1
                          FROM unnest(p_own_work, p_own_leases) AS own(work_id, lease_id)
                          WHERE own.work_id = s.work_id
                            AND own.lease_id = wr.lease_id)
                ) AS earliest_lease_expires_at
            )
            SELECT false AS o_is_horizon,
                   vw.queue_kind,
                   vw.tenant,
                   vw.workflow_name,
                   vw.workflow_version,
                   vw.scope,
                   vw.invocation_id,
                   vw.deployment_id,
                   vw.graph_digest,
                   vw.generation,
                   vw.revision,
                   vw.current_node,
                   vw.current_effect_scope,
                   wc.state_envelope::text,
                   wc.loop_iterations::text,
                   vw.staged_text,
                   vw.origin_text,
                   NULL::timestamptz,
                   NULL::timestamptz
            FROM valid_waits AS vw
            JOIN leased_queue AS lq ON lq.queued_seq = vw.queued_seq
            LEFT JOIN LATERAL (
                SELECT wc0.state_envelope, wc0.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc0
                WHERE wc0.run_id = vw.run_id
                ORDER BY wc0.revision DESC
                LIMIT 1
            ) AS wc ON TRUE
            UNION ALL
            SELECT true AS o_is_horizon,
                   0::smallint,
                   NULL::text,
                   NULL::text,
                   NULL::integer,
                   NULL::text,
                   NULL::uuid,
                   NULL::text,
                   NULL::text,
                   NULL::bigint,
                   NULL::integer,
                   NULL::text,
                   NULL::text,
                   NULL::text,
                   NULL::text,
                   NULL::text,
                   NULL::text,
                   h.next_due_at,
                   h.earliest_lease_expires_at
            FROM horizon AS h;
        END;
        $function$;
        """;

    private const string ClaimEmissionRelaysV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.claim_emission_relays_v1(p_service_schema text, p_owner uuid, p_lease interval, p_limit integer, p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS TABLE(o_emission_id uuid, o_tenant text, o_scope text, o_generation bigint, o_revision bigint, o_payload text, o_attempt integer, o_claimed_until timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
        #variable_conflict use_column
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            RETURN QUERY
            WITH locked AS MATERIALIZED (
                SELECT e.emission_id
                FROM bifrost_server.workflow_emission_receipt AS e
                WHERE e.service_schema = p_service_schema
                  AND e.relay_state = 0
                  AND (e.relay_claimed_until IS NULL OR e.relay_claimed_until <= clock_timestamp())
                ORDER BY e.recorded_at, e.emission_id
                LIMIT p_limit
                FOR UPDATE SKIP LOCKED
            ),
            timing AS MATERIALIZED (
                SELECT clock_timestamp() AS now
                FROM (SELECT count(*) FROM locked) AS _
            ),
            claimed AS (
                UPDATE bifrost_server.workflow_emission_receipt AS e
                SET relay_owner = p_owner,
                    relay_claimed_until = t.now + p_lease,
                    relay_attempts = e.relay_attempts + 1
                FROM locked AS l
                CROSS JOIN timing AS t
                WHERE e.service_schema = p_service_schema
                  AND e.emission_id = l.emission_id
                  AND e.relay_state = 0
                  AND (e.relay_claimed_until IS NULL OR e.relay_claimed_until <= t.now)
                RETURNING e.emission_id, e.tenant, e.scope, e.generation, e.revision, e.payload::text, e.relay_attempts,
                          e.relay_claimed_until, e.recorded_at
            )
            SELECT c.emission_id, c.tenant, c.scope, c.generation, c.revision, c.payload, c.relay_attempts, c.relay_claimed_until
            FROM claimed AS c
            ORDER BY c.recorded_at, c.emission_id;
        END
        $function$;
        """;

    private const string DeliverSignalsBatchV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.deliver_signals_batch_v1(p_service_schema text, p_ord integer[], p_tenant text[], p_wf_name text[], p_wf_ver integer[], p_scope text[], p_expected_gen bigint[], p_input_id text[], p_input_name text[], p_input_schema text[], p_input_sha text[], p_input_payload text[], p_actor text[], p_adapter_digest text[], p_store boolean[], p_check_generation boolean DEFAULT true, p_wait boolean DEFAULT false, p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint, p_expected_dep text[] DEFAULT NULL::text[], p_expected_digest text[] DEFAULT NULL::text[])
         RETURNS TABLE(o_ord integer, o_code smallint, o_generation bigint, o_revision integer, o_now timestamp with time zone, o_status text, o_node text, o_effect_scope text, o_state text, o_loops text, o_staged text, o_origin text, o_deployment_id text, o_graph_digest text, o_format smallint, o_visit_id uuid, o_visit_deadline timestamp with time zone, o_visit_wake_token uuid, o_visit_opened_at timestamp with time zone, o_program bytea)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
        #variable_conflict use_column
        DECLARE
            it record;
            v_now timestamptz;
            v_g_pos bigint[];
            v_g_gens bigint[];
            v_r_pos bigint[];
            v_at integer;
            v_gen bigint;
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
            v_visit uuid;
            v_deadline timestamptz;
            v_token uuid;
            v_vschema text;
            v_vopened timestamptz;
            v_live boolean;
            v_older boolean;
            v_sig_exists boolean;
            v_sig_schema text;
            v_sig_sha text;
            v_sig_cursor uuid;
            v_sig_consumed boolean;
            v_sig_name text;
            v_sig_seq bigint;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF COALESCE(cardinality(p_ord), 0) = 0 THEN
                RETURN;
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
                        SELECT g.generation
                        FROM bifrost_allocation.generation AS g
                        WHERE g.tenant = k.tenant AND g.scope >= k.gscope AND g.scope <= k.gscope
                        ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
                        LIMIT 1
                        FOR SHARE
                    ) AS gl;
                END IF;

                PERFORM 1
                FROM (
                    SELECT DISTINCT u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver, u.scope COLLATE "C" AS scope
                    FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) AS u(tenant, wf_name, wf_ver, scope)
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT wr.run_id
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = k.tenant AND wr.workflow_name = k.wf_name AND wr.workflow_version = k.wf_ver
                      AND wr.scope >= k.scope AND wr.scope <= k.scope
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE
                ) AS rl;
            END IF;

            IF p_check_generation THEN
                SELECT array_agg(u.pos ORDER BY u.pos), array_agg(gl.generation ORDER BY u.pos)
                INTO v_g_pos, v_g_gens
                FROM (
                    SELECT u0.tenant COLLATE "C" AS tenant,
                           (CASE WHEN p_service_schema = '' THEN 'wf:' || u0.wf_name || '@' || u0.wf_ver::text || ':' || u0.scope ELSE u0.scope END) COLLATE "C" AS gscope,
                           u0.pos
                    FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) WITH ORDINALITY AS u0(tenant, wf_name, wf_ver, scope, pos)
                    ORDER BY 1, 2, 3
                    OFFSET 0
                ) AS u
                CROSS JOIN LATERAL (
                    SELECT g.generation
                    FROM bifrost_allocation.generation AS g
                    WHERE g.tenant = u.tenant AND g.scope >= u.gscope AND g.scope <= u.gscope
                    ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
                    LIMIT 1
                    FOR SHARE SKIP LOCKED
                ) AS gl;
            END IF;

            SELECT array_agg(u.pos ORDER BY u.pos)
            INTO v_r_pos
            FROM (
                SELECT u0.tenant COLLATE "C" AS tenant, u0.wf_name COLLATE "C" AS wf_name, u0.wf_ver, u0.scope COLLATE "C" AS scope, u0.pos
                FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope) WITH ORDINALITY AS u0(tenant, wf_name, wf_ver, scope, pos)
                ORDER BY 1, 2, 3, 4, 5
                OFFSET 0
            ) AS u
            CROSS JOIN LATERAL (
                SELECT wr.run_id
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = u.tenant AND wr.workflow_name = u.wf_name AND wr.workflow_version = u.wf_ver
                  AND wr.scope >= u.scope AND wr.scope <= u.scope
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                LIMIT 1
                FOR NO KEY UPDATE SKIP LOCKED
            ) AS rl;

            PERFORM 1
            FROM bifrost_server.workflow_signal AS s
            WHERE (s.tenant, s.workflow_name, s.workflow_version, s.scope, s.deduplication_id) IN (
                SELECT u.tenant, u.wf_name, u.wf_ver, u.scope, u.input_id
                FROM unnest(p_tenant, p_wf_name, p_wf_ver, p_scope, p_input_id)
                     WITH ORDINALITY AS u(tenant, wf_name, wf_ver, scope, input_id, pos)
                WHERE u.pos = ANY(v_r_pos))
            ORDER BY s.tenant COLLATE "C", s.workflow_name COLLATE "C", s.workflow_version, s.scope COLLATE "C", s.deduplication_id COLLATE "C"
            FOR UPDATE;

            v_now := clock_timestamp();

            FOR it IN
                SELECT u.ord, u.tenant, u.wf_name, u.wf_ver, u.scope, u.expected_gen, u.input_id, u.input_name,
                       u.input_schema, u.input_sha, u.input_payload, u.actor, u.adapter_digest, u.store, u.pos,
                       p_expected_dep[u.pos] AS expected_dep,
                       p_expected_digest[u.pos] AS expected_digest
                FROM unnest(p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_input_id, p_input_name,
                            p_input_schema, p_input_sha, p_input_payload, p_actor, p_adapter_digest, p_store)
                     WITH ORDINALITY AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, input_id, input_name,
                                          input_schema, input_sha, input_payload, actor, adapter_digest, store, pos)
                ORDER BY u.pos
            LOOP
                o_ord := it.ord;
                o_code := 15;
                o_generation := NULL; o_revision := NULL; o_now := v_now;
                o_status := NULL; o_node := NULL; o_effect_scope := NULL; o_state := NULL; o_loops := NULL;
                o_staged := NULL; o_origin := NULL; o_deployment_id := NULL; o_graph_digest := NULL; o_format := NULL;
                o_visit_id := NULL; o_visit_deadline := NULL; o_visit_wake_token := NULL; o_visit_opened_at := NULL; o_program := NULL;
                v_visit := NULL; v_deadline := NULL; v_token := NULL; v_vschema := ''; v_vopened := NULL;

                IF COALESCE(it.input_id, '') = '' OR COALESCE(it.input_name, '') = '' OR it.input_payload IS NULL THEN
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                IF NOT (it.pos = ANY(COALESCE(v_r_pos, ARRAY[]::bigint[]))) THEN
                    o_code := CASE WHEN EXISTS (
                        SELECT 1 FROM bifrost_server.workflow_run AS hr
                        WHERE hr.tenant = it.tenant AND hr.workflow_name = it.wf_name
                          AND hr.workflow_version = it.wf_ver AND hr.scope >= it.scope AND hr.scope <= it.scope
                        ORDER BY hr.tenant COLLATE "C", hr.workflow_name COLLATE "C", hr.workflow_version, hr.scope COLLATE "C"
                        LIMIT 1) THEN 7 ELSE 10 END;

                    IF o_code = 7 THEN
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
                            ELSE
                                o_code := 2;
                            END IF;
                        END IF;
                    END IF;

                    RETURN NEXT;
                    CONTINUE;
                END IF;

                v_gen := NULL;
                IF p_check_generation THEN
                    v_at := array_position(v_g_pos, it.pos);
                    IF v_at IS NULL THEN
                        o_code := 7;
                        RETURN NEXT;
                        CONTINUE;
                    END IF;
                    v_gen := v_g_gens[v_at];
                END IF;

                SELECT wr.run_id, wr.generation, wr.revision, wr.status, wr.current_node, wr.current_effect_scope,
                       wr.staged_dispatch::text, wr.run_origin::text, wr.deployment_id, wr.graph_digest, wr.format
                INTO v_run_id, v_rgen, v_rrev, v_status, v_node, v_escope, v_staged, v_origin, v_dep, v_digest, v_format
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = it.tenant AND wr.workflow_name = it.wf_name AND wr.workflow_version = it.wf_ver
                  AND wr.scope >= it.scope AND wr.scope <= it.scope
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                LIMIT 1;

                o_generation := v_rgen;
                o_revision := v_rrev;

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
                  AND s.scope = it.scope AND s.deduplication_id = it.input_id;
                v_sig_exists := FOUND;

                IF v_sig_exists AND (v_sig_name <> it.input_name
                    OR (v_sig_schema <> '' AND COALESCE(it.input_schema, '') <> '' AND v_sig_schema <> it.input_schema)
                    OR (v_sig_sha <> '' AND COALESCE(it.input_sha, '') <> '' AND v_sig_sha <> it.input_sha)) THEN
                    o_code := 8;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                IF v_sig_exists AND v_sig_consumed THEN
                    o_code := 2;
                    o_visit_id := v_sig_cursor;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                IF v_status IN ('Completed', 'Succeeded', 'Failed', 'Cancelled') THEN
                    o_code := 12;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                IF it.expected_gen IS NOT NULL AND (v_rgen <> it.expected_gen OR (p_check_generation AND v_gen <> it.expected_gen)) THEN
                    o_code := 11;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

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
                o_visit_id := v_visit;
                o_visit_deadline := v_deadline;
                o_visit_wake_token := v_token;
                o_visit_opened_at := v_vopened;

                IF v_live AND NOT v_older AND NOT COALESCE(it.store, false) THEN
                    o_code := 5;
                    o_status := v_status;
                    o_node := v_node;
                    o_effect_scope := v_escope;
                    o_staged := v_staged;
                    o_origin := v_origin;
                    o_deployment_id := v_dep;
                    o_graph_digest := v_digest;
                    o_format := v_format;
                    SELECT cp.state_envelope::text, cp.loop_iterations::text
                    INTO o_state, o_loops
                    FROM bifrost_server.workflow_checkpoint AS cp
                    WHERE cp.run_id = v_run_id
                    ORDER BY cp.revision DESC
                    LIMIT 1;
                    SELECT pp.program INTO o_program
                    FROM bifrost_server.portable_program AS pp
                    WHERE pp.tenant = it.tenant AND pp.graph_digest = v_digest;
                    RETURN NEXT;
                    CONTINUE;
                END IF;

                IF NOT v_sig_exists THEN
                    INSERT INTO bifrost_server.workflow_signal
                        (tenant, workflow_name, workflow_version, scope, deduplication_id, signal_name, payload,
                         awakeable_generation, recorded_at, service_schema, payload_schema, payload_sha256, actor, adapter_digest,
                         history_rev, history_key)
                    VALUES (it.tenant, it.wf_name, it.wf_ver, it.scope, it.input_id, it.input_name, it.input_payload,
                            it.expected_gen, v_now, p_service_schema, COALESCE(it.input_schema, ''), COALESCE(it.input_sha, ''),
                            it.actor, it.adapter_digest, v_rrev, nextval('bifrost_server.workflow_history_key'));
                END IF;

                IF v_status = 'Waiting' THEN
                    PERFORM bifrost_server.sync_wait_queue_v1(v_run_id, it.tenant, it.wf_name, it.wf_ver, it.scope, v_rgen, v_rrev, v_now);
                END IF;

                o_code := CASE WHEN v_sig_exists THEN 2 ELSE 4 END;
                RETURN NEXT;
            END LOOP;
        END;
        $function$;
        """;

    private const string EnqueueCallerTxRunV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.enqueue_caller_tx_run_v1(p_service_schema text, p_pool text, p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_run_id uuid, p_deployment_id text, p_graph_digest text, p_format smallint, p_status text, p_next_node text, p_op_key text, p_effect_scope text, p_state_json text, p_loops_json text, p_staged_json text, p_origin_json text, p_invocation_id uuid, p_prefix_generation_scope boolean DEFAULT true, p_emission_id uuid DEFAULT NULL::uuid, p_emission_end_node text DEFAULT NULL::text, p_emission_schema text DEFAULT NULL::text, p_emission_version integer DEFAULT NULL::integer, p_emission_codec_digest text DEFAULT NULL::text, p_emission_payload_digest text DEFAULT NULL::text, p_emission_receipt_json text DEFAULT NULL::text, p_initial_state_json text DEFAULT NULL::text)
         RETURNS TABLE(o_admitted boolean, o_run_id uuid, o_started_at timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
        #variable_conflict use_column
        DECLARE
            v_now timestamptz;
            v_gen_scope text;
            v_existing_gen bigint;
            v_inserted_run uuid;
        BEGIN
            v_gen_scope := CASE
                WHEN p_prefix_generation_scope THEN ('wf:' || p_wf_name || '@' || p_wf_ver::text || ':' || p_scope) COLLATE "C"
                ELSE p_scope
            END;

            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES (p_tenant, v_gen_scope, 1)
            ON CONFLICT (tenant, scope) DO NOTHING
            RETURNING generation INTO v_existing_gen;

            IF v_existing_gen IS NULL THEN
                SELECT g.generation
                INTO v_existing_gen
                FROM bifrost_allocation.generation AS g
                WHERE g.tenant = p_tenant AND g.scope = v_gen_scope
                FOR SHARE;
            END IF;

            v_now := clock_timestamp();

            IF v_existing_gen IS DISTINCT FROM 1 THEN
                RETURN QUERY SELECT false, NULL::uuid, v_now;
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
                p_deployment_id, p_graph_digest, 1, 1, p_status, NULLIF(p_next_node, ''),
                NULLIF(p_op_key, ''),
                CASE WHEN COALESCE(p_next_node, '') <> '' THEN p_effect_scope END,
                NULLIF(p_staged_json, ''), NULL,
                v_now, v_now, NULL, NULL,
                COALESCE(p_service_schema, ''),
                NULLIF(p_origin_json, ''),
                COALESCE(p_format, 0::smallint))
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
            RETURNING run_id INTO v_inserted_run;

            IF v_inserted_run IS NULL THEN
                RETURN QUERY SELECT false, NULL::uuid, v_now;
                RETURN;
            END IF;

            INSERT INTO bifrost_server.workflow_checkpoint (
                run_id, revision, generation, node_key, effect_scope,
                state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES
                (
                    v_inserted_run, 0, 1, NULL, NULL,
                    COALESCE(NULLIF(p_initial_state_json, ''), p_state_json),
                    COALESCE(NULLIF(p_loops_json, ''), '{}'),
                    NULL, v_now
                ),
                (
                    v_inserted_run, 1, 1, NULLIF(p_next_node, ''),
                    CASE WHEN COALESCE(p_next_node, '') <> '' THEN p_effect_scope END,
                    p_state_json,
                    COALESCE(NULLIF(p_loops_json, ''), '{}'),
                    NULLIF(p_staged_json, ''),
                    v_now
                );

            IF p_status = 'Running' AND COALESCE(p_next_node, '') <> '' THEN
                INSERT INTO bifrost_server.workflow_queue (
                    pool, tenant, workflow_name, workflow_version, scope,
                    invocation_id, queued_at, not_before, queue_kind)
                VALUES (
                    p_pool, p_tenant, p_wf_name, p_wf_ver, p_scope,
                    p_invocation_id, v_now, NULL::timestamptz, 0::smallint)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING;
            END IF;

            IF p_emission_id IS NOT NULL THEN
                INSERT INTO bifrost_server.workflow_emission_receipt (
                    service_schema, emission_id, tenant, scope, generation,
                    workflow_name, workflow_version, end_node, revision,
                    message_schema, message_version, codec_digest, payload_digest,
                    payload, recorded_at, relay_state)
                VALUES (
                    COALESCE(p_service_schema, ''), p_emission_id, p_tenant, p_scope, 1,
                    p_wf_name, p_wf_ver, COALESCE(p_emission_end_node, ''), 1,
                    COALESCE(p_emission_schema, ''), COALESCE(p_emission_version, 1),
                    COALESCE(p_emission_codec_digest, ''), COALESCE(p_emission_payload_digest, ''),
                    p_emission_receipt_json::jsonb, v_now, 0)
                ON CONFLICT (service_schema, emission_id) DO NOTHING;
            END IF;

            RETURN QUERY SELECT true, v_inserted_run, v_now;
        END;
        $function$;
        """;

    private const string FinishCarriersV2 = """
        CREATE OR REPLACE FUNCTION bifrost_server.finish_carriers_v2(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[], p_side_ord integer[] DEFAULT NULL::integer[], p_side_kind smallint[] DEFAULT NULL::smallint[], p_side_uuid1 uuid[] DEFAULT NULL::uuid[], p_side_uuid2 uuid[] DEFAULT NULL::uuid[], p_side_uuid3 uuid[] DEFAULT NULL::uuid[], p_side_int integer[] DEFAULT NULL::integer[], p_side_big bigint[] DEFAULT NULL::bigint[], p_side_text1 text[] DEFAULT NULL::text[], p_side_text2 text[] DEFAULT NULL::text[], p_side_text3 text[] DEFAULT NULL::text[], p_side_text4 text[] DEFAULT NULL::text[], p_side_text5 text[] DEFAULT NULL::text[], p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS TABLE(o_ord integer)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
         SET "bifrost.kernel_counts" TO 'on'
        AS $function$
        #variable_conflict use_column
        DECLARE
            v_fin_ords integer[];
            v_fin_pools text[];
            v_fin_tenants text[];
            v_fin_run_ids uuid[];
            v_fin_at timestamptz;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF cardinality($1) > 0 THEN
                WITH input AS MATERIALIZED (
                    SELECT ord,
                           tenant COLLATE "C" AS tenant,
                           wf_name COLLATE "C" AS wf_name,
                           wf_ver,
                           scope COLLATE "C" AS scope,
                           expected_gen, expected_rev,
                           carrier_work_id, prev_lease_id, prev_result_ref,
                           status, state_json, loops_json
                    FROM unnest(
                        $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[],
                        $8::uuid[], $9::uuid[], $10::text[],
                        $11::text[], $12::text[], $13::text[])
                        AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev,
                             carrier_work_id, prev_lease_id, prev_result_ref,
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
                          AND wr0.status IN ('Running', 'Waiting')
                        ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                        LIMIT 1
                        FOR NO KEY UPDATE
                    ) AS t
                ),
                locked_intents AS MATERIALIZED (
                    SELECT inp.ord
                    FROM (
                        SELECT i0.ord, i0.tenant, i0.carrier_work_id, i0.wf_name, i0.wf_ver, i0.scope
                        FROM input AS i0
                        JOIN locked_runs AS lr0 ON lr0.ord = i0.ord
                        ORDER BY i0.tenant COLLATE "C", i0.wf_name COLLATE "C", i0.wf_ver, i0.scope COLLATE "C"
                        OFFSET 0
                    ) AS inp
                    CROSS JOIN LATERAL (
                        SELECT 1
                        FROM bifrost_allocation.intent AS ai
                        WHERE ai.tenant = inp.tenant
                          AND ai.work_id = inp.carrier_work_id
                          AND ai.outcome_kind IS NULL
                        FOR NO KEY UPDATE
                    ) AS held
                ),
                timing AS MATERIALIZED (
                    SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                    FROM (SELECT (SELECT count(*) FROM locked_runs) + (SELECT count(*) FROM locked_intents) AS held) AS locks
                ),
                completed_intent AS MATERIALIZED (
                    UPDATE bifrost_allocation.intent AS i
                    SET external_recheck_at = NULL,
                        outcome_kind = 1,
                        revision = i.revision + 1,
                        lease_id = NULL,
                        lease_expires_at = NULL,
                        completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN t.now ELSE i.completed_at END,
                        result_reference = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN NULLIF(inp.prev_result_ref, '') ELSE i.result_reference END,
                        outcome_reason = NULL
                    FROM input AS inp
                    JOIN locked_runs AS lr ON lr.ord = inp.ord
                    CROSS JOIN timing AS t
                    WHERE i.tenant = inp.tenant
                      AND i.work_id = inp.carrier_work_id
                      AND i.outcome_kind IS NULL
                      AND i.lease_id = inp.prev_lease_id
                      AND i.lease_expires_at > t.now
                      AND (
                          SELECT g.generation
                          FROM bifrost_allocation.generation AS g
                          WHERE g.tenant = i.tenant
                            AND g.scope = i.scope) = inp.expected_gen
                    RETURNING inp.ord, i.tenant, i.work_id, i.revision, inp.prev_lease_id AS lid, inp.prev_result_ref AS res, i.fast_claim, i.fast_lease_id,
                              i.pool,
                              (i.work_id IS NOT NULL AND i.dispatch_shard IS NULL AND i.fast_claim AND i.fairness_key IS NULL) AS counted
                ),
                fallback_outcomes AS (
                    INSERT INTO bifrost_allocation.outcome
                        (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                    SELECT ci.tenant, ci.work_id, ci.revision, 1, NULLIF(ci.res, ''), NULL, ci.lid, t.now
                    FROM completed_intent AS ci
                    CROSS JOIN timing AS t
                    WHERE NOT (ci.fast_claim AND ci.fast_lease_id IS NOT NULL AND ci.revision = 1)
                ),
                updated_runs AS MATERIALIZED (
                    UPDATE bifrost_server.workflow_run AS wr
                    SET revision = inp.expected_rev + 1,
                        status = inp.status,
                        current_node = NULL,
                        current_effect_scope = NULL,
                        staged_dispatch = NULL,
                        active_work_id = NULL,
                        attempt = 0,
                        updated_at = t.now
                    FROM input AS inp
                    JOIN completed_intent AS ci ON ci.ord = inp.ord
                    JOIN locked_runs AS lr ON lr.ord = inp.ord
                    CROSS JOIN timing AS t
                    WHERE wr.ctid = lr.tid
                      AND wr.generation = inp.expected_gen
                      AND wr.revision = inp.expected_rev
                      AND wr.status IN ('Running', 'Waiting')
                    RETURNING inp.ord, wr.run_id, t.now AS finished_at
                ),
                finish_checkpoints AS (
                    INSERT INTO bifrost_server.workflow_checkpoint
                        (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                    SELECT ur.run_id, inp.expected_rev + 1, inp.expected_gen, NULL, NULL,
                           inp.state_json,
                           COALESCE(NULLIF(inp.loops_json, ''), '{}'),
                           NULL, t.now
                    FROM input AS inp
                    JOIN updated_runs AS ur ON ur.ord = inp.ord
                    CROSS JOIN timing AS t
                )
                SELECT array_agg(ur.ord) FILTER (WHERE ur.ord IS NOT NULL),
                       array_agg(ur.run_id) FILTER (WHERE ur.ord IS NOT NULL),
                       min(ur.finished_at),
                       array_agg(ci.pool) FILTER (WHERE ci.counted AND ur.ord IS NOT NULL),
                       array_agg(ci.tenant) FILTER (WHERE ci.counted AND ur.ord IS NOT NULL)
                INTO v_fin_ords, v_fin_run_ids, v_fin_at, v_fin_pools, v_fin_tenants
                FROM completed_intent AS ci
                LEFT JOIN updated_runs AS ur ON ur.ord = ci.ord;

                IF p_side_ord IS NOT NULL AND v_fin_ords IS NOT NULL THEN
                    PERFORM bifrost_server.kernel_side_records_v1(
                        v_fin_at, v_fin_ords, v_fin_run_ids, $1, $2, $3, $4, $5, $6, $7,
                        p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                    p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
                END IF;

                IF v_fin_pools IS NOT NULL THEN
                    PERFORM bifrost_server.lower_pool_counts_v1(v_fin_pools, v_fin_tenants);
                END IF;
            END IF;

            RETURN QUERY
            SELECT f.ord
            FROM unnest(v_fin_ords) AS f(ord);
        END
        $function$;
        """;

    private const string HandOffCrossPoolV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.hand_off_cross_pool_v1(p_ord integer[], p_tenant text[], p_wf_name text[], p_wf_ver integer[], p_scope text[], p_expected_gen bigint[], p_expected_rev integer[], p_work_id uuid[], p_prev_lease_id uuid[], p_next_node text[], p_state text[], p_loops text[], p_next_effect_scope text[], p_staged text[], p_source_pool text[], p_target_pool text[], p_reserved boolean[], p_next_work_id uuid[], p_next_lease_id uuid[], p_next_invocation_id uuid[], p_workflow_capacity integer[], p_tenant_capacity integer[], p_pool_limit integer[], p_tenant_limit integer[], p_lease interval, p_check_generation boolean DEFAULT true, p_wait boolean DEFAULT false, p_side_ord integer[] DEFAULT NULL::integer[], p_side_kind smallint[] DEFAULT NULL::smallint[], p_side_uuid1 uuid[] DEFAULT NULL::uuid[], p_side_uuid2 uuid[] DEFAULT NULL::uuid[], p_side_uuid3 uuid[] DEFAULT NULL::uuid[], p_side_int integer[] DEFAULT NULL::integer[], p_side_big bigint[] DEFAULT NULL::bigint[], p_side_text1 text[] DEFAULT NULL::text[], p_side_text2 text[] DEFAULT NULL::text[], p_side_text3 text[] DEFAULT NULL::text[], p_side_text4 text[] DEFAULT NULL::text[], p_side_text5 text[] DEFAULT NULL::text[], p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint, p_source_carrier boolean[] DEFAULT NULL::boolean[], p_carrier jsonb[] DEFAULT NULL::jsonb[])
         RETURNS TABLE(o_ord integer, o_code smallint, o_admitted boolean, o_committed_at timestamp with time zone, o_lease_expires_at timestamp with time zone, o_carried boolean)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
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
                    staged_dispatch = NULLIF(it.staged, ''),
                    active_work_id = CASE WHEN v_admit THEN it.next_work_id END,
                    lease_id = CASE WHEN v_admit THEN it.next_lease_id END,
                    lease_expires_at = v_next_expires,
                    attempt = 0,
                    updated_at = v_now
                WHERE wr.ctid = v_tid;

                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                VALUES (v_run_id, it.expected_rev + 1, it.expected_gen, it.next_node, it.next_effect_scope, it.state,
                        COALESCE(NULLIF(it.loops, ''), '{}'),
                        NULLIF(it.staged, ''), v_now);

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
        $function$;
        """;

    private const string HandOffLeaseCompactV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.hand_off_lease_compact_v1(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[], text[], uuid[], interval, boolean DEFAULT false, p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS TABLE(o_all_applied boolean, o_rotated_at timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
        #variable_conflict use_column
        DECLARE
            v_expected integer := COALESCE(cardinality($1), 0);
            v_eligible integer := 0;
            v_now timestamptz;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF v_expected = 0 THEN
                RETURN QUERY SELECT true, clock_timestamp();
                RETURN;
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
                           staged_json AS staged, next_lease_id
                    FROM unnest(
                        $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[],
                        $8::uuid[], $9::uuid[],
                        $10::text[], $11::text[], $12::text[], $13::text[], $14::text[],
                        $15::uuid[])
                        AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, work_id, prev_lease_id,
                             next_node, state_json, loops_json, next_effect_scope, staged_json, next_lease_id)
                ),
                locked_runs AS MATERIALIZED (
                    SELECT inp.ord, t.tid, t.lease_expires_at
                    FROM (
                        SELECT *
                        FROM input
                        ORDER BY tenant COLLATE "C", wf_name COLLATE "C", wf_ver, scope COLLATE "C"
                        OFFSET 0
                    ) AS inp
                    CROSS JOIN LATERAL (
                        SELECT wr0.ctid AS tid, wr0.lease_expires_at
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
                gate AS MATERIALIZED (
                    SELECT t.now,
                           (SELECT count(*)::integer FROM locked_runs AS lr WHERE lr.lease_expires_at > t.now) AS eligible_count
                    FROM timing AS t
                ),
                updated_runs AS MATERIALIZED (
                    UPDATE bifrost_server.workflow_run AS wr
                    SET revision = inp.expected_rev + 1,
                        current_node = inp.next_node,
                        current_effect_scope = inp.next_effect_scope,
                        staged_dispatch = inp.staged,
                        lease_id = inp.next_lease_id,
                        lease_expires_at = g.now + $16::interval,
                        attempt = 0,
                        updated_at = g.now
                    FROM input AS inp
                    JOIN locked_runs AS lr ON lr.ord = inp.ord
                    CROSS JOIN gate AS g
                    WHERE g.eligible_count = v_expected
                      AND wr.ctid = lr.tid
                    RETURNING inp.ord, wr.run_id, g.now AS rotated_at
                ),
                handoff_checkpoints AS (
                    INSERT INTO bifrost_server.workflow_checkpoint
                        (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                    SELECT ur.run_id, inp.expected_rev + 1, inp.expected_gen, inp.next_node,
                           inp.next_effect_scope,
                           inp.state_json,
                           COALESCE(NULLIF(inp.loops_json, ''), '{}'),
                           inp.staged, ur.rotated_at
                    FROM input AS inp
                    JOIN updated_runs AS ur ON ur.ord = inp.ord
                )
                SELECT g.eligible_count, g.now
                INTO v_eligible, v_now
                FROM gate AS g;
            ELSE
                WITH input AS MATERIALIZED (
                    SELECT ord,
                           tenant COLLATE "C" AS tenant,
                           wf_name COLLATE "C" AS wf_name,
                           wf_ver,
                           scope COLLATE "C" AS scope,
                           expected_gen, expected_rev, work_id, prev_lease_id,
                           next_node, state_json, loops_json, next_effect_scope,
                           staged_json AS staged, next_lease_id
                    FROM unnest(
                        $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[],
                        $8::uuid[], $9::uuid[],
                        $10::text[], $11::text[], $12::text[], $13::text[], $14::text[],
                        $15::uuid[])
                        AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, work_id, prev_lease_id,
                             next_node, state_json, loops_json, next_effect_scope, staged_json, next_lease_id)
                ),
                locked_runs AS MATERIALIZED (
                    SELECT inp.ord, t.tid, t.lease_expires_at
                    FROM (
                        SELECT *
                        FROM input
                        ORDER BY tenant COLLATE "C", wf_name COLLATE "C", wf_ver, scope COLLATE "C"
                        OFFSET 0
                    ) AS inp
                    CROSS JOIN LATERAL (
                        SELECT wr0.ctid AS tid, wr0.lease_expires_at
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
                gate AS MATERIALIZED (
                    SELECT t.now,
                           (SELECT count(*)::integer FROM locked_runs AS lr WHERE lr.lease_expires_at > t.now) AS eligible_count
                    FROM timing AS t
                ),
                updated_runs AS MATERIALIZED (
                    UPDATE bifrost_server.workflow_run AS wr
                    SET revision = inp.expected_rev + 1,
                        current_node = inp.next_node,
                        current_effect_scope = inp.next_effect_scope,
                        staged_dispatch = inp.staged,
                        lease_id = inp.next_lease_id,
                        lease_expires_at = g.now + $16::interval,
                        attempt = 0,
                        updated_at = g.now
                    FROM input AS inp
                    JOIN locked_runs AS lr ON lr.ord = inp.ord
                    CROSS JOIN gate AS g
                    WHERE g.eligible_count = v_expected
                      AND wr.ctid = lr.tid
                    RETURNING inp.ord, wr.run_id, g.now AS rotated_at
                ),
                handoff_checkpoints AS (
                    INSERT INTO bifrost_server.workflow_checkpoint
                        (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                    SELECT ur.run_id, inp.expected_rev + 1, inp.expected_gen, inp.next_node,
                           inp.next_effect_scope,
                           inp.state_json,
                           COALESCE(NULLIF(inp.loops_json, ''), '{}'),
                           inp.staged, ur.rotated_at
                    FROM input AS inp
                    JOIN updated_runs AS ur ON ur.ord = inp.ord
                )
                SELECT g.eligible_count, g.now
                INTO v_eligible, v_now
                FROM gate AS g;
            END IF;

            IF v_eligible = v_expected THEN
                RETURN QUERY SELECT true, v_now;
            ELSE
                RETURN QUERY SELECT false, NULL::timestamptz;
            END IF;
        END
        $function$;
        """;

    private const string HandOffLeaseV2 = """
        CREATE OR REPLACE FUNCTION bifrost_server.hand_off_lease_v2(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[], text[], uuid[], interval, boolean DEFAULT false, p_wait boolean DEFAULT false, p_side_ord integer[] DEFAULT NULL::integer[], p_side_kind smallint[] DEFAULT NULL::smallint[], p_side_uuid1 uuid[] DEFAULT NULL::uuid[], p_side_uuid2 uuid[] DEFAULT NULL::uuid[], p_side_uuid3 uuid[] DEFAULT NULL::uuid[], p_side_int integer[] DEFAULT NULL::integer[], p_side_big bigint[] DEFAULT NULL::bigint[], p_side_text1 text[] DEFAULT NULL::text[], p_side_text2 text[] DEFAULT NULL::text[], p_side_text3 text[] DEFAULT NULL::text[], p_side_text4 text[] DEFAULT NULL::text[], p_side_text5 text[] DEFAULT NULL::text[], p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS TABLE(o_ord integer, o_code smallint, o_rotated_at timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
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
                           staged_json AS staged, next_lease_id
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
                           inp.state_json,
                           COALESCE(NULLIF(inp.loops_json, ''), '{}'),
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
                           staged_json AS staged, next_lease_id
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
                           inp.state_json,
                           COALESCE(NULLIF(inp.loops_json, ''), '{}'),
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
        $function$;
        """;

    private const string HandOffV2 = """
        CREATE OR REPLACE FUNCTION bifrost_server.hand_off_v2(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[], text[], uuid[], timestamp with time zone[], interval, p_side_ord integer[] DEFAULT NULL::integer[], p_side_kind smallint[] DEFAULT NULL::smallint[], p_side_uuid1 uuid[] DEFAULT NULL::uuid[], p_side_uuid2 uuid[] DEFAULT NULL::uuid[], p_side_uuid3 uuid[] DEFAULT NULL::uuid[], p_side_int integer[] DEFAULT NULL::integer[], p_side_big bigint[] DEFAULT NULL::bigint[], p_side_text1 text[] DEFAULT NULL::text[], p_side_text2 text[] DEFAULT NULL::text[], p_side_text3 text[] DEFAULT NULL::text[], p_side_text4 text[] DEFAULT NULL::text[], p_side_text5 text[] DEFAULT NULL::text[], p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS TABLE(o_ord integer, o_rotated_at timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
         SET "bifrost.kernel_counts" TO 'on'
        AS $function$
        #variable_conflict use_column
        DECLARE
            v_ords integer[];
            v_run_ids uuid[];
            v_times timestamptz[];
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            WITH input AS MATERIALIZED (
                SELECT ord,
                       tenant COLLATE "C" AS tenant,
                       wf_name COLLATE "C" AS wf_name,
                       wf_ver,
                       scope COLLATE "C" AS scope,
                       expected_gen, expected_rev,
                       carrier_work_id, prev_lease_id,
                       next_node, state_json, loops_json, next_effect_scope, staged_json AS staged,
                       next_lease_id, next_deadline
                FROM unnest(
                    $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[],
                    $8::uuid[], $9::uuid[],
                    $10::text[], $11::text[], $12::text[], $13::text[], $14::text[],
                    $15::uuid[], $16::timestamptz[])
                    AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev,
                         carrier_work_id, prev_lease_id,
                         next_node, state_json, loops_json, next_effect_scope, staged_json,
                         next_lease_id, next_deadline)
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
                      AND wr0.status IN ('Running', 'Waiting')
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE
                ) AS t
            ),
            locked_intents AS MATERIALIZED (
                SELECT inp.ord
                FROM (
                    SELECT i0.ord, i0.tenant, i0.carrier_work_id, i0.wf_name, i0.wf_ver, i0.scope
                    FROM input AS i0
                    JOIN locked_runs AS lr0 ON lr0.ord = i0.ord
                    ORDER BY i0.tenant COLLATE "C", i0.wf_name COLLATE "C", i0.wf_ver, i0.scope COLLATE "C"
                    OFFSET 0
                ) AS inp
                CROSS JOIN LATERAL (
                    SELECT 1
                    FROM bifrost_allocation.intent AS ai
                    WHERE ai.tenant = inp.tenant
                      AND ai.work_id = inp.carrier_work_id
                      AND ai.outcome_kind IS NULL
                    FOR NO KEY UPDATE
                ) AS held
            ),
            timing AS MATERIALIZED (
                SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                FROM (SELECT (SELECT count(*) FROM locked_runs) + (SELECT count(*) FROM locked_intents) AS held) AS locks
            ),
            rotated_intent AS MATERIALIZED (
                UPDATE bifrost_allocation.intent AS i
                SET lease_id = inp.next_lease_id,
                    fast_lease_id = CASE WHEN i.fast_claim AND i.fast_lease_id IS NOT NULL THEN inp.next_lease_id ELSE i.fast_lease_id END,
                    lease_expires_at = t.now + $17::interval,
                    deadline = COALESCE(inp.next_deadline, t.now + interval '1 hour'),
                    external_recheck_at = NULL,
                    first_grant_after = NULL
                FROM input AS inp
                JOIN locked_runs AS lr ON lr.ord = inp.ord
                CROSS JOIN timing AS t
                WHERE i.tenant = inp.tenant
                  AND i.work_id = inp.carrier_work_id
                  AND i.outcome_kind IS NULL
                  AND i.lease_id = inp.prev_lease_id
                  AND i.lease_expires_at > t.now
                  AND (
                      SELECT g.generation
                      FROM bifrost_allocation.generation AS g
                      WHERE g.tenant = i.tenant
                        AND g.scope = i.scope) = inp.expected_gen
                RETURNING inp.ord, t.now AS rotated_at
            ),
            updated_runs AS MATERIALIZED (
                UPDATE bifrost_server.workflow_run AS wr
                SET revision = inp.expected_rev + 1,
                    status = 'Running',
                    current_node = inp.next_node,
                    current_effect_scope = inp.next_effect_scope,
                    staged_dispatch = inp.staged,
                    active_work_id = inp.carrier_work_id,
                    attempt = 0,
                    updated_at = t.now
                FROM input AS inp
                JOIN rotated_intent AS ri ON ri.ord = inp.ord
                JOIN locked_runs AS lr ON lr.ord = inp.ord
                CROSS JOIN timing AS t
                WHERE wr.ctid = lr.tid
                  AND wr.generation = inp.expected_gen
                  AND wr.revision = inp.expected_rev
                  AND wr.status IN ('Running', 'Waiting')
                RETURNING inp.ord, wr.run_id
            ),
            handoff_checkpoints AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT ur.run_id, inp.expected_rev + 1, inp.expected_gen, inp.next_node,
                       inp.next_effect_scope,
                       inp.state_json,
                       COALESCE(NULLIF(inp.loops_json, ''), '{}'),
                       inp.staged, t.now
                FROM input AS inp
                JOIN updated_runs AS ur ON ur.ord = inp.ord
                CROSS JOIN timing AS t
            )
            SELECT array_agg(ur.ord), array_agg(ur.run_id), array_agg(ri.rotated_at)
            INTO v_ords, v_run_ids, v_times
            FROM updated_runs AS ur
            JOIN rotated_intent AS ri ON ri.ord = ur.ord;

            IF p_side_ord IS NOT NULL AND v_ords IS NOT NULL THEN
                PERFORM bifrost_server.kernel_side_records_v1(
                    v_times[1], v_ords, v_run_ids, $1, $2, $3, $4, $5, $6, $7,
                    p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                    p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
            END IF;

            RETURN QUERY
            SELECT r.ord, r.rotated_at
            FROM unnest(v_ords, v_times) AS r(ord, rotated_at)
            ORDER BY r.ord;
        END
        $function$;
        """;

    private const string ParkCarrierV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.park_carrier_v1(p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_generation bigint, p_revision integer, p_carrier_work_id uuid, p_lease_id uuid, p_delay interval, p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS TABLE(o_code integer, o_parked_at timestamp with time zone, o_due_at timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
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
              AND wr.generation = p_generation AND wr.revision = p_revision AND coalesce(wr.status, '') = 'Running' AND wr.lease_id IS NULL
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
        $function$;
        """;

    private const string ParkTimedWaitV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.park_timed_wait_v1(integer[], text[], smallint[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], uuid[], timestamp with time zone[], text[], text[], text[], text[], text[], boolean DEFAULT false, p_delays interval[] DEFAULT NULL::interval[], p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS TABLE(o_ord integer, o_parked_at timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
         SET "bifrost.kernel_counts" TO 'on'
        AS $function$
        #variable_conflict use_column
        DECLARE
            v_ords integer[];
            v_parked timestamptz[];
            v_freed_pools text[];
            v_freed_tenants text[];
        BEGIN
            IF cardinality($1) = 0 THEN
                RETURN;
            END IF;

            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            WITH input AS MATERIALIZED (
                SELECT ord,
                       pool COLLATE "C" AS pool,
                       q_kind,
                       tenant COLLATE "C" AS tenant,
                       wf_name COLLATE "C" AS wf_name,
                       wf_ver,
                       scope COLLATE "C" AS scope,
                       expected_gen,
                       expected_rev,
                       work_id,
                       prev_lease_id,
                       invocation_id,
                       wake_at,
                       next_node,
                       next_effect_scope,
                       state_json,
                       loops_json,
                       staged_json,
                       delay
                FROM unnest(
                    $1::int[],
                    $2::text[],
                    $3::smallint[],
                    $4::text[],
                    $5::text[],
                    $6::int[],
                    $7::text[],
                    $8::bigint[],
                    $9::int[],
                    $10::uuid[],
                    $11::uuid[],
                    $12::uuid[],
                    $13::timestamptz[],
                    $14::text[],
                    $15::text[],
                    $16::text[],
                    $17::text[],
                    $18::text[],
                    COALESCE(p_delays, array_fill(NULL::interval, ARRAY[cardinality($1)])))
                    AS u(ord, pool, q_kind, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev,
                         work_id, prev_lease_id, invocation_id, wake_at, next_node, next_effect_scope,
                         state_json, loops_json, staged_json, delay)
            ),
            locked_runs AS MATERIALIZED (
                SELECT inp.ord, t.tid, t.has_kernel_lease, t.kernel_lease_expires_at
                FROM (
                    SELECT *
                    FROM input
                    ORDER BY tenant COLLATE "C", wf_name COLLATE "C", wf_ver, scope COLLATE "C"
                    OFFSET 0
                ) AS inp
                CROSS JOIN LATERAL (
                    SELECT wr0.ctid AS tid,
                           (wr0.lease_id IS NOT NULL) AS has_kernel_lease,
                           wr0.lease_expires_at AS kernel_lease_expires_at
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = inp.tenant
                      AND wr0.workflow_name = inp.wf_name
                      AND wr0.workflow_version = inp.wf_ver
                      AND wr0.scope >= inp.scope
                      AND wr0.scope <= inp.scope
                      AND wr0.generation = inp.expected_gen
                      AND wr0.revision = inp.expected_rev
                      AND (
                          (inp.q_kind = 1
                           AND wr0.status = 'Running'
                           AND wr0.active_work_id = inp.work_id
                           AND wr0.lease_id = inp.prev_lease_id)
                          OR
                          (inp.q_kind = 2
                           AND (
                               (inp.prev_lease_id IS NOT NULL
                                AND wr0.status = 'Running'
                                AND (
                                    (wr0.active_work_id = inp.work_id
                                     AND wr0.lease_id = inp.prev_lease_id)
                                    OR
                                    (wr0.lease_id IS NULL
                                     AND EXISTS (
                                         SELECT 1
                                         FROM bifrost_allocation.intent AS ai
                                         WHERE ai.tenant = inp.tenant
                                           AND ai.work_id = inp.work_id
                                           AND ai.lease_id = inp.prev_lease_id
                                           AND ai.outcome_kind IS NULL))))
                               OR
                               (inp.prev_lease_id IS NULL
                                AND wr0.status IN ('Running', 'Waiting')
                                AND wr0.lease_id IS NULL))))
                      AND (NOT $19 OR EXISTS (
                          SELECT 1
                          FROM bifrost_allocation.generation AS g
                          WHERE g.tenant = wr0.tenant
                            AND g.scope = CASE WHEN wr0.service_schema = '' THEN ('wf:' || wr0.workflow_name || '@' || wr0.workflow_version::text || ':' || wr0.scope) COLLATE "C" ELSE wr0.scope END
                            AND g.generation = inp.expected_gen))
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE
                ) AS t
            ),
            locked_carriers AS MATERIALIZED (
                SELECT inp.ord, c.lease_expires_at
                FROM (
                    SELECT i0.ord, i0.tenant, i0.work_id, i0.prev_lease_id
                    FROM input AS i0
                    JOIN locked_runs AS lr0 ON lr0.ord = i0.ord
                    WHERE i0.q_kind = 2
                      AND i0.prev_lease_id IS NOT NULL
                      AND NOT lr0.has_kernel_lease
                    ORDER BY i0.tenant COLLATE "C", i0.work_id
                    OFFSET 0
                ) AS inp
                CROSS JOIN LATERAL (
                    SELECT ai.lease_expires_at
                    FROM bifrost_allocation.intent AS ai
                    WHERE ai.tenant = inp.tenant
                      AND ai.work_id = inp.work_id
                      AND ai.lease_id = inp.prev_lease_id
                      AND ai.outcome_kind IS NULL
                    FOR NO KEY UPDATE
                ) AS c
            ),
            timing AS MATERIALIZED (
                SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                FROM (SELECT (SELECT count(*) FROM locked_runs) + (SELECT count(*) FROM locked_carriers) AS held) AS locks
            ),
            completed_carriers AS MATERIALIZED (
                UPDATE bifrost_allocation.intent AS i
                SET external_recheck_at = NULL,
                    outcome_kind = 1,
                    revision = i.revision + 1,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN t.now ELSE i.completed_at END,
                    outcome_reason = NULL
                FROM input AS inp
                JOIN locked_runs AS lr ON lr.ord = inp.ord
                JOIN locked_carriers AS lc ON lc.ord = inp.ord
                CROSS JOIN timing AS t
                WHERE inp.q_kind = 2
                  AND inp.prev_lease_id IS NOT NULL
                  AND NOT lr.has_kernel_lease
                  AND lc.lease_expires_at > t.now
                  AND i.tenant = inp.tenant
                  AND i.work_id = inp.work_id
                  AND i.outcome_kind IS NULL
                  AND i.lease_id = inp.prev_lease_id
                  AND i.lease_expires_at > t.now
                RETURNING inp.ord, i.tenant, i.work_id, i.revision, inp.prev_lease_id AS lid, i.fast_claim, i.fast_lease_id,
                          i.pool,
                          (i.work_id IS NOT NULL AND i.dispatch_shard IS NULL AND i.fast_claim AND i.fairness_key IS NULL) AS counted
            ),
            carrier_outcomes AS (
                INSERT INTO bifrost_allocation.outcome
                    (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                SELECT cc.tenant, cc.work_id, cc.revision, 1, NULL, NULL, cc.lid, t.now
                FROM completed_carriers AS cc
                CROSS JOIN timing AS t
                WHERE NOT (cc.fast_claim AND cc.fast_lease_id IS NOT NULL AND cc.revision = 1)
            ),
            updated_runs AS MATERIALIZED (
                UPDATE bifrost_server.workflow_run AS wr
                SET revision = CASE WHEN inp.q_kind = 2 THEN inp.expected_rev + 1 ELSE wr.revision END,
                    status = 'Waiting',
                    current_node = CASE WHEN inp.q_kind = 2 THEN NULLIF(inp.next_node, '') ELSE wr.current_node END,
                    current_effect_scope = CASE WHEN inp.q_kind = 2 THEN NULLIF(inp.next_effect_scope, '') ELSE wr.current_effect_scope END,
                    staged_dispatch = CASE WHEN inp.q_kind = 2 THEN NULLIF(inp.staged_json, '') ELSE wr.staged_dispatch END,
                    active_work_id = CASE WHEN inp.q_kind = 2 THEN NULL ELSE wr.active_work_id END,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    attempt = CASE WHEN inp.q_kind = 1 THEN wr.attempt + 1 ELSE 0 END,
                    updated_at = t.now
                FROM input AS inp
                JOIN locked_runs AS lr ON lr.ord = inp.ord
                LEFT JOIN completed_carriers AS cc ON cc.ord = inp.ord
                CROSS JOIN timing AS t
                WHERE wr.ctid = lr.tid
                  AND ((lr.has_kernel_lease AND lr.kernel_lease_expires_at > t.now)
                       OR inp.prev_lease_id IS NULL
                       OR cc.ord IS NOT NULL)
                RETURNING inp.ord, inp.q_kind, wr.tenant, inp.work_id, wr.run_id, t.now AS parked_at
            ),
            sleep_checkpoints AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT ur.run_id,
                       inp.expected_rev + 1,
                       inp.expected_gen,
                       NULLIF(inp.next_node, ''),
                       NULLIF(inp.next_effect_scope, ''),
                       inp.state_json,
                       COALESCE(NULLIF(inp.loops_json, ''), '{}'),
                       NULLIF(inp.staged_json, ''),
                       ur.parked_at
                FROM input AS inp
                JOIN updated_runs AS ur ON ur.ord = inp.ord
                WHERE inp.q_kind = 2
            ),
            slot_tids AS MATERIALIZED (
                SELECT ur.ord, st.tid, st.pool, st.tenant, ur.work_id, st.taken_at
                FROM updated_runs AS ur
                CROSS JOIN LATERAL (
                    SELECT s.ctid AS tid, s.pool, s.tenant, s.taken_at
                    FROM bifrost_server.workflow_slot AS s
                    WHERE ur.work_id IS NOT NULL
                      AND s.tenant = ur.tenant
                      AND s.work_id = ur.work_id
                    OFFSET 0
                ) AS st
            ),
            freed_slots AS (
                DELETE FROM bifrost_server.workflow_slot AS s
                USING slot_tids AS st
                WHERE s.ctid = st.tid
                  AND s.tenant = st.tenant
                  AND s.work_id = st.work_id
                RETURNING st.ord, st.pool, st.tenant
            ),
            upserted_queue AS (
                INSERT INTO bifrost_server.workflow_queue
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                SELECT inp.pool,
                       inp.tenant,
                       inp.wf_name,
                       inp.wf_ver,
                       inp.scope,
                       inp.invocation_id,
                       CASE WHEN inp.q_kind = 1 THEN COALESCE(st.taken_at, ur.parked_at) ELSE ur.parked_at END,
                       COALESCE(ur.parked_at + inp.delay, inp.wake_at),
                       inp.q_kind
                FROM input AS inp
                JOIN updated_runs AS ur ON ur.ord = inp.ord
                LEFT JOIN slot_tids AS st ON st.ord = inp.ord
                ORDER BY inp.ord
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = CASE WHEN EXCLUDED.queue_kind = 1 THEN EXCLUDED.queued_at ELSE EXCLUDED.queued_at END,
                    not_before = EXCLUDED.not_before,
                    queue_kind = EXCLUDED.queue_kind
            ),
            freed_all AS (
                SELECT fs.pool, fs.tenant FROM freed_slots AS fs
                UNION ALL
                SELECT cc.pool, cc.tenant
                FROM completed_carriers AS cc
                JOIN updated_runs AS ur ON ur.ord = cc.ord
                WHERE cc.counted
            )
            SELECT (SELECT array_agg(ur.ord ORDER BY ur.ord) FROM updated_runs AS ur),
                   (SELECT array_agg(ur.parked_at ORDER BY ur.ord) FROM updated_runs AS ur),
                   (SELECT array_agg(fa.pool) FROM freed_all AS fa),
                   (SELECT array_agg(fa.tenant) FROM freed_all AS fa)
            INTO v_ords, v_parked, v_freed_pools, v_freed_tenants;

            IF v_freed_pools IS NOT NULL THEN
                PERFORM bifrost_server.lower_pool_counts_v1(v_freed_pools, v_freed_tenants);
            END IF;

            RETURN QUERY
            SELECT r.ord, r.parked_at
            FROM unnest(v_ords, v_parked) AS r(ord, parked_at);
        END
        $function$;
        """;

    private const string RotateCarrierV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.rotate_carrier_v1(p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_generation bigint, p_revision integer, p_carrier_work_id uuid, p_lease_id uuid, p_next_lease_id uuid, p_duration interval, p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS TABLE(o_code integer, o_lease_expires_at timestamp with time zone, o_attempt integer)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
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
              AND wr.generation = p_generation AND wr.revision = p_revision AND coalesce(wr.status, '') = 'Running' AND wr.lease_id IS NULL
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
        $function$;
        """;

    private const string RotateStepLeasesBatchV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.rotate_step_leases_batch_v1(p_ord integer[], p_tenant text[], p_wf_name text[], p_wf_ver integer[], p_scope text[], p_work_id uuid[], p_cur_lease uuid[], p_next_lease uuid[], p_duration interval[], p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS TABLE(o_ord integer, o_rotated boolean, o_lease_expires_at timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
        #variable_conflict use_column
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            RETURN QUERY
            WITH req AS MATERIALIZED (
                SELECT u.ord, u.tenant, u.wf_name, u.wf_ver, u.scope, u.work_id, u.cur_lease, u.next_lease, u.duration
                FROM unnest(p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope, p_work_id, p_cur_lease, p_next_lease, p_duration)
                    AS u(ord, tenant, wf_name, wf_ver, scope, work_id, cur_lease, next_lease, duration)
            ),
            ordered_req AS MATERIALIZED (
                SELECT r.ord, r.tenant COLLATE "C" AS tenant, r.wf_name COLLATE "C" AS wf_name,
                       r.wf_ver, r.scope COLLATE "C" AS scope, r.work_id, r.cur_lease, r.next_lease, r.duration
                FROM req AS r
                ORDER BY r.tenant COLLATE "C", r.wf_name COLLATE "C", r.wf_ver, r.scope COLLATE "C", r.ord
            ),
            locked AS MATERIALIZED (
                SELECT r.ord, wr.run_id, wr.lease_expires_at, r.tenant, r.work_id, r.next_lease, r.duration
                FROM ordered_req AS r
                CROSS JOIN LATERAL (
                    SELECT wr0.run_id, wr0.lease_expires_at
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = r.tenant
                      AND wr0.workflow_name = r.wf_name
                      AND wr0.workflow_version = r.wf_ver
                      AND wr0.scope >= r.scope
                      AND wr0.scope <= r.scope
                      AND wr0.active_work_id = r.work_id
                      AND wr0.lease_id = r.cur_lease
                      AND wr0.status = 'Running'
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE OF wr0
                ) AS wr
            ),
            timing AS MATERIALIZED (
                SELECT clock_timestamp() AS now
                FROM (SELECT count(*) AS locked_rows FROM locked) AS lock_barrier
            ),
            rotated AS MATERIALIZED (
                UPDATE bifrost_server.workflow_run AS wr
                SET lease_id = l.next_lease,
                    lease_expires_at = t.now + l.duration,
                    attempt = wr.attempt + 1
                FROM locked AS l
                CROSS JOIN timing AS t
                WHERE wr.run_id = l.run_id
                  AND l.lease_expires_at > t.now
                RETURNING l.ord, l.tenant, l.work_id, wr.lease_expires_at, wr.attempt, t.now, wr.run_id, wr.revision
            ),
            journal AS (
                INSERT INTO bifrost_server.workflow_attempt_event (tenant, work_id, attempt, recorded_at, run_id, revision)
                SELECT r.tenant, r.work_id, 1,
                       COALESCE((SELECT s.taken_at FROM bifrost_server.workflow_slot AS s WHERE s.tenant = r.tenant AND s.work_id = r.work_id LIMIT 1), r.now),
                       r.run_id, r.revision
                FROM rotated AS r
                WHERE r.attempt = 1
                UNION ALL
                SELECT r.tenant, r.work_id, r.attempt + 1, r.now, r.run_id, r.revision
                FROM rotated AS r
                ON CONFLICT (tenant, work_id, attempt) DO NOTHING
            )
            SELECT req.ord, (rot.ord IS NOT NULL), rot.lease_expires_at
            FROM req
            LEFT JOIN rotated AS rot ON rot.ord = req.ord
            ORDER BY req.ord;
        END;
        $function$;
        """;

    private const string StampHeldSettlementsV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.stamp_held_settlements_v1(p_limit integer, p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS integer
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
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
        $function$;
        """;

    private const string WriteAttemptStepMemosBatchV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.write_attempt_step_memos_batch_v1(p_ord integer[], p_tenant text[], p_invocation_id uuid[], p_generation bigint[], p_work_id uuid[], p_lease_id uuid[], p_effect_scope text[], p_step_key text[], p_schema_id text[], p_payload text[])
         RETURNS TABLE(o_ord integer, o_applied boolean, o_payload text, o_schema_id text, o_forbidden boolean)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
        #variable_conflict use_column
        BEGIN
            RETURN QUERY
            WITH req AS MATERIALIZED (
                SELECT u.ord, u.tenant, u.invocation_id, u.generation, u.work_id, u.lease_id,
                       u.effect_scope, u.step_key, u.schema_id, u.payload
                FROM unnest(p_ord, p_tenant, p_invocation_id, p_generation, p_work_id, p_lease_id,
                            p_effect_scope, p_step_key, p_schema_id, p_payload)
                     AS u(ord, tenant, invocation_id, generation, work_id, lease_id,
                          effect_scope, step_key, schema_id, payload)
            ),
            distinct_leases AS MATERIALIZED (
                SELECT DISTINCT r.tenant, r.invocation_id, r.generation, r.work_id, r.lease_id
                FROM req AS r
            ),
            carrier_lease AS MATERIALIZED (
                SELECT i.tenant, i.invocation_id, i.generation, i.work_id, i.lease_id, i.lease_expires_at
                FROM bifrost_allocation.intent AS i
                JOIN distinct_leases AS d
                  ON i.tenant = d.tenant
                 AND i.invocation_id = d.invocation_id
                 AND i.generation = d.generation
                 AND i.work_id = d.work_id
                 AND i.lease_id = d.lease_id
                WHERE i.outcome_kind IS NULL
                ORDER BY i.tenant COLLATE "C", i.work_id
                FOR SHARE OF i
            ),
            kernel_slots AS MATERIALIZED (
                SELECT s.tenant, s.invocation_id, s.work_id, s.workflow_name, s.workflow_version, s.scope,
                       d.generation, d.lease_id
                FROM distinct_leases AS d
                JOIN bifrost_server.workflow_slot AS s
                  ON s.tenant = d.tenant
                 AND s.work_id = d.work_id
                 AND s.invocation_id = d.invocation_id
                ORDER BY s.tenant COLLATE "C", s.workflow_name COLLATE "C", s.workflow_version, s.scope COLLATE "C"
            ),
            kernel_lease AS MATERIALIZED (
                SELECT s.tenant, s.invocation_id, wr.generation, s.work_id, wr.lease_id, wr.lease_expires_at
                FROM kernel_slots AS s
                CROSS JOIN LATERAL (
                    SELECT wr0.generation, wr0.lease_id, wr0.lease_expires_at
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = s.tenant
                      AND wr0.workflow_name = s.workflow_name
                      AND wr0.workflow_version = s.workflow_version
                      AND wr0.scope >= s.scope
                      AND wr0.scope <= s.scope
                      AND wr0.active_work_id = s.work_id
                      AND wr0.generation = s.generation
                      AND wr0.lease_id = s.lease_id
                      AND wr0.status = 'Running'
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR SHARE OF wr0
                ) AS wr
            ),
            locked AS MATERIALIZED (
                SELECT cl.tenant, cl.invocation_id, cl.generation, cl.work_id, cl.lease_id, cl.lease_expires_at FROM carrier_lease AS cl
                UNION ALL
                SELECT kl.tenant, kl.invocation_id, kl.generation, kl.work_id, kl.lease_id, kl.lease_expires_at FROM kernel_lease AS kl
            ),
            timing AS MATERIALIZED (
                SELECT clock_timestamp() AS observed_at
                FROM (SELECT count(*) AS locked_rows FROM locked) AS lock_barrier
            ),
            checked AS MATERIALIZED (
                SELECT l.tenant, l.invocation_id, l.generation, l.work_id, l.lease_id, l.lease_expires_at,
                       t.observed_at
                FROM locked AS l
                CROSS JOIN timing AS t
            ),
            active_leases AS MATERIALIZED (
                SELECT DISTINCT c.tenant, c.invocation_id, c.generation, c.work_id, c.lease_id
                FROM checked AS c
                WHERE c.lease_expires_at > c.observed_at
            ),
            eligible AS MATERIALIZED (
                SELECT r.*
                FROM req AS r
                JOIN active_leases AS a
                  ON a.tenant = r.tenant
                 AND a.invocation_id = r.invocation_id
                 AND a.generation = r.generation
                 AND a.work_id = r.work_id
                 AND a.lease_id = r.lease_id
            ),
            inserted AS MATERIALIZED (
                INSERT INTO bifrost_effects.attempt_step_memo (tenant, effect_scope, step_key, schema_id, payload)
                SELECT d.tenant, d.effect_scope, d.step_key, d.schema_id, d.payload::jsonb
                FROM (
                    SELECT DISTINCT ON (e.tenant, e.effect_scope, e.step_key)
                           e.tenant, e.effect_scope, e.step_key, e.schema_id, e.payload
                    FROM eligible AS e
                    ORDER BY e.tenant, e.effect_scope, e.step_key, e.ord ASC
                ) AS d
                ON CONFLICT (tenant, effect_scope, step_key) DO NOTHING
                RETURNING tenant, effect_scope, step_key, payload::text AS payload_text, schema_id
            ),
            existing AS MATERIALIZED (
                SELECT m.tenant, m.effect_scope, m.step_key, m.payload::text AS payload_text, m.schema_id
                FROM bifrost_effects.attempt_step_memo AS m
                JOIN (
                    SELECT DISTINCT e.tenant, e.effect_scope, e.step_key
                    FROM eligible AS e
                ) AS k
                  ON m.tenant = k.tenant
                 AND m.effect_scope = k.effect_scope
                 AND m.step_key = k.step_key
            )
            SELECT
                r.ord,
                (el.ord IS NOT NULL) AS o_applied,
                CASE
                    WHEN el.ord IS NULL THEN NULL::text
                    ELSE COALESCE(ins.payload_text, ex.payload_text)
                END AS o_payload,
                CASE
                    WHEN el.ord IS NULL THEN NULL::text
                    WHEN ins.tenant IS NOT NULL THEN ins.schema_id
                    ELSE ex.schema_id
                END AS o_schema_id,
                CASE
                    WHEN el.ord IS NOT NULL
                         AND ins.tenant IS NULL
                         AND ex.schema_id = 'bifrost:operation-quota.v1'
                         AND length(r.effect_scope) = 32 THEN EXISTS (
                        SELECT 1
                        FROM bifrost_effects.attempt_step_memo AS bm
                        WHERE bm.tenant = r.tenant
                          AND bm.effect_scope = ''
                          AND bm.step_key = 'bind:' || r.effect_scope || ':' || r.step_key
                    )
                    ELSE false
                END AS o_forbidden
            FROM req AS r
            LEFT JOIN eligible AS el ON el.ord = r.ord
            LEFT JOIN inserted AS ins
              ON ins.tenant = r.tenant
             AND ins.effect_scope = r.effect_scope
             AND ins.step_key = r.step_key
            LEFT JOIN existing AS ex
              ON ex.tenant = r.tenant
             AND ex.effect_scope = r.effect_scope
             AND ex.step_key = r.step_key
            ORDER BY r.ord;
        END;
        $function$;
        """;

    private const string YieldCarrierV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.yield_carrier_v1(p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_generation bigint, p_revision integer, p_carrier_work_id uuid, p_lease_id uuid, p_recheck_after interval, p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS TABLE(o_code integer, o_recheck_at timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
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
              AND wr.generation = p_generation AND wr.revision = p_revision AND coalesce(wr.status, '') = 'Running' AND wr.lease_id IS NULL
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
        $function$;
        """;

    private const string ApplyWaitInputsV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.apply_wait_inputs_v1(p_service_schema text, p_pool text, p_ord integer[], p_tenant text[], p_wf_name text[], p_wf_ver integer[], p_scope text[], p_expected_gen bigint[], p_expected_rev integer[], p_kind smallint[], p_visit_id uuid[], p_input_id text[], p_input_name text[], p_input_schema text[] DEFAULT NULL::text[], p_input_sha text[] DEFAULT NULL::text[], p_input_payload text[] DEFAULT NULL::text[], p_actor text[] DEFAULT NULL::text[], p_adapter_digest text[] DEFAULT NULL::text[], p_store boolean[] DEFAULT NULL::boolean[], p_grant_ord integer[] DEFAULT NULL::integer[], p_grant text[] DEFAULT NULL::text[], p_next_status text[] DEFAULT NULL::text[], p_next_node text[] DEFAULT NULL::text[], p_next_effect_scope text[] DEFAULT NULL::text[], p_state text[] DEFAULT NULL::text[], p_loops text[] DEFAULT NULL::text[], p_staged text[] DEFAULT NULL::text[], p_wait_kind smallint[] DEFAULT NULL::smallint[], p_wait_id uuid[] DEFAULT NULL::uuid[], p_wait_name text[] DEFAULT NULL::text[], p_wait_schema text[] DEFAULT NULL::text[], p_wait_grant text[] DEFAULT NULL::text[], p_wait_prompt text[] DEFAULT NULL::text[], p_wait_delay interval[] DEFAULT NULL::interval[], p_wait_deadline timestamp with time zone[] DEFAULT NULL::timestamp with time zone[], p_wake_token uuid[] DEFAULT NULL::uuid[], p_next_invocation uuid[] DEFAULT NULL::uuid[], p_next_work uuid[] DEFAULT NULL::uuid[], p_next_lease uuid[] DEFAULT NULL::uuid[], p_reserved boolean[] DEFAULT NULL::boolean[], p_next_pool text[] DEFAULT NULL::text[], p_workflow_capacity integer DEFAULT 0, p_tenant_capacity integer DEFAULT 0, p_pool_limit integer DEFAULT 0, p_tenant_limit integer DEFAULT 0, p_lease interval DEFAULT NULL::interval, p_virtual_policy text DEFAULT 'fifo:1'::text, p_check_generation boolean DEFAULT true, p_wait boolean DEFAULT false, p_held_digests text[] DEFAULT NULL::text[], p_byte_limit integer DEFAULT 16777216, p_side_ord integer[] DEFAULT NULL::integer[], p_side_kind smallint[] DEFAULT NULL::smallint[], p_side_uuid1 uuid[] DEFAULT NULL::uuid[], p_side_uuid2 uuid[] DEFAULT NULL::uuid[], p_side_uuid3 uuid[] DEFAULT NULL::uuid[], p_side_int integer[] DEFAULT NULL::integer[], p_side_big bigint[] DEFAULT NULL::bigint[], p_side_text1 text[] DEFAULT NULL::text[], p_side_text2 text[] DEFAULT NULL::text[], p_side_text3 text[] DEFAULT NULL::text[], p_side_text4 text[] DEFAULT NULL::text[], p_side_text5 text[] DEFAULT NULL::text[], p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint, p_next_carrier jsonb[] DEFAULT NULL::jsonb[], p_expected_dep text[] DEFAULT NULL::text[], p_expected_digest text[] DEFAULT NULL::text[])
         RETURNS TABLE(o_ord integer, o_code smallint, o_generation bigint, o_revision integer, o_now timestamp with time zone, o_admitted boolean, o_lease_expires_at timestamp with time zone, o_status text, o_node text, o_effect_scope text, o_state text, o_loops text, o_staged text, o_origin text, o_deployment_id text, o_graph_digest text, o_format smallint, o_visit_id uuid, o_visit_deadline timestamp with time zone, o_visit_wake_token uuid, o_input_id text, o_input_name text, o_input_payload text, o_input_actor text, o_input_at timestamp with time zone, o_program bytea, o_visit_opened_at timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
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
                                    VALUES (it.tenant, it.wf_name, it.wf_ver, it.scope, it.input_id, it.input_name, it.input_payload,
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
                                    VALUES (it.tenant, it.wf_name, it.wf_ver, it.scope, it.input_id, it.input_name, it.input_payload,
                                            it.expected_gen, v_now, p_service_schema, COALESCE(it.input_schema, ''), COALESCE(it.input_sha, ''),
                                            it.actor, it.adapter_digest, v_rrev, nextval('bifrost_server.workflow_history_key'));
                                END IF;
                            ELSE
                                INSERT INTO bifrost_server.workflow_signal AS s
                                    (tenant, workflow_name, workflow_version, scope, deduplication_id, signal_name, payload,
                                     awakeable_generation, recorded_at, service_schema, payload_schema, payload_sha256, actor, adapter_digest,
                                     consumed, consumed_revision, cursor_id, consumed_at)
                                VALUES (it.tenant, it.wf_name, it.wf_ver, it.scope, it.input_id, it.input_name, it.input_payload,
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
        $function$;
        """;

    private const string CommitTransitionV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.commit_transition_v1(p_service_schema text, p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_expected_gen bigint, p_expected_rev integer, p_work_id uuid, p_lease_id uuid, p_from_succeeded boolean, p_close_kind smallint, p_close_id uuid, p_status text, p_node text, p_effect_scope text, p_state text, p_loops text, p_staged text, p_pool text, p_invocation uuid, p_retry_delay interval, p_rb_id uuid, p_rb_actor text, p_rb_reason text, p_rb_final text, p_rb_step bigint, p_rb_invocation uuid, p_rb_attempt integer, p_rb_completed boolean, p_side_ord integer[] DEFAULT NULL::integer[], p_side_kind smallint[] DEFAULT NULL::smallint[], p_side_uuid1 uuid[] DEFAULT NULL::uuid[], p_side_uuid2 uuid[] DEFAULT NULL::uuid[], p_side_uuid3 uuid[] DEFAULT NULL::uuid[], p_side_int integer[] DEFAULT NULL::integer[], p_side_big bigint[] DEFAULT NULL::bigint[], p_side_text1 text[] DEFAULT NULL::text[], p_side_text2 text[] DEFAULT NULL::text[], p_side_text3 text[] DEFAULT NULL::text[], p_side_text4 text[] DEFAULT NULL::text[], p_side_text5 text[] DEFAULT NULL::text[], p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint, p_stop_work uuid DEFAULT NULL::uuid, p_stop_decision uuid DEFAULT NULL::uuid, p_stop_actor text DEFAULT NULL::text, p_stop_reason text DEFAULT NULL::text, p_stop_meta text DEFAULT NULL::text, p_stop_attempt integer DEFAULT NULL::integer, p_lapsed_invocation uuid DEFAULT NULL::uuid, p_source_carrier boolean DEFAULT false, p_carrier jsonb DEFAULT NULL::jsonb)
         RETURNS TABLE(o_code smallint, o_revision integer, o_now timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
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
                staged_dispatch = NULLIF(p_staged, ''),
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
            VALUES (v_run_id, p_expected_rev + 1, p_expected_gen, v_node, NULLIF(p_effect_scope, ''), p_state,
                    COALESCE(NULLIF(p_loops, ''), '{}'), NULLIF(p_staged, ''), v_now);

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
        $function$;
        """;

    private const string KernelAdvanceWaitingV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.kernel_advance_waiting_v1(p_service_schema text, p_run_id uuid, p_tid tid, p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_generation bigint, p_prev_rev integer, p_next_status text, p_next_node text, p_next_effect_scope text, p_state text, p_loops text, p_staged text, p_wait_kind smallint, p_wait_id uuid, p_wait_deadline timestamp with time zone, p_wake_token uuid, p_wait_name text, p_wait_schema text, p_wait_grant text, p_wait_prompt text, p_pool text, p_next_invocation uuid, p_next_work uuid, p_next_lease uuid, p_reserved boolean, p_workflow_capacity integer, p_tenant_capacity integer, p_pool_limit integer, p_tenant_limit integer, p_lease interval, p_virtual_policy text, p_now timestamp with time zone, p_carrier jsonb DEFAULT NULL::jsonb)
         RETURNS TABLE(o_admitted boolean, o_lease_expires_at timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
        #variable_conflict use_column
        DECLARE
            v_admit boolean := false;
            v_expires timestamptz := NULL;
            v_room integer := 0;
            v_tenant_open integer := 0;
            v_dispatch boolean := p_next_status = 'Running' AND COALESCE(p_next_node, '') <> '';
            v_effect text;
            v_carried boolean := p_next_status = 'Running' AND COALESCE(p_next_node, '') <> '' AND p_carrier IS NOT NULL;
            v_gscope text;
            v_refusal smallint;
        BEGIN
            v_effect := CASE
                WHEN p_next_status = 'Waiting' AND p_wait_id IS NOT NULL THEN replace(p_wait_id::text, '-', '')
                WHEN COALESCE(p_next_node, '') <> '' THEN NULLIF(p_next_effect_scope, '') END;
            v_gscope := CASE WHEN p_service_schema = '' THEN 'wf:' || p_wf_name || '@' || p_wf_ver::text || ':' || p_scope ELSE p_scope END;

            IF v_carried THEN
                PERFORM 1
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = p_pool
                FOR NO KEY UPDATE;

                v_refusal := bifrost_server.kernel_carrier_refusal_v1(p_tenant, v_gscope, p_pool, p_carrier);
                IF v_refusal IS NOT NULL THEN
                    RAISE EXCEPTION 'The pool of the successor refused its carrier with code %.', v_refusal USING ERRCODE = 'BFK05';
                END IF;
            ELSIF v_dispatch AND COALESCE(p_reserved, false) THEN
                PERFORM 1
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = p_pool
                FOR NO KEY UPDATE;

                SELECT greatest(0, p_pool_limit - (p.active_count + (
                    SELECT count(*)::int FROM (
                        SELECT 1 FROM bifrost_allocation.open_work AS oi
                        WHERE oi.pool = p_pool
                        LIMIT p_pool_limit
                    ) AS po
                )))
                INTO v_room
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = p_pool
                  AND p.workflow_capacity = p_workflow_capacity
                  AND p.workflow_tenant_capacity = p_tenant_capacity
                  AND COALESCE(p.virtual_policy, '') = COALESCE(p_virtual_policy, '')
                  AND p.relaxed_version = 0
                  AND coalesce(p.fairness_pending, 0) = 0
                  AND coalesce(p.fairness_concurrency, 0) = 0
                  AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.dispatch_stripe = -2)
                  AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.dispatch_stripe = -1)
                  AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = p_pool AND wp.dispatch_stripe >= 0)
                  AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = p_pool AND wq.not_before IS NULL AND wq.queue_kind IN (0, 1, 3))
                  AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = p_pool AND wq.not_before IS NOT NULL AND wq.not_before <= p_now AND wq.queue_kind IN (0, 1, 3));

                IF COALESCE(v_room, 0) > 0 THEN
                    IF p_tenant_limit < p_pool_limit THEN
                        SELECT coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta WHERE pta.pool = p_pool AND pta.tenant = p_tenant), 0)
                               + (SELECT count(*)::int FROM (
                                   SELECT 1 FROM bifrost_allocation.open_work AS ti
                                   WHERE ti.pool = p_pool AND ti.tenant = p_tenant
                                     AND (ti.supervisor_retry_at IS NULL OR ti.supervisor_retry_at <= p_now)
                                   LIMIT p_tenant_limit) AS trows)
                        INTO v_tenant_open;
                    END IF;

                    IF v_tenant_open < p_tenant_limit THEN
                        v_admit := true;
                        v_expires := p_now + p_lease;
                    END IF;
                END IF;
            END IF;

            UPDATE bifrost_server.workflow_run AS wr
            SET revision = p_prev_rev + 1,
                status = p_next_status,
                current_node = NULLIF(p_next_node, ''),
                current_effect_scope = v_effect,
                staged_dispatch = NULLIF(p_staged, ''),
                active_work_id = CASE WHEN v_admit THEN p_next_work END,
                lease_id = CASE WHEN v_admit THEN p_next_lease END,
                lease_expires_at = v_expires,
                attempt = 0,
                updated_at = p_now
            WHERE wr.ctid = p_tid;

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (p_run_id, p_prev_rev + 1, p_generation, NULLIF(p_next_node, ''), v_effect, p_state,
                    COALESCE(NULLIF(p_loops, ''), '{}'),
                    NULLIF(p_staged, ''), p_now);

            IF v_carried THEN
                DELETE FROM bifrost_server.workflow_queue AS wq
                WHERE wq.tenant = p_tenant AND wq.workflow_name = p_wf_name AND wq.workflow_version = p_wf_ver AND wq.scope = p_scope;
                IF NOT bifrost_server.kernel_carrier_write_v1(p_tenant, v_gscope, p_generation, p_pool, p_next_invocation, p_carrier, p_now) THEN
                    RAISE EXCEPTION 'The intent of the successor exists already.' USING ERRCODE = 'BFK03';
                END IF;
            ELSIF v_admit THEN
                DELETE FROM bifrost_server.workflow_queue AS wq
                WHERE wq.tenant = p_tenant AND wq.workflow_name = p_wf_name AND wq.workflow_version = p_wf_ver AND wq.scope = p_scope;

                INSERT INTO bifrost_server.workflow_slot
                    (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                VALUES (p_tenant, p_next_work, p_next_invocation, p_pool, p_wf_name, p_wf_ver, p_scope, p_now);

                UPDATE bifrost_allocation.pool AS p
                SET active_count = p.active_count + 1
                WHERE p.pool = p_pool;

                INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                VALUES (p_pool, p_tenant, 1)
                ON CONFLICT (pool, tenant) DO UPDATE
                SET active_count = bifrost_allocation.pool_tenant_active.active_count + 1;
            ELSIF v_dispatch AND COALESCE(p_wait_kind, 0) >= 0 THEN
                INSERT INTO bifrost_server.workflow_queue
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                VALUES (p_pool, p_tenant, p_wf_name, p_wf_ver, p_scope, p_next_invocation, p_now, NULL, 3)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = EXCLUDED.queued_at,
                    not_before = NULL,
                    queue_kind = 3;
            ELSIF p_next_status = 'Waiting' THEN
                PERFORM bifrost_server.open_visit_v1(
                    p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_generation, p_prev_rev + 1, p_next_node, p_pool,
                    p_wait_kind, p_wait_id, p_wait_deadline, p_wake_token, p_wait_name, p_wait_schema, p_wait_grant, p_wait_prompt, p_now);
                PERFORM bifrost_server.sync_wait_queue_v1(
                    p_run_id, p_tenant, p_wf_name, p_wf_ver, p_scope, p_generation, p_prev_rev + 1, p_now);
            ELSE
                DELETE FROM bifrost_server.workflow_queue AS wq
                WHERE wq.tenant = p_tenant AND wq.workflow_name = p_wf_name AND wq.workflow_version = p_wf_ver AND wq.scope = p_scope;
            END IF;

            RETURN QUERY SELECT v_admit, v_expires;
        END
        $function$;
        """;

    private const string KernelLeaveStepV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.kernel_leave_step_v1(p_service_schema text, p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_expected_gen bigint, p_expected_rev integer, p_work_id uuid, p_lease_id uuid, p_status text, p_node text, p_effect_scope text, p_state text, p_loops text, p_staged text, p_check_generation boolean, p_wait boolean, p_carrier_pools text[] DEFAULT NULL::text[], p_lapsed_invocation uuid DEFAULT NULL::uuid)
         RETURNS TABLE(o_code smallint, o_run_id uuid, o_revision integer, o_now timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
         SET "bifrost.kernel_counts" TO 'on'
        AS $function$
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
                IF COALESCE(current_setting('bifrost.defer_slot_lower', true), '') <> 'on' THEN
                    PERFORM bifrost_server.lower_pool_counts_v1(ARRAY[v_slot_pool], ARRAY[p_tenant]);
                END IF;
            END IF;

            UPDATE bifrost_server.workflow_run AS wr
            SET revision = p_expected_rev + 1,
                status = p_status,
                current_node = NULLIF(p_node, ''),
                current_effect_scope = NULLIF(p_effect_scope, ''),
                staged_dispatch = NULLIF(p_staged, ''),
                active_work_id = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0,
                updated_at = v_now
            WHERE wr.ctid = v_tid;

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (v_run_id, p_expected_rev + 1, p_expected_gen, NULLIF(p_node, ''), NULLIF(p_effect_scope, ''), p_state,
                    COALESCE(NULLIF(p_loops, ''), '{}'), NULLIF(p_staged, ''), v_now);

            RETURN QUERY SELECT 1::smallint, v_run_id, p_expected_rev + 1, v_now;
        END
        $function$;
        """;

    private const string KernelLockForOperatorV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.kernel_lock_for_operator_v1(p_service_schema text, p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_expected_gen bigint, p_expected_rev integer)
         RETURNS TABLE(o_code smallint, o_tid tid, o_run_id uuid, o_now timestamp with time zone, o_gscope text, o_work_id uuid, o_digest text, o_state text, o_loops text)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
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
            v_state text;
            v_loops text;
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
                COALESCE(v_state, '{}'), COALESCE(v_loops, '{}');
        END
        $function$;
        """;

    private const string MaterializeCarrierV2 = """
        CREATE OR REPLACE FUNCTION bifrost_server.materialize_carrier_v2(text, uuid, bigint, uuid, uuid, p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS boolean
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
         SET "bifrost.kernel_counts" TO 'on'
        AS $function$
        #variable_conflict use_column
        DECLARE
            v_run bifrost_server.workflow_run%ROWTYPE;
            v_pool text;
            v_taken_at timestamptz;
            v_wf_name text;
            v_wf_ver integer;
            v_scope text;
            v_now timestamptz;
            v_staged jsonb;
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

            v_staged := CASE WHEN COALESCE(v_run.staged_dispatch, '') <> '' THEN v_run.staged_dispatch::jsonb END;
            v_operation_key := coalesce(v_staged->>'k', v_staged->>'operationKey', replace(v_staged->>'i', '-', ''), $2::text)
                || CASE WHEN v_run.generation > 1 THEN ':g' || v_run.generation::text ELSE '' END;
            v_deadline_text := coalesce(v_staged->>'u', v_staged->>'deadlineUtc');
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
        $function$;
        """;

    private const string MigrateRunV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.migrate_run_v1(p_service_schema text, p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_expected_gen bigint, p_expected_rev integer, p_target_digest text, p_target_deployment_id text, p_target_format smallint, p_target_node text, p_state text, p_loops text, p_adapter_digest text, p_actor text, p_reason text, p_pool text, p_invocation_id uuid, p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint, p_staged text DEFAULT NULL::text)
         RETURNS TABLE(o_code smallint, o_generation bigint, o_revision integer, o_now timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
        #variable_conflict use_column
        DECLARE
            k record;
            v_retired boolean;
            v_slot_pool text;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF p_state IS NULL OR NOT pg_input_is_valid(p_state, 'jsonb')
               OR NOT pg_input_is_valid(COALESCE(p_loops, '{}'), 'jsonb')
               OR (p_staged IS NOT NULL AND NOT pg_input_is_valid(p_staged, 'jsonb'))
               OR COALESCE(p_target_node, '') = '' OR COALESCE(p_target_digest, '') = ''
               OR COALESCE(p_pool, '') = '' OR p_invocation_id IS NULL OR COALESCE(p_actor, '') = '' THEN
                RETURN QUERY SELECT 15::smallint, NULL::bigint, NULL::integer, NULL::timestamptz;
                RETURN;
            END IF;

            SELECT * INTO k
            FROM bifrost_server.kernel_lock_for_operator_v1(
                p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev);

            IF k.o_code <> 1 THEN
                RETURN QUERY SELECT k.o_code, NULL::bigint, NULL::integer, k.o_now;
                RETURN;
            END IF;

            IF p_target_format = 4 THEN
                SELECT pp.retired INTO v_retired
                FROM bifrost_server.portable_program AS pp
                WHERE pp.tenant = p_tenant AND pp.graph_digest = p_target_digest
                FOR KEY SHARE;
                IF NOT FOUND THEN
                    RETURN QUERY SELECT 10::smallint, NULL::bigint, NULL::integer, k.o_now;
                    RETURN;
                ELSIF v_retired THEN
                    RETURN QUERY SELECT 8::smallint, NULL::bigint, NULL::integer, k.o_now;
                    RETURN;
                END IF;
            END IF;

            UPDATE bifrost_allocation.generation AS g
            SET generation = p_expected_gen + 1
            WHERE g.tenant = p_tenant AND g.scope = k.o_gscope;

            PERFORM bifrost_server.close_visits_v1(p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, k.o_now);

            UPDATE bifrost_server.workflow_signal AS s
            SET awakeable_generation = p_expected_gen + 1
            WHERE s.tenant = p_tenant AND s.workflow_name = p_wf_name AND s.workflow_version = p_wf_ver AND s.scope = p_scope
              AND NOT s.consumed
              AND s.awakeable_generation = p_expected_gen;

            IF k.o_work_id IS NOT NULL THEN
                DELETE FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = p_tenant AND s.work_id = k.o_work_id
                RETURNING s.pool INTO v_slot_pool;
                IF v_slot_pool IS NOT NULL THEN
                    PERFORM bifrost_server.lower_pool_counts_v1(ARRAY[v_slot_pool], ARRAY[p_tenant]);
                END IF;
            END IF;

            UPDATE bifrost_server.workflow_run AS wr
            SET generation = p_expected_gen + 1,
                revision = p_expected_rev + 1,
                status = 'Running',
                current_node = p_target_node,
                current_effect_scope = replace(p_invocation_id::text, '-', ''),
                staged_dispatch = NULLIF(p_staged, ''),
                graph_digest = p_target_digest,
                deployment_id = COALESCE(NULLIF(p_target_deployment_id, ''), wr.deployment_id),
                format = p_target_format,
                active_work_id = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0,
                updated_at = k.o_now
            WHERE wr.ctid = k.o_tid;

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (k.o_run_id, p_expected_rev + 1, p_expected_gen + 1, p_target_node, replace(p_invocation_id::text, '-', ''),
                    p_state, COALESCE(NULLIF(p_loops, ''), '{}'), NULLIF(p_staged, ''), k.o_now);

            UPDATE bifrost_server.workflow_decision_failure AS f
            SET resolved_at = k.o_now, resolution = 'Migrated'
            WHERE f.run_id = k.o_run_id AND f.resolved_at IS NULL;

            INSERT INTO bifrost_server.workflow_operator_event
                (tenant, workflow_name, workflow_version, scope, action, actor, reason, prior_generation, new_generation, revision,
                 target_node, target_deployment_id, recorded_at, detail, history_rev)
            VALUES (p_tenant, p_wf_name, p_wf_ver, p_scope, 'migrate', p_actor, p_reason, p_expected_gen, p_expected_gen + 1,
                    p_expected_rev + 1, p_target_node, NULLIF(p_target_deployment_id, ''), k.o_now,
                    jsonb_build_object('fromDigest', k.o_digest, 'toDigest', p_target_digest, 'adapterDigest', p_adapter_digest,
                                       'format', p_target_format), p_expected_rev);

            INSERT INTO bifrost_server.workflow_queue
                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
            VALUES (p_pool, p_tenant, p_wf_name, p_wf_ver, p_scope, p_invocation_id, k.o_now, NULL, 3)
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
            SET pool = EXCLUDED.pool,
                invocation_id = EXCLUDED.invocation_id,
                queued_at = EXCLUDED.queued_at,
                not_before = NULL,
                queue_kind = 3;

            RETURN QUERY SELECT 1::smallint, p_expected_gen + 1, p_expected_rev + 1, k.o_now;
        END
        $function$;
        """;

    private const string AbandonRunV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.abandon_run_v1(p_service_schema text, p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_expected_gen bigint, p_expected_rev integer, p_actor text, p_reason text, p_settle_kind smallint DEFAULT 0, p_settle_id uuid DEFAULT NULL::uuid, p_settle_index integer DEFAULT NULL::integer, p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS TABLE(o_code smallint, o_generation bigint, o_revision integer, o_now timestamp with time zone, o_parent_released boolean)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
        #variable_conflict use_column
        DECLARE
            k record;
            v_open boolean := false;
            v_slot_pool text;
            v_settle_kind smallint := COALESCE(p_settle_kind, 0);
            v_settle_id uuid := p_settle_id;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF COALESCE(p_actor, '') = '' OR v_settle_kind NOT IN (0, 2, 3)
               OR (v_settle_kind = 3 AND (p_settle_id IS NULL OR p_settle_index IS NULL)) THEN
                RETURN QUERY SELECT 15::smallint, NULL::bigint, NULL::integer, NULL::timestamptz, false;
                RETURN;
            END IF;

            SELECT * INTO k
            FROM bifrost_server.kernel_lock_for_operator_v1(
                p_service_schema, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev);

            IF k.o_code <> 1 THEN
                RETURN QUERY SELECT k.o_code, NULL::bigint, NULL::integer, k.o_now, false;
                RETURN;
            END IF;

            IF to_regclass('bifrost_effects.review_case') IS NOT NULL THEN
                EXECUTE 'SELECT EXISTS (
                             SELECT 1 FROM bifrost_effects.review_case AS r
                             WHERE r.tenant = $1 AND r.scope = $2 AND r.generation = $3
                               AND r.kind = 1 AND (r.observation IS NULL OR r.observation = 1))'
                INTO v_open
                USING p_tenant, k.o_gscope, p_expected_gen;
            END IF;

            IF v_open THEN
                RETURN QUERY SELECT 8::smallint, NULL::bigint, NULL::integer, k.o_now, false;
                RETURN;
            END IF;

            IF v_settle_kind = 0 THEN
                SELECT l.call_id INTO v_settle_id
                FROM bifrost_server.workflow_child_link AS l
                WHERE l.parent_tenant = p_tenant
                  AND l.child_workflow_name = p_wf_name
                  AND l.child_workflow_version = p_wf_ver
                  AND l.child_scope = p_scope
                  AND l.terminal_outcome IS NULL
                ORDER BY l.child_generation DESC
                LIMIT 1;
                IF FOUND THEN
                    v_settle_kind := 2;
                END IF;
            END IF;

            UPDATE bifrost_allocation.generation AS g
            SET generation = p_expected_gen + 1
            WHERE g.tenant = p_tenant AND g.scope = k.o_gscope;

            PERFORM bifrost_server.close_visits_v1(p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, k.o_now);

            DELETE FROM bifrost_server.workflow_queue AS q
            WHERE q.tenant = p_tenant AND q.workflow_name = p_wf_name AND q.workflow_version = p_wf_ver AND q.scope = p_scope;

            IF k.o_work_id IS NOT NULL THEN
                DELETE FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = p_tenant AND s.work_id = k.o_work_id
                RETURNING s.pool INTO v_slot_pool;
                IF v_slot_pool IS NOT NULL THEN
                    PERFORM bifrost_server.lower_pool_counts_v1(ARRAY[v_slot_pool], ARRAY[p_tenant]);
                END IF;
            END IF;

            UPDATE bifrost_server.workflow_run AS wr
            SET generation = p_expected_gen + 1,
                revision = p_expected_rev + 1,
                status = 'Cancelled',
                current_node = NULL,
                current_effect_scope = NULL,
                staged_dispatch = NULL,
                active_work_id = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0,
                updated_at = k.o_now
            WHERE wr.ctid = k.o_tid;

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (k.o_run_id, p_expected_rev + 1, p_expected_gen + 1, NULL, NULL, k.o_state, k.o_loops, NULL, k.o_now);

            UPDATE bifrost_server.workflow_decision_failure AS f
            SET resolved_at = k.o_now, resolution = 'Abandoned'
            WHERE f.run_id = k.o_run_id AND f.resolved_at IS NULL;

            INSERT INTO bifrost_server.workflow_operator_event
                (tenant, workflow_name, workflow_version, scope, action, actor, reason, prior_generation, new_generation, revision,
                 target_node, target_deployment_id, recorded_at, detail, history_rev)
            VALUES (p_tenant, p_wf_name, p_wf_ver, p_scope, 'abandon', p_actor, p_reason, p_expected_gen, p_expected_gen + 1,
                    p_expected_rev + 1, NULL, NULL, k.o_now,
                    jsonb_build_object('parentReleased', v_settle_kind IN (2, 3)), p_expected_rev);

            IF v_settle_kind IN (2, 3) THEN
                PERFORM bifrost_server.kernel_side_records_v1(
                    k.o_now, ARRAY[0], ARRAY[k.o_run_id], ARRAY[0], ARRAY[p_tenant], ARRAY[p_wf_name], ARRAY[p_wf_ver], ARRAY[p_scope],
                    ARRAY[p_expected_gen + 1], ARRAY[p_expected_rev],
                    ARRAY[0], ARRAY[v_settle_kind], ARRAY[v_settle_id], ARRAY[NULL::uuid], ARRAY[NULL::uuid], ARRAY[p_settle_index],
                    ARRAY[NULL::bigint], ARRAY['Cancelled'], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::text], ARRAY[NULL::text]);
            END IF;

            RETURN QUERY SELECT 1::smallint, p_expected_gen + 1, p_expected_rev + 1, k.o_now, v_settle_kind IN (2, 3);
        END
        $function$;
        """;

    private const string ReadWakePlanV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.read_wake_plan_v1(service_key text, pools text[], pool_slots integer[], tenant_slots integer[], queues text[], schedule_service text DEFAULT NULL::text, supervisor_budget text DEFAULT NULL::text, checkpoint_grace interval DEFAULT '00:00:02'::interval)
         RETURNS TABLE(observed_at timestamp with time zone, wake_at timestamp with time zone)
         LANGUAGE plpgsql
         STABLE
         SET search_path TO 'pg_catalog', 'pg_temp'
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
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
                    SELECT (NULLIF(wr.staged_dispatch, '')::jsonb->>'u')::timestamptz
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
        $function$;
        """;

    private const string RecordNoProgressFaultV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.record_no_progress_fault_v1(p_service_schema text, p_tenant text, p_workflow_name text, p_workflow_version integer, p_scope text, p_generation bigint, p_expected_revision integer, p_claim_kind smallint, p_work_id uuid, p_lease_id uuid, p_queue_kind smallint, p_error_text text, p_node_key text, p_input_id text, p_fault_limit integer)
         RETURNS TABLE(applied boolean, moved_to_review boolean, fault_count integer)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
         SET "bifrost.kernel_counts" TO 'on'
        AS $function$
        #variable_conflict use_column
        DECLARE
            v_tid tid;
            v_run_id uuid;
            v_service_schema text;
            v_generation bigint;
            v_revision integer;
            v_status text;
            v_graph_digest text;
            v_current_node text;
            v_state_envelope jsonb;
            v_loop_iterations jsonb;
            v_active_work_id uuid;
            v_lease_id uuid;
            v_lease_expires_at timestamptz;
            v_faults integer;
            v_fault_rev integer;
            v_slot_pool text;
            v_has_carrier boolean := false;
            v_intent_expires timestamptz;
            v_i_rev integer;
            v_i_fast boolean;
            v_i_pool text;
            v_i_counted boolean;
            v_now timestamptz;
            v_limit integer;
            v_next_count integer;
            v_next_rev integer;
            v_reason text;
            v_node text;
            v_input_kind smallint;
        BEGIN
            SELECT wr.ctid, wr.run_id, wr.service_schema, wr.generation, wr.revision, wr.status,
                   wr.graph_digest, wr.current_node,
                   wr.active_work_id, wr.lease_id, wr.lease_expires_at, wr.no_progress_faults, wr.no_progress_revision
            INTO v_tid, v_run_id, v_service_schema, v_generation, v_revision, v_status,
                 v_graph_digest, v_current_node,
                 v_active_work_id, v_lease_id, v_lease_expires_at, v_faults, v_fault_rev
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = p_tenant
              AND wr.workflow_name = p_workflow_name
              AND wr.workflow_version = p_workflow_version
              AND wr.scope >= p_scope
              AND wr.scope <= p_scope
            FOR NO KEY UPDATE;

            IF NOT FOUND
               OR v_service_schema <> p_service_schema
               OR v_generation <> p_generation
               OR v_revision <> p_expected_revision
               OR v_status NOT IN ('Running', 'Waiting') THEN
                RETURN QUERY SELECT false, false, 0;
                RETURN;
            END IF;

            IF p_claim_kind = 0 THEN
                IF p_work_id IS NULL OR p_lease_id IS NULL
                   OR v_active_work_id IS DISTINCT FROM p_work_id
                   OR v_lease_id IS DISTINCT FROM p_lease_id THEN
                    RETURN QUERY SELECT false, false, 0;
                    RETURN;
                END IF;

                SELECT s.pool INTO v_slot_pool
                FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = p_tenant AND s.work_id = p_work_id
                FOR UPDATE;

                IF NOT FOUND THEN
                    RETURN QUERY SELECT false, false, 0;
                    RETURN;
                END IF;
            ELSIF p_claim_kind = 3 THEN
                IF p_work_id IS NULL OR p_lease_id IS NULL THEN
                    RETURN QUERY SELECT false, false, 0;
                    RETURN;
                END IF;

                SELECT i.lease_expires_at INTO v_intent_expires
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant = p_tenant
                  AND i.work_id = p_work_id
                  AND i.lease_id = p_lease_id
                  AND i.outcome_kind IS NULL
                FOR UPDATE;

                IF NOT FOUND THEN
                    RETURN QUERY SELECT false, false, 0;
                    RETURN;
                END IF;

                v_has_carrier := true;
            ELSIF p_claim_kind = 1 THEN
                IF p_queue_kind IS NULL OR p_queue_kind NOT IN (2, 4, 5) THEN
                    RETURN QUERY SELECT false, false, 0;
                    RETURN;
                END IF;

                PERFORM 1
                FROM bifrost_server.workflow_queue AS q
                WHERE q.tenant = p_tenant
                  AND q.workflow_name = p_workflow_name
                  AND q.workflow_version = p_workflow_version
                  AND q.scope = p_scope
                  AND q.queue_kind = p_queue_kind
                FOR UPDATE;

                IF NOT FOUND THEN
                    RETURN QUERY SELECT false, false, 0;
                    RETURN;
                END IF;
            ELSIF p_claim_kind = 2 THEN
                PERFORM 1
                FROM bifrost_server.workflow_queue AS q
                WHERE q.tenant = p_tenant
                  AND q.workflow_name = p_workflow_name
                  AND q.workflow_version = p_workflow_version
                  AND q.scope = p_scope
                  AND q.queue_kind = 6
                FOR UPDATE;

                IF NOT FOUND THEN
                    RETURN QUERY SELECT false, false, 0;
                    RETURN;
                END IF;
            ELSE
                RETURN QUERY SELECT false, false, 0;
                RETURN;
            END IF;

            v_now := clock_timestamp();
            IF (p_claim_kind = 0 AND (v_lease_expires_at IS NULL OR v_lease_expires_at <= v_now))
               OR (p_claim_kind = 3 AND (v_intent_expires IS NULL OR v_intent_expires <= v_now)) THEN
                RETURN QUERY SELECT false, false, 0;
                RETURN;
            END IF;

            v_limit := GREATEST(1, COALESCE(p_fault_limit, 5));
            v_next_count := CASE
                WHEN v_fault_rev = v_revision THEN v_faults + 1
                ELSE 1
            END;

            IF v_next_count < v_limit THEN
                UPDATE bifrost_server.workflow_run
                SET no_progress_faults = v_next_count,
                    no_progress_revision = v_revision,
                    last_no_progress_error = p_error_text
                WHERE ctid = v_tid;

                RETURN QUERY SELECT true, false, v_next_count;
                RETURN;
            END IF;

            IF v_slot_pool IS NOT NULL THEN
                DELETE FROM bifrost_server.workflow_slot AS s
                WHERE s.tenant = p_tenant AND s.work_id = p_work_id;
                PERFORM bifrost_server.lower_pool_counts_v1(ARRAY[v_slot_pool], ARRAY[p_tenant]);
            END IF;

            IF v_has_carrier THEN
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

            SELECT c.state_envelope, c.loop_iterations
            INTO v_state_envelope, v_loop_iterations
            FROM bifrost_server.workflow_checkpoint AS c
            WHERE c.run_id = v_run_id AND c.revision = v_revision;

            v_next_rev := v_revision + 1;
            v_node := COALESCE(NULLIF(p_node_key, ''), COALESCE(v_current_node, ''));
            v_reason := 'NoProgressLimitReached (' || v_next_count || '): ' || COALESCE(p_error_text, 'Repeated host fault without progress.');
            v_input_kind := CASE
                WHEN p_claim_kind IN (0, 3) THEN 0
                WHEN p_claim_kind = 1 THEN 3
                ELSE 6
            END::smallint;

            UPDATE bifrost_server.workflow_run
            SET revision = v_next_rev,
                status = 'ReviewRequired',
                current_effect_scope = NULL,
                staged_dispatch = NULL,
                active_work_id = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0,
                no_progress_faults = v_next_count,
                no_progress_revision = v_revision,
                last_no_progress_error = p_error_text,
                updated_at = v_now
            WHERE ctid = v_tid;

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (v_run_id, v_next_rev, v_generation, v_node, NULL, COALESCE(v_state_envelope, '{}'::jsonb), COALESCE(v_loop_iterations, '{}'::jsonb), NULL, v_now);

            DELETE FROM bifrost_server.workflow_queue AS q
            WHERE q.tenant = p_tenant
              AND q.workflow_name = p_workflow_name
              AND q.workflow_version = p_workflow_version
              AND q.scope = p_scope;

            INSERT INTO bifrost_server.workflow_decision_failure
                (run_id, revision, service_schema, tenant, workflow_name, workflow_version, scope, generation,
                 reason, program_digest, node_key, input_kind, input_id, evidence, recorded_at)
            VALUES
                (v_run_id, v_next_rev, p_service_schema, p_tenant, p_workflow_name, p_workflow_version, p_scope, p_generation,
                 v_reason, v_graph_digest, v_node, v_input_kind, COALESCE(p_input_id, ''),
                 jsonb_build_object('faultCount', v_next_count, 'faultLimit', v_limit, 'lastError', COALESCE(p_error_text, '')),
                 v_now)
            ON CONFLICT (run_id, revision) DO NOTHING;

            RETURN QUERY SELECT true, true, v_next_count;
        END
        $function$;
        """;

    private const string StartCarriedV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.start_carried_v1(p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_run_id uuid, p_deployment_id text, p_graph_digest text, p_next_node text, p_state text, p_loops text, p_operation_key text, p_effect_scope text, p_staged text, p_origin text, p_service_schema text, p_pool text, p_workflow_capacity integer, p_tenant_capacity integer, p_invocation_id uuid, p_carrier jsonb, p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS TABLE(o_code integer, o_started_at timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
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
                NULLIF(p_operation_key, ''), p_effect_scope, NULLIF(p_staged, ''), NULL,
                v_now, v_now, NULL, NULL,
                COALESCE(p_service_schema, ''), NULLIF(p_origin, ''), 0::smallint);

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (p_run_id, 1, 1, p_next_node, p_effect_scope, p_state,
                    COALESCE(NULLIF(p_loops, ''), '{}'),
                    NULLIF(p_staged, ''), v_now);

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
        $function$;
        """;

    private const string RegisterWaitsBatchV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.register_waits_batch_v1(
            p_service_schema text,
            p_ord integer[],
            p_tenant text[],
            p_wf_name text[],
            p_wf_ver integer[],
            p_scope text[],
            p_expected_gen bigint[],
            p_expected_rev integer[],
            p_work_id uuid[],
            p_lease_id uuid[],
            p_wait_kind smallint[],
            p_wait_id uuid[],
            p_node text[],
            p_state text[],
            p_loops text[],
            p_staged text[],
            p_pool text[],
            p_delay interval[],
            p_deadline timestamptz[],
            p_wake_token uuid[],
            p_signal_name text[],
            p_payload_schema text[],
            p_required_grant text[],
            p_prompt text[],
            p_lapsed_invocation uuid[],
            p_check_generation boolean DEFAULT true,
            p_wait boolean DEFAULT false,
            p_side_ord integer[] DEFAULT NULL::integer[],
            p_side_kind smallint[] DEFAULT NULL::smallint[],
            p_side_uuid1 uuid[] DEFAULT NULL::uuid[],
            p_side_uuid2 uuid[] DEFAULT NULL::uuid[],
            p_side_uuid3 uuid[] DEFAULT NULL::uuid[],
            p_side_int integer[] DEFAULT NULL::integer[],
            p_side_big bigint[] DEFAULT NULL::bigint[],
            p_side_text1 text[] DEFAULT NULL::text[],
            p_side_text2 text[] DEFAULT NULL::text[],
            p_side_text3 text[] DEFAULT NULL::text[],
            p_side_text4 text[] DEFAULT NULL::text[],
            p_side_text5 text[] DEFAULT NULL::text[],
            p_recovery_installation text DEFAULT NULL::text,
            p_recovery_epoch bigint DEFAULT NULL::bigint)
        RETURNS TABLE(
            o_ord integer,
            o_code smallint,
            o_revision integer,
            o_now timestamptz,
            o_deadline timestamptz,
            o_signal_id text,
            o_signal_delivery_id text,
            o_signal_payload text,
            o_signal_actor text,
            o_signal_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan TO 'off'
        SET jit TO 'off'
        SET plan_cache_mode TO 'force_generic_plan'
        SET "bifrost.kernel_counts" TO 'on'
        AS $function$
        #variable_conflict use_column
        DECLARE
            v_item record;
            v_code smallint;
            v_run_id uuid;
            v_rev integer;
            v_now timestamptz;
            v_deadline timestamptz;
            v_sig_id text;
            v_sig_delivery text;
            v_sig_payload text;
            v_sig_actor text;
            v_sig_at timestamptz;
            v_locked_ords integer[];
            v_slot_ords integer[] := ARRAY[]::integer[];
            v_slot_pools text[] := ARRAY[]::text[];
            v_slot_pos integer;
            v_freed_pools text[] := ARRAY[]::text[];
            v_freed_tenants text[] := ARRAY[]::text[];
            v_defer_lower boolean := false;
            v_applied_ords integer[] := ARRAY[]::integer[];
            v_applied_run_ids uuid[] := ARRAY[]::uuid[];
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF COALESCE(cardinality(p_ord), 0) = 0 THEN
                RETURN;
            END IF;

            IF NOT p_wait THEN
                WITH req AS MATERIALIZED (
                    SELECT u.ord, u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name,
                           u.wf_ver, u.scope COLLATE "C" AS scope, u.work_id
                    FROM unnest(p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope, p_work_id)
                         AS u(ord, tenant, wf_name, wf_ver, scope, work_id)
                    ORDER BY u.tenant COLLATE "C", u.wf_name COLLATE "C", u.wf_ver, u.scope COLLATE "C", u.ord
                ),
                locked_runs AS MATERIALIZED (
                    SELECT r.ord, r.tenant, r.work_id
                    FROM req AS r
                    CROSS JOIN LATERAL (
                        SELECT wr.run_id
                        FROM bifrost_server.workflow_run AS wr
                        WHERE wr.tenant = r.tenant
                          AND wr.workflow_name = r.wf_name
                          AND wr.workflow_version = r.wf_ver
                          AND wr.scope >= r.scope
                          AND wr.scope <= r.scope
                        ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                        LIMIT 1
                        FOR NO KEY UPDATE SKIP LOCKED
                    ) AS held
                ),
                locked_slots AS MATERIALIZED (
                    SELECT l.ord, s.pool
                    FROM locked_runs AS l
                    JOIN bifrost_server.workflow_slot AS s
                      ON s.tenant = l.tenant AND s.work_id = l.work_id
                    ORDER BY s.tenant COLLATE "C", s.work_id
                    FOR UPDATE OF s
                ),
                locked_pools AS MATERIALIZED (
                    SELECT 1
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = ANY(ARRAY(SELECT DISTINCT ls.pool FROM locked_slots AS ls))
                    ORDER BY p.pool COLLATE "C"
                    FOR NO KEY UPDATE OF p
                )
                SELECT COALESCE((SELECT array_agg(l.ord) FROM locked_runs AS l), ARRAY[]::integer[]),
                       COALESCE((SELECT array_agg(ls.ord ORDER BY ls.ord) FROM locked_slots AS ls), ARRAY[]::integer[]),
                       COALESCE((SELECT array_agg(ls.pool ORDER BY ls.ord) FROM locked_slots AS ls), ARRAY[]::text[])
                INTO v_locked_ords, v_slot_ords, v_slot_pools
                FROM (SELECT count(*) FROM locked_pools) AS lp;

                IF cardinality(v_slot_ords) > 0 THEN
                    v_defer_lower := true;
                    PERFORM set_config('bifrost.defer_slot_lower', 'on', true);
                END IF;
            END IF;

            FOR v_item IN
                SELECT u.ord, u.tenant, u.wf_name, u.wf_ver, u.scope, u.expected_gen, u.expected_rev,
                       u.work_id, u.lease_id, u.wait_kind, u.wait_id, u.node, u.state, u.loops, u.staged,
                       u.pool, u.delay, u.deadline, u.wake_token, u.signal_name, u.payload_schema,
                       u.required_grant, u.prompt, u.lapsed_invocation
                FROM unnest(p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev,
                            p_work_id, p_lease_id, p_wait_kind, p_wait_id, p_node, p_state, p_loops, p_staged,
                            p_pool, p_delay, p_deadline, p_wake_token, p_signal_name, p_payload_schema,
                            p_required_grant, p_prompt, p_lapsed_invocation)
                     AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev,
                          work_id, lease_id, wait_kind, wait_id, node, state, loops, staged,
                          pool, delay, deadline, wake_token, signal_name, payload_schema,
                          required_grant, prompt, lapsed_invocation)
                ORDER BY u.tenant COLLATE "C", u.wf_name COLLATE "C", u.wf_ver, u.scope COLLATE "C", u.ord
            LOOP
                v_sig_id := NULL;
                v_sig_delivery := NULL;
                v_sig_payload := NULL;
                v_sig_actor := NULL;
                v_sig_at := NULL;

                IF v_item.wait_kind NOT IN (2, 4, 5, 9)
                   OR v_item.wait_id IS NULL
                   OR (v_item.wait_kind = 2 AND v_item.delay IS NULL AND v_item.deadline IS NULL)
                   OR (v_item.wait_kind = 4 AND COALESCE(v_item.signal_name, '') = '')
                   OR (v_item.wait_kind <> 9 AND COALESCE(v_item.pool, '') = '')
                   OR (v_item.delay IS NOT NULL AND v_item.deadline IS NOT NULL) THEN
                    RETURN QUERY SELECT v_item.ord, 15::smallint, NULL::integer, NULL::timestamptz, NULL::timestamptz,
                        NULL::text, NULL::text, NULL::text, NULL::text, NULL::timestamptz;
                    CONTINUE;
                END IF;

                IF NOT p_wait AND NOT (v_item.ord = ANY(v_locked_ords)) THEN
                    IF EXISTS (
                        SELECT 1
                        FROM bifrost_server.workflow_run AS wr
                        WHERE wr.tenant = v_item.tenant
                          AND wr.workflow_name = v_item.wf_name
                          AND wr.workflow_version = v_item.wf_ver
                          AND wr.scope >= v_item.scope
                          AND wr.scope <= v_item.scope
                        ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                        LIMIT 1) THEN
                        RETURN QUERY SELECT v_item.ord, 7::smallint, NULL::integer, NULL::timestamptz, NULL::timestamptz,
                            NULL::text, NULL::text, NULL::text, NULL::text, NULL::timestamptz;
                    ELSE
                        RETURN QUERY SELECT v_item.ord, 10::smallint, NULL::integer, NULL::timestamptz, NULL::timestamptz,
                            NULL::text, NULL::text, NULL::text, NULL::text, NULL::timestamptz;
                    END IF;
                    CONTINUE;
                END IF;

                SELECT k.o_code, k.o_run_id, k.o_revision, k.o_now
                INTO v_code, v_run_id, v_rev, v_now
                FROM bifrost_server.kernel_leave_step_v1(
                    p_service_schema, v_item.tenant, v_item.wf_name, v_item.wf_ver, v_item.scope,
                    v_item.expected_gen, v_item.expected_rev, v_item.work_id, v_item.lease_id,
                    CASE WHEN v_item.wait_kind = 9 THEN 'ReviewRequired' ELSE 'Waiting' END,
                    v_item.node, replace(v_item.wait_id::text, '-', ''), v_item.state, v_item.loops, v_item.staged,
                    p_check_generation, p_wait,
                    p_lapsed_invocation => v_item.lapsed_invocation) AS k;

                IF v_code <> 1 THEN
                    RETURN QUERY SELECT v_item.ord, v_code, v_rev, v_now, NULL::timestamptz,
                        NULL::text, NULL::text, NULL::text, NULL::text, NULL::timestamptz;
                    CONTINUE;
                END IF;

                IF v_defer_lower THEN
                    v_slot_pos := array_position(v_slot_ords, v_item.ord);
                    IF v_slot_pos IS NOT NULL THEN
                        v_freed_pools := array_append(v_freed_pools, v_slot_pools[v_slot_pos]);
                        v_freed_tenants := array_append(v_freed_tenants, v_item.tenant);
                    END IF;
                END IF;

                v_applied_ords := array_append(v_applied_ords, v_item.ord);
                v_applied_run_ids := array_append(v_applied_run_ids, v_run_id);

                v_deadline := COALESCE(v_item.deadline, v_now + v_item.delay);
                PERFORM bifrost_server.open_visit_v1(
                    p_service_schema, v_item.tenant, v_item.wf_name, v_item.wf_ver, v_item.scope,
                    v_item.expected_gen, v_rev, v_item.node, v_item.pool,
                    v_item.wait_kind, v_item.wait_id, v_deadline, v_item.wake_token, v_item.signal_name,
                    v_item.payload_schema, v_item.required_grant, v_item.prompt, v_now);

                IF v_item.wait_kind = 9 THEN
                    DELETE FROM bifrost_server.workflow_queue AS q
                    WHERE q.tenant = v_item.tenant AND q.workflow_name = v_item.wf_name
                      AND q.workflow_version = v_item.wf_ver AND q.scope = v_item.scope;
                ELSE
                    PERFORM bifrost_server.sync_wait_queue_v1(
                        v_run_id, v_item.tenant, v_item.wf_name, v_item.wf_ver, v_item.scope,
                        v_item.expected_gen, v_rev, v_now);
                END IF;

                IF v_item.wait_kind = 4 THEN
                    SELECT s.deduplication_id, COALESCE(s.delivery_id, s.deduplication_id), s.payload, s.actor, s.recorded_at
                    INTO v_sig_id, v_sig_delivery, v_sig_payload, v_sig_actor, v_sig_at
                    FROM bifrost_server.workflow_signal AS s
                    WHERE s.tenant = v_item.tenant
                      AND s.workflow_name = v_item.wf_name
                      AND s.workflow_version = v_item.wf_ver
                      AND s.scope = v_item.scope
                      AND s.signal_name = v_item.signal_name
                      AND NOT s.consumed
                      AND (s.payload_schema = '' OR COALESCE(v_item.payload_schema, '') = '' OR s.payload_schema = v_item.payload_schema)
                      AND (s.awakeable_generation IS NULL OR s.awakeable_generation = v_item.expected_gen)
                    ORDER BY s.signal_sequence ASC
                    LIMIT 1;
                END IF;

                RETURN QUERY SELECT v_item.ord, 1::smallint, v_rev, v_now, v_deadline,
                    v_sig_id, v_sig_delivery, v_sig_payload, v_sig_actor, v_sig_at;
            END LOOP;

            IF v_defer_lower THEN
                PERFORM set_config('bifrost.defer_slot_lower', 'off', true);
                IF cardinality(v_freed_pools) > 0 THEN
                    PERFORM bifrost_server.lower_pool_counts_v1(v_freed_pools, v_freed_tenants);
                END IF;
            END IF;

            IF p_side_ord IS NOT NULL AND cardinality(v_applied_ords) > 0 THEN
                PERFORM bifrost_server.kernel_side_records_v1(
                    v_now, v_applied_ords, v_applied_run_ids, p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope,
                    p_expected_gen, p_expected_rev,
                    p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                    p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
            END IF;
        END
        $function$;
        """;

    private const string StartChildrenBatchV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.start_children_batch_v1(
            p_service_schema text,
            p_ord integer[],
            p_tenant text[],
            p_wf_name text[],
            p_wf_ver integer[],
            p_scope text[],
            p_expected_gen bigint[],
            p_expected_rev integer[],
            p_work_id uuid[],
            p_lease_id uuid[],
            p_wait_kind smallint[],
            p_wait_id uuid[],
            p_node text[],
            p_state text[],
            p_loops text[],
            p_staged text[],
            p_pool text[],
            p_join_node text[],
            p_consume_call_id uuid[],
            p_members text[],
            p_lapsed_invocation uuid[],
            p_eligible_ord integer[],
            p_eligible_id uuid[],
            p_child_ord integer[],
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
            p_child_loops text[],
            p_child_carrier jsonb[],
            p_check_generation boolean DEFAULT true,
            p_wait boolean DEFAULT false,
            p_side_ord integer[] DEFAULT NULL::integer[],
            p_side_kind smallint[] DEFAULT NULL::smallint[],
            p_side_uuid1 uuid[] DEFAULT NULL::uuid[],
            p_side_uuid2 uuid[] DEFAULT NULL::uuid[],
            p_side_uuid3 uuid[] DEFAULT NULL::uuid[],
            p_side_int integer[] DEFAULT NULL::integer[],
            p_side_big bigint[] DEFAULT NULL::bigint[],
            p_side_text1 text[] DEFAULT NULL::text[],
            p_side_text2 text[] DEFAULT NULL::text[],
            p_side_text3 text[] DEFAULT NULL::text[],
            p_side_text4 text[] DEFAULT NULL::text[],
            p_side_text5 text[] DEFAULT NULL::text[],
            p_recovery_installation text DEFAULT NULL::text,
            p_recovery_epoch bigint DEFAULT NULL::bigint)
        RETURNS TABLE(
            o_ord integer,
            o_code smallint,
            o_revision integer,
            o_now timestamptz,
            o_started integer)
        LANGUAGE plpgsql
        SET enable_seqscan TO 'off'
        SET jit TO 'off'
        SET plan_cache_mode TO 'force_generic_plan'
        SET "bifrost.kernel_counts" TO 'on'
        AS $function$
        #variable_conflict use_column
        DECLARE
            v_parent record;
            v_locked_ords integer[];
            v_slot_ords integer[] := ARRAY[]::integer[];
            v_slot_pools text[] := ARRAY[]::text[];
            v_slot_pos integer;
            v_freed_pools text[] := ARRAY[]::text[];
            v_freed_tenants text[] := ARRAY[]::text[];
            v_defer_lower boolean := false;
            v_code smallint;
            v_run_id uuid;
            v_rev integer;
            v_now timestamptz;
            v_count integer;
            v_started integer;
            v_set boolean;
            v_prev_wait uuid;
            v_win_seq bigint;
            v_win_outcome text;
            v_carrier_pools text[];
            v_eligible_ids uuid[];
            v_c record;
            v_cscope text;
            v_refusal smallint;
            v_bad_gen boolean;
            v_applied_ords integer[] := ARRAY[]::integer[];
            v_applied_run_ids uuid[] := ARRAY[]::uuid[];
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF COALESCE(cardinality(p_ord), 0) = 0 THEN
                RETURN;
            END IF;

            IF NOT p_wait THEN
                WITH req AS MATERIALIZED (
                    SELECT u.ord, u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name,
                           u.wf_ver, u.scope COLLATE "C" AS scope, u.work_id
                    FROM unnest(p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope, p_work_id)
                         AS u(ord, tenant, wf_name, wf_ver, scope, work_id)
                    ORDER BY u.tenant COLLATE "C", u.wf_name COLLATE "C", u.wf_ver, u.scope COLLATE "C", u.ord
                ),
                locked_runs AS MATERIALIZED (
                    SELECT r.ord, r.tenant, r.work_id
                    FROM req AS r
                    CROSS JOIN LATERAL (
                        SELECT wr.run_id
                        FROM bifrost_server.workflow_run AS wr
                        WHERE wr.tenant = r.tenant
                          AND wr.workflow_name = r.wf_name
                          AND wr.workflow_version = r.wf_ver
                          AND wr.scope >= r.scope
                          AND wr.scope <= r.scope
                        ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                        LIMIT 1
                        FOR NO KEY UPDATE SKIP LOCKED
                    ) AS held
                ),
                locked_slots AS MATERIALIZED (
                    SELECT l.ord, s.pool
                    FROM locked_runs AS l
                    JOIN bifrost_server.workflow_slot AS s
                      ON s.tenant = l.tenant AND s.work_id = l.work_id
                    ORDER BY s.tenant COLLATE "C", s.work_id
                    FOR UPDATE OF s
                ),
                locked_pools AS MATERIALIZED (
                    SELECT 1
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = ANY(ARRAY(SELECT DISTINCT ls.pool FROM locked_slots AS ls))
                    ORDER BY p.pool COLLATE "C"
                    FOR NO KEY UPDATE OF p
                )
                SELECT COALESCE((SELECT array_agg(l.ord) FROM locked_runs AS l), ARRAY[]::integer[]),
                       COALESCE((SELECT array_agg(ls.ord ORDER BY ls.ord) FROM locked_slots AS ls), ARRAY[]::integer[]),
                       COALESCE((SELECT array_agg(ls.pool ORDER BY ls.ord) FROM locked_slots AS ls), ARRAY[]::text[])
                INTO v_locked_ords, v_slot_ords, v_slot_pools
                FROM (SELECT count(*) FROM locked_pools) AS lp;

                IF cardinality(v_slot_ords) > 0 THEN
                    v_defer_lower := true;
                    PERFORM set_config('bifrost.defer_slot_lower', 'on', true);
                END IF;
            END IF;

            FOR v_parent IN
                SELECT u.ord, u.tenant, u.wf_name, u.wf_ver, u.scope, u.expected_gen, u.expected_rev,
                       u.work_id, u.lease_id, u.wait_kind, u.wait_id, u.node, u.state, u.loops, u.staged,
                       u.pool, u.join_node, u.consume_call_id, u.members, u.lapsed_invocation
                FROM unnest(p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev,
                            p_work_id, p_lease_id, p_wait_kind, p_wait_id, p_node, p_state, p_loops, p_staged,
                            p_pool, p_join_node, p_consume_call_id, p_members, p_lapsed_invocation)
                     AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev,
                          work_id, lease_id, wait_kind, wait_id, node, state, loops, staged,
                          pool, join_node, consume_call_id, members, lapsed_invocation)
                ORDER BY u.tenant COLLATE "C", u.wf_name COLLATE "C", u.wf_ver, u.scope COLLATE "C", u.ord
            LOOP
                IF NOT p_wait AND NOT (v_parent.ord = ANY(v_locked_ords)) THEN
                    IF EXISTS (
                        SELECT 1
                        FROM bifrost_server.workflow_run AS wr
                        WHERE wr.tenant = v_parent.tenant
                          AND wr.workflow_name = v_parent.wf_name
                          AND wr.workflow_version = v_parent.wf_ver
                          AND wr.scope >= v_parent.scope
                          AND wr.scope <= v_parent.scope
                        ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                        LIMIT 1) THEN
                        RETURN QUERY SELECT v_parent.ord, 7::smallint, NULL::integer, NULL::timestamptz, 0;
                    ELSE
                        RETURN QUERY SELECT v_parent.ord, 10::smallint, NULL::integer, NULL::timestamptz, 0;
                    END IF;
                    CONTINUE;
                END IF;

                SELECT count(*)::integer
                INTO v_count
                FROM unnest(COALESCE(p_child_ord, ARRAY[]::integer[])) AS c(ord)
                WHERE c.ord = v_parent.ord;

                SELECT array_agg(e.eid)
                INTO v_eligible_ids
                FROM unnest(COALESCE(p_eligible_ord, ARRAY[]::integer[]), COALESCE(p_eligible_id, ARRAY[]::uuid[]))
                     AS e(ord, eid)
                WHERE e.ord = v_parent.ord;

                IF v_parent.wait_kind NOT IN (7, 8) OR v_parent.wait_id IS NULL OR COALESCE(v_parent.pool, '') = ''
                   OR (v_count = 0 AND v_parent.consume_call_id IS NULL)
                   OR (v_parent.consume_call_id IS NOT NULL AND (v_parent.wait_kind <> 7 OR v_parent.work_id IS NOT NULL OR v_parent.lease_id IS NOT NULL OR v_parent.lapsed_invocation IS NOT NULL))
                   OR (v_parent.members IS NOT NULL AND NOT pg_input_is_valid(v_parent.members, 'jsonb'))
                   OR (v_parent.wait_kind = 8 AND COALESCE(v_parent.join_node, '') = '')
                   OR EXISTS (
                       SELECT 1
                       FROM unnest(p_child_ord, p_child_run_id, p_child_wf_name, p_child_wf_ver, p_child_scope,
                                   p_child_state, p_child_staged, p_child_origin, p_child_invocation_id,
                                   p_child_pool, p_child_call_id, p_child_index, p_child_loops, p_child_node, p_child_carrier)
                            AS c(ord, run_id, wf_name, wf_ver, scope, state, staged, origin, invocation_id,
                                 pool, call_id, idx, loops, node, carrier)
                       WHERE c.ord = v_parent.ord
                         AND (c.run_id IS NULL OR c.wf_name IS NULL OR c.wf_ver IS NULL OR c.scope IS NULL OR c.invocation_id IS NULL
                              OR COALESCE(c.pool, '') = ''
                              OR c.state IS NULL OR NOT pg_input_is_valid(c.state, 'jsonb')
                              OR (COALESCE(c.loops, '') <> '' AND NOT pg_input_is_valid(c.loops, 'jsonb'))
                              OR (COALESCE(c.staged, '') <> '' AND NOT pg_input_is_valid(c.staged, 'jsonb'))
                              OR (COALESCE(c.origin, '') <> '' AND NOT pg_input_is_valid(c.origin, 'jsonb'))
                              OR (v_parent.wait_kind = 7 AND c.call_id IS NULL)
                              OR (v_parent.wait_kind = 8 AND c.idx IS NULL)
                              OR (c.carrier IS NOT NULL AND (COALESCE(c.node, '') = '' OR jsonb_typeof(c.carrier) <> 'object')))) THEN
                    RETURN QUERY SELECT v_parent.ord, 15::smallint, NULL::integer, NULL::timestamptz, 0;
                    CONTINUE;
                END IF;

                SELECT array_agg(c.pool)
                INTO v_carrier_pools
                FROM unnest(p_child_ord, p_child_pool, p_child_carrier) AS c(ord, pool, carrier)
                WHERE c.ord = v_parent.ord AND c.carrier IS NOT NULL;

                IF EXISTS (
                    SELECT 1
                    FROM unnest(p_child_ord, p_child_wf_name, p_child_wf_ver, p_child_scope) AS c(ord, wf_name, wf_ver, scope)
                    CROSS JOIN LATERAL (
                        SELECT 1
                        FROM bifrost_server.workflow_run AS wr
                        WHERE c.ord = v_parent.ord
                          AND wr.tenant = v_parent.tenant
                          AND wr.workflow_name = c.wf_name
                          AND wr.workflow_version = c.wf_ver
                          AND wr.scope >= c.scope
                          AND wr.scope <= c.scope
                        ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                        LIMIT 1
                    ) AS existing_run) THEN
                    RETURN QUERY SELECT v_parent.ord, 8::smallint, NULL::integer, NULL::timestamptz, 0;
                    CONTINUE;
                END IF;

                SELECT k.o_code, k.o_run_id, k.o_revision, k.o_now
                INTO v_code, v_run_id, v_rev, v_now
                FROM bifrost_server.kernel_leave_step_v1(
                    p_service_schema, v_parent.tenant, v_parent.wf_name, v_parent.wf_ver, v_parent.scope,
                    v_parent.expected_gen, v_parent.expected_rev, v_parent.work_id, v_parent.lease_id,
                    'Waiting', v_parent.node, replace(v_parent.wait_id::text, '-', ''),
                    v_parent.state, v_parent.loops, v_parent.staged,
                    p_check_generation, p_wait,
                    p_carrier_pools => v_carrier_pools,
                    p_lapsed_invocation => v_parent.lapsed_invocation) AS k;

                IF v_code <> 1 THEN
                    RETURN QUERY SELECT v_parent.ord, v_code, v_rev, v_now, 0;
                    CONTINUE;
                END IF;

                IF v_parent.wait_kind = 8 THEN
                    INSERT INTO bifrost_server.workflow_join_barrier
                        (barrier_id, service_schema, parent_run_id, tenant, workflow_name, workflow_version, scope, generation,
                         parent_revision, fork_node, join_node, seed_state, loop_iterations, total_arms, remaining_arms, arm_states,
                         opened_at, pool)
                    VALUES (v_parent.wait_id, p_service_schema, v_run_id, v_parent.tenant, v_parent.wf_name, v_parent.wf_ver,
                            v_parent.scope, v_parent.expected_gen, v_rev, v_parent.node, v_parent.join_node,
                            v_parent.state, COALESCE(NULLIF(v_parent.loops, ''), '{}'), v_count, v_count, '[]', v_now, v_parent.pool);
                ELSE
                    v_set := v_count > 1 OR v_eligible_ids IS NOT NULL OR v_parent.consume_call_id IS NOT NULL;
                    v_prev_wait := NULL;
                    v_win_seq := NULL;
                    v_win_outcome := NULL;
                    IF v_parent.consume_call_id IS NOT NULL THEN
                        PERFORM 1
                        FROM bifrost_server.workflow_child_link AS l
                        WHERE l.parent_run_id = v_run_id
                          AND l.parent_generation = v_parent.expected_gen
                          AND l.parent_revision = v_parent.expected_rev
                          AND l.consumed_by_wait_id IS NULL
                        ORDER BY l.call_id
                        FOR UPDATE;

                        UPDATE bifrost_server.workflow_child_wait AS w
                        SET winner_call_id = v_parent.consume_call_id,
                            successor_cursor_id = v_parent.wait_id,
                            resolved_at = v_now
                        WHERE w.parent_run_id = v_run_id
                          AND w.parent_revision = v_parent.expected_rev
                          AND w.parent_generation = v_parent.expected_gen
                          AND w.resolved_at IS NULL
                          AND v_parent.consume_call_id = ANY(w.eligible_ids)
                        RETURNING w.wait_id INTO v_prev_wait;

                        PERFORM bifrost_server.stamp_settlements_v1(v_run_id, v_parent.expected_rev);

                        IF v_prev_wait IS NOT NULL THEN
                            UPDATE bifrost_server.workflow_child_link AS l
                            SET consumed_by_wait_id = v_prev_wait,
                                select_rev = v_parent.expected_rev,
                                select_key = nextval('bifrost_server.workflow_history_key')
                            WHERE l.call_id = v_parent.consume_call_id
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
                        SET wait_id = v_parent.wait_id,
                            parent_revision = v_rev
                        WHERE l.parent_run_id = v_run_id
                          AND l.wait_id = v_prev_wait
                          AND l.consumed_by_wait_id IS NULL;
                    END IF;

                    IF v_set THEN
                        INSERT INTO bifrost_server.workflow_child_wait
                            (wait_id, service_schema, parent_run_id, parent_tenant, parent_workflow_name, parent_workflow_version,
                             parent_scope, parent_generation, parent_node, parent_revision, members_json, eligible_ids, opened_at, pool)
                        VALUES (v_parent.wait_id, p_service_schema, v_run_id, v_parent.tenant, v_parent.wf_name, v_parent.wf_ver,
                                v_parent.scope, v_parent.expected_gen, v_parent.node, v_rev,
                                COALESCE(NULLIF(v_parent.members, ''), '[]'), COALESCE(v_eligible_ids, ARRAY[]::uuid[]), v_now, v_parent.pool);
                    END IF;

                    INSERT INTO bifrost_server.workflow_child_link
                        (call_id, service_schema, parent_run_id, parent_tenant, parent_workflow_name, parent_workflow_version, parent_scope,
                         parent_generation, parent_revision, parent_node, wait_id, item_key, child_workflow_name, child_workflow_version,
                         child_scope, child_generation, child_state_schema, created_at, parent_pool)
                    SELECT c.call_id, p_service_schema, v_run_id, v_parent.tenant, v_parent.wf_name, v_parent.wf_ver, v_parent.scope,
                           v_parent.expected_gen, v_rev, v_parent.node,
                           CASE WHEN v_set THEN v_parent.wait_id END, c.item_key, c.wf_name, c.wf_ver, c.scope, 1,
                           COALESCE(c.state_schema, ''), v_now, v_parent.pool
                    FROM unnest(p_child_ord, p_child_call_id, p_child_item_key, p_child_wf_name, p_child_wf_ver, p_child_scope, p_child_state_schema)
                         AS c(ord, call_id, item_key, wf_name, wf_ver, scope, state_schema)
                    WHERE c.ord = v_parent.ord
                    ORDER BY c.call_id;
                END IF;

                IF v_count > 0 THEN
                    WITH child_gscopes AS MATERIALIZED (
                        SELECT DISTINCT (CASE WHEN p_service_schema = '' THEN 'wf:' || c.wf_name || '@' || c.wf_ver::text || ':' || c.scope ELSE c.scope END) COLLATE "C" AS gscope
                        FROM unnest(p_child_ord, p_child_wf_name, p_child_wf_ver, p_child_scope) AS c(ord, wf_name, wf_ver, scope)
                        WHERE c.ord = v_parent.ord
                        ORDER BY 1
                    ),
                    ensured AS MATERIALIZED (
                        INSERT INTO bifrost_allocation.generation AS existing (tenant, scope, generation)
                        SELECT v_parent.tenant, cg.gscope, 1
                        FROM child_gscopes AS cg
                        ORDER BY cg.gscope
                        ON CONFLICT (tenant, scope) DO UPDATE
                            SET generation = existing.generation
                            WHERE existing.generation IS DISTINCT FROM 1
                        RETURNING generation
                    )
                    SELECT EXISTS (SELECT 1 FROM ensured WHERE generation IS DISTINCT FROM 1)
                    INTO v_bad_gen;

                    IF v_bad_gen THEN
                        RAISE EXCEPTION 'A child run generation already advanced past 1.' USING ERRCODE = 'BFK03';
                    END IF;
                END IF;

                WITH input AS MATERIALIZED (
                    SELECT c.pos, c.wf_name COLLATE "C" AS wf_name, c.wf_ver, c.scope COLLATE "C" AS scope, c.run_id,
                           c.deployment_id, c.digest, COALESCE(c.format, 0::smallint) AS format,
                           NULLIF(c.node, '') AS node, c.effect_scope, c.state,
                           NULLIF(c.staged, '') AS staged, NULLIF(c.origin, '') AS origin,
                           c.invocation_id, c.pool, COALESCE(NULLIF(c.loops, ''), '{}') AS loops, c.carrier
                    FROM unnest(p_child_ord, p_child_wf_name, p_child_wf_ver, p_child_scope, p_child_run_id,
                                p_child_deployment_id, p_child_digest, p_child_format, p_child_node, p_child_effect_scope,
                                p_child_state, p_child_staged, p_child_origin, p_child_invocation_id, p_child_pool,
                                p_child_loops, p_child_carrier)
                         WITH ORDINALITY AS c(ord, wf_name, wf_ver, scope, run_id, deployment_id, digest, format, node,
                                              effect_scope, state, staged, origin, invocation_id, pool, loops, carrier, pos)
                    WHERE c.ord = v_parent.ord AND c.run_id IS NOT NULL
                ),
                inserted AS MATERIALIZED (
                    INSERT INTO bifrost_server.workflow_run (
                        tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest, generation, revision, status,
                        current_node, current_effect_scope, staged_dispatch, started_at, updated_at, service_schema, run_origin, format)
                    SELECT v_parent.tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.run_id,
                           COALESCE(inp.deployment_id, ''), COALESCE(inp.digest, ''),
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
                    SELECT ins.run_id, 1, 1, inp.node, CASE WHEN inp.node IS NOT NULL THEN inp.effect_scope END, inp.state,
                           inp.loops, inp.staged, v_now
                    FROM inserted AS ins
                    JOIN input AS inp ON inp.run_id = ins.run_id
                ),
                queued AS (
                    INSERT INTO bifrost_server.workflow_queue
                        (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                    SELECT inp.pool, v_parent.tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.invocation_id, v_now, NULL, 0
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
                        FROM unnest(p_child_ord, p_child_wf_name, p_child_wf_ver, p_child_scope, p_child_pool, p_child_invocation_id, p_child_carrier)
                             WITH ORDINALITY AS c(ord, wf_name, wf_ver, scope, pool, invocation_id, carrier, pos)
                        WHERE c.ord = v_parent.ord AND c.carrier IS NOT NULL
                        ORDER BY c.pos
                    LOOP
                        v_cscope := CASE WHEN p_service_schema = '' THEN 'wf:' || v_c.wf_name || '@' || v_c.wf_ver::text || ':' || v_c.scope ELSE v_c.scope END;
                        v_refusal := bifrost_server.kernel_carrier_refusal_v1(v_parent.tenant, v_cscope, v_c.pool, v_c.carrier);
                        IF v_refusal IS NOT NULL THEN
                            RAISE EXCEPTION 'The pool of a child refused its carrier with code %.', v_refusal USING ERRCODE = 'BFK05';
                        END IF;

                        IF NOT bifrost_server.kernel_carrier_write_v1(v_parent.tenant, v_cscope, 1, v_c.pool, v_c.invocation_id, v_c.carrier, v_now) THEN
                            RAISE EXCEPTION 'The intent of a child exists already.' USING ERRCODE = 'BFK03';
                        END IF;
                    END LOOP;
                END IF;

                IF v_parent.consume_call_id IS NOT NULL THEN
                    PERFORM bifrost_server.sync_wait_queue_v1(
                        v_run_id, v_parent.tenant, v_parent.wf_name, v_parent.wf_ver, v_parent.scope,
                        v_parent.expected_gen, v_rev, v_now);
                END IF;

                IF v_defer_lower THEN
                    v_slot_pos := array_position(v_slot_ords, v_parent.ord);
                    IF v_slot_pos IS NOT NULL THEN
                        v_freed_pools := array_append(v_freed_pools, v_slot_pools[v_slot_pos]);
                        v_freed_tenants := array_append(v_freed_tenants, v_parent.tenant);
                    END IF;
                END IF;

                v_applied_ords := array_append(v_applied_ords, v_parent.ord);
                v_applied_run_ids := array_append(v_applied_run_ids, v_run_id);
                RETURN QUERY SELECT v_parent.ord, 1::smallint, v_rev, v_now, v_started;
            END LOOP;

            IF v_defer_lower THEN
                PERFORM set_config('bifrost.defer_slot_lower', 'off', true);
                IF cardinality(v_freed_pools) > 0 THEN
                    PERFORM bifrost_server.lower_pool_counts_v1(v_freed_pools, v_freed_tenants);
                END IF;
            END IF;

            IF p_side_ord IS NOT NULL AND cardinality(v_applied_ords) > 0 THEN
                PERFORM bifrost_server.kernel_side_records_v1(
                    v_now, v_applied_ords, v_applied_run_ids, p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope,
                    p_expected_gen, p_expected_rev,
                    p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big,
                    p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
            END IF;
        END
        $function$;
        """;

    private const string DeliverSignalsAndClaimBatchV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.deliver_signals_and_claim_batch_v1(
            p_service_schema text,
            p_pool text,
            p_ord integer[],
            p_tenant text[],
            p_wf_name text[],
            p_wf_ver integer[],
            p_scope text[],
            p_expected_gen bigint[],
            p_expected_rev integer[],
            p_cursor_id uuid[],
            p_dedup_id text[],
            p_signal_name text[],
            p_payload_schema text[],
            p_payload_sha text[],
            p_payload_json text[],
            p_actor text[],
            p_next_status text[],
            p_next_node text[],
            p_next_effect_scope text[],
            p_state_json text[],
            p_loops_json text[],
            p_staged_json text[],
            p_next_invocation uuid[],
            p_next_work uuid[],
            p_next_lease uuid[],
            p_grant_lease boolean[],
            p_lease_duration interval,
            p_pool_cap integer DEFAULT 2147483647,
            p_tenant_cap integer DEFAULT 2147483647,
            p_recovery_installation text DEFAULT NULL::text,
            p_recovery_epoch bigint DEFAULT NULL::bigint)
        RETURNS TABLE(
            o_ord integer,
            o_code smallint,
            o_revision integer,
            o_now timestamptz,
            o_lease_expires_at timestamptz,
            o_admitted boolean)
        LANGUAGE plpgsql
        SET enable_seqscan TO 'off'
        SET jit TO 'off'
        SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
        #variable_conflict use_column
        DECLARE
            v_want_grant boolean := false;
            v_pool_active integer := 0;
            v_pool_added integer := 0;
            v_now timestamptz;
            v_locked_ords integer[];
            v_item record;
            v_run_id uuid;
            v_gen bigint;
            v_rev integer;
            v_status text;
            v_existing_sha text;
            v_existing_name text;
            v_cursor_status text;
            v_cursor_name text;
            v_cursor_timeout timestamptz;
            v_lease_exp timestamptz;
            v_admitted boolean;
            v_tenant_active integer;
            v_admitted_tenants text[] := ARRAY[]::text[];
            v_open_pool integer := 0;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF COALESCE(cardinality(p_ord), 0) = 0 THEN
                RETURN;
            END IF;

            SELECT EXISTS (
                SELECT 1
                FROM unnest(p_grant_lease, p_next_status, p_next_work, p_next_lease) AS u(g, s, w, l)
                WHERE u.g AND u.s = 'Running' AND u.w IS NOT NULL AND u.l IS NOT NULL
            ) INTO v_want_grant;

            IF v_want_grant THEN
                INSERT INTO bifrost_allocation.pool (pool, active_count)
                VALUES (p_pool, 0)
                ON CONFLICT (pool) DO NOTHING;

                SELECT p.active_count
                INTO v_pool_active
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = p_pool
                FOR UPDATE;

                PERFORM 1
                FROM (
                    SELECT DISTINCT u.tenant COLLATE "C" AS tenant
                    FROM unnest(p_tenant, p_grant_lease, p_next_status, p_next_work, p_next_lease) AS u(tenant, g, s, w, l)
                    WHERE u.g AND u.s = 'Running' AND u.w IS NOT NULL AND u.l IS NOT NULL
                    ORDER BY 1
                ) AS dt
                JOIN bifrost_allocation.pool_tenant_active AS pta
                  ON pta.pool = p_pool AND pta.tenant = dt.tenant
                ORDER BY pta.tenant COLLATE "C"
                FOR UPDATE OF pta;
            END IF;

            WITH req AS MATERIALIZED (
                SELECT u.ord, u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name,
                       u.wf_ver, u.scope COLLATE "C" AS scope
                FROM unnest(p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope) AS u(ord, tenant, wf_name, wf_ver, scope)
                ORDER BY u.tenant COLLATE "C", u.wf_name COLLATE "C", u.wf_ver, u.scope COLLATE "C", u.ord
            ),
            locked AS MATERIALIZED (
                SELECT r.ord
                FROM req AS r
                CROSS JOIN LATERAL (
                    SELECT wr.run_id
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = r.tenant
                      AND wr.workflow_name = r.wf_name
                      AND wr.workflow_version = r.wf_ver
                      AND wr.scope >= r.scope
                      AND wr.scope <= r.scope
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE SKIP LOCKED
                ) AS held
            ),
            timing AS MATERIALIZED (
                SELECT CASE WHEN lc.n >= 0 THEN clock_timestamp() END AS now,
                       lc.ords
                FROM (
                    SELECT count(*) AS n,
                           COALESCE(array_agg(l.ord), ARRAY[]::integer[]) AS ords
                    FROM locked AS l
                ) AS lc
            )
            SELECT t.now, t.ords INTO v_now, v_locked_ords FROM timing AS t;

            IF v_want_grant THEN
                SELECT count(*)::integer
                INTO v_open_pool
                FROM (
                    SELECT 1 FROM bifrost_allocation.open_work AS ow
                    WHERE ow.pool = p_pool
                      AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= v_now)
                    LIMIT p_pool_cap
                ) AS active_pool;
                v_pool_active := v_pool_active + v_open_pool;
            END IF;

            FOR v_item IN
                SELECT u.ord, u.tenant, u.wf_name, u.wf_ver, u.scope, u.expected_gen, u.expected_rev,
                       u.cursor_id, u.dedup_id, u.signal_name, u.payload_schema, u.payload_sha, u.payload_json,
                       u.actor, u.next_status, u.next_node, u.next_effect_scope, u.state_json, u.loops_json,
                       u.staged_json, u.next_invocation, u.next_work, u.next_lease, u.grant_lease
                FROM unnest(p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev,
                            p_cursor_id, p_dedup_id, p_signal_name, p_payload_schema, p_payload_sha, p_payload_json,
                            p_actor, p_next_status, p_next_node, p_next_effect_scope, p_state_json, p_loops_json,
                            p_staged_json, p_next_invocation, p_next_work, p_next_lease, p_grant_lease)
                     AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev,
                          cursor_id, dedup_id, signal_name, payload_schema, payload_sha, payload_json,
                          actor, next_status, next_node, next_effect_scope, state_json, loops_json,
                          staged_json, next_invocation, next_work, next_lease, grant_lease)
                ORDER BY u.tenant COLLATE "C", u.wf_name COLLATE "C", u.wf_ver, u.scope COLLATE "C", u.ord
            LOOP
                v_lease_exp := NULL;
                v_admitted := false;

                IF NOT (v_item.ord = ANY(v_locked_ords)) THEN
                    IF EXISTS (
                        SELECT 1
                        FROM bifrost_server.workflow_run AS wr
                        WHERE wr.tenant = v_item.tenant
                          AND wr.workflow_name = v_item.wf_name
                          AND wr.workflow_version = v_item.wf_ver
                          AND wr.scope >= v_item.scope
                          AND wr.scope <= v_item.scope
                        ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                        LIMIT 1) THEN
                        RETURN QUERY SELECT v_item.ord, 7::smallint, 0, v_now, NULL::timestamptz, false;
                    ELSE
                        RETURN QUERY SELECT v_item.ord, 10::smallint, 0, v_now, NULL::timestamptz, false;
                    END IF;
                    CONTINUE;
                END IF;

                SELECT wr.run_id, wr.generation, wr.revision, wr.status
                INTO v_run_id, v_gen, v_rev, v_status
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = v_item.tenant
                  AND wr.workflow_name = v_item.wf_name
                  AND wr.workflow_version = v_item.wf_ver
                  AND wr.scope >= v_item.scope
                  AND wr.scope <= v_item.scope
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                LIMIT 1;

                SELECT ws.payload_sha256, ws.signal_name
                INTO v_existing_sha, v_existing_name
                FROM bifrost_server.workflow_signal AS ws
                WHERE ws.tenant = v_item.tenant
                  AND ws.workflow_name = v_item.wf_name
                  AND ws.workflow_version = v_item.wf_ver
                  AND ws.scope = v_item.scope
                  AND ws.deduplication_id = v_item.dedup_id;

                IF FOUND THEN
                    IF COALESCE(v_existing_sha, '') = COALESCE(v_item.payload_sha, '')
                       AND COALESCE(v_existing_name, '') = COALESCE(v_item.signal_name, '') THEN
                        RETURN QUERY SELECT v_item.ord, 2::smallint, v_rev, v_now, NULL::timestamptz, false;
                    ELSE
                        RETURN QUERY SELECT v_item.ord, 8::smallint, v_rev, v_now, NULL::timestamptz, false;
                    END IF;
                    CONTINUE;
                END IF;

                IF v_gen <> v_item.expected_gen OR v_rev <> v_item.expected_rev OR v_status <> 'Waiting' THEN
                    RETURN QUERY SELECT v_item.ord, 5::smallint, v_rev, v_now, NULL::timestamptz, false;
                    CONTINUE;
                END IF;

                SELECT sc.status, sc.signal_name, sc.timeout_at
                INTO v_cursor_status, v_cursor_name, v_cursor_timeout
                FROM bifrost_server.workflow_signal_cursor AS sc
                WHERE sc.cursor_id = v_item.cursor_id
                  AND sc.tenant = v_item.tenant
                  AND sc.workflow_name = v_item.wf_name
                  AND sc.workflow_version = v_item.wf_ver
                  AND sc.scope = v_item.scope
                  AND sc.generation = v_gen
                  AND sc.revision = v_rev
                FOR UPDATE;

                IF NOT FOUND OR v_cursor_status <> 'Pending' OR v_cursor_name <> v_item.signal_name
                   OR (v_cursor_timeout IS NOT NULL AND v_cursor_timeout <= v_now) THEN
                    RETURN QUERY SELECT v_item.ord, 5::smallint, v_rev, v_now, NULL::timestamptz, false;
                    CONTINUE;
                END IF;

                INSERT INTO bifrost_server.workflow_signal (
                    tenant, workflow_name, workflow_version, scope, deduplication_id,
                    signal_name, payload, consumed, awakeable_generation, recorded_at,
                    service_schema, payload_schema, payload_sha256, actor,
                    consumed_revision, cursor_id, consumed_at, delivery_id, disposition)
                VALUES (
                    v_item.tenant, v_item.wf_name, v_item.wf_ver, v_item.scope, v_item.dedup_id,
                    v_item.signal_name, v_item.payload_json, true, v_gen, v_now,
                    COALESCE(p_service_schema, ''), COALESCE(v_item.payload_schema, ''), COALESCE(v_item.payload_sha, ''), v_item.actor,
                    v_rev + 1, v_item.cursor_id, v_now, v_item.dedup_id, 1);

                UPDATE bifrost_server.workflow_signal_cursor
                SET status = 'Signaled',
                    delivery_id = v_item.dedup_id,
                    actor = v_item.actor,
                    resolved_at = v_now,
                    successor_invocation = v_item.next_invocation
                WHERE cursor_id = v_item.cursor_id
                  AND tenant = v_item.tenant
                  AND workflow_name = v_item.wf_name
                  AND workflow_version = v_item.wf_ver
                  AND scope = v_item.scope
                  AND generation = v_gen
                  AND revision = v_rev;

                DELETE FROM bifrost_server.workflow_queue
                WHERE tenant = v_item.tenant
                  AND workflow_name = v_item.wf_name
                  AND workflow_version = v_item.wf_ver
                  AND scope = v_item.scope;

                IF v_item.grant_lease AND v_item.next_status = 'Running' AND v_item.next_work IS NOT NULL AND v_item.next_lease IS NOT NULL THEN
                    SELECT COALESCE((
                        SELECT pta.active_count
                        FROM bifrost_allocation.pool_tenant_active AS pta
                        WHERE pta.pool = p_pool AND pta.tenant = v_item.tenant), 0)
                        + (SELECT count(*)::integer FROM unnest(v_admitted_tenants) AS at(t) WHERE at.t = v_item.tenant)
                        + (SELECT count(*)::integer FROM (
                            SELECT 1 FROM bifrost_allocation.open_work AS ow
                            WHERE ow.pool = p_pool AND ow.tenant = v_item.tenant
                              AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= v_now)
                            LIMIT p_tenant_cap) AS active_tenant)
                    INTO v_tenant_active;

                    IF (v_pool_active + v_pool_added) < p_pool_cap AND v_tenant_active < p_tenant_cap THEN
                        v_lease_exp := v_now + p_lease_duration;
                        v_admitted := true;
                        v_pool_added := v_pool_added + 1;
                        v_admitted_tenants := array_append(v_admitted_tenants, v_item.tenant);
                    END IF;
                END IF;

                UPDATE bifrost_server.workflow_run
                SET revision = v_rev + 1,
                    status = v_item.next_status,
                    current_node = NULLIF(v_item.next_node, ''),
                    current_effect_scope = NULLIF(v_item.next_effect_scope, ''),
                    staged_dispatch = NULLIF(v_item.staged_json, ''),
                    active_work_id = CASE WHEN v_admitted THEN v_item.next_work ELSE NULL END,
                    lease_id = CASE WHEN v_admitted THEN v_item.next_lease ELSE NULL END,
                    lease_expires_at = v_lease_exp,
                    attempt = 0,
                    updated_at = v_now
                WHERE run_id = v_run_id;

                INSERT INTO bifrost_server.workflow_checkpoint (
                    run_id, revision, generation, node_key, effect_scope,
                    state_envelope, loop_iterations, staged_dispatch, recorded_at)
                VALUES (
                    v_run_id, v_rev + 1, v_gen, NULLIF(v_item.next_node, ''), NULLIF(v_item.next_effect_scope, ''),
                    v_item.state_json, COALESCE(NULLIF(v_item.loops_json, ''), '{}'),
                    NULLIF(v_item.staged_json, ''), v_now);

                IF v_admitted THEN
                    INSERT INTO bifrost_server.workflow_slot (
                        tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                    VALUES (
                        v_item.tenant, v_item.next_work, COALESCE(v_item.next_invocation, v_item.next_work), p_pool,
                        v_item.wf_name, v_item.wf_ver, v_item.scope, v_now);
                ELSIF v_item.next_status = 'Running' AND COALESCE(v_item.next_node, '') <> '' THEN
                    INSERT INTO bifrost_server.workflow_queue (
                        pool, tenant, workflow_name, workflow_version, scope,
                        invocation_id, queued_at, not_before, queue_kind)
                    VALUES (
                        p_pool, v_item.tenant, v_item.wf_name, v_item.wf_ver, v_item.scope,
                        COALESCE(v_item.next_invocation, v_item.next_work, gen_random_uuid()), v_now, NULL::timestamptz, 3::smallint)
                    ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING;
                END IF;

                RETURN QUERY SELECT v_item.ord, 1::smallint, v_rev + 1, v_now, v_lease_exp, v_admitted;
            END LOOP;

            IF v_pool_added > 0 THEN
                UPDATE bifrost_allocation.pool AS p
                SET active_count = p.active_count + d.cnt
                FROM (
                    SELECT p_pool AS pool, count(*)::integer AS cnt
                    FROM unnest(v_admitted_tenants) AS at(t)
                    GROUP BY 1
                ) AS d
                WHERE p.pool = d.pool;

                INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                SELECT p_pool, d.tenant, d.cnt
                FROM (
                    SELECT at.tenant COLLATE "C" AS tenant, count(*)::integer AS cnt
                    FROM unnest(v_admitted_tenants) AS at(tenant)
                    GROUP BY at.tenant COLLATE "C"
                    ORDER BY at.tenant COLLATE "C"
                ) AS d
                ON CONFLICT (pool, tenant) DO UPDATE
                SET active_count = bifrost_allocation.pool_tenant_active.active_count + EXCLUDED.active_count;
            END IF;
        END
        $function$;
        """;

    private const string RecordApprovalsAndClaimBatchV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.record_approvals_and_claim_batch_v1(
            p_pool text,
            p_ord integer[],
            p_tenant text[],
            p_wf_name text[],
            p_wf_ver integer[],
            p_scope text[],
            p_expected_gen bigint[],
            p_expected_rev integer[],
            p_approval_id uuid[],
            p_decision_id uuid[],
            p_decision_status text[],
            p_actor text[],
            p_reason text[],
            p_next_status text[],
            p_next_node text[],
            p_next_effect_scope text[],
            p_state_json text[],
            p_loops_json text[],
            p_staged_json text[],
            p_next_invocation uuid[],
            p_next_work uuid[],
            p_next_lease uuid[],
            p_grant_lease boolean[],
            p_lease_duration interval,
            p_pool_cap integer DEFAULT 2147483647,
            p_tenant_cap integer DEFAULT 2147483647,
            p_recovery_installation text DEFAULT NULL::text,
            p_recovery_epoch bigint DEFAULT NULL::bigint)
        RETURNS TABLE(
            o_ord integer,
            o_code smallint,
            o_revision integer,
            o_now timestamptz,
            o_lease_expires_at timestamptz,
            o_admitted boolean)
        LANGUAGE plpgsql
        SET enable_seqscan TO 'off'
        SET jit TO 'off'
        SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
        #variable_conflict use_column
        DECLARE
            v_want_grant boolean := false;
            v_pool_active integer := 0;
            v_pool_added integer := 0;
            v_now timestamptz;
            v_locked_ords integer[];
            v_item record;
            v_run_id uuid;
            v_gen bigint;
            v_rev integer;
            v_status text;
            v_app_status text;
            v_app_decision uuid;
            v_app_timeout timestamptz;
            v_app_rev integer;
            v_lease_exp timestamptz;
            v_admitted boolean;
            v_tenant_active integer;
            v_admitted_tenants text[] := ARRAY[]::text[];
            v_open_pool integer := 0;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF COALESCE(cardinality(p_ord), 0) = 0 THEN
                RETURN;
            END IF;

            SELECT EXISTS (
                SELECT 1
                FROM unnest(p_grant_lease, p_next_status, p_next_work, p_next_lease) AS u(g, s, w, l)
                WHERE u.g AND u.s = 'Running' AND u.w IS NOT NULL AND u.l IS NOT NULL
            ) INTO v_want_grant;

            IF v_want_grant THEN
                INSERT INTO bifrost_allocation.pool (pool, active_count)
                VALUES (p_pool, 0)
                ON CONFLICT (pool) DO NOTHING;

                SELECT p.active_count
                INTO v_pool_active
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = p_pool
                FOR UPDATE;

                PERFORM 1
                FROM (
                    SELECT DISTINCT u.tenant COLLATE "C" AS tenant
                    FROM unnest(p_tenant, p_grant_lease, p_next_status, p_next_work, p_next_lease) AS u(tenant, g, s, w, l)
                    WHERE u.g AND u.s = 'Running' AND u.w IS NOT NULL AND u.l IS NOT NULL
                    ORDER BY 1
                ) AS dt
                JOIN bifrost_allocation.pool_tenant_active AS pta
                  ON pta.pool = p_pool AND pta.tenant = dt.tenant
                ORDER BY pta.tenant COLLATE "C"
                FOR UPDATE OF pta;
            END IF;

            WITH req AS MATERIALIZED (
                SELECT u.ord, u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name,
                       u.wf_ver, u.scope COLLATE "C" AS scope
                FROM unnest(p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope) AS u(ord, tenant, wf_name, wf_ver, scope)
                ORDER BY u.tenant COLLATE "C", u.wf_name COLLATE "C", u.wf_ver, u.scope COLLATE "C", u.ord
            ),
            locked AS MATERIALIZED (
                SELECT r.ord
                FROM req AS r
                CROSS JOIN LATERAL (
                    SELECT wr.run_id
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = r.tenant
                      AND wr.workflow_name = r.wf_name
                      AND wr.workflow_version = r.wf_ver
                      AND wr.scope >= r.scope
                      AND wr.scope <= r.scope
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE SKIP LOCKED
                ) AS held
            ),
            timing AS MATERIALIZED (
                SELECT CASE WHEN lc.n >= 0 THEN clock_timestamp() END AS now,
                       lc.ords
                FROM (
                    SELECT count(*) AS n,
                           COALESCE(array_agg(l.ord), ARRAY[]::integer[]) AS ords
                    FROM locked AS l
                ) AS lc
            )
            SELECT t.now, t.ords INTO v_now, v_locked_ords FROM timing AS t;

            IF v_want_grant THEN
                SELECT count(*)::integer
                INTO v_open_pool
                FROM (
                    SELECT 1 FROM bifrost_allocation.open_work AS ow
                    WHERE ow.pool = p_pool
                      AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= v_now)
                    LIMIT p_pool_cap
                ) AS active_pool;
                v_pool_active := v_pool_active + v_open_pool;
            END IF;

            FOR v_item IN
                SELECT u.ord, u.tenant, u.wf_name, u.wf_ver, u.scope, u.expected_gen, u.expected_rev,
                       u.approval_id, u.decision_id, u.decision_status, u.actor, u.reason,
                       u.next_status, u.next_node, u.next_effect_scope, u.state_json, u.loops_json,
                       u.staged_json, u.next_invocation, u.next_work, u.next_lease, u.grant_lease
                FROM unnest(p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope, p_expected_gen, p_expected_rev,
                            p_approval_id, p_decision_id, p_decision_status, p_actor, p_reason,
                            p_next_status, p_next_node, p_next_effect_scope, p_state_json, p_loops_json,
                            p_staged_json, p_next_invocation, p_next_work, p_next_lease, p_grant_lease)
                     AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev,
                          approval_id, decision_id, decision_status, actor, reason,
                          next_status, next_node, next_effect_scope, state_json, loops_json,
                          staged_json, next_invocation, next_work, next_lease, grant_lease)
                ORDER BY u.tenant COLLATE "C", u.wf_name COLLATE "C", u.wf_ver, u.scope COLLATE "C", u.ord
            LOOP
                v_lease_exp := NULL;
                v_admitted := false;

                IF NOT (v_item.ord = ANY(v_locked_ords)) THEN
                    IF EXISTS (
                        SELECT 1
                        FROM bifrost_server.workflow_run AS wr
                        WHERE wr.tenant = v_item.tenant
                          AND wr.workflow_name = v_item.wf_name
                          AND wr.workflow_version = v_item.wf_ver
                          AND wr.scope >= v_item.scope
                          AND wr.scope <= v_item.scope
                        ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                        LIMIT 1) THEN
                        RETURN QUERY SELECT v_item.ord, 7::smallint, 0, v_now, NULL::timestamptz, false;
                    ELSE
                        RETURN QUERY SELECT v_item.ord, 10::smallint, 0, v_now, NULL::timestamptz, false;
                    END IF;
                    CONTINUE;
                END IF;

                SELECT wr.run_id, wr.generation, wr.revision, wr.status
                INTO v_run_id, v_gen, v_rev, v_status
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = v_item.tenant
                  AND wr.workflow_name = v_item.wf_name
                  AND wr.workflow_version = v_item.wf_ver
                  AND wr.scope >= v_item.scope
                  AND wr.scope <= v_item.scope
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                LIMIT 1;

                SELECT wa.status, wa.decision_id, wa.timeout_at, wa.revision
                INTO v_app_status, v_app_decision, v_app_timeout, v_app_rev
                FROM bifrost_server.workflow_approval AS wa
                WHERE wa.approval_id = v_item.approval_id
                  AND wa.tenant = v_item.tenant
                  AND wa.workflow_name = v_item.wf_name
                  AND wa.workflow_version = v_item.wf_ver
                  AND wa.scope = v_item.scope
                  AND wa.generation = v_gen
                FOR UPDATE;

                IF NOT FOUND THEN
                    RETURN QUERY SELECT v_item.ord, 10::smallint, v_rev, v_now, NULL::timestamptz, false;
                    CONTINUE;
                END IF;

                IF v_app_status <> 'Pending' THEN
                    IF v_app_decision = v_item.decision_id AND v_app_status = v_item.decision_status THEN
                        RETURN QUERY SELECT v_item.ord, 2::smallint, v_rev, v_now, NULL::timestamptz, false;
                    ELSE
                        RETURN QUERY SELECT v_item.ord, 8::smallint, v_rev, v_now, NULL::timestamptz, false;
                    END IF;
                    CONTINUE;
                END IF;

                IF v_gen <> v_item.expected_gen OR v_rev <> v_item.expected_rev OR v_app_rev <> v_rev OR v_status <> 'Waiting'
                   OR (v_app_timeout IS NOT NULL AND v_app_timeout <= v_now) THEN
                    RETURN QUERY SELECT v_item.ord, 5::smallint, v_rev, v_now, NULL::timestamptz, false;
                    CONTINUE;
                END IF;

                UPDATE bifrost_server.workflow_approval
                SET status = v_item.decision_status,
                    decision_id = v_item.decision_id,
                    actor = v_item.actor,
                    reason = v_item.reason,
                    decided_at = v_now,
                    successor_invocation = v_item.next_invocation
                WHERE approval_id = v_item.approval_id
                  AND tenant = v_item.tenant
                  AND workflow_name = v_item.wf_name
                  AND workflow_version = v_item.wf_ver
                  AND scope = v_item.scope
                  AND generation = v_gen
                  AND revision = v_rev;

                DELETE FROM bifrost_server.workflow_queue
                WHERE tenant = v_item.tenant
                  AND workflow_name = v_item.wf_name
                  AND workflow_version = v_item.wf_ver
                  AND scope = v_item.scope;

                IF v_item.grant_lease AND v_item.next_status = 'Running' AND v_item.next_work IS NOT NULL AND v_item.next_lease IS NOT NULL THEN
                    SELECT COALESCE((
                        SELECT pta.active_count
                        FROM bifrost_allocation.pool_tenant_active AS pta
                        WHERE pta.pool = p_pool AND pta.tenant = v_item.tenant), 0)
                        + (SELECT count(*)::integer FROM unnest(v_admitted_tenants) AS at(t) WHERE at.t = v_item.tenant)
                        + (SELECT count(*)::integer FROM (
                            SELECT 1 FROM bifrost_allocation.open_work AS ow
                            WHERE ow.pool = p_pool AND ow.tenant = v_item.tenant
                              AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= v_now)
                            LIMIT p_tenant_cap) AS active_tenant)
                    INTO v_tenant_active;

                    IF (v_pool_active + v_pool_added) < p_pool_cap AND v_tenant_active < p_tenant_cap THEN
                        v_lease_exp := v_now + p_lease_duration;
                        v_admitted := true;
                        v_pool_added := v_pool_added + 1;
                        v_admitted_tenants := array_append(v_admitted_tenants, v_item.tenant);
                    END IF;
                END IF;

                UPDATE bifrost_server.workflow_run
                SET revision = v_rev + 1,
                    status = v_item.next_status,
                    current_node = NULLIF(v_item.next_node, ''),
                    current_effect_scope = NULLIF(v_item.next_effect_scope, ''),
                    staged_dispatch = NULLIF(v_item.staged_json, ''),
                    active_work_id = CASE WHEN v_admitted THEN v_item.next_work ELSE NULL END,
                    lease_id = CASE WHEN v_admitted THEN v_item.next_lease ELSE NULL END,
                    lease_expires_at = v_lease_exp,
                    attempt = 0,
                    updated_at = v_now
                WHERE run_id = v_run_id;

                INSERT INTO bifrost_server.workflow_checkpoint (
                    run_id, revision, generation, node_key, effect_scope,
                    state_envelope, loop_iterations, staged_dispatch, recorded_at)
                VALUES (
                    v_run_id, v_rev + 1, v_gen, NULLIF(v_item.next_node, ''), NULLIF(v_item.next_effect_scope, ''),
                    v_item.state_json, COALESCE(NULLIF(v_item.loops_json, ''), '{}'),
                    NULLIF(v_item.staged_json, ''), v_now);

                IF v_admitted THEN
                    INSERT INTO bifrost_server.workflow_slot (
                        tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                    VALUES (
                        v_item.tenant, v_item.next_work, COALESCE(v_item.next_invocation, v_item.next_work), p_pool,
                        v_item.wf_name, v_item.wf_ver, v_item.scope, v_now);
                ELSIF v_item.next_status = 'Running' AND COALESCE(v_item.next_node, '') <> '' THEN
                    INSERT INTO bifrost_server.workflow_queue (
                        pool, tenant, workflow_name, workflow_version, scope,
                        invocation_id, queued_at, not_before, queue_kind)
                    VALUES (
                        p_pool, v_item.tenant, v_item.wf_name, v_item.wf_ver, v_item.scope,
                        COALESCE(v_item.next_invocation, v_item.next_work, gen_random_uuid()), v_now, NULL::timestamptz, 3::smallint)
                    ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING;
                END IF;

                RETURN QUERY SELECT v_item.ord, 1::smallint, v_rev + 1, v_now, v_lease_exp, v_admitted;
            END LOOP;

            IF v_pool_added > 0 THEN
                UPDATE bifrost_allocation.pool AS p
                SET active_count = p.active_count + d.cnt
                FROM (
                    SELECT p_pool AS pool, count(*)::integer AS cnt
                    FROM unnest(v_admitted_tenants) AS at(t)
                    GROUP BY 1
                ) AS d
                WHERE p.pool = d.pool;

                INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                SELECT p_pool, d.tenant, d.cnt
                FROM (
                    SELECT at.tenant COLLATE "C" AS tenant, count(*)::integer AS cnt
                    FROM unnest(v_admitted_tenants) AS at(tenant)
                    GROUP BY at.tenant COLLATE "C"
                    ORDER BY at.tenant COLLATE "C"
                ) AS d
                ON CONFLICT (pool, tenant) DO UPDATE
                SET active_count = bifrost_allocation.pool_tenant_active.active_count + EXCLUDED.active_count;
            END IF;
        END
        $function$;
        """;

    private const string FinishParallelArmsAndFoldJoinsBatchV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.finish_parallel_arms_and_fold_joins_batch_v1(
            p_pool text,
            p_ord integer[],
            p_arm_tenant text[],
            p_arm_wf_name text[],
            p_arm_wf_ver integer[],
            p_arm_scope text[],
            p_arm_expected_gen bigint[],
            p_arm_expected_rev integer[],
            p_arm_work_id uuid[],
            p_arm_lease_id uuid[],
            p_arm_status text[],
            p_arm_state_json text[],
            p_arm_loops_json text[],
            p_barrier_id uuid[],
            p_arm_index integer[],
            p_parent_work_id uuid[],
            p_parent_lease_id uuid[],
            p_parent_lease_duration interval,
            p_recovery_installation text DEFAULT NULL::text,
            p_recovery_epoch bigint DEFAULT NULL::bigint)
        RETURNS TABLE(
            o_row_kind smallint,
            o_ord integer,
            o_arm_applied boolean,
            o_join_folded boolean,
            o_parent_run_id uuid,
            o_parent_tenant text,
            o_parent_wf_name text,
            o_parent_wf_ver integer,
            o_parent_scope text,
            o_parent_generation bigint,
            o_parent_revision integer,
            o_parent_node text,
            o_parent_state text,
            o_parent_loops text,
            o_parent_lease_expires_at timestamptz,
            o_arm_index integer,
            o_arm_outcome text,
            o_arm_final_revision integer,
            o_arm_state text)
        LANGUAGE plpgsql
        SET enable_seqscan TO 'off'
        SET jit TO 'off'
        SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
        #variable_conflict use_column
        DECLARE
            v_now timestamptz;
            v_r_ord integer[] := ARRAY[]::integer[];
            v_r_arm_run_id uuid[] := ARRAY[]::uuid[];
            v_r_arm_tenant text[] := ARRAY[]::text[];
            v_r_arm_status text[] := ARRAY[]::text[];
            v_r_arm_final_rev integer[] := ARRAY[]::integer[];
            v_r_barrier_id uuid[] := ARRAY[]::uuid[];
            v_r_arm_index integer[] := ARRAY[]::integer[];
            v_r_parent_work uuid[] := ARRAY[]::uuid[];
            v_r_parent_lease uuid[] := ARRAY[]::uuid[];
            v_r_freed_pool text[] := ARRAY[]::text[];
            v_r_applied boolean[] := ARRAY[]::boolean[];
            v_freed_pools text[] := ARRAY[]::text[];
            v_freed_tenants text[] := ARRAY[]::text[];
            v_b record;
            v_parent_run_id uuid;
            v_parent_gen bigint;
            v_parent_rev integer;
            v_parent_status text;
            v_parent_node text;
            v_parent_state text;
            v_parent_loops text;
            v_parent_lease_exp timestamptz;
            v_folded_ords integer[] := ARRAY[]::integer[];
            v_unapplied integer;
            v_arm_row record;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF COALESCE(cardinality(p_ord), 0) = 0 THEN
                RETURN;
            END IF;

            WITH req AS MATERIALIZED (
                SELECT u.ord, u.arm_tenant COLLATE "C" AS arm_tenant, u.arm_wf_name COLLATE "C" AS arm_wf_name,
                       u.arm_wf_ver, u.arm_scope COLLATE "C" AS arm_scope, u.arm_expected_gen, u.arm_expected_rev,
                       u.arm_work_id, u.arm_lease_id, u.arm_status, u.arm_state_json, u.arm_loops_json,
                       u.barrier_id, u.arm_index, u.parent_work_id, u.parent_lease_id
                FROM unnest(p_ord, p_arm_tenant, p_arm_wf_name, p_arm_wf_ver, p_arm_scope, p_arm_expected_gen,
                            p_arm_expected_rev, p_arm_work_id, p_arm_lease_id, p_arm_status, p_arm_state_json,
                            p_arm_loops_json, p_barrier_id, p_arm_index, p_parent_work_id, p_parent_lease_id)
                     AS u(ord, arm_tenant, arm_wf_name, arm_wf_ver, arm_scope, arm_expected_gen,
                          arm_expected_rev, arm_work_id, arm_lease_id, arm_status, arm_state_json,
                          arm_loops_json, barrier_id, arm_index, parent_work_id, parent_lease_id)
                ORDER BY u.arm_tenant COLLATE "C", u.arm_wf_name COLLATE "C", u.arm_wf_ver, u.arm_scope COLLATE "C", u.ord
            ),
            locked AS MATERIALIZED (
                SELECT r.*, held.run_id AS arm_run_id, held.lease_expires_at AS arm_lease_exp
                FROM req AS r
                CROSS JOIN LATERAL (
                    SELECT wr.run_id, wr.lease_expires_at
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = r.arm_tenant
                      AND wr.workflow_name = r.arm_wf_name
                      AND wr.workflow_version = r.arm_wf_ver
                      AND wr.scope >= r.arm_scope
                      AND wr.scope <= r.arm_scope
                      AND wr.generation = r.arm_expected_gen
                      AND wr.revision = r.arm_expected_rev
                      AND wr.status = 'Running'
                      AND wr.active_work_id = r.arm_work_id
                      AND wr.lease_id = r.arm_lease_id
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE SKIP LOCKED
                ) AS held
            ),
            timing AS MATERIALIZED (
                SELECT CASE WHEN lc.n >= 0 THEN clock_timestamp() END AS now
                FROM (SELECT count(*) AS n FROM locked) AS lc
            ),
            eligible AS MATERIALIZED (
                SELECT l.*, t.now
                FROM locked AS l
                CROSS JOIN timing AS t
                WHERE l.arm_lease_exp > t.now
            ),
            upd_runs AS MATERIALIZED (
                UPDATE bifrost_server.workflow_run AS wr
                SET revision = e.arm_expected_rev + 1,
                    status = e.arm_status,
                    current_node = NULL,
                    current_effect_scope = NULL,
                    staged_dispatch = NULL,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    attempt = 0,
                    updated_at = e.now
                FROM eligible AS e
                WHERE wr.run_id = e.arm_run_id
                RETURNING e.ord, e.arm_run_id
            ),
            ins_cp AS (
                INSERT INTO bifrost_server.workflow_checkpoint (
                    run_id, revision, generation, node_key, effect_scope,
                    state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT e.arm_run_id, e.arm_expected_rev + 1, e.arm_expected_gen, NULL, NULL,
                       e.arm_state_json, COALESCE(NULLIF(e.arm_loops_json, ''), '{}'), NULL, e.now
                FROM eligible AS e
                JOIN upd_runs AS u ON u.ord = e.ord
            ),
            del_slots AS MATERIALIZED (
                DELETE FROM bifrost_server.workflow_slot AS s
                USING eligible AS e
                WHERE s.tenant = e.arm_tenant
                  AND s.work_id = e.arm_work_id
                RETURNING e.ord, s.pool AS freed_pool
            ),
            recorded AS MATERIALIZED (
                SELECT r.ord, e.arm_run_id, r.arm_tenant, r.arm_status, r.arm_expected_rev + 1 AS arm_final_rev,
                       r.barrier_id, r.arm_index, r.parent_work_id, r.parent_lease_id, ds.freed_pool,
                       (u.ord IS NOT NULL) AS applied
                FROM req AS r
                LEFT JOIN eligible AS e ON e.ord = r.ord
                LEFT JOIN upd_runs AS u ON u.ord = r.ord
                LEFT JOIN del_slots AS ds ON ds.ord = r.ord
            )
            SELECT t.now,
                   COALESCE(array_agg(b.ord ORDER BY b.ord), ARRAY[]::integer[]),
                   COALESCE(array_agg(b.arm_run_id ORDER BY b.ord), ARRAY[]::uuid[]),
                   COALESCE(array_agg(b.arm_tenant ORDER BY b.ord), ARRAY[]::text[]),
                   COALESCE(array_agg(b.arm_status ORDER BY b.ord), ARRAY[]::text[]),
                   COALESCE(array_agg(b.arm_final_rev ORDER BY b.ord), ARRAY[]::integer[]),
                   COALESCE(array_agg(b.barrier_id ORDER BY b.ord), ARRAY[]::uuid[]),
                   COALESCE(array_agg(b.arm_index ORDER BY b.ord), ARRAY[]::integer[]),
                   COALESCE(array_agg(b.parent_work_id ORDER BY b.ord), ARRAY[]::uuid[]),
                   COALESCE(array_agg(b.parent_lease_id ORDER BY b.ord), ARRAY[]::uuid[]),
                   COALESCE(array_agg(b.freed_pool ORDER BY b.ord), ARRAY[]::text[]),
                   COALESCE(array_agg(b.applied ORDER BY b.ord), ARRAY[]::boolean[])
            INTO v_now, v_r_ord, v_r_arm_run_id, v_r_arm_tenant, v_r_arm_status, v_r_arm_final_rev,
                 v_r_barrier_id, v_r_arm_index, v_r_parent_work, v_r_parent_lease, v_r_freed_pool, v_r_applied
            FROM recorded AS b
            CROSS JOIN timing AS t
            GROUP BY t.now;

            WITH applied_arms AS MATERIALIZED (
                SELECT b.ord, b.barrier_id, b.arm_index, b.arm_run_id, b.arm_status, b.arm_final_rev
                FROM unnest(v_r_ord, v_r_barrier_id, v_r_arm_index, v_r_arm_run_id, v_r_arm_status, v_r_arm_final_rev, v_r_applied)
                     AS b(ord, barrier_id, arm_index, arm_run_id, arm_status, arm_final_rev, applied)
                WHERE b.applied
            ),
            locked_barriers AS MATERIALIZED (
                SELECT jb.barrier_id, jb.joined, jb.remaining_arms, jb.pool, jb.tenant, jb.workflow_name,
                       jb.workflow_version, jb.scope
                FROM (SELECT DISTINCT barrier_id FROM applied_arms ORDER BY barrier_id) AS db
                JOIN bifrost_server.workflow_join_barrier AS jb ON jb.barrier_id = db.barrier_id
                ORDER BY jb.barrier_id
                FOR UPDATE OF jb
            ),
            ins_outcomes AS MATERIALIZED (
                INSERT INTO bifrost_server.workflow_arm_outcome (
                    barrier_id, arm_index, run_id, outcome, final_revision, settled_at)
                SELECT a.barrier_id, a.arm_index, a.arm_run_id, a.arm_status, a.arm_final_rev, v_now
                FROM applied_arms AS a
                JOIN locked_barriers AS lb ON lb.barrier_id = a.barrier_id AND NOT lb.joined
                ORDER BY a.barrier_id, a.arm_index
                ON CONFLICT (barrier_id, arm_index) DO NOTHING
                RETURNING barrier_id, arm_index, outcome
            ),
            barrier_deltas AS MATERIALIZED (
                SELECT io.barrier_id,
                       count(*)::integer AS dec_count,
                       min(CASE WHEN io.outcome NOT IN ('Succeeded', 'Completed') THEN io.outcome END) AS first_failed
                FROM ins_outcomes AS io
                GROUP BY io.barrier_id
            ),
            upd_barriers AS MATERIALIZED (
                UPDATE bifrost_server.workflow_join_barrier AS jb
                SET remaining_arms = greatest(0, jb.remaining_arms - bd.dec_count),
                    failed_reason = COALESCE(jb.failed_reason, bd.first_failed)
                FROM barrier_deltas AS bd
                WHERE jb.barrier_id = bd.barrier_id
                RETURNING jb.barrier_id, jb.remaining_arms
            )
            SELECT count(*)::integer INTO v_unapplied FROM upd_barriers;

            FOR v_b IN
                WITH batch_arms AS MATERIALIZED (
                    SELECT b.ord, b.barrier_id, b.parent_work_id, b.parent_lease_id, b.freed_pool
                    FROM unnest(v_r_ord, v_r_barrier_id, v_r_parent_work, v_r_parent_lease, v_r_freed_pool, v_r_applied)
                         AS b(ord, barrier_id, parent_work_id, parent_lease_id, freed_pool, applied)
                    WHERE b.applied
                )
                SELECT jb.barrier_id, jb.remaining_arms, jb.joined, jb.pool, jb.tenant,
                       jb.workflow_name, jb.workflow_version, jb.scope,
                       carrier.ord AS carrier_ord,
                       carrier.parent_work_id AS carrier_parent_work,
                       carrier.parent_lease_id AS carrier_parent_lease
                FROM (SELECT DISTINCT barrier_id FROM batch_arms ORDER BY barrier_id) AS db
                JOIN bifrost_server.workflow_join_barrier AS jb ON jb.barrier_id = db.barrier_id
                LEFT JOIN LATERAL (
                    SELECT b0.ord, b0.parent_work_id, b0.parent_lease_id
                    FROM batch_arms AS b0
                    WHERE b0.barrier_id = jb.barrier_id AND b0.freed_pool = p_pool
                    ORDER BY b0.ord DESC
                    LIMIT 1
                ) AS carrier ON TRUE
                WHERE NOT jb.joined AND jb.remaining_arms = 0
                ORDER BY jb.barrier_id
            LOOP
                v_parent_run_id := NULL;
                IF v_b.pool = p_pool AND v_b.carrier_ord IS NOT NULL THEN
                    SELECT wr.run_id, wr.generation, wr.revision, wr.status, wr.current_node
                    INTO v_parent_run_id, v_parent_gen, v_parent_rev, v_parent_status, v_parent_node
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = v_b.tenant
                      AND wr.workflow_name = v_b.workflow_name
                      AND wr.workflow_version = v_b.workflow_version
                      AND wr.scope >= v_b.scope
                      AND wr.scope <= v_b.scope
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE SKIP LOCKED;

                    IF v_parent_run_id IS NOT NULL AND v_parent_status = 'Waiting' THEN
                        v_parent_lease_exp := v_now + p_parent_lease_duration;

                        UPDATE bifrost_server.workflow_run
                        SET status = 'Running',
                            active_work_id = v_b.carrier_parent_work,
                            lease_id = v_b.carrier_parent_lease,
                            lease_expires_at = v_parent_lease_exp,
                            updated_at = v_now
                        WHERE run_id = v_parent_run_id;

                        INSERT INTO bifrost_server.workflow_slot (
                            tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                        VALUES (
                            v_b.tenant, v_b.carrier_parent_work, v_b.barrier_id, p_pool,
                            v_b.workflow_name, v_b.workflow_version, v_b.scope, v_now);

                        v_folded_ords := array_append(v_folded_ords, v_b.carrier_ord);

                        SELECT wc.state_envelope, wc.loop_iterations
                        INTO v_parent_state, v_parent_loops
                        FROM bifrost_server.workflow_checkpoint AS wc
                        WHERE wc.run_id = v_parent_run_id
                        ORDER BY wc.revision DESC
                        LIMIT 1;

                        RETURN QUERY SELECT 1::smallint, v_b.carrier_ord, true, true,
                            v_parent_run_id, v_b.tenant, v_b.workflow_name, v_b.workflow_version, v_b.scope,
                            v_parent_gen, v_parent_rev, v_parent_node, v_parent_state, v_parent_loops,
                            v_parent_lease_exp, NULL::integer, NULL::text, NULL::integer, NULL::text;

                        FOR v_arm_row IN
                            SELECT ao.arm_index, ao.outcome, ao.final_revision, wc.state_envelope
                            FROM bifrost_server.workflow_arm_outcome AS ao
                            LEFT JOIN LATERAL (
                                SELECT wc0.state_envelope
                                FROM bifrost_server.workflow_checkpoint AS wc0
                                WHERE wc0.run_id = ao.run_id
                                  AND wc0.revision = ao.final_revision
                                LIMIT 1
                            ) AS wc ON TRUE
                            WHERE ao.barrier_id = v_b.barrier_id
                            ORDER BY ao.arm_index
                        LOOP
                            RETURN QUERY SELECT 2::smallint, v_b.carrier_ord, true, true,
                                NULL::uuid, NULL::text, NULL::text, NULL::integer, NULL::text,
                                NULL::bigint, NULL::integer, NULL::text, NULL::text, NULL::text,
                                NULL::timestamptz, v_arm_row.arm_index, v_arm_row.outcome,
                                v_arm_row.final_revision, v_arm_row.state_envelope;
                        END LOOP;

                        CONTINUE;
                    END IF;
                END IF;

                IF v_b.pool <> '' THEN
                    INSERT INTO bifrost_server.workflow_queue AS q (
                        pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                    VALUES (
                        v_b.pool, v_b.tenant, v_b.workflow_name, v_b.workflow_version,
                        v_b.scope, v_b.barrier_id, v_now, v_now, 6::smallint)
                    ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                    SET pool = EXCLUDED.pool,
                        invocation_id = EXCLUDED.invocation_id,
                        queued_at = EXCLUDED.queued_at,
                        not_before = EXCLUDED.not_before,
                        queue_kind = 6
                    WHERE q.queue_kind IN (4, 5);
                END IF;
            END LOOP;

            SELECT array_agg(b.freed_pool), array_agg(b.arm_tenant)
            INTO v_freed_pools, v_freed_tenants
            FROM unnest(v_r_ord, v_r_arm_tenant, v_r_freed_pool, v_r_applied)
                 AS b(ord, arm_tenant, freed_pool, applied)
            WHERE b.applied
              AND b.freed_pool IS NOT NULL
              AND NOT (b.ord = ANY(v_folded_ords));

            IF v_freed_pools IS NOT NULL AND cardinality(v_freed_pools) > 0 THEN
                PERFORM bifrost_server.lower_pool_counts_v1(v_freed_pools, v_freed_tenants);
            END IF;

            RETURN QUERY
            SELECT 1::smallint, b.ord, b.applied, false,
                   NULL::uuid, NULL::text, NULL::text, NULL::integer, NULL::text,
                   NULL::bigint, NULL::integer, NULL::text, NULL::text, NULL::text,
                   NULL::timestamptz, NULL::integer, NULL::text, NULL::integer, NULL::text
            FROM unnest(v_r_ord, v_r_applied) AS b(ord, applied)
            WHERE NOT (b.ord = ANY(v_folded_ords))
            ORDER BY b.ord;
        END
        $function$;
        """;

    private const string KernelSideRecordsV1 = """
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

            IF 7 = ANY(v_kind) THEN
                WITH consumed_signals AS MATERIALIZED (
                    UPDATE bifrost_server.workflow_signal AS ws
                    SET consumed = true,
                        consumed_revision = s.rev,
                        consumed_at = p_now
                    FROM unnest(v_kind, v_tenant, v_name, v_ver, v_scope, v_rev, v_t1, v_t2)
                         AS s(kind, tenant, wf_name, wf_ver, scope, rev, signal_name, dedup_id)
                    WHERE s.kind = 7
                      AND ws.tenant = s.tenant
                      AND ws.workflow_name = s.wf_name
                      AND ws.workflow_version = s.wf_ver
                      AND ws.scope = s.scope
                      AND ws.signal_name = s.signal_name
                      AND ws.deduplication_id = s.dedup_id
                      AND NOT ws.consumed
                    RETURNING ws.tenant, ws.workflow_name, ws.workflow_version, ws.scope,
                              ws.signal_name, ws.deduplication_id, ws.payload_schema, ws.actor
                ),
                folded_waits AS MATERIALIZED (
                    SELECT s.run_id, s.svc, s.tenant, s.wf_name, s.wf_ver, s.scope, s.rev, s.gen,
                           s.u1 AS cursor_id, s.u2 AS successor_inv,
                           s.t1 AS signal_name, s.t2 AS dedup_id,
                           s.t3 AS wait_node, s.t4 AS wait_state, s.t5 AS wait_loops
                    FROM unnest(v_kind, v_run, v_schema, v_tenant, v_name, v_ver, v_scope, v_rev, v_gen, v_u1, v_u2, v_t1, v_t2, v_t3, v_t4, v_t5)
                         AS s(kind, run_id, svc, tenant, wf_name, wf_ver, scope, rev, gen, u1, u2, t1, t2, t3, t4, t5)
                    WHERE s.kind = 7
                      AND COALESCE(s.t3, '') <> ''
                ),
                shifted_cp AS (
                    UPDATE bifrost_server.workflow_checkpoint AS wc
                    SET revision = fw.rev + 1
                    FROM folded_waits AS fw
                    WHERE wc.run_id = fw.run_id
                      AND wc.revision = fw.rev
                    RETURNING wc.run_id, wc.state_envelope, wc.loop_iterations
                ),
                inserted_wait_cp AS (
                    INSERT INTO bifrost_server.workflow_checkpoint
                        (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                    SELECT fw.run_id, fw.rev, fw.gen, fw.wait_node, NULL,
                           COALESCE(NULLIF(fw.wait_state, ''), sc.state_envelope),
                           COALESCE(NULLIF(fw.wait_loops, ''), sc.loop_iterations),
                           NULL, p_now
                    FROM folded_waits AS fw
                    JOIN shifted_cp AS sc ON sc.run_id = fw.run_id
                    ON CONFLICT (run_id, revision) DO NOTHING
                ),
                inserted_wait_cursor AS (
                    INSERT INTO bifrost_server.workflow_signal_cursor
                        (cursor_id, service_schema, tenant, workflow_name, workflow_version, scope, generation, revision,
                         node_key, signal_name, payload_schema, opened_at, timeout_at, wake_token, status, delivery_id, actor, resolved_at, successor_invocation)
                    SELECT COALESCE(fw.cursor_id, gen_random_uuid()), COALESCE(fw.svc, ''),
                           fw.tenant, fw.wf_name, fw.wf_ver, fw.scope, fw.gen, fw.rev,
                           fw.wait_node, COALESCE(fw.signal_name, ''), COALESCE(cs.payload_schema, ''),
                           p_now, NULL, NULL, 'Signaled', fw.dedup_id, cs.actor, p_now, fw.successor_inv
                    FROM folded_waits AS fw
                    JOIN shifted_cp AS sc ON sc.run_id = fw.run_id
                    LEFT JOIN consumed_signals AS cs
                      ON cs.tenant = fw.tenant
                     AND cs.workflow_name = fw.wf_name
                     AND cs.workflow_version = fw.wf_ver
                     AND cs.scope = fw.scope
                     AND cs.signal_name = fw.signal_name
                     AND cs.deduplication_id = fw.dedup_id
                    ON CONFLICT (cursor_id) DO NOTHING
                )
                UPDATE bifrost_server.workflow_run AS wr
                SET revision = fw.rev + 1
                FROM folded_waits AS fw
                JOIN shifted_cp AS sc ON sc.run_id = fw.run_id
                WHERE wr.run_id = fw.run_id
                  AND wr.revision = fw.rev;
            END IF;
        END
        $kernel$;
        """;

    /// <inheritdoc/>
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(SchemaDdlAndTriggerSplit);
        migrationBuilder.Sql(DropRetiredFunctions);
        migrationBuilder.Sql(AdvanceLeasesV2);
        migrationBuilder.Sql(ClaimQueuedLeasesV2);
        migrationBuilder.Sql(ClaimExpiredLeasesV2);
        migrationBuilder.Sql(ClaimDueWaitsV2);
        migrationBuilder.Sql(ClaimEmissionRelaysV1);
        migrationBuilder.Sql(DeliverSignalsBatchV1);
        migrationBuilder.Sql(EnqueueCallerTxRunV1);
        migrationBuilder.Sql(FinishCarriersV2);
        migrationBuilder.Sql(HandOffCrossPoolV1);
        migrationBuilder.Sql(HandOffLeaseCompactV1);
        migrationBuilder.Sql(HandOffLeaseV2);
        migrationBuilder.Sql(HandOffV2);
        migrationBuilder.Sql(ParkCarrierV1);
        migrationBuilder.Sql(ParkTimedWaitV1);
        migrationBuilder.Sql(RotateCarrierV1);
        migrationBuilder.Sql(RotateStepLeasesBatchV1);
        migrationBuilder.Sql(StampHeldSettlementsV1);
        migrationBuilder.Sql(WriteAttemptStepMemosBatchV1);
        migrationBuilder.Sql(YieldCarrierV1);
        migrationBuilder.Sql(ApplyWaitInputsV1);
        migrationBuilder.Sql(CommitTransitionV1);
        migrationBuilder.Sql(KernelAdvanceWaitingV1);
        migrationBuilder.Sql(KernelLeaveStepV1);
        migrationBuilder.Sql(KernelLockForOperatorV1);
        migrationBuilder.Sql(MaterializeCarrierV2);
        migrationBuilder.Sql(MigrateRunV1);
        migrationBuilder.Sql(AbandonRunV1);
        migrationBuilder.Sql(ReadWakePlanV1);
        migrationBuilder.Sql(RecordNoProgressFaultV1);
        migrationBuilder.Sql(StartCarriedV1);
        migrationBuilder.Sql(RegisterWaitsBatchV1);
        migrationBuilder.Sql(StartChildrenBatchV1);
        migrationBuilder.Sql(DeliverSignalsAndClaimBatchV1);
        migrationBuilder.Sql(RecordApprovalsAndClaimBatchV1);
        migrationBuilder.Sql(FinishParallelArmsAndFoldJoinsBatchV1);
        migrationBuilder.Sql(KernelSideRecordsV1);
    }

    /// <inheritdoc/>
    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
