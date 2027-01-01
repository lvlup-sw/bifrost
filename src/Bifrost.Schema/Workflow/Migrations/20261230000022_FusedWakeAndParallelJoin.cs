// =============================================================================
// <copyright file="20261230000022_FusedWakeAndParallelJoin.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Adds <c>bifrost_server.deliver_signal_and_claim_v1</c>,
/// <c>bifrost_server.record_approval_and_claim_v1</c>, and
/// <c>bifrost_server.finish_parallel_arm_and_fold_join_v1</c> to achieve the minimum-barrier
/// commit floor (<c>k_min = 2</c> post-signal commits and <c>0</c> <c>QueueKindRunReady</c>
/// poll sweeps on single-pool parallel forks, #770 PR 4.2).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261230000022_FusedWakeAndParallelJoin")]
internal sealed class FusedWakeAndParallelJoin : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    private const string DeliverSignalAndClaimV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.deliver_signal_and_claim_v1(
            p_service_schema text,
            p_pool text,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_expected_gen bigint,
            p_expected_rev integer,
            p_cursor_id uuid,
            p_dedup_id text,
            p_signal_name text,
            p_payload_schema text,
            p_payload_sha text,
            p_payload_json text,
            p_actor text,
            p_next_status text,
            p_next_node text,
            p_next_effect_scope text,
            p_state_json text,
            p_loops_json text,
            p_staged_json text,
            p_next_invocation uuid,
            p_next_work uuid,
            p_next_lease uuid,
            p_grant_lease boolean,
            p_lease_duration interval,
            p_pool_cap integer DEFAULT 2147483647,
            p_tenant_cap integer DEFAULT 2147483647,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (
            o_code smallint,
            o_revision integer,
            o_now timestamptz,
            o_lease_expires_at timestamptz,
            o_admitted boolean)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_custom_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_run_id uuid;
            v_gen bigint;
            v_rev integer;
            v_status text;
            v_now timestamptz;
            v_existing_sha text;
            v_existing_name text;
            v_cursor_status text;
            v_cursor_name text;
            v_cursor_timeout timestamptz;
            v_lease_exp timestamptz;
            v_admitted boolean := false;
            v_pool_active integer := 0;
            v_tenant_active integer := 0;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF p_grant_lease AND p_next_status = 'Running' AND p_next_work IS NOT NULL AND p_next_lease IS NOT NULL THEN
                INSERT INTO bifrost_allocation.pool (pool, active_count)
                VALUES (p_pool, 0)
                ON CONFLICT (pool) DO NOTHING;

                SELECT p.active_count
                INTO v_pool_active
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = p_pool
                FOR UPDATE;

                SELECT COALESCE(pta.active_count, 0)
                INTO v_tenant_active
                FROM bifrost_allocation.pool_tenant_active AS pta
                WHERE pta.pool = p_pool AND pta.tenant = p_tenant
                FOR UPDATE;

                v_tenant_active := COALESCE(v_tenant_active, 0);
            END IF;

            SELECT wr.run_id, wr.generation, wr.revision, wr.status
            INTO v_run_id, v_gen, v_rev, v_status
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = p_tenant
              AND wr.workflow_name = p_wf_name
              AND wr.workflow_version = p_wf_ver
              AND wr.scope >= p_scope
              AND wr.scope <= p_scope
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE;

            v_now := clock_timestamp();

            IF v_run_id IS NULL THEN
                RETURN QUERY SELECT 10::smallint, 0, v_now, NULL::timestamptz, false;
                RETURN;
            END IF;

            SELECT ws.payload_sha256, ws.signal_name
            INTO v_existing_sha, v_existing_name
            FROM bifrost_server.workflow_signal AS ws
            WHERE ws.tenant = p_tenant
              AND ws.workflow_name = p_wf_name
              AND ws.workflow_version = p_wf_ver
              AND ws.scope = p_scope
              AND ws.deduplication_id = p_dedup_id;

            IF FOUND THEN
                IF COALESCE(v_existing_sha, '') = COALESCE(p_payload_sha, '')
                   AND COALESCE(v_existing_name, '') = COALESCE(p_signal_name, '') THEN
                    RETURN QUERY SELECT 2::smallint, v_rev, v_now, NULL::timestamptz, false;
                ELSE
                    RETURN QUERY SELECT 8::smallint, v_rev, v_now, NULL::timestamptz, false;
                END IF;
                RETURN;
            END IF;

            IF v_gen <> p_expected_gen OR v_rev <> p_expected_rev OR v_status <> 'Waiting' THEN
                RETURN QUERY SELECT 5::smallint, v_rev, v_now, NULL::timestamptz, false;
                RETURN;
            END IF;

            SELECT sc.status, sc.signal_name, sc.timeout_at
            INTO v_cursor_status, v_cursor_name, v_cursor_timeout
            FROM bifrost_server.workflow_signal_cursor AS sc
            WHERE sc.cursor_id = p_cursor_id
              AND sc.tenant = p_tenant
              AND sc.workflow_name = p_wf_name
              AND sc.workflow_version = p_wf_ver
              AND sc.scope = p_scope
              AND sc.generation = v_gen
              AND sc.revision = v_rev
            FOR UPDATE;

            IF NOT FOUND OR v_cursor_status <> 'Pending' OR v_cursor_name <> p_signal_name
               OR (v_cursor_timeout IS NOT NULL AND v_cursor_timeout <= v_now) THEN
                RETURN QUERY SELECT 5::smallint, v_rev, v_now, NULL::timestamptz, false;
                RETURN;
            END IF;

            INSERT INTO bifrost_server.workflow_signal (
                tenant, workflow_name, workflow_version, scope, deduplication_id,
                signal_name, payload, consumed, awakeable_generation, recorded_at,
                service_schema, payload_schema, payload_sha256, actor,
                consumed_revision, cursor_id, consumed_at, delivery_id, disposition)
            VALUES (
                p_tenant, p_wf_name, p_wf_ver, p_scope, p_dedup_id,
                p_signal_name, p_payload_json::jsonb, true, v_gen, v_now,
                COALESCE(p_service_schema, ''), COALESCE(p_payload_schema, ''), COALESCE(p_payload_sha, ''), p_actor,
                v_rev + 1, p_cursor_id, v_now, p_dedup_id, 1);

            UPDATE bifrost_server.workflow_signal_cursor
            SET status = 'Signaled',
                delivery_id = p_dedup_id,
                actor = p_actor,
                resolved_at = v_now,
                successor_invocation = p_next_invocation
            WHERE cursor_id = p_cursor_id;

            DELETE FROM bifrost_server.workflow_queue
            WHERE tenant = p_tenant
              AND workflow_name = p_wf_name
              AND workflow_version = p_wf_ver
              AND scope = p_scope;

            IF p_grant_lease AND p_next_status = 'Running' AND p_next_work IS NOT NULL AND p_next_lease IS NOT NULL THEN
                v_pool_active := v_pool_active + (SELECT count(*)::int FROM (
                    SELECT 1 FROM bifrost_allocation.open_work AS ow
                    WHERE ow.pool = p_pool
                      AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= v_now)
                    LIMIT p_pool_cap) AS active_pool);
                v_tenant_active := v_tenant_active + (SELECT count(*)::int FROM (
                    SELECT 1 FROM bifrost_allocation.open_work AS ow
                    WHERE ow.pool = p_pool AND ow.tenant = p_tenant
                      AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= v_now)
                    LIMIT p_tenant_cap) AS active_tenant);
                IF v_pool_active < p_pool_cap AND v_tenant_active < p_tenant_cap THEN
                    v_lease_exp := v_now + p_lease_duration;
                    v_admitted := true;
                END IF;
            END IF;

            UPDATE bifrost_server.workflow_run
            SET revision = v_rev + 1,
                status = p_next_status,
                current_node = NULLIF(p_next_node, ''),
                current_effect_scope = NULLIF(p_next_effect_scope, ''),
                staged_dispatch = NULLIF(p_staged_json, '')::jsonb,
                active_work_id = CASE WHEN v_admitted THEN p_next_work ELSE NULL END,
                lease_id = CASE WHEN v_admitted THEN p_next_lease ELSE NULL END,
                lease_expires_at = v_lease_exp,
                attempt = 0,
                updated_at = v_now
            WHERE run_id = v_run_id;

            INSERT INTO bifrost_server.workflow_checkpoint (
                run_id, revision, generation, node_key, effect_scope,
                state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (
                v_run_id, v_rev + 1, v_gen, NULLIF(p_next_node, ''), NULLIF(p_next_effect_scope, ''),
                p_state_json::jsonb, COALESCE(NULLIF(p_loops_json, ''), '{}')::jsonb,
                NULLIF(p_staged_json, '')::jsonb, v_now);

            IF v_admitted THEN
                INSERT INTO bifrost_server.workflow_slot (
                    tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                VALUES (
                    p_tenant, p_next_work, COALESCE(p_next_invocation, p_next_work), p_pool,
                    p_wf_name, p_wf_ver, p_scope, v_now);

                UPDATE bifrost_allocation.pool
                SET active_count = active_count + 1
                WHERE pool = p_pool;

                INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                VALUES (p_pool, p_tenant, 1)
                ON CONFLICT (pool, tenant) DO UPDATE
                SET active_count = bifrost_allocation.pool_tenant_active.active_count + 1;
            ELSIF p_next_status = 'Running' AND COALESCE(p_next_node, '') <> '' THEN
                INSERT INTO bifrost_server.workflow_queue (
                    pool, tenant, workflow_name, workflow_version, scope,
                    invocation_id, queued_at, not_before, queue_kind)
                VALUES (
                    p_pool, p_tenant, p_wf_name, p_wf_ver, p_scope,
                    COALESCE(p_next_invocation, p_next_work, gen_random_uuid()), v_now, NULL::timestamptz, 3::smallint)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING;
            END IF;

            RETURN QUERY SELECT 1::smallint, v_rev + 1, v_now, v_lease_exp, v_admitted;
        END;
        $kernel$;
        """;

    private const string RecordApprovalAndClaimV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.record_approval_and_claim_v1(
            p_pool text,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_expected_gen bigint,
            p_expected_rev integer,
            p_approval_id uuid,
            p_decision_id uuid,
            p_decision_status text,
            p_actor text,
            p_reason text,
            p_next_status text,
            p_next_node text,
            p_next_effect_scope text,
            p_state_json text,
            p_loops_json text,
            p_staged_json text,
            p_next_invocation uuid,
            p_next_work uuid,
            p_next_lease uuid,
            p_grant_lease boolean,
            p_lease_duration interval,
            p_pool_cap integer DEFAULT 2147483647,
            p_tenant_cap integer DEFAULT 2147483647,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (
            o_code smallint,
            o_revision integer,
            o_now timestamptz,
            o_lease_expires_at timestamptz,
            o_admitted boolean)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_custom_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_run_id uuid;
            v_gen bigint;
            v_rev integer;
            v_status text;
            v_now timestamptz;
            v_app_status text;
            v_app_decision uuid;
            v_app_timeout timestamptz;
            v_app_rev integer;
            v_lease_exp timestamptz;
            v_admitted boolean := false;
            v_pool_active integer := 0;
            v_tenant_active integer := 0;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF p_grant_lease AND p_next_status = 'Running' AND p_next_work IS NOT NULL AND p_next_lease IS NOT NULL THEN
                INSERT INTO bifrost_allocation.pool (pool, active_count)
                VALUES (p_pool, 0)
                ON CONFLICT (pool) DO NOTHING;

                SELECT p.active_count
                INTO v_pool_active
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = p_pool
                FOR UPDATE;

                SELECT COALESCE(pta.active_count, 0)
                INTO v_tenant_active
                FROM bifrost_allocation.pool_tenant_active AS pta
                WHERE pta.pool = p_pool AND pta.tenant = p_tenant
                FOR UPDATE;

                v_tenant_active := COALESCE(v_tenant_active, 0);
            END IF;

            SELECT wr.run_id, wr.generation, wr.revision, wr.status
            INTO v_run_id, v_gen, v_rev, v_status
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = p_tenant
              AND wr.workflow_name = p_wf_name
              AND wr.workflow_version = p_wf_ver
              AND wr.scope >= p_scope
              AND wr.scope <= p_scope
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE;

            v_now := clock_timestamp();

            IF v_run_id IS NULL THEN
                RETURN QUERY SELECT 10::smallint, 0, v_now, NULL::timestamptz, false;
                RETURN;
            END IF;

            SELECT wa.status, wa.decision_id, wa.timeout_at, wa.revision
            INTO v_app_status, v_app_decision, v_app_timeout, v_app_rev
            FROM bifrost_server.workflow_approval AS wa
            WHERE wa.approval_id = p_approval_id
              AND wa.tenant = p_tenant
              AND wa.workflow_name = p_wf_name
              AND wa.workflow_version = p_wf_ver
              AND wa.scope = p_scope
              AND wa.generation = v_gen
            FOR UPDATE;

            IF NOT FOUND THEN
                RETURN QUERY SELECT 10::smallint, v_rev, v_now, NULL::timestamptz, false;
                RETURN;
            END IF;

            IF v_app_status <> 'Pending' THEN
                IF v_app_decision = p_decision_id AND v_app_status = p_decision_status THEN
                    RETURN QUERY SELECT 2::smallint, v_rev, v_now, NULL::timestamptz, false;
                ELSE
                    RETURN QUERY SELECT 8::smallint, v_rev, v_now, NULL::timestamptz, false;
                END IF;
                RETURN;
            END IF;

            IF v_gen <> p_expected_gen OR v_rev <> p_expected_rev OR v_app_rev <> v_rev OR v_status <> 'Waiting'
               OR (v_app_timeout IS NOT NULL AND v_app_timeout <= v_now) THEN
                RETURN QUERY SELECT 5::smallint, v_rev, v_now, NULL::timestamptz, false;
                RETURN;
            END IF;

            UPDATE bifrost_server.workflow_approval
            SET status = p_decision_status,
                decision_id = p_decision_id,
                actor = p_actor,
                reason = p_reason,
                decided_at = v_now,
                successor_invocation = p_next_invocation
            WHERE approval_id = p_approval_id;

            DELETE FROM bifrost_server.workflow_queue
            WHERE tenant = p_tenant
              AND workflow_name = p_wf_name
              AND workflow_version = p_wf_ver
              AND scope = p_scope;

            IF p_grant_lease AND p_next_status = 'Running' AND p_next_work IS NOT NULL AND p_next_lease IS NOT NULL THEN
                v_pool_active := v_pool_active + (SELECT count(*)::int FROM (
                    SELECT 1 FROM bifrost_allocation.open_work AS ow
                    WHERE ow.pool = p_pool
                      AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= v_now)
                    LIMIT p_pool_cap) AS active_pool);
                v_tenant_active := v_tenant_active + (SELECT count(*)::int FROM (
                    SELECT 1 FROM bifrost_allocation.open_work AS ow
                    WHERE ow.pool = p_pool AND ow.tenant = p_tenant
                      AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= v_now)
                    LIMIT p_tenant_cap) AS active_tenant);
                IF v_pool_active < p_pool_cap AND v_tenant_active < p_tenant_cap THEN
                    v_lease_exp := v_now + p_lease_duration;
                    v_admitted := true;
                END IF;
            END IF;

            UPDATE bifrost_server.workflow_run
            SET revision = v_rev + 1,
                status = p_next_status,
                current_node = NULLIF(p_next_node, ''),
                current_effect_scope = NULLIF(p_next_effect_scope, ''),
                staged_dispatch = NULLIF(p_staged_json, '')::jsonb,
                active_work_id = CASE WHEN v_admitted THEN p_next_work ELSE NULL END,
                lease_id = CASE WHEN v_admitted THEN p_next_lease ELSE NULL END,
                lease_expires_at = v_lease_exp,
                attempt = 0,
                updated_at = v_now
            WHERE run_id = v_run_id;

            INSERT INTO bifrost_server.workflow_checkpoint (
                run_id, revision, generation, node_key, effect_scope,
                state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (
                v_run_id, v_rev + 1, v_gen, NULLIF(p_next_node, ''), NULLIF(p_next_effect_scope, ''),
                p_state_json::jsonb, COALESCE(NULLIF(p_loops_json, ''), '{}')::jsonb,
                NULLIF(p_staged_json, '')::jsonb, v_now);

            IF v_admitted THEN
                INSERT INTO bifrost_server.workflow_slot (
                    tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                VALUES (
                    p_tenant, p_next_work, COALESCE(p_next_invocation, p_next_work), p_pool,
                    p_wf_name, p_wf_ver, p_scope, v_now);

                UPDATE bifrost_allocation.pool
                SET active_count = active_count + 1
                WHERE pool = p_pool;

                INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                VALUES (p_pool, p_tenant, 1)
                ON CONFLICT (pool, tenant) DO UPDATE
                SET active_count = bifrost_allocation.pool_tenant_active.active_count + 1;
            ELSIF p_next_status = 'Running' AND COALESCE(p_next_node, '') <> '' THEN
                INSERT INTO bifrost_server.workflow_queue (
                    pool, tenant, workflow_name, workflow_version, scope,
                    invocation_id, queued_at, not_before, queue_kind)
                VALUES (
                    p_pool, p_tenant, p_wf_name, p_wf_ver, p_scope,
                    COALESCE(p_next_invocation, p_next_work, gen_random_uuid()), v_now, NULL::timestamptz, 3::smallint)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING;
            END IF;

            RETURN QUERY SELECT 1::smallint, v_rev + 1, v_now, v_lease_exp, v_admitted;
        END;
        $kernel$;
        """;

    private const string FinishParallelArmAndFoldJoinV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.finish_parallel_arm_and_fold_join_v1(
            p_pool text,
            p_arm_tenant text,
            p_arm_wf_name text,
            p_arm_wf_ver integer,
            p_arm_scope text,
            p_arm_expected_gen bigint,
            p_arm_expected_rev integer,
            p_arm_work_id uuid,
            p_arm_lease_id uuid,
            p_arm_status text,
            p_arm_state_json text,
            p_arm_loops_json text,
            p_barrier_id uuid,
            p_arm_index integer,
            p_parent_work_id uuid,
            p_parent_lease_id uuid,
            p_parent_lease_duration interval,
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (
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
            o_arm_outcomes_json text)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_custom_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_arm_run_id uuid;
            v_arm_lease_exp timestamptz;
            v_now timestamptz;
            v_freed_pool text;
            v_barrier bifrost_server.workflow_join_barrier%ROWTYPE;
            v_parent_run_id uuid;
            v_parent_gen bigint;
            v_parent_rev integer;
            v_parent_status text;
            v_parent_node text;
            v_parent_state text;
            v_parent_loops text;
            v_parent_lease_exp timestamptz;
            v_outcomes_json text;
            v_inserted_arm boolean := false;
            v_remaining integer;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            SELECT wr.run_id, wr.lease_expires_at
            INTO v_arm_run_id, v_arm_lease_exp
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = p_arm_tenant
              AND wr.workflow_name = p_arm_wf_name
              AND wr.workflow_version = p_arm_wf_ver
              AND wr.scope >= p_arm_scope
              AND wr.scope <= p_arm_scope
              AND wr.generation = p_arm_expected_gen
              AND wr.revision = p_arm_expected_rev
              AND wr.status = 'Running'
              AND wr.active_work_id = p_arm_work_id
              AND wr.lease_id = p_arm_lease_id
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE;

            v_now := clock_timestamp();

            IF v_arm_run_id IS NULL OR v_arm_lease_exp <= v_now THEN
                RETURN QUERY SELECT false, false, NULL::uuid, NULL::text, NULL::text, NULL::integer, NULL::text,
                    NULL::bigint, NULL::integer, NULL::text, NULL::text, NULL::text, NULL::timestamptz, NULL::text;
                RETURN;
            END IF;

            UPDATE bifrost_server.workflow_run
            SET revision = p_arm_expected_rev + 1,
                status = p_arm_status,
                current_node = NULL,
                current_effect_scope = NULL,
                staged_dispatch = NULL,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0,
                updated_at = v_now
            WHERE run_id = v_arm_run_id;

            INSERT INTO bifrost_server.workflow_checkpoint (
                run_id, revision, generation, node_key, effect_scope,
                state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (
                v_arm_run_id, p_arm_expected_rev + 1, p_arm_expected_gen, NULL, NULL,
                p_arm_state_json::jsonb, COALESCE(NULLIF(p_arm_loops_json, ''), '{}')::jsonb, NULL, v_now);

            DELETE FROM bifrost_server.workflow_slot
            WHERE tenant = p_arm_tenant
              AND work_id = p_arm_work_id
            RETURNING pool INTO v_freed_pool;

            SELECT *
            INTO v_barrier
            FROM bifrost_server.workflow_join_barrier
            WHERE barrier_id = p_barrier_id
            FOR UPDATE;

            IF FOUND AND NOT v_barrier.joined THEN
                INSERT INTO bifrost_server.workflow_arm_outcome (
                    barrier_id, arm_index, run_id, outcome, final_revision, settled_at)
                VALUES (
                    p_barrier_id, p_arm_index, v_arm_run_id, p_arm_status, p_arm_expected_rev + 1, v_now)
                ON CONFLICT (barrier_id, arm_index) DO NOTHING;

                GET DIAGNOSTICS v_remaining = ROW_COUNT;
                v_inserted_arm := v_remaining > 0;

                IF v_inserted_arm THEN
                    UPDATE bifrost_server.workflow_join_barrier
                    SET remaining_arms = greatest(0, remaining_arms - 1),
                        failed_reason = COALESCE(failed_reason, CASE WHEN p_arm_status NOT IN ('Succeeded', 'Completed') THEN p_arm_status END)
                    WHERE barrier_id = p_barrier_id
                    RETURNING remaining_arms INTO v_remaining;
                ELSE
                    v_remaining := v_barrier.remaining_arms;
                END IF;

                IF v_remaining = 0 AND v_barrier.pool = p_pool AND v_freed_pool = p_pool THEN
                    SELECT wr.run_id, wr.generation, wr.revision, wr.status, wr.current_node
                    INTO v_parent_run_id, v_parent_gen, v_parent_rev, v_parent_status, v_parent_node
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = v_barrier.tenant
                      AND wr.workflow_name = v_barrier.workflow_name
                      AND wr.workflow_version = v_barrier.workflow_version
                      AND wr.scope >= v_barrier.scope
                      AND wr.scope <= v_barrier.scope
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE SKIP LOCKED;

                    IF v_parent_run_id IS NOT NULL AND v_parent_status = 'Waiting' THEN
                        v_parent_lease_exp := v_now + p_parent_lease_duration;

                        UPDATE bifrost_server.workflow_run
                        SET status = 'Running',
                            active_work_id = p_parent_work_id,
                            lease_id = p_parent_lease_id,
                            lease_expires_at = v_parent_lease_exp,
                            updated_at = v_now
                        WHERE run_id = v_parent_run_id;

                        INSERT INTO bifrost_server.workflow_slot (
                            tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                        VALUES (
                            v_barrier.tenant, p_parent_work_id, p_barrier_id, p_pool,
                            v_barrier.workflow_name, v_barrier.workflow_version, v_barrier.scope, v_now);

                        SELECT wc.state_envelope::text, wc.loop_iterations::text
                        INTO v_parent_state, v_parent_loops
                        FROM bifrost_server.workflow_checkpoint AS wc
                        WHERE wc.run_id = v_parent_run_id
                        ORDER BY wc.revision DESC
                        LIMIT 1;

                        SELECT COALESCE(jsonb_agg(jsonb_build_object(
                            'armIndex', ao.arm_index,
                            'outcome', ao.outcome,
                            'finalRevision', ao.final_revision,
                            'state', wc.state_envelope) ORDER BY ao.arm_index), '[]'::jsonb)::text
                        INTO v_outcomes_json
                        FROM bifrost_server.workflow_arm_outcome AS ao
                        LEFT JOIN LATERAL (
                            SELECT wc0.state_envelope
                            FROM bifrost_server.workflow_checkpoint AS wc0
                            WHERE wc0.run_id = ao.run_id
                              AND wc0.revision = ao.final_revision
                            LIMIT 1
                        ) AS wc ON TRUE
                        WHERE ao.barrier_id = p_barrier_id;

                        RETURN QUERY SELECT true, true, v_parent_run_id, v_barrier.tenant, v_barrier.workflow_name,
                            v_barrier.workflow_version, v_barrier.scope, v_parent_gen, v_parent_rev, v_parent_node,
                            v_parent_state, v_parent_loops, v_parent_lease_exp, v_outcomes_json;
                        RETURN;
                    END IF;
                END IF;

                IF v_remaining = 0 AND v_barrier.pool <> '' THEN
                    INSERT INTO bifrost_server.workflow_queue AS q (
                        pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                    VALUES (
                        v_barrier.pool, v_barrier.tenant, v_barrier.workflow_name, v_barrier.workflow_version,
                        v_barrier.scope, p_barrier_id, v_now, v_now, 6::smallint)
                    ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                    SET pool = EXCLUDED.pool,
                        invocation_id = EXCLUDED.invocation_id,
                        queued_at = EXCLUDED.queued_at,
                        not_before = EXCLUDED.not_before,
                        queue_kind = 6
                    WHERE q.queue_kind IN (4, 5);
                END IF;
            END IF;

            IF v_freed_pool IS NOT NULL THEN
                UPDATE bifrost_allocation.pool
                SET active_count = greatest(0, active_count - 1)
                WHERE pool = v_freed_pool;

                UPDATE bifrost_allocation.pool_tenant_active
                SET active_count = greatest(0, active_count - 1)
                WHERE pool = v_freed_pool AND tenant = p_arm_tenant;
            END IF;

            RETURN QUERY SELECT true, false, NULL::uuid, NULL::text, NULL::text, NULL::integer, NULL::text,
                NULL::bigint, NULL::integer, NULL::text, NULL::text, NULL::text, NULL::timestamptz, NULL::text;
        END;
        $kernel$;
        """;

    private const string StartChildrenV1 = """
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

            WITH input AS MATERIALIZED (
                SELECT c.pos, c.wf_name COLLATE "C" AS wf_name, c.wf_ver, c.scope COLLATE "C" AS scope, c.run_id, c.deployment_id, c.digest,
                       COALESCE(c.format, 0::smallint) AS format, NULLIF(c.node, '') AS node, c.effect_scope, c.state,
                       NULLIF(c.staged, '')::jsonb AS staged, NULLIF(c.origin, '')::jsonb AS origin, c.invocation_id, c.pool,
                       COALESCE(NULLIF(c.loops, '')::jsonb, '{}'::jsonb) AS loops, c.carrier,
                       (CASE WHEN p_service_schema = '' THEN 'wf:' || c.wf_name || '@' || c.wf_ver::text || ':' || c.scope ELSE c.scope END) COLLATE "C" AS gscope
                FROM unnest(p_child_wf_name, p_child_wf_ver, p_child_scope, p_child_run_id, p_child_deployment_id, p_child_digest,
                            p_child_format, p_child_node, p_child_effect_scope, p_child_state, p_child_staged, p_child_origin,
                            p_child_invocation_id, p_child_pool, p_child_loops, p_child_carrier)
                     WITH ORDINALITY AS c(wf_name, wf_ver, scope, run_id, deployment_id, digest, format, node, effect_scope, state,
                                          staged, origin, invocation_id, pool, loops, carrier, pos)
                WHERE c.run_id IS NOT NULL
            ),
            gen AS MATERIALIZED (
                INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                SELECT p_tenant, d.gscope, 1
                FROM (
                    SELECT DISTINCT inp.gscope
                    FROM input AS inp
                ) AS d
                ORDER BY d.gscope
                ON CONFLICT (tenant, scope) DO NOTHING
                RETURNING tenant, scope
            ),
            gen_existing AS MATERIALIZED (
                SELECT gl.tenant, gl.scope
                FROM (
                    SELECT d.gscope
                    FROM (
                        SELECT DISTINCT inp.gscope
                        FROM input AS inp
                    ) AS d
                    LEFT JOIN gen ON gen.tenant = p_tenant AND gen.scope = d.gscope
                    WHERE gen.tenant IS NULL
                    ORDER BY d.gscope
                    OFFSET 0
                ) AS missing
                CROSS JOIN LATERAL (
                    SELECT g.tenant, g.scope
                    FROM bifrost_allocation.generation AS g
                    WHERE g.tenant = p_tenant
                      AND g.scope >= missing.gscope
                      AND g.scope <= missing.gscope
                      AND g.generation = 1
                    ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
                    LIMIT 1
                    FOR SHARE
                ) AS gl
            ),
            inserted AS MATERIALIZED (
                INSERT INTO bifrost_server.workflow_run (
                    tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest, generation, revision, status,
                    current_node, current_effect_scope, staged_dispatch, started_at, updated_at, service_schema, run_origin, format)
                SELECT p_tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.run_id, COALESCE(inp.deployment_id, ''), COALESCE(inp.digest, ''),
                       1, 1, 'Running', inp.node, CASE WHEN inp.node IS NOT NULL THEN inp.effect_scope END, inp.staged,
                       v_now, v_now, p_service_schema, inp.origin, inp.format
                FROM input AS inp
                LEFT JOIN gen ON gen.tenant = p_tenant AND gen.scope = inp.gscope
                LEFT JOIN gen_existing AS ge ON ge.tenant = p_tenant AND ge.scope = inp.gscope
                WHERE gen.tenant IS NOT NULL OR ge.tenant IS NOT NULL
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
        END;
        $kernel$;
        """;

    /// <inheritdoc/>
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(DeliverSignalAndClaimV1);
        migrationBuilder.Sql(RecordApprovalAndClaimV1);
        migrationBuilder.Sql(FinishParallelArmAndFoldJoinV1);
        migrationBuilder.Sql(StartChildrenV1);
    }

    /// <inheritdoc/>
    protected override void Down(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("DROP FUNCTION IF EXISTS bifrost_server.finish_parallel_arm_and_fold_join_v1(text, text, text, integer, text, bigint, integer, uuid, uuid, text, text, text, uuid, integer, uuid, uuid, interval, text, bigint);");
        migrationBuilder.Sql("DROP FUNCTION IF EXISTS bifrost_server.record_approval_and_claim_v1(text, text, text, integer, text, bigint, integer, uuid, uuid, text, text, text, text, text, text, text, text, text, uuid, uuid, uuid, boolean, interval, text, bigint);");
        migrationBuilder.Sql("DROP FUNCTION IF EXISTS bifrost_server.deliver_signal_and_claim_v1(text, text, text, text, integer, text, bigint, integer, uuid, text, text, text, text, text, text, text, text, text, text, text, text, uuid, uuid, uuid, boolean, interval, text, bigint);");
    }
}
