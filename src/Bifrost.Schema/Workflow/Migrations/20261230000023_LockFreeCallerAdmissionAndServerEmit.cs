// =============================================================================
// <copyright file="20261230000023_LockFreeCallerAdmissionAndServerEmit.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Adds <c>bifrost_server.enqueue_caller_tx_run_v1</c> for lock-free append-only caller-transaction
/// admission (<c>0</c> row locks on <c>bifrost_allocation.pool</c>, <c>pool_tenant_active</c>, or
/// pending-count rows; enforced by <c>PG010</c>) with optional co-committed terminal emission receipt
/// (#770 PR 4.3).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261230000023_LockFreeCallerAdmissionAndServerEmit")]
internal sealed class LockFreeCallerAdmissionAndServerEmit : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    private const string EnqueueCallerTxRunV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.enqueue_caller_tx_run_v1(
            p_service_schema text,
            p_pool text,
            p_tenant text,
            p_wf_name text,
            p_wf_ver integer,
            p_scope text,
            p_run_id uuid,
            p_deployment_id text,
            p_graph_digest text,
            p_format smallint,
            p_status text,
            p_next_node text,
            p_op_key text,
            p_effect_scope text,
            p_state_json text,
            p_loops_json text,
            p_staged_json text,
            p_origin_json text,
            p_invocation_id uuid,
            p_prefix_generation_scope boolean DEFAULT true,
            p_emission_id uuid DEFAULT NULL,
            p_emission_end_node text DEFAULT NULL,
            p_emission_schema text DEFAULT NULL,
            p_emission_version integer DEFAULT NULL,
            p_emission_codec_digest text DEFAULT NULL,
            p_emission_payload_digest text DEFAULT NULL,
            p_emission_receipt_json text DEFAULT NULL,
            p_initial_state_json text DEFAULT NULL)
        RETURNS TABLE (
            o_admitted boolean,
            o_run_id uuid,
            o_started_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_now timestamptz := clock_timestamp();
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
                NULLIF(p_staged_json, '')::jsonb, NULL,
                v_now, v_now, NULL, NULL,
                COALESCE(p_service_schema, ''),
                NULLIF(p_origin_json, '')::jsonb,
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
                    COALESCE(NULLIF(p_initial_state_json, ''), p_state_json)::jsonb,
                    COALESCE(NULLIF(p_loops_json, ''), '{}')::jsonb,
                    NULL, v_now
                ),
                (
                    v_inserted_run, 1, 1, NULLIF(p_next_node, ''),
                    CASE WHEN COALESCE(p_next_node, '') <> '' THEN p_effect_scope END,
                    p_state_json::jsonb,
                    COALESCE(NULLIF(p_loops_json, ''), '{}')::jsonb,
                    NULLIF(p_staged_json, '')::jsonb,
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
        $kernel$;
        """;

    /// <inheritdoc/>
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(EnqueueCallerTxRunV1);
    }

    /// <inheritdoc/>
    protected override void Down(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("DROP FUNCTION IF EXISTS bifrost_server.enqueue_caller_tx_run_v1(text, text, text, text, integer, text, uuid, text, text, smallint, text, text, text, text, text, text, text, text, uuid, boolean, uuid, text, text, integer, text, text, text);");
    }
}
