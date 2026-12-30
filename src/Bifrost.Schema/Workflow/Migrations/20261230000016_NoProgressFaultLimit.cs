// =============================================================================
// <copyright file="20261230000016_NoProgressFaultLimit.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Adds non-indexed HOT-safe turns-without-progress fault columns to <c>bifrost_server.workflow_run</c>
/// and installs the fenced <c>bifrost_server.record_no_progress_fault_v1</c> function that bounds
/// repeated non-database host faults on the same run revision by moving the run to <c>ReviewRequired</c>
/// with evidence (#708, U-12).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261230000016_NoProgressFaultLimit")]
internal sealed class NoProgressFaultLimit : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            ALTER TABLE bifrost_server.workflow_run
                ADD COLUMN no_progress_faults integer NOT NULL DEFAULT 0,
                ADD COLUMN no_progress_revision integer NOT NULL DEFAULT 0,
                ADD COLUMN last_no_progress_error text COLLATE "C" NULL;

            CREATE FUNCTION bifrost_server.record_no_progress_fault_v1(
                p_service_schema text,
                p_tenant text,
                p_workflow_name text,
                p_workflow_version integer,
                p_scope text,
                p_generation bigint,
                p_expected_revision integer,
                p_claim_kind smallint,
                p_work_id uuid,
                p_lease_id uuid,
                p_queue_kind smallint,
                p_error_text text,
                p_node_key text,
                p_input_id text,
                p_fault_limit integer
            )
            RETURNS TABLE(applied boolean, moved_to_review boolean, fault_count integer)
            LANGUAGE plpgsql
            SET enable_seqscan = off
            SET jit = off
            SET plan_cache_mode = force_custom_plan
            SET bifrost.kernel_counts = 'on'
            AS $kernel$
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
            $kernel$;
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
