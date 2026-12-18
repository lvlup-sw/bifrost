// =============================================================================
// <copyright file="20261204000006_KernelCompositionAndCompensation.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Kernelizes <c>NodeKind.Subworkflow</c> (single and #577 bounded first-child sets), <c>NodeKind.Fork</c> /
/// <c>NodeKind.Join</c>, reverse saga <c>Compensation</c>, SQL activation manifests, durable run history, and
/// kernel <c>WorkRerun</c> lineage in <c>bifrost_server</c> (#593 Layer 4).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261204000006_KernelCompositionAndCompensation")]
internal sealed class KernelCompositionAndCompensation : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    private const string CompositionAndCompensationTables = """
        CREATE TABLE bifrost_server.workflow_activation (
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            activation_id text COLLATE "C" NOT NULL,
            service_name text COLLATE "C" NOT NULL,
            graph_digest text COLLATE "C" NOT NULL,
            canonical_json text COLLATE "C" NOT NULL,
            recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (service_schema, activation_id)
        );

        CREATE TABLE bifrost_server.workflow_history (
            run_id uuid NOT NULL,
            sequence bigint NOT NULL,
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            tenant text COLLATE "C" NOT NULL,
            scope text COLLATE "C" NOT NULL,
            generation bigint NOT NULL,
            kind text COLLATE "C" NOT NULL,
            node_key text COLLATE "C" NOT NULL,
            occurred_at timestamptz NOT NULL,
            occurrence_id uuid NOT NULL,
            attempt integer NULL,
            detail text COLLATE "C" NULL,
            PRIMARY KEY (run_id, sequence)
        );

        CREATE INDEX workflow_history_tenant_scope_idx
            ON bifrost_server.workflow_history (tenant, scope, run_id, sequence);

        CREATE TABLE bifrost_server.workflow_child_link (
            call_id uuid PRIMARY KEY,
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            parent_run_id uuid NOT NULL,
            parent_tenant text COLLATE "C" NOT NULL,
            parent_workflow_name text COLLATE "C" NOT NULL,
            parent_workflow_version integer NOT NULL,
            parent_scope text COLLATE "C" NOT NULL,
            parent_generation bigint NOT NULL,
            parent_revision integer NOT NULL,
            parent_node text COLLATE "C" NOT NULL,
            wait_id uuid NULL,
            item_key text COLLATE "C" NULL,
            child_workflow_name text COLLATE "C" NOT NULL,
            child_workflow_version integer NOT NULL,
            child_scope text COLLATE "C" NOT NULL,
            child_generation bigint NOT NULL DEFAULT 1,
            child_state_schema text COLLATE "C" NOT NULL,
            terminal_outcome text COLLATE "C" NULL,
            terminal_state jsonb NULL,
            terminal_sequence bigint NOT NULL DEFAULT 0,
            consumed_by_wait_id uuid NULL,
            created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            completed_at timestamptz NULL,
            UNIQUE (parent_tenant, child_workflow_name, child_workflow_version, child_scope, child_generation)
        );

        CREATE INDEX workflow_child_link_parent_wait_idx
            ON bifrost_server.workflow_child_link (parent_run_id, wait_id, terminal_sequence, call_id);

        CREATE TABLE bifrost_server.workflow_child_wait (
            wait_id uuid PRIMARY KEY,
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            parent_run_id uuid NOT NULL,
            parent_tenant text COLLATE "C" NOT NULL,
            parent_workflow_name text COLLATE "C" NOT NULL,
            parent_workflow_version integer NOT NULL,
            parent_scope text COLLATE "C" NOT NULL,
            parent_generation bigint NOT NULL,
            parent_node text COLLATE "C" NOT NULL,
            parent_revision integer NOT NULL,
            members_json jsonb NOT NULL DEFAULT '[]'::jsonb,
            eligible_ids uuid[] NOT NULL DEFAULT ARRAY[]::uuid[],
            winner_call_id uuid NULL,
            winner_sequence bigint NULL,
            winner_outcome text COLLATE "C" NULL,
            successor_cursor_id uuid NULL,
            draining boolean NOT NULL DEFAULT false,
            opened_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            resolved_at timestamptz NULL
        );

        CREATE INDEX workflow_child_wait_parent_idx
            ON bifrost_server.workflow_child_wait (parent_run_id, parent_revision);

        CREATE TABLE bifrost_server.workflow_join_barrier (
            barrier_id uuid PRIMARY KEY,
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            parent_run_id uuid NOT NULL,
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            scope text COLLATE "C" NOT NULL,
            generation bigint NOT NULL,
            parent_revision integer NOT NULL,
            fork_node text COLLATE "C" NOT NULL,
            join_node text COLLATE "C" NOT NULL,
            seed_state jsonb NOT NULL,
            loop_iterations jsonb NOT NULL DEFAULT '{}'::jsonb,
            total_arms integer NOT NULL,
            remaining_arms integer NOT NULL,
            arm_states jsonb NOT NULL,
            quiescing boolean NOT NULL DEFAULT false,
            failed_reason text COLLATE "C" NULL,
            joined boolean NOT NULL DEFAULT false,
            opened_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            joined_at timestamptz NULL
        );

        CREATE INDEX workflow_join_barrier_parent_idx
            ON bifrost_server.workflow_join_barrier (parent_run_id, parent_revision);

        CREATE TABLE bifrost_server.workflow_compensation_ledger (
            run_id uuid NOT NULL,
            step_ord bigint NOT NULL,
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            scope text COLLATE "C" NOT NULL,
            generation bigint NOT NULL,
            node_key text COLLATE "C" NOT NULL,
            invocation_id uuid NOT NULL,
            work_id uuid NOT NULL,
            outcome_revision bigint NOT NULL,
            effect_id text COLLATE "C" NOT NULL DEFAULT '',
            fork_id uuid NULL,
            arm_index integer NULL,
            rolled_back boolean NOT NULL DEFAULT false,
            recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            rolled_back_at timestamptz NULL,
            PRIMARY KEY (run_id, step_ord),
            UNIQUE (run_id, invocation_id)
        );

        CREATE TABLE bifrost_server.workflow_compensation_receipt (
            compensation_id uuid PRIMARY KEY,
            decision_doc_id uuid NOT NULL,
            decision_id uuid NOT NULL,
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            scope text COLLATE "C" NOT NULL,
            generation bigint NOT NULL,
            invocation_id uuid NOT NULL,
            work_id uuid NOT NULL,
            proof_revision bigint NOT NULL,
            effect_id text COLLATE "C" NOT NULL,
            compensation_key text COLLATE "C" NOT NULL,
            actor text COLLATE "C" NOT NULL,
            result_state jsonb NOT NULL,
            recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            UNIQUE (service_schema, decision_doc_id)
        );

        CREATE TABLE bifrost_server.workflow_rollback (
            run_id uuid PRIMARY KEY,
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            scope text COLLATE "C" NOT NULL,
            generation bigint NOT NULL,
            rollback_id uuid NOT NULL,
            actor text COLLATE "C" NULL,
            reason text COLLATE "C" NOT NULL,
            final_outcome text COLLATE "C" NOT NULL,
            quiescing_fork_id uuid NULL,
            active_step_ord bigint NULL,
            active_comp_invocation_id uuid NULL,
            active_attempt integer NOT NULL DEFAULT 0,
            completed boolean NOT NULL DEFAULT false,
            started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            completed_at timestamptz NULL
        );

        CREATE TABLE bifrost_server.workflow_work_rerun (
            parent_work_id uuid PRIMARY KEY,
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            scope text COLLATE "C" NOT NULL,
            generation bigint NOT NULL,
            parent_invocation_id uuid NOT NULL,
            decision_id uuid NOT NULL,
            expected_work_revision bigint NOT NULL,
            actor text COLLATE "C" NOT NULL,
            reason text COLLATE "C" NOT NULL,
            root_work_id uuid NOT NULL,
            child_scope text COLLATE "C" NOT NULL,
            child_invocation_id uuid NOT NULL,
            child_work_id uuid NOT NULL,
            child_cursor_id uuid NOT NULL,
            parent_outcome_revision bigint NOT NULL,
            external_case_id uuid NULL,
            external_case_revision bigint NULL,
            issued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            UNIQUE (tenant, decision_id)
        );
        """;

    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(CompositionAndCompensationTables);
    }
}
