// =============================================================================
// <copyright file="20261204000005_KernelSignalsAndApprovals.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Kernelizes <c>NodeKind.Signal</c> and <c>NodeKind.Approval</c> in <c>bifrost_server</c> (#593 Layer 3):
/// extends <c>workflow_signal</c> with schema, SHA-256 conflict metadata, and a partial FIFO index, adds
/// <c>workflow_signal_cursor</c> and <c>workflow_approval</c>, and creates <c>claim_due_waits_v1</c>.
/// </summary>
/// <remarks>
/// <c>claim_due_waits_v1</c> serves the due rows of kind 2, 4, 5 and 6 (run ready). It samples the clock for the claim
/// after its queue locks and takes the recovery epoch as its last two arguments. A run enters a wait only through
/// <c>register_wait_v1</c> and leaves it only through <c>apply_wait_inputs_v1</c> (migration <c>PortableWorkflows</c>).
/// The wait functions from before that protocol are not created. The run row has no wait registration marker and no
/// trigger for one: a run commits <c>Waiting</c> only with its visit.
/// </remarks>
[DbContext(typeof(WorkflowContext))]
[Migration("20261204000005_KernelSignalsAndApprovals")]
internal sealed class KernelSignalsAndApprovals : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    private const string SignalsAndApprovalsTables = """
        ALTER TABLE bifrost_server.workflow_signal
            ADD COLUMN service_schema text COLLATE "C" NOT NULL DEFAULT '',
            ADD COLUMN payload_schema text COLLATE "C" NOT NULL DEFAULT '',
            ADD COLUMN payload_sha256 text COLLATE "C" NOT NULL DEFAULT '',
            ADD COLUMN actor text COLLATE "C" NULL,
            ADD COLUMN consumed_revision integer NULL,
            ADD COLUMN cursor_id uuid NULL,
            ADD COLUMN consumed_at timestamptz NULL,
            ADD COLUMN delivery_id text COLLATE "C" NULL;

        CREATE INDEX workflow_signal_fifo_idx
            ON bifrost_server.workflow_signal (tenant, workflow_name, workflow_version, scope, signal_name, signal_sequence)
            WHERE NOT consumed;

        CREATE TABLE bifrost_server.workflow_signal_cursor (
            cursor_id uuid PRIMARY KEY,
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            scope text COLLATE "C" NOT NULL,
            generation bigint NOT NULL,
            revision integer NOT NULL,
            node_key text COLLATE "C" NOT NULL,
            signal_name text COLLATE "C" NOT NULL,
            payload_schema text COLLATE "C" NOT NULL,
            opened_at timestamptz NOT NULL,
            timeout_at timestamptz NULL,
            wake_token uuid NULL,
            status text COLLATE "C" NOT NULL DEFAULT 'Pending',
            delivery_id text COLLATE "C" NULL,
            actor text COLLATE "C" NULL,
            resolved_at timestamptz NULL,
            successor_invocation uuid NULL
        );

        CREATE INDEX workflow_signal_cursor_run_idx
            ON bifrost_server.workflow_signal_cursor (tenant, workflow_name, workflow_version, scope, generation, revision);

        CREATE TABLE bifrost_server.workflow_approval (
            approval_id uuid PRIMARY KEY,
            service_schema text COLLATE "C" NOT NULL DEFAULT '',
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            scope text COLLATE "C" NOT NULL,
            generation bigint NOT NULL,
            revision integer NOT NULL,
            node_key text COLLATE "C" NOT NULL,
            required_grant text COLLATE "C" NOT NULL DEFAULT '',
            prompt text COLLATE "C" NULL,
            status text COLLATE "C" NOT NULL DEFAULT 'Pending',
            decision_id uuid NULL,
            actor text COLLATE "C" NULL,
            reason text COLLATE "C" NULL,
            wake_token uuid NULL,
            opened_at timestamptz NOT NULL,
            timeout_at timestamptz NULL,
            decided_at timestamptz NULL,
            successor_invocation uuid NULL,
            UNIQUE (tenant, workflow_name, workflow_version, scope, generation, revision)
        );

        CREATE INDEX workflow_approval_pending_idx
            ON bifrost_server.workflow_approval (service_schema, tenant, opened_at DESC)
            WHERE status = 'Pending';

        CREATE INDEX workflow_approval_recent_idx
            ON bifrost_server.workflow_approval (service_schema, tenant, opened_at DESC);
        """;

    private const string ClaimDueWaits = """
        CREATE FUNCTION bifrost_server.claim_due_waits_v1(
            text,
            interval,
            integer,
            boolean DEFAULT false,
            text DEFAULT '',
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (
            o_queue_kind smallint,
            o_tenant text,
            o_wf_name text,
            o_wf_ver integer,
            o_scope text,
            o_invocation_id uuid,
            o_deployment_id text,
            o_graph_digest text,
            o_generation bigint,
            o_revision integer,
            o_current_node text,
            o_effect_scope text,
            o_state_json text,
            o_loops_json text,
            o_staged_json text,
            o_origin_json text)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_custom_plan
        AS $kernel$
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
                WHERE wq.pool = $1::text
                  AND wq.not_before IS NOT NULL
                  AND wq.not_before <= t.now
                  AND wq.queue_kind IN (2, 4, 5, 6)
                  AND ($5 = '' OR EXISTS (
                      SELECT 1
                      FROM (
                          SELECT 1
                          FROM bifrost_server.workflow_run AS wr0
                          WHERE wr0.tenant = wq.tenant
                            AND wr0.workflow_name = wq.workflow_name
                            AND wr0.workflow_version = wq.workflow_version
                            AND wr0.scope >= wq.scope
                            AND wr0.scope <= wq.scope
                            AND wr0.service_schema = $5
                          ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                          LIMIT 1
                      ) AS matching_wait_schema))
                ORDER BY wq.not_before ASC, wq.queued_seq ASC
                LIMIT $3::integer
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
                      AND ($5 = '' OR wr0.service_schema = $5)
                      AND (NOT $4 OR EXISTS (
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
                WHERE dq.pool = $1::text
                  AND dq.queued_seq = lq.queued_seq
                  AND ($5 = '' OR EXISTS (
                      SELECT 1
                      FROM (
                          SELECT 1
                          FROM bifrost_server.workflow_run AS wr0
                          WHERE wr0.tenant = lq.tenant
                            AND wr0.workflow_name = lq.workflow_name
                            AND wr0.workflow_version = lq.workflow_version
                            AND wr0.scope >= lq.scope
                            AND wr0.scope <= lq.scope
                            AND wr0.service_schema = $5
                          ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                          LIMIT 1
                      ) AS owned))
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
                SET not_before = t.now + $2::interval
                FROM valid_waits AS vw
                CROSS JOIN decided AS t
                WHERE uq.pool = $1::text
                  AND uq.queued_seq = vw.queued_seq
                RETURNING vw.queued_seq
            )
            SELECT vw.queue_kind,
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
                   COALESCE(cp.state_envelope::text, '{}'),
                   COALESCE(cp.loop_iterations::text, '{}'),
                   vw.staged_text,
                   vw.origin_text
            FROM valid_waits AS vw
            JOIN leased_queue AS lsq ON lsq.queued_seq = vw.queued_seq
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = vw.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            ORDER BY vw.queued_seq ASC;
        END
        $kernel$;
        """;

    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(SignalsAndApprovalsTables);
        migrationBuilder.Sql(ClaimDueWaits);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
