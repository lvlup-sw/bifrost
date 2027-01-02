// =============================================================================
// <copyright file="20261230000021_ExactHorizonTimerWake.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Adds <c>bifrost_server.claim_due_waits_v2</c> (page up to 256) returning both due wait rows and
/// a trailing exact-horizon summary row (<c>o_next_due_at</c>, <c>o_earliest_lease_expires_at</c>)
/// in one SQL round-trip (#770 PR 4.1).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261230000021_ExactHorizonTimerWake")]
internal sealed class ExactHorizonTimerWake : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    private const string ClaimDueWaitsV2 = """
        CREATE OR REPLACE FUNCTION bifrost_server.claim_due_waits_v2(
            p_pool text,
            p_claim_duration interval,
            p_limit integer DEFAULT 256,
            p_check_generation boolean DEFAULT false,
            p_service_schema text DEFAULT '',
            p_own_work uuid[] DEFAULT '{}'::uuid[],
            p_own_leases uuid[] DEFAULT '{}'::uuid[],
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (
            o_is_horizon boolean,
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
            o_origin_json text,
            o_next_due_at timestamptz,
            o_earliest_lease_expires_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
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
                            AND wrh.service_schema = p_service_schema))
                    ORDER BY wq.not_before ASC, wq.queued_seq ASC
                    LIMIT 1
                ) AS next_due_at,
                (
                    SELECT min(wr.lease_expires_at)
                    FROM bifrost_server.workflow_slot AS s
                    JOIN bifrost_server.workflow_run AS wr
                      ON wr.tenant = s.tenant
                     AND wr.workflow_name = s.workflow_name
                     AND wr.workflow_version = s.workflow_version
                     AND wr.scope >= s.scope
                     AND wr.scope <= s.scope
                     AND wr.active_work_id = s.work_id
                    WHERE s.pool = p_pool
                      AND wr.status = 'Running'
                      AND wr.lease_expires_at IS NOT NULL
                      AND (p_service_schema = '' OR wr.service_schema = p_service_schema)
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
        $kernel$;
        """;

    /// <inheritdoc/>
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(ClaimDueWaitsV2);
    }

    /// <inheritdoc/>
    protected override void Down(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("DROP FUNCTION IF EXISTS bifrost_server.claim_due_waits_v2(text, interval, integer, boolean, text, uuid[], uuid[], text, bigint);");
    }
}
