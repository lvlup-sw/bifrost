// =============================================================================
// <copyright file="20261230000019_BatchedRetryLanes.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Adds <c>bifrost_server.rotate_step_leases_batch_v1</c> to amortize zero-delay retry lease
/// rotations and <c>workflow_attempt_event</c> journaling into a single group-committed SQL
/// round-trip in canonical key order with post-lock <c>clock_timestamp()</c> (#770 PR 3.2).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261230000019_BatchedRetryLanes")]
internal sealed class BatchedRetryLanes : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    private const string RotateStepLeasesBatchV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.rotate_step_leases_batch_v1(
            p_ord integer[],
            p_tenant text[],
            p_wf_name text[],
            p_wf_ver integer[],
            p_scope text[],
            p_work_id uuid[],
            p_cur_lease uuid[],
            p_next_lease uuid[],
            p_duration interval[],
            p_recovery_installation text DEFAULT NULL,
            p_recovery_epoch bigint DEFAULT NULL)
        RETURNS TABLE (o_ord integer, o_rotated boolean, o_lease_expires_at timestamptz)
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
            WITH req AS MATERIALIZED (
                SELECT u.ord, u.tenant, u.wf_name, u.wf_ver, u.scope, u.work_id, u.cur_lease, u.next_lease, u.duration
                FROM unnest(p_ord, p_tenant, p_wf_name, p_wf_ver, p_scope, p_work_id, p_cur_lease, p_next_lease, p_duration)
                    AS u(ord, tenant, wf_name, wf_ver, scope, work_id, cur_lease, next_lease, duration)
            ),
            locked AS MATERIALIZED (
                SELECT r.ord, wr.run_id, wr.lease_expires_at, r.tenant, r.work_id, r.next_lease, r.duration
                FROM req AS r
                JOIN bifrost_server.workflow_run AS wr
                  ON wr.tenant = r.tenant
                 AND wr.workflow_name = r.wf_name
                 AND wr.workflow_version = r.wf_ver
                 AND wr.scope >= r.scope
                 AND wr.scope <= r.scope
                 AND wr.active_work_id = r.work_id
                 AND wr.lease_id = r.cur_lease
                 AND wr.status = 'Running'
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                FOR NO KEY UPDATE OF wr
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
        $kernel$;
        """;

    /// <inheritdoc/>
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(RotateStepLeasesBatchV1);
    }

    /// <inheritdoc/>
    protected override void Down(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(
            "DROP FUNCTION IF EXISTS bifrost_server.rotate_step_leases_batch_v1(integer[], text[], text[], integer[], text[], uuid[], uuid[], uuid[], interval[], text, bigint);");
    }
}
