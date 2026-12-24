// =============================================================================
// <copyright file="20261222000009_AdaptiveLaneCursor.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Adds durable per-pool lane state (<c>lane_version</c> and <c>ordinary_cursor</c>), accepted operation receipts
/// keyed by <c>(pool, op_id, attempt)</c> with immutable <c>input_digest</c>, and <c>commit_lane_batch_v1</c> for
/// atomic batch commit and ambiguous-commit reconciliation (Revision 14 / Issue #652 Items 4 &amp; 5).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261222000009_AdaptiveLaneCursor")]
internal sealed class AdaptiveLaneCursor : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql("""
            CREATE TABLE bifrost_server.workflow_lane_state (
                pool text COLLATE "C" PRIMARY KEY,
                lane_version bigint NOT NULL DEFAULT 0,
                ordinary_cursor text COLLATE "C",
                updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
            );

            CREATE TABLE bifrost_server.workflow_lane_receipt (
                pool text COLLATE "C" NOT NULL,
                op_id uuid NOT NULL,
                attempt integer NOT NULL,
                input_digest bytea NOT NULL,
                lane_version bigint NOT NULL,
                work_class smallint NOT NULL,
                tenant text COLLATE "C",
                outcome_code smallint NOT NULL,
                result_json jsonb,
                recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
                PRIMARY KEY (pool, op_id, attempt)
            );

            CREATE INDEX workflow_lane_receipt_pool_version_idx
                ON bifrost_server.workflow_lane_receipt (pool, lane_version);

            CREATE FUNCTION bifrost_server.commit_lane_batch_v1(
                p_pool text,
                p_expected_version bigint,
                p_op_ids uuid[],
                p_attempts integer[],
                p_digests bytea[],
                p_classes smallint[],
                p_tenants text[],
                p_results jsonb[],
                p_next_ordinary_cursor text)
            RETURNS TABLE(
                o_ord integer,
                o_status smallint,
                o_lane_version bigint,
                o_ordinary_cursor text,
                o_result jsonb)
            LANGUAGE plpgsql
            SET enable_seqscan = off
            SET jit = off
            SET plan_cache_mode = force_generic_plan
            AS $fn$
            DECLARE
                v_state bifrost_server.workflow_lane_state%ROWTYPE;
                v_has_fresh boolean := false;
                v_has_fresh_ordinary boolean := false;
                v_new_version bigint;
                v_new_cursor text;
                v_now timestamptz;
            BEGIN
                INSERT INTO bifrost_server.workflow_lane_state (pool, lane_version, ordinary_cursor, updated_at)
                VALUES (p_pool, 0, NULL, clock_timestamp())
                ON CONFLICT (pool) DO NOTHING;

                SELECT * INTO v_state
                FROM bifrost_server.workflow_lane_state
                WHERE pool = p_pool
                FOR UPDATE;

                v_now := clock_timestamp();

                SELECT EXISTS (
                           SELECT 1
                           FROM unnest(p_op_ids, p_attempts) AS u(op_id, attempt)
                           LEFT JOIN bifrost_server.workflow_lane_receipt AS r
                             ON r.pool = p_pool AND r.op_id = u.op_id AND r.attempt = u.attempt
                           WHERE r.op_id IS NULL),
                       EXISTS (
                           SELECT 1
                           FROM unnest(p_op_ids, p_attempts, p_classes) AS u(op_id, attempt, work_class)
                           LEFT JOIN bifrost_server.workflow_lane_receipt AS r
                             ON r.pool = p_pool AND r.op_id = u.op_id AND r.attempt = u.attempt
                           WHERE r.op_id IS NULL AND u.work_class = 0)
                INTO v_has_fresh, v_has_fresh_ordinary;

                IF p_expected_version >= 0 AND v_has_fresh AND v_state.lane_version <> p_expected_version THEN
                    RETURN QUERY
                    SELECT u.ord::integer,
                           CASE
                               WHEN r.op_id IS NULL THEN 3::smallint
                               WHEN r.input_digest = u.input_digest THEN 1::smallint
                               ELSE 2::smallint
                           END,
                           COALESCE(r.lane_version, v_state.lane_version),
                           v_state.ordinary_cursor,
                           COALESCE(r.result_json, u.result_json)
                    FROM unnest(p_op_ids, p_attempts, p_digests, p_results)
                        WITH ORDINALITY AS u(op_id, attempt, input_digest, result_json, ord)
                    LEFT JOIN bifrost_server.workflow_lane_receipt AS r
                      ON r.pool = p_pool AND r.op_id = u.op_id AND r.attempt = u.attempt
                    ORDER BY u.ord;
                    RETURN;
                END IF;

                IF v_has_fresh THEN
                    v_new_version := v_state.lane_version + 1;
                    v_new_cursor := CASE WHEN v_has_fresh_ordinary THEN p_next_ordinary_cursor ELSE v_state.ordinary_cursor END;

                    RETURN QUERY
                    WITH inp AS MATERIALIZED (
                        SELECT u.ord::integer AS ord,
                               u.op_id,
                               u.attempt,
                               u.input_digest,
                               u.work_class,
                               u.tenant,
                               u.result_json,
                               r.input_digest AS existing_digest,
                               r.lane_version AS existing_version,
                               r.result_json AS existing_result
                        FROM unnest(p_op_ids, p_attempts, p_digests, p_classes, p_tenants, p_results)
                            WITH ORDINALITY AS u(op_id, attempt, input_digest, work_class, tenant, result_json, ord)
                        LEFT JOIN bifrost_server.workflow_lane_receipt AS r
                          ON r.pool = p_pool AND r.op_id = u.op_id AND r.attempt = u.attempt
                    ),
                    ins AS (
                        INSERT INTO bifrost_server.workflow_lane_receipt (
                            pool, op_id, attempt, input_digest, lane_version, work_class, tenant, outcome_code, result_json, recorded_at)
                        SELECT p_pool, inp.op_id, inp.attempt, inp.input_digest, v_new_version, inp.work_class, inp.tenant, 0::smallint, inp.result_json, v_now
                        FROM inp
                        WHERE inp.existing_digest IS NULL
                        ON CONFLICT (pool, op_id, attempt) DO NOTHING
                    ),
                    upd AS (
                        UPDATE bifrost_server.workflow_lane_state
                        SET lane_version = v_new_version,
                            ordinary_cursor = v_new_cursor,
                            updated_at = v_now
                        WHERE pool = p_pool
                    )
                    SELECT inp.ord,
                           CASE
                               WHEN inp.existing_digest IS NULL THEN 0::smallint
                               WHEN inp.existing_digest = inp.input_digest THEN 1::smallint
                               ELSE 2::smallint
                           END,
                           COALESCE(inp.existing_version, v_new_version),
                           v_new_cursor,
                           COALESCE(inp.existing_result, inp.result_json)
                    FROM inp
                    ORDER BY inp.ord;
                    RETURN;
                END IF;

                RETURN QUERY
                SELECT u.ord::integer,
                       CASE
                           WHEN r.input_digest = u.input_digest THEN 1::smallint
                           ELSE 2::smallint
                       END,
                       r.lane_version,
                       v_state.ordinary_cursor,
                       r.result_json
                FROM unnest(p_op_ids, p_attempts, p_digests)
                    WITH ORDINALITY AS u(op_id, attempt, input_digest, ord)
                JOIN bifrost_server.workflow_lane_receipt AS r
                  ON r.pool = p_pool AND r.op_id = u.op_id AND r.attempt = u.attempt
                ORDER BY u.ord;
            END
            $fn$;

            CREATE FUNCTION bifrost_server.hand_off_lease_compact_v1(
                integer[],
                text[],
                text[],
                integer[],
                text[],
                bigint[],
                integer[],
                uuid[],
                uuid[],
                text[],
                text[],
                text[],
                text[],
                text[],
                uuid[],
                interval,
                boolean DEFAULT false,
                p_recovery_installation text DEFAULT NULL,
                p_recovery_epoch bigint DEFAULT NULL)
            RETURNS TABLE (o_all_applied boolean, o_rotated_at timestamptz)
            LANGUAGE plpgsql
            SET enable_seqscan = off
            SET jit = off
            SET plan_cache_mode = force_generic_plan
            AS $kernel$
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
                               inp.state_json::jsonb,
                               CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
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
                               inp.state_json::jsonb,
                               CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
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
            $kernel$;
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
