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
            AS $fn$
            DECLARE
                v_state bifrost_server.workflow_lane_state%ROWTYPE;
                v_has_fresh boolean := false;
                v_has_fresh_ordinary boolean := false;
                v_new_version bigint;
                v_new_cursor text;
                v_now timestamptz := clock_timestamp();
            BEGIN
                INSERT INTO bifrost_server.workflow_lane_state (pool, lane_version, ordinary_cursor, updated_at)
                VALUES (p_pool, 0, NULL, v_now)
                ON CONFLICT (pool) DO NOTHING;

                SELECT * INTO v_state
                FROM bifrost_server.workflow_lane_state
                WHERE pool = p_pool
                FOR UPDATE;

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
            """);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
