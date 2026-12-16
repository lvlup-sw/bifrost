// =============================================================================
// <copyright file="20261204000003_IndexPinnedWorkflowRunPlans.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Uses ordered primary key probes to lock workflow runs even with sparse warm-up statistics.
/// Kernel updates use tuple IDs. Expired lease recovery matches the logical key because
/// a lock can follow a concurrent update beyond the statement snapshot.
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261204000003_IndexPinnedWorkflowRunPlans")]
internal sealed class IndexPinnedWorkflowRunPlans : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    private const string HandOff = """
        CREATE OR REPLACE FUNCTION bifrost_server.hand_off_v1(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[], text[], uuid[], timestamptz[], interval)
        RETURNS TABLE (o_ord integer, o_rotated_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        SET bifrost.kernel_counts = 'on'
        AS $kernel$
        #variable_conflict use_column
        BEGIN
            RETURN QUERY
            WITH timing AS MATERIALIZED (
                SELECT clock_timestamp() AS now
            ),
            input AS MATERIALIZED (
                SELECT ord,
                       tenant COLLATE "C" AS tenant,
                       wf_name COLLATE "C" AS wf_name,
                       wf_ver,
                       scope COLLATE "C" AS scope,
                       expected_gen, expected_rev,
                       carrier_work_id, prev_lease_id,
                       next_node, state_json, loops_json, next_effect_scope, staged_json::jsonb AS staged,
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
            rotated_intent AS MATERIALIZED (
                UPDATE bifrost_allocation.intent AS i
                SET lease_id = inp.next_lease_id,
                    fast_lease_id = CASE WHEN i.fast_claim AND i.fast_lease_id IS NOT NULL THEN inp.next_lease_id ELSE i.fast_lease_id END,
                    lease_expires_at = t.now + $17::interval,
                    deadline = inp.next_deadline,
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
                       inp.state_json::jsonb,
                       CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
                       inp.staged, t.now
                FROM input AS inp
                JOIN updated_runs AS ur ON ur.ord = inp.ord
                CROSS JOIN timing AS t
            )
            SELECT ur.ord, ri.rotated_at
            FROM updated_runs AS ur
            JOIN rotated_intent AS ri ON ri.ord = ur.ord
            ORDER BY ur.ord;
        END
        $kernel$;
        """;

    private const string FinishCarriers = """
        CREATE OR REPLACE FUNCTION bifrost_server.finish_carriers_v1(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[])
        RETURNS TABLE (o_ord integer)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        SET bifrost.kernel_counts = 'on'
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_fin_ords integer[];
            v_fin_pools text[];
            v_fin_tenants text[];
        BEGIN
            IF cardinality($1) > 0 THEN
                WITH timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                ),
                input AS MATERIALIZED (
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
                    RETURNING inp.ord, wr.run_id
                ),
                finish_checkpoints AS (
                    INSERT INTO bifrost_server.workflow_checkpoint
                        (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                    SELECT ur.run_id, inp.expected_rev + 1, inp.expected_gen, NULL, NULL,
                           inp.state_json::jsonb,
                           CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
                           NULL, t.now
                    FROM input AS inp
                    JOIN updated_runs AS ur ON ur.ord = inp.ord
                    CROSS JOIN timing AS t
                )
                SELECT array_agg(ur.ord) FILTER (WHERE ur.ord IS NOT NULL),
                       array_agg(ci.pool) FILTER (WHERE ci.counted AND ur.ord IS NOT NULL),
                       array_agg(ci.tenant) FILTER (WHERE ci.counted AND ur.ord IS NOT NULL)
                INTO v_fin_ords, v_fin_pools, v_fin_tenants
                FROM completed_intent AS ci
                LEFT JOIN updated_runs AS ur ON ur.ord = ci.ord;

                IF v_fin_pools IS NOT NULL THEN
                    PERFORM bifrost_server.lower_pool_counts_v1(v_fin_pools, v_fin_tenants);
                END IF;
            END IF;

            RETURN QUERY
            SELECT f.ord
            FROM unnest(v_fin_ords) AS f(ord);
        END
        $kernel$;
        """;

    private const string HandOffLease = """
        CREATE OR REPLACE FUNCTION bifrost_server.hand_off_lease_v1(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[], text[], uuid[], interval, boolean DEFAULT false)
        RETURNS TABLE (o_ord integer, o_rotated_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        BEGIN
            IF NOT $17 THEN
                RETURN QUERY
                WITH timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                ),
                input AS MATERIALIZED (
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
                          AND wr0.lease_expires_at > clock_timestamp()
                        ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                        LIMIT 1
                        FOR NO KEY UPDATE
                    ) AS t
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
                      AND wr.lease_expires_at > clock_timestamp()
                    RETURNING inp.ord, wr.run_id, t.now AS rotated_at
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
                SELECT ur.ord, ur.rotated_at
                FROM updated_runs AS ur
                ORDER BY ur.ord;
            ELSE
                RETURN QUERY
                WITH timing AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                ),
                input AS MATERIALIZED (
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
                          AND wr0.lease_expires_at > clock_timestamp()
                          AND (
                              SELECT g.generation
                              FROM bifrost_allocation.generation AS g
                              WHERE g.tenant = wr0.tenant
                                AND g.scope = wr0.scope) = inp.expected_gen
                        ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                        LIMIT 1
                        FOR NO KEY UPDATE
                    ) AS t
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
                      AND wr.lease_expires_at > clock_timestamp()
                    RETURNING inp.ord, wr.run_id, t.now AS rotated_at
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
                SELECT ur.ord, ur.rotated_at
                FROM updated_runs AS ur
                ORDER BY ur.ord;
            END IF;
        END
        $kernel$;
        """;

    private const string AdvanceLeases = """
        CREATE OR REPLACE FUNCTION bifrost_server.advance_leases_v1(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], integer[], text[], text[], integer[], text[], uuid[], text[], text[], text[], text[], text[], text[], text[], text[], text[], text[], boolean[], uuid[], uuid[], uuid[], text, integer, integer, integer, integer, interval, integer, boolean DEFAULT false, text DEFAULT '', text[] DEFAULT NULL, text DEFAULT 'fifo:1', boolean DEFAULT true)
        RETURNS TABLE (o_kind smallint, o_ord integer, o_started_at timestamptz, o_admitted_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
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
        BEGIN
            IF cardinality($1) > 0 THEN
                IF $44 THEN
                    WITH timing AS MATERIALIZED (
                        SELECT clock_timestamp() AS now
                    ),
                    input AS MATERIALIZED (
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
                              AND wr0.lease_expires_at > clock_timestamp()
                            ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                            LIMIT 1
                            FOR NO KEY UPDATE
                        ) AS t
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
                          AND wr.lease_expires_at > clock_timestamp()
                        RETURNING inp.ord, wr.tenant, inp.work_id, wr.run_id, t.now AS finished_at
                    ),
                    finish_checkpoints AS (
                        INSERT INTO bifrost_server.workflow_checkpoint
                            (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                        SELECT ur.run_id, inp.expected_rev + 1, inp.expected_gen, NULL, NULL,
                               inp.state_json::jsonb,
                               CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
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
                           array_agg(f.pool) FILTER (WHERE f.pool IS NOT NULL),
                           array_agg(f.tenant) FILTER (WHERE f.pool IS NOT NULL),
                           COALESCE(count(*) FILTER (WHERE f.pool = $33), 0)::integer
                    INTO v_fin_ords, v_fin_pools, v_fin_tenants, v_freed
                    FROM updated_runs AS ur
                    LEFT JOIN freed AS f ON f.ord = ur.ord;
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
                              AND wr0.lease_expires_at > clock_timestamp()
                              AND (
                                  SELECT g.generation
                                  FROM bifrost_allocation.generation AS g
                                  WHERE g.tenant = wr0.tenant
                                    AND g.scope = wr0.scope) = inp.expected_gen
                            ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                            LIMIT 1
                            FOR NO KEY UPDATE
                        ) AS t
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
                          AND wr.lease_expires_at > clock_timestamp()
                        RETURNING inp.ord, wr.tenant, inp.work_id, wr.run_id, t.now AS finished_at
                    ),
                    finish_checkpoints AS (
                        INSERT INTO bifrost_server.workflow_checkpoint
                            (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                        SELECT ur.run_id, inp.expected_rev + 1, inp.expected_gen, NULL, NULL,
                               inp.state_json::jsonb,
                               CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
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
                           array_agg(f.pool) FILTER (WHERE f.pool IS NOT NULL),
                           array_agg(f.tenant) FILTER (WHERE f.pool IS NOT NULL),
                           COALESCE(count(*) FILTER (WHERE f.pool = $33), 0)::integer
                    INTO v_fin_ords, v_fin_pools, v_fin_tenants, v_freed
                    FROM updated_runs AS ur
                    LEFT JOIN freed AS f ON f.ord = ur.ord;
                END IF;
            END IF;

            IF cardinality($13) > 0 THEN
                IF $39 > 0 OR $40 THEN
                    PERFORM 1
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = $33
                    FOR NO KEY UPDATE;
                END IF;

                IF $39 > 0 THEN
                    SELECT least($39::integer, greatest(0, $36::integer - (p.active_count - v_freed + (
                        SELECT count(*)::int FROM (
                            SELECT 1 FROM bifrost_allocation.open_work AS oi
                            WHERE oi.pool = $33::text
                            LIMIT $36::integer
                        ) AS po
                    ))))
                    INTO v_pool_room
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = $33::text
                      AND p.workflow_capacity = $34::integer
                      AND p.workflow_tenant_capacity = $35::integer
                      AND COALESCE(p.virtual_policy, '') = COALESCE($43::text, '')
                      AND p.relaxed_version = 0
                      AND coalesce(p.fairness_pending, 0) = 0
                      AND coalesce(p.fairness_concurrency, 0) = 0
                      AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $33::text)
                      AND (NOT $40 OR NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $33::text));
                    v_pool_room := COALESCE(v_pool_room, 0);
                END IF;

                IF v_pool_room >= cardinality($13) AND $37 >= $36 THEN
                    IF $44 THEN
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
                                   NULLIF(staged_json, '')::jsonb AS staged,
                                   can_direct, step1_inv_id, step1_work_id, step1_lease_id,
                                   NULLIF(origin_json, '')::jsonb AS origin_envelope
                            FROM unnest(
                                $13::int[], $14::text[], $15::text[], $16::int[], $17::text[], $18::uuid[],
                                $19::text[], $20::text[], $21::text[], $22::text[], $23::text[], $24::text[],
                                $26::text[], $27::text[], $28::text[],
                                $29::bool[], $30::uuid[], $31::uuid[], $32::uuid[],
                                COALESCE($42, array_fill(NULL::text, ARRAY[cardinality($13)])))
                                AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                                     next_node, state_json, loops_json, op_key, effect_scope, staged_json,
                                     can_direct, step1_inv_id, step1_work_id, step1_lease_id, origin_json)
                        ),
                        gen AS (
                            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                            SELECT d.tenant, d.scope, 1
                            FROM (
                                SELECT DISTINCT inp.tenant,
                                       ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C" AS scope
                                FROM input AS inp
                            ) AS d
                            ORDER BY d.tenant COLLATE "C", d.scope COLLATE "C"
                            ON CONFLICT (tenant, scope) DO NOTHING
                        ),
                        inserted AS MATERIALIZED (
                            INSERT INTO bifrost_server.workflow_run (
                                tenant, workflow_name, workflow_version, scope, run_id,
                                deployment_id, graph_digest, generation, revision, status, current_node,
                                operation_key, current_effect_scope, staged_dispatch, active_work_id,
                                started_at, updated_at, lease_id, lease_expires_at,
                                service_schema, run_origin
                            )
                            SELECT inp.tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.run_id,
                                   inp.dep_id, inp.digest, 1, 1, inp.status, NULLIF(inp.next_node, ''),
                                   NULLIF(inp.op_key, ''),
                                   CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                                   inp.staged,
                                   CASE WHEN inp.can_direct THEN inp.step1_work_id END,
                                   t.now, t.now,
                                   CASE WHEN inp.can_direct THEN inp.step1_lease_id END,
                                   CASE WHEN inp.can_direct THEN t.now + $38::interval END,
                                   COALESCE($41, ''),
                                   inp.origin_envelope
                            FROM input AS inp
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
                                   inp.state_json::jsonb,
                                   CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
                                   inp.staged, ins.started_at
                            FROM input AS inp
                            JOIN inserted AS ins ON ins.run_id = inp.run_id
                        ),
                        slots AS (
                            INSERT INTO bifrost_server.workflow_slot
                                (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                            SELECT ins.tenant, ins.active_work_id, inp.step1_inv_id, $33::text, ins.workflow_name, ins.workflow_version,
                                   ins.scope, ins.started_at
                            FROM inserted AS ins
                            JOIN input AS inp ON inp.run_id = ins.run_id
                            WHERE ins.lease_id IS NOT NULL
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
                                   NULLIF(staged_json, '')::jsonb AS staged,
                                   can_direct, step1_inv_id, step1_work_id, step1_lease_id,
                                   NULLIF(origin_json, '')::jsonb AS origin_envelope
                            FROM unnest(
                                $13::int[], $14::text[], $15::text[], $16::int[], $17::text[], $18::uuid[],
                                $19::text[], $20::text[], $21::text[], $22::text[], $23::text[], $24::text[],
                                $26::text[], $27::text[], $28::text[],
                                $29::bool[], $30::uuid[], $31::uuid[], $32::uuid[],
                                COALESCE($42, array_fill(NULL::text, ARRAY[cardinality($13)])))
                                AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                                     next_node, state_json, loops_json, op_key, effect_scope, staged_json,
                                     can_direct, step1_inv_id, step1_work_id, step1_lease_id, origin_json)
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
                                service_schema, run_origin
                            )
                            SELECT inp.tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.run_id,
                                   inp.dep_id, inp.digest, 1, 1, inp.status, NULLIF(inp.next_node, ''),
                                   NULLIF(inp.op_key, ''),
                                   CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                                   inp.staged,
                                   CASE WHEN inp.can_direct THEN inp.step1_work_id END,
                                   t.now, t.now,
                                   CASE WHEN inp.can_direct THEN inp.step1_lease_id END,
                                   CASE WHEN inp.can_direct THEN t.now + $38::interval END,
                                   COALESCE($41, ''),
                                   inp.origin_envelope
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
                                   inp.state_json::jsonb,
                                   CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
                                   inp.staged, ins.started_at
                            FROM input AS inp
                            JOIN inserted AS ins ON ins.run_id = inp.run_id
                        ),
                        slots AS (
                            INSERT INTO bifrost_server.workflow_slot
                                (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                            SELECT ins.tenant, ins.active_work_id, inp.step1_inv_id, $33::text, ins.workflow_name, ins.workflow_version,
                                   ins.scope, ins.started_at
                            FROM inserted AS ins
                            JOIN input AS inp ON inp.run_id = ins.run_id
                            WHERE ins.lease_id IS NOT NULL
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
                               NULLIF(staged_json, '')::jsonb AS staged,
                               can_direct, step1_inv_id, step1_work_id, step1_lease_id,
                               NULLIF(origin_json, '')::jsonb AS origin_envelope
                        FROM unnest(
                            $13::int[], $14::text[], $15::text[], $16::int[], $17::text[], $18::uuid[],
                            $19::text[], $20::text[], $21::text[], $22::text[], $23::text[], $24::text[],
                            $26::text[], $27::text[], $28::text[],
                            $29::bool[], $30::uuid[], $31::uuid[], $32::uuid[],
                            COALESCE($42, array_fill(NULL::text, ARRAY[cardinality($13)])))
                            AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                                 next_node, state_json, loops_json, op_key, effect_scope, staged_json,
                                 can_direct, step1_inv_id, step1_work_id, step1_lease_id, origin_json)
                    ),
                    direct_candidates AS (
                        SELECT inp.ord, inp.tenant,
                               row_number() OVER (PARTITION BY inp.tenant ORDER BY inp.ord) AS tenant_rank
                        FROM input AS inp
                        WHERE inp.can_direct
                    ),
                    tenant_open AS MATERIALIZED (
                        SELECT dt.tenant,
                               CASE WHEN $37::integer >= $36::integer THEN 0 ELSE (
                                   coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta WHERE pta.pool = $33::text AND pta.tenant = dt.tenant), 0) - (SELECT count(*)::integer FROM unnest(v_fin_pools, v_fin_tenants) AS freed(pool, tenant) WHERE freed.pool = $33::text AND freed.tenant = dt.tenant)
                                   + (SELECT count(*)::int FROM (
                                       SELECT 1 FROM bifrost_allocation.open_work AS ti
                                       WHERE ti.pool = $33::text AND ti.tenant = dt.tenant
                                         AND (ti.supervisor_retry_at IS NULL OR ti.supervisor_retry_at <= clock_timestamp())
                                       LIMIT $37::integer) AS trows)
                               ) END AS open_cnt
                        FROM (SELECT DISTINCT tenant FROM direct_candidates) AS dt
                    ),
                    direct_admitted AS (
                        SELECT dc.ord,
                               row_number() OVER (ORDER BY dc.ord) AS pool_rank
                        FROM direct_candidates AS dc
                        JOIN tenant_open AS to_cnt ON to_cnt.tenant = dc.tenant
                        WHERE v_pool_room > 0
                          AND (to_cnt.open_cnt + dc.tenant_rank) <= $37::integer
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
                        WHERE $40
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
                              WHERE NOT $44
                                AND g.tenant = inp.tenant
                                AND g.scope = inp.scope)
                    ),
                    rejected_full AS MATERIALIZED (
                        SELECT qc.ord
                        FROM queue_candidates AS qc
                        WHERE $40
                          AND (
                              ($34::integer > 0 AND qc.q_pool_rank > greatest(0, $34::integer - (
                                  (SELECT count(*)::int FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $33::text)
                                  + (SELECT count(*)::int FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $33::text))))
                              OR ($35::integer > 0 AND qc.q_tenant_rank > greatest(0, $35::integer - (
                                  (SELECT count(*)::int FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $33::text AND wp.tenant = qc.tenant)
                                  + (SELECT count(*)::int FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $33::text AND wq.tenant = qc.tenant))))
                          )
                    ),
                    gen AS MATERIALIZED (
                        INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                        SELECT d.tenant, d.scope, 1
                        FROM (
                            SELECT DISTINCT inp.tenant,
                                   CASE WHEN $44 THEN ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C" ELSE inp.scope END AS scope
                            FROM input AS inp
                            LEFT JOIN rejected_full AS rf ON rf.ord = inp.ord
                            WHERE rf.ord IS NULL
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
                            service_schema, run_origin
                        )
                        SELECT inp.tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.run_id,
                               inp.dep_id, inp.digest, 1, 1, inp.status, NULLIF(inp.next_node, ''),
                               NULLIF(inp.op_key, ''),
                               CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                               inp.staged,
                               CASE WHEN adm.ord IS NOT NULL THEN inp.step1_work_id END,
                               t.now, t.now,
                               CASE WHEN adm.ord IS NOT NULL THEN inp.step1_lease_id END,
                               CASE WHEN adm.ord IS NOT NULL THEN t.now + $38::interval END,
                               COALESCE($41, ''),
                               inp.origin_envelope
                        FROM input AS inp
                        LEFT JOIN admitted AS adm ON adm.ord = inp.ord
                        LEFT JOIN rejected_full AS rf ON rf.ord = inp.ord
                        LEFT JOIN gen
                          ON gen.tenant = inp.tenant
                         AND gen.scope = CASE WHEN $44 THEN ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C" ELSE inp.scope END
                        CROSS JOIN timing AS t
                        WHERE rf.ord IS NULL
                          AND ($44 OR gen.tenant IS NOT NULL)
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
                               inp.state_json::jsonb,
                               CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
                               inp.staged, ins.started_at
                        FROM input AS inp
                        JOIN inserted AS ins ON ins.run_id = inp.run_id
                    ),
                    slots AS (
                        INSERT INTO bifrost_server.workflow_slot
                            (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                        SELECT ins.tenant, ins.active_work_id, inp.step1_inv_id, $33::text, ins.workflow_name, ins.workflow_version,
                               ins.scope, ins.started_at
                        FROM inserted AS ins
                        JOIN input AS inp ON inp.run_id = ins.run_id
                        WHERE ins.lease_id IS NOT NULL
                    ),
                    queued AS (
                        INSERT INTO bifrost_server.workflow_queue
                            (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at)
                        SELECT $33::text, ins.tenant, ins.workflow_name, ins.workflow_version, ins.scope, inp.step1_inv_id, ins.started_at
                        FROM inserted AS ins
                        JOIN input AS inp ON inp.run_id = ins.run_id
                        WHERE $40
                          AND ins.lease_id IS NULL
                          AND inp.can_direct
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
                    SELECT $33, a.tenant, 1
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
            SELECT CASE WHEN s.rejected THEN 4::smallint ELSE 2::smallint END,
                   s.ord, s.started_at, s.admitted_at
            FROM unnest(v_st_ords, v_st_started, v_st_admitted, v_st_rejected) AS s(ord, started_at, admitted_at, rejected);
        END
        $kernel$;
        """;

    private const string ClaimExpiredLeases = """
        CREATE OR REPLACE FUNCTION bifrost_server.claim_expired_leases_v1(text, interval, integer, text DEFAULT NULL, text DEFAULT NULL, integer DEFAULT NULL, text DEFAULT NULL, boolean DEFAULT false, p_service_schema text DEFAULT NULL)
        RETURNS TABLE (
            o_tenant text, o_workflow_name text, o_workflow_version integer, o_scope text,
            o_work_id uuid, o_invocation_id uuid, o_taken_at timestamptz,
            o_lease_id uuid, o_lease_expires_at timestamptz, o_attempt integer,
            o_deployment_id text, o_graph_digest text, o_generation bigint, o_revision integer,
            o_current_node text, o_effect_scope text, o_state text, o_loops text, o_staged text, o_run_origin text)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_pools text[];
            v_tenants text[];
        BEGIN
            -- A row lock can follow an update beyond the statement snapshot.
            -- Match by logical key so both updates can find the visible version.
            IF $4 IS NULL THEN
                IF $8 THEN
                    WITH stale_targets AS MATERIALIZED (
                        SELECT s.tenant, s.workflow_name, s.workflow_version, s.scope, s.work_id
                        FROM (
                            SELECT s.tenant, s.workflow_name, s.workflow_version, s.scope, s.work_id
                            FROM bifrost_server.workflow_slot AS s
                            WHERE s.pool = $1
                            ORDER BY s.tenant COLLATE "C", s.workflow_name COLLATE "C", s.workflow_version, s.scope COLLATE "C"
                            OFFSET 0
                        ) AS s
                        CROSS JOIN LATERAL (
                            SELECT 1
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
                        ) AS t
                    )
                    UPDATE bifrost_server.workflow_run AS wr
                    SET lease_id = NULL,
                        lease_expires_at = NULL,
                        active_work_id = NULL
                    FROM stale_targets AS st
                    WHERE wr.tenant = st.tenant
                      AND wr.workflow_name = st.workflow_name
                      AND wr.workflow_version = st.workflow_version
                      AND wr.scope = st.scope
                      AND wr.active_work_id = st.work_id;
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

            RETURN QUERY
            WITH due AS MATERIALIZED (
                SELECT s.tenant, s.workflow_name, s.workflow_version, s.scope, s.work_id, s.invocation_id, s.taken_at
                FROM (
                    SELECT s0.tenant, s0.workflow_name, s0.workflow_version, s0.scope, s0.work_id, s0.invocation_id, s0.taken_at
                    FROM bifrost_server.workflow_slot AS s0
                    WHERE s0.pool = $1
                      AND ($4 IS NULL OR (s0.tenant COLLATE "C", s0.workflow_name COLLATE "C", s0.workflow_version, s0.scope COLLATE "C") > ($4 COLLATE "C", $5 COLLATE "C", $6, $7 COLLATE "C"))
                    ORDER BY s0.tenant COLLATE "C", s0.workflow_name COLLATE "C", s0.workflow_version, s0.scope COLLATE "C"
                    OFFSET 0
                ) AS s
                CROSS JOIN LATERAL (
                    SELECT 1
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
            ),
            claimed AS MATERIALIZED (
                UPDATE bifrost_server.workflow_run AS wr
                SET lease_id = gen_random_uuid(),
                    lease_expires_at = clock_timestamp() + $2,
                    attempt = wr.attempt + 1
                FROM due AS d
                WHERE wr.tenant = d.tenant
                  AND wr.workflow_name = d.workflow_name
                  AND wr.workflow_version = d.workflow_version
                  AND wr.scope = d.scope
                  AND wr.active_work_id = d.work_id
                RETURNING d.tenant, d.workflow_name, d.workflow_version, d.scope,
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
        $kernel$;
        """;

    private const string ClaimQueuedLeases = """
        CREATE OR REPLACE FUNCTION bifrost_server.claim_queued_leases_v1(text, integer, integer, integer, integer, interval, integer, text DEFAULT 'fifo:1', boolean DEFAULT false, p_service_schema text DEFAULT NULL)
        RETURNS TABLE (
            o_tenant text, o_workflow_name text, o_workflow_version integer, o_scope text,
            o_work_id uuid, o_invocation_id uuid, o_taken_at timestamptz,
            o_lease_id uuid, o_lease_expires_at timestamptz, o_attempt integer,
            o_deployment_id text, o_graph_digest text, o_generation bigint, o_revision integer,
            o_current_node text, o_effect_scope text, o_state text, o_loops text, o_staged text, o_run_origin text)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_room integer;
        BEGIN
            IF $7 <= 0 OR NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $1) THEN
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
              AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $1::text);

            IF v_room IS NULL OR v_room <= 0 THEN
                RETURN;
            END IF;

            RETURN QUERY
            WITH timing AS MATERIALIZED (
                SELECT clock_timestamp() AS now
            ),
            locked_queue AS MATERIALIZED (
                SELECT q.queued_seq, q.tenant, q.workflow_name, q.workflow_version, q.scope, q.invocation_id
                FROM bifrost_server.workflow_queue AS q
                WHERE q.pool = $1::text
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
                ORDER BY q.queued_seq ASC
                LIMIT CASE WHEN $5::integer >= $4::integer THEN greatest(v_room * 2, 64) ELSE greatest(v_room * 16, 512) END
                FOR UPDATE OF q SKIP LOCKED
            ),
            valid_queue AS MATERIALIZED (
                SELECT lq.queued_seq, lq.tenant, lq.workflow_name, lq.workflow_version, lq.scope, lq.invocation_id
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
                      AND wr.status = 'Running'
                      AND wr.generation = 1
                      AND wr.revision = 1
                      AND wr.active_work_id IS NULL
                      AND wr.lease_id IS NULL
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
                SELECT lq.queued_seq, lq.tenant, lq.workflow_name, lq.workflow_version, lq.scope, lq.invocation_id,
                       row_number() OVER (PARTITION BY lq.tenant ORDER BY lq.queued_seq ASC) AS tenant_rank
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
                SELECT rq.queued_seq, rq.tenant, rq.workflow_name, rq.workflow_version, rq.scope, rq.invocation_id,
                       row_number() OVER (ORDER BY rq.queued_seq ASC) AS pool_rank
                FROM ranked_queue AS rq
                JOIN tenant_open AS to_cnt ON to_cnt.tenant = rq.tenant
                WHERE (to_cnt.open_cnt + rq.tenant_rank) <= $5::integer
            ),
            chosen AS MATERIALIZED (
                SELECT te.queued_seq, te.tenant, te.workflow_name, te.workflow_version, te.scope, te.invocation_id,
                       gen_random_uuid() AS work_id, gen_random_uuid() AS lease_id
                FROM tenant_eligible AS te
                WHERE te.pool_rank <= v_room
            ),
            locked_runs AS MATERIALIZED (
                SELECT c.queued_seq, c.tenant, c.workflow_name, c.workflow_version, c.scope, c.invocation_id, c.work_id, c.lease_id, t.tid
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
                      AND wr.status = 'Running'
                      AND wr.generation = 1
                      AND wr.revision = 1
                      AND wr.active_work_id IS NULL
                      AND wr.lease_id IS NULL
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
            deleted_queue AS (
                DELETE FROM bifrost_server.workflow_queue AS dq
                USING locked_runs AS lr
                WHERE dq.pool = $1::text
                  AND dq.queued_seq = lr.queued_seq
            ),
            updated_runs AS MATERIALIZED (
                UPDATE bifrost_server.workflow_run AS wr
                SET active_work_id = lr.work_id,
                    lease_id = lr.lease_id,
                    lease_expires_at = t.now + $6::interval,
                    attempt = 0,
                    updated_at = t.now
                FROM locked_runs AS lr
                CROSS JOIN timing AS t
                WHERE wr.ctid = lr.tid
                  AND wr.status = 'Running'
                  AND wr.generation = 1
                  AND wr.revision = 1
                  AND wr.active_work_id IS NULL
                  AND wr.lease_id IS NULL
                RETURNING lr.queued_seq, lr.tenant, lr.workflow_name, lr.workflow_version, lr.scope,
                          lr.work_id, lr.invocation_id, t.now AS taken_at, wr.run_id,
                          wr.lease_id, wr.lease_expires_at, wr.attempt,
                          wr.deployment_id, wr.graph_digest, wr.generation, wr.revision,
                          wr.current_node, wr.current_effect_scope, wr.staged_dispatch::text AS staged_text,
                          wr.run_origin::text AS origin_text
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
            ORDER BY ur.queued_seq ASC;
        END
        $kernel$;
        """;

    private const string MaterializeCarrier = """
        CREATE OR REPLACE FUNCTION bifrost_server.materialize_carrier_v1(text, uuid, bigint, uuid, uuid)
        RETURNS boolean
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET bifrost.kernel_counts = 'on'
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_run bifrost_server.workflow_run%ROWTYPE;
            v_pool text;
            v_taken_at timestamptz;
            v_operation_key text;
            v_deadline_text text;
            v_deadline timestamptz;
            v_rows integer;
        BEGIN
            SELECT s.pool, s.taken_at
            INTO v_pool, v_taken_at
            FROM bifrost_server.workflow_slot AS s
            WHERE s.tenant = $1
              AND s.work_id = $4
              AND s.invocation_id = $2;
            IF NOT FOUND THEN
                RETURN false;
            END IF;

            SELECT t.*
            INTO v_run
            FROM bifrost_server.workflow_slot AS s
            CROSS JOIN LATERAL (
                SELECT wr.*
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = s.tenant
                  AND wr.workflow_name = s.workflow_name
                  AND wr.workflow_version = s.workflow_version
                  AND wr.scope >= s.scope
                  AND wr.scope <= s.scope
                  AND wr.active_work_id = s.work_id
                  AND wr.generation = $3
                  AND wr.status = 'Running'
                  AND wr.lease_id = $5
                  AND wr.lease_expires_at > clock_timestamp()
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                LIMIT 1
                FOR NO KEY UPDATE OF wr
            ) AS t
            WHERE s.tenant = $1
              AND s.work_id = $4;
            IF NOT FOUND THEN
                RETURN false;
            END IF;

            v_operation_key := coalesce(v_run.staged_dispatch->>'k', v_run.staged_dispatch->>'operationKey', $2::text)
                || CASE WHEN v_run.generation > 1 THEN ':g' || v_run.generation::text ELSE '' END;
            v_deadline_text := coalesce(v_run.staged_dispatch->>'u', v_run.staged_dispatch->>'deadlineUtc');
            v_deadline := CASE
                WHEN v_deadline_text IS NOT NULL AND pg_input_is_valid(v_deadline_text, 'timestamptz') THEN v_deadline_text::timestamptz
                ELSE clock_timestamp() + interval '1 hour' END;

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

            WITH target AS MATERIALIZED (
                SELECT wr0.ctid AS tid
                FROM bifrost_server.workflow_run AS wr0
                WHERE wr0.tenant = v_run.tenant
                  AND wr0.workflow_name = v_run.workflow_name
                  AND wr0.workflow_version = v_run.workflow_version
                  AND wr0.scope >= v_run.scope
                  AND wr0.scope <= v_run.scope
                ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                LIMIT 1
            )
            UPDATE bifrost_server.workflow_run AS wr
            SET lease_id = NULL,
                lease_expires_at = NULL
            FROM target AS t
            WHERE wr.ctid = t.tid;

            RETURN true;
        END
        $kernel$;
        """;

    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(HandOff);
        migrationBuilder.Sql(FinishCarriers);
        migrationBuilder.Sql(HandOffLease);
        migrationBuilder.Sql(AdvanceLeases);
        migrationBuilder.Sql(ClaimExpiredLeases);
        migrationBuilder.Sql(ClaimQueuedLeases);
        migrationBuilder.Sql(MaterializeCarrier);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
