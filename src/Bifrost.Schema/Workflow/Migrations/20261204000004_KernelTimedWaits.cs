// =============================================================================
// <copyright file="20261204000004_KernelTimedWaits.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Adds slot-releasing timed waits (<c>Retry.Delay &gt; 0</c> and <c>NodeKind.Sleep</c>) to <c>bifrost_server.workflow_queue</c>
/// with partial due/immediate indexes, <c>park_timed_wait_v1</c>, <c>claim_queued_leases_v2</c>,
/// <c>claim_due_sleeps_v1</c>, and <c>advance_waiting_run_v1</c> (#575/#593).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261204000004_KernelTimedWaits")]
internal sealed class KernelTimedWaits : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    private const string TimedQueueTables = """
        ALTER TABLE bifrost_server.workflow_queue
            ADD COLUMN reserved_work_id uuid NULL,
            ADD COLUMN not_before timestamptz NULL,
            ADD COLUMN queue_kind smallint NOT NULL DEFAULT 0;

        CREATE INDEX workflow_queue_imm_idx
            ON bifrost_server.workflow_queue (pool, queued_seq)
            WHERE not_before IS NULL;

        CREATE INDEX workflow_queue_due_idx
            ON bifrost_server.workflow_queue (pool, not_before, queued_seq)
            WHERE not_before IS NOT NULL;

        CREATE TABLE bifrost_server.workflow_attempt_event (
            tenant      text        NOT NULL,
            work_id     uuid        NOT NULL,
            attempt     integer     NOT NULL,
            recorded_at timestamptz NOT NULL,
            run_id      uuid        NOT NULL,
            revision    integer     NOT NULL,
            PRIMARY KEY (tenant, work_id, attempt)
        );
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
                      AND (NOT $40
                           OR (NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $33::text AND wq.not_before IS NULL AND wq.queue_kind IN (0, 1, 3))
                               AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $33::text AND wq.not_before IS NOT NULL AND wq.not_before <= clock_timestamp() AND wq.queue_kind IN (0, 1, 3))));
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
                        ),
                        sleep_queued AS (
                            INSERT INTO bifrost_server.workflow_queue
                                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                            SELECT $33::text, ins.tenant, ins.workflow_name, ins.workflow_version, ins.scope, inp.step1_inv_id, ins.started_at,
                                   (inp.staged->>'w')::timestamptz, 2::smallint
                            FROM inserted AS ins
                            JOIN input AS inp ON inp.run_id = ins.run_id
                            WHERE NOT inp.can_direct
                              AND inp.status = 'Waiting'
                              AND inp.staged IS NOT NULL
                              AND inp.staged ? 'w'
                            ORDER BY inp.ord
                            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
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
                        ),
                        sleep_queued AS (
                            INSERT INTO bifrost_server.workflow_queue
                                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                            SELECT $33::text, ins.tenant, ins.workflow_name, ins.workflow_version, ins.scope, inp.step1_inv_id, ins.started_at,
                                   (inp.staged->>'w')::timestamptz, 2::smallint
                            FROM inserted AS ins
                            JOIN input AS inp ON inp.run_id = ins.run_id
                            WHERE NOT inp.can_direct
                              AND inp.status = 'Waiting'
                              AND inp.staged IS NOT NULL
                              AND inp.staged ? 'w'
                            ORDER BY inp.ord
                            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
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
                                   + (SELECT count(*)::int FROM (
                                       SELECT 1 FROM bifrost_server.workflow_queue AS tq
                                       WHERE tq.pool = $33::text AND tq.tenant = dt.tenant
                                         AND tq.not_before IS NOT NULL AND tq.not_before <= clock_timestamp()
                                         AND tq.queue_kind = 1
                                       LIMIT $37::integer) AS tdrows)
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
                                  + (SELECT count(*)::int FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $33::text AND wq.not_before IS NULL AND wq.queue_kind = 0))))
                              OR ($35::integer > 0 AND qc.q_tenant_rank > greatest(0, $35::integer - (
                                  (SELECT count(*)::int FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $33::text AND wp.tenant = qc.tenant)
                                  + (SELECT count(*)::int FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $33::text AND wq.tenant = qc.tenant AND wq.not_before IS NULL AND wq.queue_kind = 0))))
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
                            (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                        SELECT $33::text,
                               ins.tenant,
                               ins.workflow_name,
                               ins.workflow_version,
                               ins.scope,
                               inp.step1_inv_id,
                               ins.started_at,
                               CASE WHEN NOT inp.can_direct AND inp.status = 'Waiting' AND inp.staged IS NOT NULL AND inp.staged ? 'w'
                                    THEN (inp.staged->>'w')::timestamptz
                                    ELSE NULL::timestamptz END,
                               CASE WHEN NOT inp.can_direct AND inp.status = 'Waiting' AND inp.staged IS NOT NULL AND inp.staged ? 'w'
                                    THEN 2::smallint
                                    ELSE 0::smallint END
                        FROM inserted AS ins
                        JOIN input AS inp ON inp.run_id = ins.run_id
                        WHERE ($40 AND ins.lease_id IS NULL AND inp.can_direct)
                           OR (NOT inp.can_direct AND inp.status = 'Waiting' AND inp.staged IS NOT NULL AND inp.staged ? 'w')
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

    private const string ParkTimedWait = """
        CREATE FUNCTION bifrost_server.park_timed_wait_v1(
            integer[],
            text[],
            smallint[],
            text[],
            text[],
            integer[],
            text[],
            bigint[],
            integer[],
            uuid[],
            uuid[],
            uuid[],
            timestamptz[],
            text[],
            text[],
            text[],
            text[],
            text[],
            boolean DEFAULT false)
        RETURNS TABLE (o_ord integer, o_parked_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        SET bifrost.kernel_counts = 'on'
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_ords integer[];
            v_parked timestamptz[];
            v_freed_pools text[];
            v_freed_tenants text[];
        BEGIN
            IF cardinality($1) = 0 THEN
                RETURN;
            END IF;

            WITH timing AS MATERIALIZED (
                SELECT clock_timestamp() AS now
            ),
            input AS MATERIALIZED (
                SELECT ord,
                       pool COLLATE "C" AS pool,
                       q_kind,
                       tenant COLLATE "C" AS tenant,
                       wf_name COLLATE "C" AS wf_name,
                       wf_ver,
                       scope COLLATE "C" AS scope,
                       expected_gen,
                       expected_rev,
                       work_id,
                       prev_lease_id,
                       invocation_id,
                       wake_at,
                       next_node,
                       next_effect_scope,
                       state_json,
                       loops_json,
                       staged_json
                FROM unnest(
                    $1::int[],
                    $2::text[],
                    $3::smallint[],
                    $4::text[],
                    $5::text[],
                    $6::int[],
                    $7::text[],
                    $8::bigint[],
                    $9::int[],
                    $10::uuid[],
                    $11::uuid[],
                    $12::uuid[],
                    $13::timestamptz[],
                    $14::text[],
                    $15::text[],
                    $16::text[],
                    $17::text[],
                    $18::text[])
                    AS u(ord, pool, q_kind, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev,
                         work_id, prev_lease_id, invocation_id, wake_at, next_node, next_effect_scope,
                         state_json, loops_json, staged_json)
            ),
            locked_runs AS MATERIALIZED (
                SELECT inp.ord, t.tid, t.has_kernel_lease
                FROM (
                    SELECT *
                    FROM input
                    ORDER BY tenant COLLATE "C", wf_name COLLATE "C", wf_ver, scope COLLATE "C"
                    OFFSET 0
                ) AS inp
                CROSS JOIN LATERAL (
                    SELECT wr0.ctid AS tid,
                           (wr0.lease_id IS NOT NULL) AS has_kernel_lease
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = inp.tenant
                      AND wr0.workflow_name = inp.wf_name
                      AND wr0.workflow_version = inp.wf_ver
                      AND wr0.scope >= inp.scope
                      AND wr0.scope <= inp.scope
                      AND wr0.generation = inp.expected_gen
                      AND wr0.revision = inp.expected_rev
                      AND (
                          (inp.q_kind = 1
                           AND wr0.status = 'Running'
                           AND wr0.active_work_id = inp.work_id
                           AND wr0.lease_id = inp.prev_lease_id
                           AND wr0.lease_expires_at > clock_timestamp())
                          OR
                          (inp.q_kind = 2
                           AND (
                               (inp.prev_lease_id IS NOT NULL
                                AND wr0.status = 'Running'
                                AND (
                                    (wr0.active_work_id = inp.work_id
                                     AND wr0.lease_id = inp.prev_lease_id
                                     AND wr0.lease_expires_at > clock_timestamp())
                                    OR
                                    (wr0.lease_id IS NULL
                                     AND EXISTS (
                                         SELECT 1
                                         FROM bifrost_allocation.intent AS ai
                                         WHERE ai.tenant = inp.tenant
                                           AND ai.work_id = inp.work_id
                                           AND ai.lease_id = inp.prev_lease_id
                                           AND ai.outcome_kind IS NULL
                                           AND ai.lease_expires_at > clock_timestamp()))))
                               OR
                               (inp.prev_lease_id IS NULL
                                AND wr0.status IN ('Running', 'Waiting')
                                AND wr0.lease_id IS NULL))))
                      AND (NOT $19 OR EXISTS (
                          SELECT 1
                          FROM bifrost_allocation.generation AS g
                          WHERE g.tenant = wr0.tenant
                            AND g.scope = CASE WHEN wr0.service_schema = '' THEN ('wf:' || wr0.workflow_name || '@' || wr0.workflow_version::text || ':' || wr0.scope) COLLATE "C" ELSE wr0.scope END
                            AND g.generation = inp.expected_gen))
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE
                ) AS t
            ),
            completed_carriers AS MATERIALIZED (
                UPDATE bifrost_allocation.intent AS i
                SET external_recheck_at = NULL,
                    outcome_kind = 1,
                    revision = i.revision + 1,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    completed_at = CASE WHEN i.revision = 0 AND i.fast_claim AND i.fast_lease_id IS NOT NULL THEN t.now ELSE i.completed_at END,
                    outcome_reason = NULL
                FROM input AS inp
                JOIN locked_runs AS lr ON lr.ord = inp.ord
                CROSS JOIN timing AS t
                WHERE inp.q_kind = 2
                  AND inp.prev_lease_id IS NOT NULL
                  AND NOT lr.has_kernel_lease
                  AND i.tenant = inp.tenant
                  AND i.work_id = inp.work_id
                  AND i.outcome_kind IS NULL
                  AND i.lease_id = inp.prev_lease_id
                  AND i.lease_expires_at > t.now
                RETURNING inp.ord, i.tenant, i.work_id, i.revision, inp.prev_lease_id AS lid, i.fast_claim, i.fast_lease_id,
                          i.pool,
                          (i.work_id IS NOT NULL AND i.dispatch_shard IS NULL AND i.fast_claim AND i.fairness_key IS NULL) AS counted
            ),
            carrier_outcomes AS (
                INSERT INTO bifrost_allocation.outcome
                    (tenant, work_id, revision, outcome_kind, result_reference, reason, lease_id, recorded_at)
                SELECT cc.tenant, cc.work_id, cc.revision, 1, NULL, NULL, cc.lid, t.now
                FROM completed_carriers AS cc
                CROSS JOIN timing AS t
                WHERE NOT (cc.fast_claim AND cc.fast_lease_id IS NOT NULL AND cc.revision = 1)
            ),
            updated_runs AS MATERIALIZED (
                UPDATE bifrost_server.workflow_run AS wr
                SET revision = CASE WHEN inp.q_kind = 2 THEN inp.expected_rev + 1 ELSE wr.revision END,
                    status = 'Waiting',
                    current_node = CASE WHEN inp.q_kind = 2 THEN NULLIF(inp.next_node, '') ELSE wr.current_node END,
                    current_effect_scope = CASE WHEN inp.q_kind = 2 THEN NULLIF(inp.next_effect_scope, '') ELSE wr.current_effect_scope END,
                    staged_dispatch = CASE WHEN inp.q_kind = 2 THEN NULLIF(inp.staged_json, '')::jsonb ELSE wr.staged_dispatch END,
                    active_work_id = CASE WHEN inp.q_kind = 2 THEN NULL ELSE wr.active_work_id END,
                    lease_id = NULL,
                    lease_expires_at = NULL,
                    attempt = CASE WHEN inp.q_kind = 1 THEN wr.attempt + 1 ELSE 0 END,
                    updated_at = t.now
                FROM input AS inp
                JOIN locked_runs AS lr ON lr.ord = inp.ord
                LEFT JOIN completed_carriers AS cc ON cc.ord = inp.ord
                CROSS JOIN timing AS t
                WHERE wr.ctid = lr.tid
                  AND (lr.has_kernel_lease OR inp.prev_lease_id IS NULL OR cc.ord IS NOT NULL)
                RETURNING inp.ord, inp.q_kind, wr.tenant, inp.work_id, wr.run_id, t.now AS parked_at
            ),
            sleep_checkpoints AS (
                INSERT INTO bifrost_server.workflow_checkpoint
                    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
                SELECT ur.run_id,
                       inp.expected_rev + 1,
                       inp.expected_gen,
                       NULLIF(inp.next_node, ''),
                       NULLIF(inp.next_effect_scope, ''),
                       inp.state_json::jsonb,
                       CASE WHEN inp.loops_json = '{}' THEN '{}'::jsonb ELSE inp.loops_json::jsonb END,
                       NULLIF(inp.staged_json, '')::jsonb,
                       ur.parked_at
                FROM input AS inp
                JOIN updated_runs AS ur ON ur.ord = inp.ord
                WHERE inp.q_kind = 2
            ),
            slot_tids AS MATERIALIZED (
                SELECT ur.ord, st.tid, st.pool, st.tenant, ur.work_id, st.taken_at
                FROM updated_runs AS ur
                CROSS JOIN LATERAL (
                    SELECT s.ctid AS tid, s.pool, s.tenant, s.taken_at
                    FROM bifrost_server.workflow_slot AS s
                    WHERE ur.work_id IS NOT NULL
                      AND s.tenant = ur.tenant
                      AND s.work_id = ur.work_id
                    OFFSET 0
                ) AS st
            ),
            freed_slots AS (
                DELETE FROM bifrost_server.workflow_slot AS s
                USING slot_tids AS st
                WHERE s.ctid = st.tid
                  AND s.tenant = st.tenant
                  AND s.work_id = st.work_id
                RETURNING st.ord, st.pool, st.tenant
            ),
            upserted_queue AS (
                INSERT INTO bifrost_server.workflow_queue
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                SELECT inp.pool,
                       inp.tenant,
                       inp.wf_name,
                       inp.wf_ver,
                       inp.scope,
                       inp.invocation_id,
                       CASE WHEN inp.q_kind = 1 THEN COALESCE(st.taken_at, ur.parked_at) ELSE ur.parked_at END,
                       inp.wake_at,
                       inp.q_kind
                FROM input AS inp
                JOIN updated_runs AS ur ON ur.ord = inp.ord
                LEFT JOIN slot_tids AS st ON st.ord = inp.ord
                ORDER BY inp.ord
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = CASE WHEN EXCLUDED.queue_kind = 1 THEN EXCLUDED.queued_at ELSE EXCLUDED.queued_at END,
                    not_before = EXCLUDED.not_before,
                    queue_kind = EXCLUDED.queue_kind
            ),
            freed_all AS (
                SELECT fs.pool, fs.tenant FROM freed_slots AS fs
                UNION ALL
                SELECT cc.pool, cc.tenant
                FROM completed_carriers AS cc
                JOIN updated_runs AS ur ON ur.ord = cc.ord
                WHERE cc.counted
            )
            SELECT (SELECT array_agg(ur.ord ORDER BY ur.ord) FROM updated_runs AS ur),
                   (SELECT array_agg(ur.parked_at ORDER BY ur.ord) FROM updated_runs AS ur),
                   (SELECT array_agg(fa.pool) FROM freed_all AS fa),
                   (SELECT array_agg(fa.tenant) FROM freed_all AS fa)
            INTO v_ords, v_parked, v_freed_pools, v_freed_tenants;

            IF v_freed_pools IS NOT NULL THEN
                PERFORM bifrost_server.lower_pool_counts_v1(v_freed_pools, v_freed_tenants);
            END IF;

            RETURN QUERY
            SELECT r.ord, r.parked_at
            FROM unnest(v_ords, v_parked) AS r(ord, parked_at);
        END
        $kernel$;
        """;

    private const string ClaimQueuedLeasesV2 = """
        CREATE FUNCTION bifrost_server.claim_queued_leases_v2(text, integer, integer, integer, integer, interval, integer, text DEFAULT 'fifo:1', boolean DEFAULT false, p_service_schema text DEFAULT NULL)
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
            v_scan_limit integer;
        BEGIN
            IF $7 <= 0
               OR (NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $1 AND wq.not_before IS NULL AND wq.queue_kind IN (0, 1, 3))
                   AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $1 AND wq.not_before IS NOT NULL AND wq.not_before <= clock_timestamp() AND wq.queue_kind IN (0, 1, 3))) THEN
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

            v_scan_limit := CASE WHEN $5::integer >= $4::integer THEN greatest(v_room * 2, 64) ELSE greatest(v_room * 16, 512) END;

            RETURN QUERY
            WITH timing AS MATERIALIZED (
                SELECT clock_timestamp() AS now
            ),
            candidate_seqs AS MATERIALIZED (
                SELECT c.queued_seq
                FROM (
                    (
                        SELECT q1.queued_seq, q1.not_before, q1.queued_at, q1.queue_kind
                        FROM bifrost_server.workflow_queue AS q1
                        CROSS JOIN timing AS t
                        WHERE q1.pool = $1::text
                          AND q1.not_before IS NOT NULL
                          AND q1.not_before <= t.now
                          AND q1.queue_kind IN (0, 1, 3)
                          AND ($5::integer >= $4::integer OR
                              coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta
                                        WHERE pta.pool = $1 AND pta.tenant = q1.tenant), 0)
                              + (SELECT count(*) FROM (SELECT 1 FROM bifrost_allocation.open_work AS ow
                                  WHERE ow.pool = $1 AND ow.tenant = q1.tenant
                                    AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= clock_timestamp())
                                  LIMIT $5) AS active) < $5)
                          AND ($10 IS NULL OR EXISTS (
                              SELECT 1
                              FROM (
                                  SELECT 1
                                  FROM bifrost_server.workflow_run AS wr0
                                  WHERE wr0.tenant = q1.tenant
                                    AND wr0.workflow_name = q1.workflow_name
                                    AND wr0.workflow_version = q1.workflow_version
                                    AND wr0.scope >= q1.scope
                                    AND wr0.scope <= q1.scope
                                    AND wr0.service_schema = $10
                                  ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                                  LIMIT 1
                              ) AS matching_q1))
                        ORDER BY q1.not_before ASC, q1.queued_seq ASC
                        LIMIT v_scan_limit
                    )
                    UNION ALL
                    (
                        SELECT q2.queued_seq, q2.not_before, q2.queued_at, q2.queue_kind
                        FROM bifrost_server.workflow_queue AS q2
                        WHERE q2.pool = $1::text
                          AND q2.not_before IS NULL
                          AND q2.queue_kind IN (0, 1, 3)
                          AND ($5::integer >= $4::integer OR
                              coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta
                                        WHERE pta.pool = $1 AND pta.tenant = q2.tenant), 0)
                              + (SELECT count(*) FROM (SELECT 1 FROM bifrost_allocation.open_work AS ow
                                  WHERE ow.pool = $1 AND ow.tenant = q2.tenant
                                    AND (ow.supervisor_retry_at IS NULL OR ow.supervisor_retry_at <= clock_timestamp())
                                  LIMIT $5) AS active) < $5)
                          AND ($10 IS NULL OR EXISTS (
                              SELECT 1
                              FROM (
                                  SELECT 1
                                  FROM bifrost_server.workflow_run AS wr0
                                  WHERE wr0.tenant = q2.tenant
                                    AND wr0.workflow_name = q2.workflow_name
                                    AND wr0.workflow_version = q2.workflow_version
                                    AND wr0.scope >= q2.scope
                                    AND wr0.scope <= q2.scope
                                    AND wr0.service_schema = $10
                                  ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                                  LIMIT 1
                              ) AS matching_q2))
                        ORDER BY q2.queued_seq ASC
                        LIMIT v_scan_limit
                    )
                ) AS c
                ORDER BY (CASE WHEN c.queue_kind = 1 THEN 0 ELSE 1 END) ASC,
                         COALESCE(c.not_before, c.queued_at) ASC,
                         c.queued_seq ASC
                LIMIT v_scan_limit
            ),
            locked_queue AS MATERIALIZED (
                SELECT q.queued_seq, q.tenant, q.workflow_name, q.workflow_version, q.scope, q.invocation_id, q.queued_at, q.not_before, q.queue_kind
                FROM bifrost_server.workflow_queue AS q
                JOIN candidate_seqs AS cs ON cs.queued_seq = q.queued_seq
                WHERE q.pool = $1::text
                  AND q.queue_kind IN (0, 1, 3)
                  AND (q.not_before IS NULL OR q.not_before <= clock_timestamp())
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
                ORDER BY (CASE WHEN q.queue_kind = 1 THEN 0 ELSE 1 END) ASC,
                         COALESCE(q.not_before, q.queued_at) ASC,
                         q.queued_seq ASC
                FOR UPDATE OF q SKIP LOCKED
            ),
            valid_queue AS MATERIALIZED (
                SELECT lq.queued_seq, lq.tenant, lq.workflow_name, lq.workflow_version, lq.scope, lq.invocation_id, lq.queued_at, lq.not_before, lq.queue_kind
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
                      AND wr.lease_id IS NULL
                      AND (
                          (lq.queue_kind = 0 AND wr.status = 'Running' AND wr.revision = 1 AND wr.active_work_id IS NULL)
                          OR (lq.queue_kind = 1 AND wr.status = 'Waiting' AND wr.revision >= 1 AND wr.active_work_id IS NOT NULL)
                          OR (lq.queue_kind = 3 AND wr.status = 'Running' AND wr.revision >= 1 AND wr.active_work_id IS NULL))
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
                SELECT lq.queued_seq, lq.tenant, lq.workflow_name, lq.workflow_version, lq.scope, lq.invocation_id, lq.queued_at, lq.not_before, lq.queue_kind,
                       row_number() OVER (
                           PARTITION BY lq.tenant
                           ORDER BY (CASE WHEN lq.queue_kind = 1 THEN 0 ELSE 1 END) ASC,
                                    COALESCE(lq.not_before, lq.queued_at) ASC,
                                    lq.queued_seq ASC) AS tenant_rank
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
                SELECT rq.queued_seq, rq.tenant, rq.workflow_name, rq.workflow_version, rq.scope, rq.invocation_id, rq.queued_at, rq.not_before, rq.queue_kind,
                       row_number() OVER (
                           ORDER BY (CASE WHEN rq.queue_kind = 1 THEN 0 ELSE 1 END) ASC,
                                    COALESCE(rq.not_before, rq.queued_at) ASC,
                                    rq.queued_seq ASC) AS pool_rank
                FROM ranked_queue AS rq
                JOIN tenant_open AS to_cnt ON to_cnt.tenant = rq.tenant
                WHERE (to_cnt.open_cnt + rq.tenant_rank) <= $5::integer
            ),
            chosen AS MATERIALIZED (
                SELECT te.queued_seq, te.tenant, te.workflow_name, te.workflow_version, te.scope, te.invocation_id, te.queued_at, te.queue_kind,
                       te.pool_rank AS claim_ord,
                       gen_random_uuid() AS work_id, gen_random_uuid() AS lease_id
                FROM tenant_eligible AS te
                WHERE te.pool_rank <= v_room
            ),
            locked_runs AS MATERIALIZED (
                SELECT c.queued_seq, c.tenant, c.workflow_name, c.workflow_version, c.scope, c.invocation_id, c.queued_at, c.queue_kind, c.claim_ord, c.work_id, c.lease_id, t.tid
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
                      AND wr.lease_id IS NULL
                      AND (
                          (c.queue_kind = 0 AND wr.status = 'Running' AND wr.revision = 1 AND wr.active_work_id IS NULL)
                          OR (c.queue_kind = 1 AND wr.status = 'Waiting' AND wr.revision >= 1 AND wr.active_work_id IS NOT NULL)
                          OR (c.queue_kind = 3 AND wr.status = 'Running' AND wr.revision >= 1 AND wr.active_work_id IS NULL))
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
                SET status = 'Running',
                    active_work_id = COALESCE(wr.active_work_id,
                        (SELECT q.reserved_work_id FROM bifrost_server.workflow_queue AS q
                         WHERE q.queued_seq = lr.queued_seq AND q.invocation_id = lr.invocation_id),
                        lr.work_id),
                    lease_id = lr.lease_id,
                    lease_expires_at = clock_timestamp() + $6::interval,
                    attempt = CASE WHEN lr.queue_kind = 1 THEN wr.attempt ELSE 0 END,
                    updated_at = t.now
                FROM locked_runs AS lr
                CROSS JOIN timing AS t
                WHERE wr.ctid = lr.tid
                  AND wr.lease_id IS NULL
                RETURNING lr.claim_ord, lr.tenant, lr.workflow_name, lr.workflow_version, lr.scope, lr.queue_kind,
                          wr.active_work_id AS work_id, lr.invocation_id,
                          CASE WHEN lr.queue_kind = 1 THEN lr.queued_at ELSE t.now END AS taken_at,
                          t.now AS claimed_at, wr.run_id,
                          wr.lease_id, wr.lease_expires_at, wr.attempt,
                          wr.deployment_id, wr.graph_digest, wr.generation, wr.revision,
                          wr.current_node, wr.current_effect_scope, wr.staged_dispatch::text AS staged_text,
                          wr.run_origin::text AS origin_text
            ),
            retry_events AS (
                INSERT INTO bifrost_server.workflow_attempt_event (tenant, work_id, attempt, recorded_at, run_id, revision)
                SELECT ur.tenant, ur.work_id, 1, ur.taken_at, ur.run_id, ur.revision
                FROM updated_runs AS ur
                WHERE ur.queue_kind = 1
                UNION ALL
                SELECT ur.tenant, ur.work_id, ur.attempt + 1, ur.claimed_at, ur.run_id, ur.revision
                FROM updated_runs AS ur
                WHERE ur.queue_kind = 1 AND ur.attempt >= 1
                ON CONFLICT (tenant, work_id, attempt) DO NOTHING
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
            ORDER BY ur.claim_ord ASC;
        END
        $kernel$;
        """;

    private const string ClaimDueSleeps = """
        CREATE FUNCTION bifrost_server.claim_due_sleeps_v1(text, interval, integer, boolean DEFAULT false, p_service_schema text DEFAULT NULL)
        RETURNS TABLE (
            o_tenant text,
            o_workflow_name text,
            o_workflow_version integer,
            o_scope text,
            o_cursor_id uuid,
            o_deployment_id text,
            o_graph_digest text,
            o_generation bigint,
            o_revision integer,
            o_current_node text,
            o_effect_scope text,
            o_state text,
            o_loops text,
            o_staged text,
            o_run_origin text)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        BEGIN
            IF $3 <= 0 OR NOT EXISTS (
                SELECT 1
                FROM bifrost_server.workflow_queue AS wq
                WHERE wq.pool = $1::text
                  AND wq.not_before IS NOT NULL
                  AND wq.not_before <= clock_timestamp()
                  AND wq.queue_kind = 2
            ) THEN
                RETURN;
            END IF;

            RETURN QUERY
            WITH timing AS MATERIALIZED (
                SELECT clock_timestamp() AS now
            ),
            locked_queue AS MATERIALIZED (
                SELECT q.queued_seq, q.tenant, q.workflow_name, q.workflow_version, q.scope, q.invocation_id
                FROM bifrost_server.workflow_queue AS q
                CROSS JOIN timing AS t
                WHERE q.pool = $1::text
                  AND q.not_before IS NOT NULL
                  AND q.not_before <= t.now
                  AND q.queue_kind = 2
                  AND ($5 IS NULL OR EXISTS (
                      SELECT 1
                      FROM (
                          SELECT 1
                          FROM bifrost_server.workflow_run AS wr0
                          WHERE wr0.tenant = q.tenant
                            AND wr0.workflow_name = q.workflow_name
                            AND wr0.workflow_version = q.workflow_version
                            AND wr0.scope >= q.scope
                            AND wr0.scope <= q.scope
                            AND wr0.service_schema = $5
                          ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                          LIMIT 1
                      ) AS matching_sleep_schema))
                ORDER BY q.not_before ASC, q.queued_seq ASC
                LIMIT $3
                FOR UPDATE OF q SKIP LOCKED
            ),
            valid_sleeps AS MATERIALIZED (
                SELECT lq.queued_seq,
                       lq.tenant,
                       lq.workflow_name,
                       lq.workflow_version,
                       lq.scope,
                       lq.invocation_id,
                       r.run_id,
                       r.deployment_id,
                       r.graph_digest,
                       r.generation,
                       r.revision,
                       r.current_node,
                       r.current_effect_scope,
                       r.staged_text,
                       r.origin_text
                FROM locked_queue AS lq
                CROSS JOIN LATERAL (
                    SELECT wr.run_id,
                           wr.deployment_id,
                           wr.graph_digest,
                           wr.generation,
                           wr.revision,
                           wr.current_node,
                           wr.current_effect_scope,
                           wr.staged_dispatch::text AS staged_text,
                           wr.run_origin::text AS origin_text
                    FROM bifrost_server.workflow_run AS wr
                    WHERE wr.tenant = lq.tenant
                      AND wr.workflow_name = lq.workflow_name
                      AND wr.workflow_version = lq.workflow_version
                      AND wr.scope >= lq.scope
                      AND wr.scope <= lq.scope
                      AND ($5 IS NULL OR wr.service_schema = $5)
                      AND wr.status = 'Waiting'
                      AND wr.lease_id IS NULL
                      AND wr.current_node IS NOT NULL
                      AND (NOT $4 OR EXISTS (
                          SELECT 1
                          FROM bifrost_allocation.generation AS g
                          WHERE g.tenant = wr.tenant
                            AND g.scope = CASE WHEN wr.service_schema = '' THEN ('wf:' || wr.workflow_name || '@' || wr.workflow_version::text || ':' || wr.scope) COLLATE "C" ELSE wr.scope END
                            AND g.generation = wr.generation))
                    ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                    LIMIT 1
                ) AS r
            ),
            stale_deleted AS (
                DELETE FROM bifrost_server.workflow_queue AS sq
                USING locked_queue AS lq
                WHERE sq.pool = $1::text
                  AND sq.queued_seq = lq.queued_seq
                  AND ($5 IS NULL OR EXISTS (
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
                      FROM valid_sleeps AS vs
                      WHERE vs.queued_seq = lq.queued_seq)
            ),
            leased_queue AS MATERIALIZED (
                UPDATE bifrost_server.workflow_queue AS uq
                SET not_before = t.now + $2::interval
                FROM valid_sleeps AS vs
                CROSS JOIN timing AS t
                WHERE uq.pool = $1::text
                  AND uq.queued_seq = vs.queued_seq
                RETURNING vs.queued_seq
            )
            SELECT vs.tenant,
                   vs.workflow_name,
                   vs.workflow_version,
                   vs.scope,
                   vs.invocation_id,
                   vs.deployment_id,
                   vs.graph_digest,
                   vs.generation,
                   vs.revision,
                   vs.current_node,
                   vs.current_effect_scope,
                   COALESCE(cp.state_envelope::text, '{}'),
                   COALESCE(cp.loop_iterations::text, '{}'),
                   vs.staged_text,
                   vs.origin_text
            FROM valid_sleeps AS vs
            JOIN leased_queue AS lsq ON lsq.queued_seq = vs.queued_seq
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope, wc.loop_iterations
                FROM bifrost_server.workflow_checkpoint AS wc
                WHERE wc.run_id = vs.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) AS cp ON TRUE
            ORDER BY vs.queued_seq ASC;
        END
        $kernel$;
        """;

    private const string AdvanceWaitingRun = """
        CREATE FUNCTION bifrost_server.advance_waiting_run_v1(
            text,
            text,
            integer,
            text,
            bigint,
            integer,
            text,
            text,
            text,
            text,
            text,
            text,
            text,
            uuid,
            timestamptz,
            boolean,
            boolean,
            uuid,
            uuid,
            integer,
            integer,
            integer,
            integer,
            interval,
            text DEFAULT 'fifo:1',
            boolean DEFAULT false)
        RETURNS TABLE (o_applied boolean, o_admitted boolean, o_taken_at timestamptz, o_expires_at timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            v_tid tid;
            v_run_id uuid;
            v_now timestamptz := clock_timestamp();
            v_admit boolean := false;
            v_pool_room integer := 0;
            v_tenant_open integer := 0;
            v_expires timestamptz := NULL;
        BEGIN
            IF $7 = 'Running' AND $8 <> '' AND $16 AND $17 THEN
                PERFORM 1
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = $13
                FOR NO KEY UPDATE;
            END IF;

            SELECT wr0.ctid, wr0.run_id
            INTO v_tid, v_run_id
            FROM bifrost_server.workflow_run AS wr0
            WHERE wr0.tenant = $1
              AND wr0.workflow_name = $2
              AND wr0.workflow_version = $3
              AND wr0.scope >= $4
              AND wr0.scope <= $4
              AND wr0.generation = $5
              AND wr0.revision = $6
              AND wr0.status = 'Waiting'
              AND wr0.lease_id IS NULL
              AND (NOT $26 OR EXISTS (
                  SELECT 1
                  FROM bifrost_allocation.generation AS g
                  WHERE g.tenant = wr0.tenant
                    AND g.scope = CASE WHEN wr0.service_schema = '' THEN ('wf:' || wr0.workflow_name || '@' || wr0.workflow_version::text || ':' || wr0.scope) COLLATE "C" ELSE wr0.scope END
                    AND g.generation = $5))
            ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE;

            IF v_tid IS NULL THEN
                RETURN QUERY SELECT false, false, NULL::timestamptz, NULL::timestamptz;
                RETURN;
            END IF;

            v_now := clock_timestamp();

            IF $7 = 'Running' AND $8 <> '' AND $16 AND $17 THEN
                SELECT greatest(0, $22::integer - (p.active_count + (
                    SELECT count(*)::int FROM (
                        SELECT 1 FROM bifrost_allocation.open_work AS oi
                        WHERE oi.pool = $13::text
                        LIMIT $22::integer
                    ) AS po
                )))
                INTO v_pool_room
                FROM bifrost_allocation.pool AS p
                WHERE p.pool = $13::text
                  AND p.workflow_capacity = $20::integer
                  AND p.workflow_tenant_capacity = $21::integer
                  AND COALESCE(p.virtual_policy, '') = COALESCE($25::text, '')
                  AND p.relaxed_version = 0
                  AND coalesce(p.fairness_pending, 0) = 0
                  AND coalesce(p.fairness_concurrency, 0) = 0
                  AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $13::text)
                  AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $13::text AND wq.not_before IS NULL AND wq.queue_kind IN (0, 1, 3))
                  AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $13::text AND wq.not_before IS NOT NULL AND wq.not_before <= v_now AND wq.queue_kind IN (0, 1, 3));

                v_pool_room := COALESCE(v_pool_room, 0);
                IF v_pool_room > 0 THEN
                    IF $23 < $22 THEN
                        SELECT coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta WHERE pta.pool = $13::text AND pta.tenant = $1), 0)
                               + (SELECT count(*)::int FROM (
                                   SELECT 1 FROM bifrost_allocation.open_work AS ti
                                   WHERE ti.pool = $13::text AND ti.tenant = $1
                                     AND (ti.supervisor_retry_at IS NULL OR ti.supervisor_retry_at <= v_now)
                                   LIMIT $23::integer) AS trows)
                        INTO v_tenant_open;
                    END IF;

                    IF v_tenant_open < $23 THEN
                        v_admit := true;
                        v_expires := v_now + $24;
                    END IF;
                END IF;
            END IF;

            UPDATE bifrost_server.workflow_run AS wr
            SET revision = $6 + 1,
                status = $7,
                current_node = NULLIF($8, ''),
                current_effect_scope = CASE WHEN $8 <> '' THEN NULLIF($9, '') END,
                staged_dispatch = NULLIF($12, '')::jsonb,
                active_work_id = CASE WHEN v_admit THEN $18 END,
                lease_id = CASE WHEN v_admit THEN $19 END,
                lease_expires_at = v_expires,
                attempt = 0,
                updated_at = v_now
            WHERE wr.ctid = v_tid;

            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES (
                v_run_id,
                $6 + 1,
                $5,
                NULLIF($8, ''),
                CASE WHEN $8 <> '' THEN NULLIF($9, '') END,
                $10::jsonb,
                CASE WHEN $11 = '{}' THEN '{}'::jsonb ELSE $11::jsonb END,
                NULLIF($12, '')::jsonb,
                v_now);

            IF v_admit THEN
                DELETE FROM bifrost_server.workflow_queue AS wq
                WHERE wq.tenant = $1
                  AND wq.workflow_name = $2
                  AND wq.workflow_version = $3
                  AND wq.scope = $4;

                INSERT INTO bifrost_server.workflow_slot
                    (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                VALUES ($1, $18, $14, $13, $2, $3, $4, v_now);

                UPDATE bifrost_allocation.pool AS p
                SET active_count = p.active_count + 1
                WHERE p.pool = $13;

                INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                VALUES ($13, $1, 1)
                ON CONFLICT (pool, tenant) DO UPDATE
                SET active_count = bifrost_allocation.pool_tenant_active.active_count + 1;
            ELSIF $7 = 'Running' AND $8 <> '' AND $16 THEN
                INSERT INTO bifrost_server.workflow_queue
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                VALUES ($13, $1, $2, $3, $4, $14, v_now, NULL, 3)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = EXCLUDED.queued_at,
                    not_before = NULL,
                    queue_kind = 3;
            ELSIF $7 = 'Waiting' AND $15 IS NOT NULL THEN
                INSERT INTO bifrost_server.workflow_queue
                    (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                VALUES ($13, $1, $2, $3, $4, $14, v_now, $15, 2)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET pool = EXCLUDED.pool,
                    invocation_id = EXCLUDED.invocation_id,
                    queued_at = EXCLUDED.queued_at,
                    not_before = EXCLUDED.not_before,
                    queue_kind = 2;
            ELSE
                DELETE FROM bifrost_server.workflow_queue AS wq
                WHERE wq.tenant = $1
                  AND wq.workflow_name = $2
                  AND wq.workflow_version = $3
                  AND wq.scope = $4;
            END IF;

            RETURN QUERY SELECT true, v_admit, CASE WHEN v_admit THEN v_now END, v_expires;
        END
        $kernel$;
        """;

    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(TimedQueueTables);
        migrationBuilder.Sql(AdvanceLeases);
        migrationBuilder.Sql(ParkTimedWait);
        migrationBuilder.Sql(ClaimQueuedLeasesV2);
        migrationBuilder.Sql(ClaimDueSleeps);
        migrationBuilder.Sql(AdvanceWaitingRun);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
