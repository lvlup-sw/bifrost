// =============================================================================
// <copyright file="20261204000001_WorkflowKernel.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Creates the workflow kernel's tables and its two lane functions in <c>bifrost_server</c> (#533 DR-1, DR-5).
/// </summary>
/// <remarks>
/// <para>
/// The tables are the ones that the server created with ad hoc DDL before it had a store: runs, checkpoints, operator
/// events, signals and deployments. No released version contains them, so this migration has no earlier layout to
/// adopt. A database whose unversioned <c>bifrost_server</c> schema has this exact shape is adopted; any other shape
/// is refused.
/// </para>
/// <para>
/// <c>hand_off_v1</c> commits one step-lane flush and <c>advance_slots_v1</c> one slot-lane flush (finishes, then
/// starts), each as one top-level statement. They set <c>bifrost.kernel_counts</c>, so the allocator's statement
/// triggers leave the pool counters to <c>advance_slots_v1</c>, which adds the net change of its call under the pool
/// row lock. The functions read and write <c>bifrost_allocation</c>, so the allocator store is applied first. A
/// function whose body must change after a release gets a new name in a new migration.
/// </para>
/// </remarks>
[DbContext(typeof(WorkflowContext))]
[Migration("20261204000001_WorkflowKernel")]
internal sealed class WorkflowKernel : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    private const string Tables = """
        CREATE TABLE bifrost_server.workflow_run (
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            scope text COLLATE "C" NOT NULL,
            run_id uuid NOT NULL,
            deployment_id text COLLATE "C" NOT NULL,
            graph_digest text COLLATE "C" NOT NULL,
            generation bigint NOT NULL CHECK (generation > 0),
            revision integer NOT NULL CHECK (revision >= 0),
            status text COLLATE "C" NOT NULL,
            current_node text COLLATE "C" NULL,
            state_envelope jsonb NOT NULL,
            loop_iterations jsonb NOT NULL,
            visited_nodes jsonb NOT NULL,
            operation_key text COLLATE "C" NULL,
            current_effect_scope text COLLATE "C" NULL,
            staged_dispatch jsonb NULL,
            active_work_id uuid NULL,
            checkpoints jsonb NOT NULL DEFAULT '[]'::jsonb,
            started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (tenant, workflow_name, workflow_version, scope)
        ) WITH (fillfactor = 32);

        CREATE INDEX workflow_run_by_workflow_idx
            ON bifrost_server.workflow_run (workflow_name, workflow_version, started_at DESC);

        CREATE TABLE bifrost_server.workflow_checkpoint (
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            scope text COLLATE "C" NOT NULL,
            generation bigint NOT NULL,
            revision integer NOT NULL,
            node_key text COLLATE "C" NOT NULL,
            effect_scope text COLLATE "C" NOT NULL,
            state_envelope jsonb NOT NULL,
            loop_iterations jsonb NOT NULL,
            staged_dispatch jsonb NULL,
            recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (tenant, workflow_name, workflow_version, scope, revision)
        );

        CREATE TABLE bifrost_server.workflow_operator_event (
            event_id bigserial PRIMARY KEY,
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            scope text COLLATE "C" NOT NULL,
            action text COLLATE "C" NOT NULL,
            actor text COLLATE "C" NULL,
            reason text COLLATE "C" NULL,
            prior_generation bigint NOT NULL,
            new_generation bigint NOT NULL,
            revision integer NOT NULL,
            target_node text COLLATE "C" NULL,
            target_deployment_id text COLLATE "C" NULL,
            recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
        );

        CREATE TABLE bifrost_server.workflow_signal (
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            scope text COLLATE "C" NOT NULL,
            deduplication_id text COLLATE "C" NOT NULL,
            signal_sequence bigserial NOT NULL,
            signal_name text COLLATE "C" NOT NULL,
            payload jsonb NOT NULL,
            consumed boolean NOT NULL DEFAULT false,
            recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (tenant, workflow_name, workflow_version, scope, deduplication_id)
        );

        CREATE TABLE bifrost_server.deployment (
            tenant text COLLATE "C" NOT NULL,
            deployment_id text COLLATE "C" NOT NULL,
            deployment_name text COLLATE "C" NOT NULL,
            base_uri text COLLATE "C" NOT NULL,
            protocol_version text COLLATE "C" NOT NULL,
            graph_digest text COLLATE "C" NOT NULL,
            manifest jsonb NOT NULL,
            state_schema_versions jsonb NOT NULL DEFAULT '{}'::jsonb,
            draining boolean NOT NULL DEFAULT false,
            registered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
            drained_at timestamptz NULL,
            PRIMARY KEY (tenant, deployment_id)
        );
        """;

    private const string HandOff = """
        CREATE FUNCTION bifrost_server.hand_off_v1(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[], text[], uuid[], timestamptz[], interval)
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
        input AS (
            SELECT ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev,
                   carrier_work_id, prev_lease_id,
                   next_node, state_json::jsonb AS state, loops_json::jsonb AS loops, next_effect_scope, staged_json::jsonb AS staged,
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
            SELECT inp.ord
            FROM bifrost_server.workflow_run AS wr
            JOIN input AS inp
              ON wr.tenant = inp.tenant
             AND wr.workflow_name = inp.wf_name
             AND wr.workflow_version = inp.wf_ver
             AND wr.scope = inp.scope
            WHERE wr.generation = inp.expected_gen
              AND wr.revision = inp.expected_rev
              AND wr.status IN ('Running', 'Waiting')
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            FOR NO KEY UPDATE OF wr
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
                state_envelope = inp.state,
                loop_iterations = inp.loops,
                visited_nodes = wr.visited_nodes || to_jsonb(ARRAY[inp.next_node]::text[]),
                current_effect_scope = inp.next_effect_scope,
                staged_dispatch = inp.staged,
                active_work_id = inp.carrier_work_id,
                updated_at = t.now
            FROM input AS inp
            JOIN rotated_intent AS ri ON ri.ord = inp.ord
            CROSS JOIN timing AS t
            WHERE wr.tenant = inp.tenant
              AND wr.workflow_name = inp.wf_name
              AND wr.workflow_version = inp.wf_ver
              AND wr.scope = inp.scope
              AND wr.generation = inp.expected_gen
              AND wr.revision = inp.expected_rev
              AND wr.status IN ('Running', 'Waiting')
            RETURNING inp.ord
        ),
        handoff_checkpoints AS (
            INSERT INTO bifrost_server.workflow_checkpoint
                (tenant, workflow_name, workflow_version, scope, generation, revision, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            SELECT inp.tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.expected_gen, inp.expected_rev + 1, inp.next_node,
                   inp.next_effect_scope, inp.state, inp.loops, inp.staged, t.now
            FROM input AS inp
            JOIN updated_runs AS ur ON ur.ord = inp.ord
            CROSS JOIN timing AS t
            ON CONFLICT (tenant, workflow_name, workflow_version, scope, revision) DO UPDATE
            SET generation = EXCLUDED.generation,
                node_key = EXCLUDED.node_key,
                effect_scope = EXCLUDED.effect_scope,
                state_envelope = EXCLUDED.state_envelope,
                loop_iterations = EXCLUDED.loop_iterations,
                staged_dispatch = EXCLUDED.staged_dispatch,
                recorded_at = EXCLUDED.recorded_at
        )
        SELECT ur.ord, ri.rotated_at
        FROM updated_runs AS ur
        JOIN rotated_intent AS ri ON ri.ord = ur.ord
        ORDER BY ur.ord;
        END
        $kernel$;
        """;

    private const string AdvanceSlots = """
        CREATE FUNCTION bifrost_server.advance_slots_v1(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], text[], integer[], text[], text[], integer[], text[], uuid[], text[], text[], text[], text[], text[], text[], text[], text[], text[], text[], boolean[], uuid[], uuid[], uuid[], text[], bytea[], text[], timestamptz[], text, integer, integer, integer, integer, interval, integer)
        RETURNS TABLE (o_kind smallint, o_ord integer, o_started_at timestamptz, o_admitted_at timestamptz)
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
            v_freed integer := 0;
            v_st_ords integer[];
            v_st_started timestamptz[];
            v_st_admitted timestamptz[];
            v_st_tenants text[];
            v_net_pools text[];
            v_net_tenants text[];
            v_net_deltas integer[];
        BEGIN
            IF cardinality($1) > 0 THEN
                WITH timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        ),
        input AS (
            SELECT ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev,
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
            SELECT inp.ord
            FROM bifrost_server.workflow_run AS wr
            JOIN input AS inp
              ON wr.tenant = inp.tenant
             AND wr.workflow_name = inp.wf_name
             AND wr.workflow_version = inp.wf_ver
             AND wr.scope = inp.scope
            WHERE wr.generation = inp.expected_gen
              AND wr.revision = inp.expected_rev
              AND wr.status IN ('Running', 'Waiting')
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            FOR NO KEY UPDATE OF wr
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
                state_envelope = inp.state_json::jsonb,
                loop_iterations = inp.loops_json::jsonb,
                current_effect_scope = NULL,
                staged_dispatch = NULL,
                active_work_id = NULL,
                updated_at = t.now
            FROM input AS inp
            JOIN completed_intent AS ci ON ci.ord = inp.ord
            CROSS JOIN timing AS t
            WHERE wr.tenant = inp.tenant
              AND wr.workflow_name = inp.wf_name
              AND wr.workflow_version = inp.wf_ver
              AND wr.scope = inp.scope
              AND wr.generation = inp.expected_gen
              AND wr.revision = inp.expected_rev
              AND wr.status IN ('Running', 'Waiting')
            RETURNING inp.ord
        )
        SELECT array_agg(ur.ord) FILTER (WHERE ur.ord IS NOT NULL),
               array_agg(ci.pool) FILTER (WHERE ci.counted),
               array_agg(ci.tenant) FILTER (WHERE ci.counted)
        INTO v_fin_ords, v_fin_pools, v_fin_tenants
        FROM completed_intent AS ci
        LEFT JOIN updated_runs AS ur ON ur.ord = ci.ord;

                SELECT count(*)::integer INTO v_freed
                FROM unnest(v_fin_pools) AS freed(pool)
                WHERE freed.pool = $38;
            END IF;

            IF cardinality($14) > 0 THEN
                WITH timing AS MATERIALIZED (
            SELECT clock_timestamp() AS now
        ),
        input AS (
            SELECT ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                   next_node, state_json::jsonb AS state, loops_json::jsonb AS loops, visited_json, op_key, effect_scope,
                   NULLIF(staged_json, '')::jsonb AS staged,
                   can_direct, step1_inv_id, step1_work_id, step1_lease_id, step1_op_key, step1_fp, step1_payload, step1_deadline
            FROM unnest(
                $14::int[], $15::text[], $16::text[], $17::int[], $18::text[], $19::uuid[],
                $20::text[], $21::text[], $22::text[], $23::text[], $24::text[], $25::text[],
                $26::text[], $27::text[], $28::text[], $29::text[],
                $30::bool[], $31::uuid[], $32::uuid[], $33::uuid[], $34::text[], $35::bytea[], $36::text[], $37::timestamptz[])
                AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                     next_node, state_json, loops_json, visited_json, op_key, effect_scope, staged_json,
                     can_direct, step1_inv_id, step1_work_id, step1_lease_id, step1_op_key, step1_fp, step1_payload, step1_deadline)
        ),
        gen AS (
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            SELECT d.tenant, d.scope, 1
            FROM (SELECT DISTINCT tenant, scope FROM input) AS d
            ORDER BY d.tenant COLLATE "C", d.scope COLLATE "C"
            ON CONFLICT (tenant, scope) DO NOTHING
        ),
        pool_ok AS MATERIALIZED (
            SELECT p.pool,
                   least($44::integer, greatest(0, $41::integer - (p.active_count - v_freed + (
                       SELECT count(*)::int FROM (
                           SELECT 1 FROM bifrost_allocation.open_work AS oi
                           WHERE oi.pool = $38::text
                           LIMIT $41::integer
                       ) AS po
                   )))) AS room
            FROM bifrost_allocation.pool AS p
            WHERE $44::integer > 0
              AND p.pool = $38::text
              AND p.workflow_capacity = $39::integer
              AND p.workflow_tenant_capacity = $40::integer
              AND COALESCE(p.virtual_policy, '') = 'fifo:1'
              AND p.relaxed_version = 0
              AND coalesce(p.fairness_pending, 0) = 0
              AND coalesce(p.fairness_concurrency, 0) = 0
              AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $38::text)
            FOR NO KEY UPDATE OF p
        ),
        inserted AS MATERIALIZED (
            INSERT INTO bifrost_server.workflow_run (
                tenant, workflow_name, workflow_version, scope, run_id,
                deployment_id, graph_digest, generation, revision, status, current_node,
                state_envelope, loop_iterations, visited_nodes, operation_key,
                current_effect_scope, staged_dispatch, active_work_id, checkpoints,
                started_at, updated_at
            )
            SELECT inp.tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.run_id,
                   inp.dep_id, inp.digest, 1, 1, inp.status, NULLIF(inp.next_node, ''),
                   inp.state, inp.loops, inp.visited_json::jsonb, NULLIF(inp.op_key, ''),
                   CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                   inp.staged,
                   CASE WHEN inp.can_direct THEN inp.step1_work_id END,
                   '[]'::jsonb,
                   t.now, t.now
            FROM input AS inp
            CROSS JOIN timing AS t
            ORDER BY inp.tenant COLLATE "C", inp.wf_name COLLATE "C", inp.wf_ver, inp.scope COLLATE "C"
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
            RETURNING tenant, workflow_name, workflow_version, scope, started_at
        ),
        start_checkpoints AS (
            INSERT INTO bifrost_server.workflow_checkpoint
                (tenant, workflow_name, workflow_version, scope, generation, revision, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            SELECT inp.tenant, inp.wf_name, inp.wf_ver, inp.scope, 1, 1, inp.next_node, inp.effect_scope,
                   inp.state, inp.loops, inp.staged, ins.started_at
            FROM input AS inp
            JOIN inserted AS ins
              ON ins.tenant = inp.tenant
             AND ins.workflow_name = inp.wf_name
             AND ins.workflow_version = inp.wf_ver
             AND ins.scope = inp.scope
            WHERE inp.next_node <> ''
            ON CONFLICT (tenant, workflow_name, workflow_version, scope, revision) DO UPDATE
            SET generation = EXCLUDED.generation,
                node_key = EXCLUDED.node_key,
                effect_scope = EXCLUDED.effect_scope,
                state_envelope = EXCLUDED.state_envelope,
                loop_iterations = EXCLUDED.loop_iterations,
                staged_dispatch = EXCLUDED.staged_dispatch,
                recorded_at = EXCLUDED.recorded_at
        ),
        direct_candidates AS (
            SELECT inp.ord, inp.tenant, inp.scope, inp.step1_inv_id, inp.step1_work_id, inp.step1_lease_id,
                   inp.step1_op_key, inp.step1_fp, inp.step1_payload, inp.step1_deadline,
                   row_number() OVER (ORDER BY inp.ord) AS pool_rank,
                   row_number() OVER (PARTITION BY inp.tenant ORDER BY inp.ord) AS tenant_rank
            FROM input AS inp
            JOIN inserted AS ins
              ON ins.tenant = inp.tenant
             AND ins.workflow_name = inp.wf_name
             AND ins.workflow_version = inp.wf_ver
             AND ins.scope = inp.scope
            WHERE inp.can_direct
        ),
        tenant_open AS MATERIALIZED (
            SELECT dt.tenant,
                   CASE WHEN $42::integer >= $41::integer THEN 0 ELSE (
                       coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta WHERE pta.pool = $38::text AND pta.tenant = dt.tenant), 0) - (SELECT count(*)::integer FROM unnest(v_fin_pools, v_fin_tenants) AS freed(pool, tenant) WHERE freed.pool = $38::text AND freed.tenant = dt.tenant)
                       + (SELECT count(*)::int FROM (
                           SELECT 1 FROM bifrost_allocation.open_work AS ti
                           WHERE ti.pool = $38::text AND ti.tenant = dt.tenant
                             AND (ti.supervisor_retry_at IS NULL OR ti.supervisor_retry_at <= clock_timestamp())
                           LIMIT $42::integer) AS trows)
                   ) END AS open_cnt
            FROM (SELECT DISTINCT tenant FROM direct_candidates) AS dt
        ),
        leased_step1 AS MATERIALIZED (
            INSERT INTO bifrost_allocation.intent (
                tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload,
                deadline, work_id, admitted_at, lease_id, lease_expires_at, ever_leased, fast_claim, fast_lease_id, foreign_leased)
            SELECT dc.tenant, dc.step1_inv_id, dc.scope, 1, $38::text, dc.step1_op_key, dc.step1_fp, dc.step1_payload,
                   dc.step1_deadline, dc.step1_work_id, t.now, dc.step1_lease_id, t.now + $43::interval, TRUE, TRUE, dc.step1_lease_id, TRUE
            FROM direct_candidates AS dc
            CROSS JOIN pool_ok AS pok
            CROSS JOIN timing AS t
            JOIN tenant_open AS to_cnt ON to_cnt.tenant = dc.tenant
            WHERE dc.pool_rank <= pok.room
              AND (to_cnt.open_cnt + dc.tenant_rank) <= $42::integer
            ORDER BY dc.tenant COLLATE "C", dc.step1_inv_id
            ON CONFLICT DO NOTHING
            RETURNING invocation_id, admitted_at
        )
        SELECT array_agg(inp.ord), array_agg(ins.started_at), array_agg(ls.admitted_at), array_agg(inp.tenant)
        INTO v_st_ords, v_st_started, v_st_admitted, v_st_tenants
        FROM input AS inp
        LEFT JOIN inserted AS ins
          ON ins.tenant = inp.tenant
         AND ins.workflow_name = inp.wf_name
         AND ins.workflow_version = inp.wf_ver
         AND ins.scope = inp.scope
        LEFT JOIN leased_step1 AS ls
          ON ls.invocation_id = inp.step1_inv_id
        ;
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
                    SELECT $38, a.tenant, 1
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
            SELECT 2::smallint, s.ord, s.started_at, s.admitted_at
            FROM unnest(v_st_ords, v_st_started, v_st_admitted) AS s(ord, started_at, admitted_at);
        END
        $kernel$;
        """;

    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.EnsureSchema("bifrost_server");
        migrationBuilder.Sql(Tables);
        migrationBuilder.Sql(HandOff);
        migrationBuilder.Sql(AdvanceSlots);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
