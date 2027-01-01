// =============================================================================
// <copyright file="20261230000017_ConstantTimeQueueAndRunSearch.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>
/// Maintains O(1) pool and per-tenant ready-start pending counters for <c>bifrost_server.workflow_queue</c>,
/// eliminates correlated <c>COUNT(*)</c> scans in <c>advance_leases_v2</c> (skipping completely for unbounded limits),
/// and adds HOT-safe covering indexes on <c>bifrost_server.workflow_run</c> for O(1) run search (#770 PR 1.1).
/// </summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20261230000017_ConstantTimeQueueAndRunSearch")]
internal sealed class ConstantTimeQueueAndRunSearch : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    private const string SchemaObjects = """
        CREATE TABLE bifrost_server.workflow_pool_pending_count (
            pool text COLLATE "C" NOT NULL,
            shard smallint NOT NULL DEFAULT 0,
            pending_count integer NOT NULL DEFAULT 0,
            PRIMARY KEY (pool, shard)
        ) WITH (fillfactor = 50);

        CREATE TABLE bifrost_server.workflow_pool_tenant_pending_count (
            pool text COLLATE "C" NOT NULL,
            tenant text COLLATE "C" NOT NULL,
            shard smallint NOT NULL DEFAULT 0,
            pending_count integer NOT NULL DEFAULT 0,
            PRIMARY KEY (pool, tenant, shard)
        ) WITH (fillfactor = 50);

        INSERT INTO bifrost_server.workflow_pool_pending_count (pool, shard, pending_count)
        SELECT wq.pool, 0::smallint, count(*)::integer
        FROM bifrost_server.workflow_queue AS wq
        JOIN bifrost_allocation.pool AS p ON p.pool = wq.pool
        WHERE wq.not_before IS NULL AND wq.queue_kind = 0
          AND p.workflow_capacity > 0 AND p.workflow_capacity < 2147483647
        GROUP BY wq.pool
        ORDER BY wq.pool COLLATE "C"
        ON CONFLICT (pool, shard) DO UPDATE SET pending_count = EXCLUDED.pending_count;

        INSERT INTO bifrost_server.workflow_pool_tenant_pending_count (pool, tenant, shard, pending_count)
        SELECT wq.pool, wq.tenant, 0::smallint, count(*)::integer
        FROM bifrost_server.workflow_queue AS wq
        JOIN bifrost_allocation.pool AS p ON p.pool = wq.pool
        WHERE wq.not_before IS NULL AND wq.queue_kind = 0
          AND p.workflow_tenant_capacity > 0 AND p.workflow_tenant_capacity < 2147483647
        GROUP BY wq.pool, wq.tenant
        ORDER BY wq.pool COLLATE "C", wq.tenant COLLATE "C"
        ON CONFLICT (pool, tenant, shard) DO UPDATE SET pending_count = EXCLUDED.pending_count;

        CREATE FUNCTION bifrost_server.sync_workflow_queue_pending_counts_ins_v1()
        RETURNS trigger
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        DECLARE
            v_shard smallint := (pg_backend_pid() & 15)::smallint;
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                FROM inserted AS i
                JOIN bifrost_allocation.pool AS p ON p.pool = i.pool
                WHERE i.not_before IS NULL AND i.queue_kind = 0
                  AND ((p.workflow_capacity > 0 AND p.workflow_capacity < 2147483647)
                       OR (p.workflow_tenant_capacity > 0 AND p.workflow_tenant_capacity < 2147483647))
            ) THEN
                RETURN NULL;
            END IF;

            WITH deltas AS MATERIALIZED (
                SELECT i.pool, i.tenant, count(*)::integer AS delta,
                       (p.workflow_capacity > 0 AND p.workflow_capacity < 2147483647) AS track_pool,
                       (p.workflow_tenant_capacity > 0 AND p.workflow_tenant_capacity < 2147483647) AS track_tenant
                FROM inserted AS i
                JOIN bifrost_allocation.pool AS p ON p.pool = i.pool
                WHERE i.not_before IS NULL AND i.queue_kind = 0
                  AND ((p.workflow_capacity > 0 AND p.workflow_capacity < 2147483647)
                       OR (p.workflow_tenant_capacity > 0 AND p.workflow_tenant_capacity < 2147483647))
                GROUP BY i.pool, i.tenant, p.workflow_capacity, p.workflow_tenant_capacity
            ),
            pool_upd AS (
                INSERT INTO bifrost_server.workflow_pool_pending_count (pool, shard, pending_count)
                SELECT d.pool, v_shard, sum(d.delta)::integer
                FROM deltas AS d
                WHERE d.track_pool
                GROUP BY d.pool
                ORDER BY d.pool COLLATE "C"
                ON CONFLICT (pool, shard) DO UPDATE
                SET pending_count = bifrost_server.workflow_pool_pending_count.pending_count + EXCLUDED.pending_count
            )
            INSERT INTO bifrost_server.workflow_pool_tenant_pending_count (pool, tenant, shard, pending_count)
            SELECT d.pool, d.tenant, v_shard, d.delta
            FROM deltas AS d
            WHERE d.track_tenant
            ORDER BY d.pool COLLATE "C", d.tenant COLLATE "C"
            ON CONFLICT (pool, tenant, shard) DO UPDATE
            SET pending_count = bifrost_server.workflow_pool_tenant_pending_count.pending_count + EXCLUDED.pending_count;
            RETURN NULL;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.sync_workflow_queue_pending_counts_del_v1()
        RETURNS trigger
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        DECLARE
            v_shard smallint := (pg_backend_pid() & 15)::smallint;
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                FROM deleted AS d
                JOIN bifrost_allocation.pool AS p ON p.pool = d.pool
                WHERE d.not_before IS NULL AND d.queue_kind = 0
                  AND ((p.workflow_capacity > 0 AND p.workflow_capacity < 2147483647)
                       OR (p.workflow_tenant_capacity > 0 AND p.workflow_tenant_capacity < 2147483647))
            ) THEN
                RETURN NULL;
            END IF;

            WITH deltas AS MATERIALIZED (
                SELECT d.pool, d.tenant, (-count(*))::integer AS delta,
                       (p.workflow_capacity > 0 AND p.workflow_capacity < 2147483647) AS track_pool,
                       (p.workflow_tenant_capacity > 0 AND p.workflow_tenant_capacity < 2147483647) AS track_tenant
                FROM deleted AS d
                JOIN bifrost_allocation.pool AS p ON p.pool = d.pool
                WHERE d.not_before IS NULL AND d.queue_kind = 0
                  AND ((p.workflow_capacity > 0 AND p.workflow_capacity < 2147483647)
                       OR (p.workflow_tenant_capacity > 0 AND p.workflow_tenant_capacity < 2147483647))
                GROUP BY d.pool, d.tenant, p.workflow_capacity, p.workflow_tenant_capacity
            ),
            pool_upd AS (
                INSERT INTO bifrost_server.workflow_pool_pending_count (pool, shard, pending_count)
                SELECT d.pool, v_shard, sum(d.delta)::integer
                FROM deltas AS d
                WHERE d.track_pool
                GROUP BY d.pool
                ORDER BY d.pool COLLATE "C"
                ON CONFLICT (pool, shard) DO UPDATE
                SET pending_count = bifrost_server.workflow_pool_pending_count.pending_count + EXCLUDED.pending_count
            )
            INSERT INTO bifrost_server.workflow_pool_tenant_pending_count (pool, tenant, shard, pending_count)
            SELECT d.pool, d.tenant, v_shard, d.delta
            FROM deltas AS d
            WHERE d.track_tenant
            ORDER BY d.pool COLLATE "C", d.tenant COLLATE "C"
            ON CONFLICT (pool, tenant, shard) DO UPDATE
            SET pending_count = bifrost_server.workflow_pool_tenant_pending_count.pending_count + EXCLUDED.pending_count;
            RETURN NULL;
        END
        $kernel$;

        CREATE FUNCTION bifrost_server.sync_workflow_queue_pending_counts_upd_v1()
        RETURNS trigger
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        DECLARE
            v_shard smallint := (pg_backend_pid() & 15)::smallint;
        BEGIN
            WITH deltas AS MATERIALIZED (
                SELECT s.pool, s.tenant, sum(s.delta)::integer AS delta,
                       (p.workflow_capacity > 0 AND p.workflow_capacity < 2147483647) AS track_pool,
                       (p.workflow_tenant_capacity > 0 AND p.workflow_tenant_capacity < 2147483647) AS track_tenant
                FROM (
                    SELECT n.pool, n.tenant, 1 AS delta
                    FROM new_rows AS n
                    WHERE n.not_before IS NULL AND n.queue_kind = 0
                    UNION ALL
                    SELECT o.pool, o.tenant, -1 AS delta
                    FROM old_rows AS o
                    WHERE o.not_before IS NULL AND o.queue_kind = 0
                ) AS s
                JOIN bifrost_allocation.pool AS p ON p.pool = s.pool
                WHERE (p.workflow_capacity > 0 AND p.workflow_capacity < 2147483647)
                   OR (p.workflow_tenant_capacity > 0 AND p.workflow_tenant_capacity < 2147483647)
                GROUP BY s.pool, s.tenant, p.workflow_capacity, p.workflow_tenant_capacity
                HAVING sum(s.delta) <> 0
            ),
            pool_upd AS (
                INSERT INTO bifrost_server.workflow_pool_pending_count (pool, shard, pending_count)
                SELECT d.pool, v_shard, sum(d.delta)::integer
                FROM deltas AS d
                WHERE d.track_pool
                GROUP BY d.pool
                HAVING sum(d.delta) <> 0
                ORDER BY d.pool COLLATE "C"
                ON CONFLICT (pool, shard) DO UPDATE
                SET pending_count = bifrost_server.workflow_pool_pending_count.pending_count + EXCLUDED.pending_count
            )
            INSERT INTO bifrost_server.workflow_pool_tenant_pending_count (pool, tenant, shard, pending_count)
            SELECT d.pool, d.tenant, v_shard, d.delta
            FROM deltas AS d
            WHERE d.track_tenant
            ORDER BY d.pool COLLATE "C", d.tenant COLLATE "C"
            ON CONFLICT (pool, tenant, shard) DO UPDATE
            SET pending_count = bifrost_server.workflow_pool_tenant_pending_count.pending_count + EXCLUDED.pending_count;
            RETURN NULL;
        END
        $kernel$;

        CREATE TRIGGER workflow_queue_pending_counts_ins
            AFTER INSERT ON bifrost_server.workflow_queue
            REFERENCING NEW TABLE AS inserted
            FOR EACH STATEMENT
            EXECUTE FUNCTION bifrost_server.sync_workflow_queue_pending_counts_ins_v1();

        CREATE TRIGGER workflow_queue_pending_counts_del
            AFTER DELETE ON bifrost_server.workflow_queue
            REFERENCING OLD TABLE AS deleted
            FOR EACH STATEMENT
            EXECUTE FUNCTION bifrost_server.sync_workflow_queue_pending_counts_del_v1();

        CREATE TRIGGER workflow_queue_pending_counts_upd
            AFTER UPDATE ON bifrost_server.workflow_queue
            REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
            FOR EACH STATEMENT
            EXECUTE FUNCTION bifrost_server.sync_workflow_queue_pending_counts_upd_v1();

        CREATE INDEX workflow_run_tenant_search_idx
            ON bifrost_server.workflow_run (tenant COLLATE "C", workflow_name COLLATE "C", workflow_version, started_at)
            WITH (fillfactor = 100);

        ALTER INDEX bifrost_server.workflow_checkpoint_pkey SET (fillfactor = 100);
        ALTER INDEX bifrost_server.workflow_slot_pkey SET (fillfactor = 100);

        CREATE TABLE bifrost_server.workflow_parked_run (
            tenant text NOT NULL,
            workflow_name text NOT NULL,
            workflow_version integer NOT NULL,
            scope text NOT NULL,
            started_at timestamptz NOT NULL,
            PRIMARY KEY (tenant, workflow_name, workflow_version, scope)
        );

        CREATE INDEX workflow_parked_run_search_idx
            ON bifrost_server.workflow_parked_run (tenant COLLATE "C", workflow_name COLLATE "C", workflow_version, started_at DESC);

        INSERT INTO bifrost_server.workflow_parked_run (tenant, workflow_name, workflow_version, scope, started_at)
        SELECT wr.tenant, wr.workflow_name, wr.workflow_version, wr.scope, wr.started_at
        FROM bifrost_server.workflow_run AS wr
        WHERE wr.status IN ('Waiting', 'Paused', 'ReviewRequired')
        ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING;

        CREATE OR REPLACE FUNCTION bifrost_server.sync_workflow_parked_run_v1()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $kernel$
        BEGIN
            IF TG_OP = 'DELETE' THEN
                DELETE FROM bifrost_server.workflow_parked_run
                WHERE tenant = OLD.tenant
                  AND workflow_name = OLD.workflow_name
                  AND workflow_version = OLD.workflow_version
                  AND scope = OLD.scope;
                RETURN OLD;
            END IF;

            IF NEW.status IN ('Waiting', 'Paused', 'ReviewRequired') THEN
                INSERT INTO bifrost_server.workflow_parked_run (tenant, workflow_name, workflow_version, scope, started_at)
                VALUES (NEW.tenant, NEW.workflow_name, NEW.workflow_version, NEW.scope, NEW.started_at)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO UPDATE
                SET started_at = EXCLUDED.started_at;
            ELSE
                DELETE FROM bifrost_server.workflow_parked_run
                WHERE tenant = NEW.tenant
                  AND workflow_name = NEW.workflow_name
                  AND workflow_version = NEW.workflow_version
                  AND scope = NEW.scope;
            END IF;

            RETURN NEW;
        END
        $kernel$;

        CREATE TRIGGER workflow_parked_run_ins
            AFTER INSERT ON bifrost_server.workflow_run
            FOR EACH ROW
            WHEN (NEW.status IN ('Waiting', 'Paused', 'ReviewRequired'))
            EXECUTE FUNCTION bifrost_server.sync_workflow_parked_run_v1();

        CREATE TRIGGER workflow_parked_run_upd
            AFTER UPDATE OF status ON bifrost_server.workflow_run
            FOR EACH ROW
            WHEN (
                OLD.status IS DISTINCT FROM NEW.status
                AND (OLD.status IN ('Waiting', 'Paused', 'ReviewRequired') OR NEW.status IN ('Waiting', 'Paused', 'ReviewRequired'))
            )
            EXECUTE FUNCTION bifrost_server.sync_workflow_parked_run_v1();

        CREATE TRIGGER workflow_parked_run_del
            AFTER DELETE ON bifrost_server.workflow_run
            FOR EACH ROW
            WHEN (OLD.status IN ('Waiting', 'Paused', 'ReviewRequired'))
            EXECUTE FUNCTION bifrost_server.sync_workflow_parked_run_v1();
        """;

    private const string AdvanceLeases = """
        CREATE OR REPLACE FUNCTION bifrost_server.advance_leases_v2(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], integer[], text[], text[], integer[], text[], uuid[], text[], text[], text[], text[], text[], text[], text[], text[], text[], boolean[], uuid[], uuid[], uuid[], text, integer, integer, integer, integer, interval, integer, boolean DEFAULT false, text DEFAULT '', text[] DEFAULT NULL, text DEFAULT 'fifo:1', boolean DEFAULT true, p_wait boolean DEFAULT false, p_formats smallint[] DEFAULT NULL, p_side_ord integer[] DEFAULT NULL, p_side_kind smallint[] DEFAULT NULL, p_side_uuid1 uuid[] DEFAULT NULL, p_side_uuid2 uuid[] DEFAULT NULL, p_side_uuid3 uuid[] DEFAULT NULL, p_side_int integer[] DEFAULT NULL, p_side_big bigint[] DEFAULT NULL, p_side_text1 text[] DEFAULT NULL, p_side_text2 text[] DEFAULT NULL, p_side_text3 text[] DEFAULT NULL, p_side_text4 text[] DEFAULT NULL, p_side_text5 text[] DEFAULT NULL, p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL)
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
            v_fin_run_ids uuid[];
            v_fin_at timestamptz;
            v_busy_ords integer[];
            v_pool_pending integer := 0;
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            IF p_wait AND cardinality($1) > 0 THEN
                PERFORM 1
                FROM (
                    SELECT u.tenant COLLATE "C" AS tenant, u.wf_name COLLATE "C" AS wf_name, u.wf_ver, u.scope COLLATE "C" AS scope
                    FROM unnest($2::text[], $3::text[], $4::int[], $5::text[]) AS u(tenant, wf_name, wf_ver, scope)
                    ORDER BY 1, 2, 3, 4
                    OFFSET 0
                ) AS k
                CROSS JOIN LATERAL (
                    SELECT 1
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = k.tenant
                      AND wr0.workflow_name = k.wf_name
                      AND wr0.workflow_version = k.wf_ver
                      AND wr0.scope >= k.scope
                      AND wr0.scope <= k.scope
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE
                ) AS held;
            END IF;

            IF cardinality($1) > 0 THEN
                IF $43 THEN
                    WITH input AS MATERIALIZED (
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
                            ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                            LIMIT 1
                            FOR NO KEY UPDATE SKIP LOCKED
                        ) AS t
                    ),
                    timing AS MATERIALIZED (
                        SELECT CASE WHEN locks.held >= 0 THEN clock_timestamp() END AS now
                        FROM (SELECT count(*) AS held FROM locked_runs) AS locks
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
                          AND wr.lease_expires_at > t.now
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
                           array_agg(ur.run_id),
                           min(ur.finished_at),
                           array_agg(f.pool) FILTER (WHERE f.pool IS NOT NULL),
                           array_agg(f.tenant) FILTER (WHERE f.pool IS NOT NULL),
                           COALESCE(count(*) FILTER (WHERE f.pool = $32), 0)::integer
                    INTO v_fin_ords, v_fin_run_ids, v_fin_at, v_fin_pools, v_fin_tenants, v_freed
                    FROM updated_runs AS ur
                    LEFT JOIN freed AS f ON f.ord = ur.ord;
                ELSE
                    WITH input AS MATERIALIZED (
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
                          AND wr.lease_expires_at > t.now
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
                           array_agg(ur.run_id),
                           min(ur.finished_at),
                           array_agg(f.pool) FILTER (WHERE f.pool IS NOT NULL),
                           array_agg(f.tenant) FILTER (WHERE f.pool IS NOT NULL),
                           COALESCE(count(*) FILTER (WHERE f.pool = $32), 0)::integer
                    INTO v_fin_ords, v_fin_run_ids, v_fin_at, v_fin_pools, v_fin_tenants, v_freed
                    FROM updated_runs AS ur
                    LEFT JOIN freed AS f ON f.ord = ur.ord;
                END IF;

                IF NOT p_wait AND COALESCE(cardinality(v_fin_ords), 0) < cardinality($1) THEN
                    SELECT array_agg(u.ord)
                    INTO v_busy_ords
                    FROM unnest($1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[], $8::uuid[], $9::uuid[])
                        AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, work_id, prev_lease_id)
                    WHERE NOT (u.ord = ANY(COALESCE(v_fin_ords, ARRAY[]::integer[])))
                      AND EXISTS (
                          SELECT 1
                          FROM (
                              SELECT 1
                              FROM bifrost_server.workflow_run AS wr0
                              WHERE wr0.tenant = u.tenant COLLATE "C"
                                AND wr0.workflow_name = u.wf_name COLLATE "C"
                                AND wr0.workflow_version = u.wf_ver
                                AND wr0.scope >= u.scope COLLATE "C"
                                AND wr0.scope <= u.scope COLLATE "C"
                                AND wr0.generation = u.expected_gen
                                AND wr0.revision = u.expected_rev
                                AND wr0.status = 'Running'
                                AND wr0.active_work_id = u.work_id
                                AND wr0.lease_id = u.prev_lease_id
                                AND wr0.lease_expires_at > clock_timestamp()
                                AND ($43 OR (
                                    SELECT g.generation
                                    FROM bifrost_allocation.generation AS g
                                    WHERE g.tenant = wr0.tenant
                                      AND g.scope = wr0.scope) = u.expected_gen)
                              ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                              LIMIT 1
                          ) AS busy_run);
                END IF;

                IF p_side_ord IS NOT NULL AND v_fin_ords IS NOT NULL THEN
                    PERFORM bifrost_server.kernel_side_records_v1(
                        v_fin_at, v_fin_ords, v_fin_run_ids, $1, $2, $3, $4, $5, $6, $7,
                        p_side_ord, p_side_kind, p_side_uuid1, p_side_uuid2, p_side_uuid3, p_side_int, p_side_big, p_side_text1, p_side_text2, p_side_text3, p_side_text4, p_side_text5);
                END IF;
            END IF;

            IF cardinality($13) > 0 THEN
                IF $38 > 0 OR $39 THEN
                    PERFORM 1
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = $32
                    FOR NO KEY UPDATE;
                END IF;

                IF $38 > 0 THEN
                    SELECT least($38::integer, greatest(0, $35::integer - (p.active_count - v_freed + (
                        SELECT count(*)::int FROM (
                            SELECT 1 FROM bifrost_allocation.open_work AS oi
                            WHERE oi.pool = $32::text
                            LIMIT $35::integer
                        ) AS po
                    ))))
                    INTO v_pool_room
                    FROM bifrost_allocation.pool AS p
                    WHERE p.pool = $32::text
                      AND p.workflow_capacity = $33::integer
                      AND p.workflow_tenant_capacity = $34::integer
                      AND COALESCE(p.virtual_policy, '') = COALESCE($42::text, '')
                      AND p.relaxed_version = 0
                      AND coalesce(p.fairness_pending, 0) = 0
                      AND coalesce(p.fairness_concurrency, 0) = 0
                      AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.dispatch_stripe = -2)
                      AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.dispatch_stripe = -1)
                      AND NOT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.dispatch_stripe >= 0)
                      AND (NOT $39
                           OR (NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $32::text AND wq.not_before IS NULL AND wq.queue_kind IN (0, 1, 3))
                               AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_queue AS wq WHERE wq.pool = $32::text AND wq.not_before IS NOT NULL AND wq.not_before <= clock_timestamp() AND wq.queue_kind IN (0, 1, 3))));
                    v_pool_room := COALESCE(v_pool_room, 0);
                END IF;

                IF v_pool_room >= cardinality($13) AND $36 >= $35 THEN
                    IF $43 THEN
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
                                   NULLIF(origin_json, '')::jsonb AS origin_envelope,
                                   COALESCE(fmt, 0::smallint) AS format
                            FROM unnest(
                                $13::int[], $14::text[], $15::text[], $16::int[], $17::text[], $18::uuid[],
                                $19::text[], $20::text[], $21::text[], $22::text[], $23::text[], $24::text[],
                                $25::text[], $26::text[], $27::text[],
                                $28::bool[], $29::uuid[], $30::uuid[], $31::uuid[],
                                COALESCE($41, array_fill(NULL::text, ARRAY[cardinality($13)])),
                                COALESCE(p_formats, array_fill(NULL::smallint, ARRAY[cardinality($13)])))
                                AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                                     next_node, state_json, loops_json, op_key, effect_scope, staged_json,
                                     can_direct, step1_inv_id, step1_work_id, step1_lease_id, origin_json, fmt)
                        ),
                        gen AS MATERIALIZED (
                            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                            SELECT d.tenant, d.scope, 1
                            FROM (
                                SELECT DISTINCT inp.tenant,
                                       ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C" AS scope
                                FROM input AS inp
                            ) AS d
                            ORDER BY d.tenant COLLATE "C", d.scope COLLATE "C"
                            ON CONFLICT (tenant, scope) DO NOTHING
                            RETURNING tenant, scope
                        ),
                        gen_existing AS MATERIALIZED (
                            SELECT gl.tenant, gl.scope
                            FROM (
                                SELECT d.tenant, d.scope
                                FROM (
                                    SELECT DISTINCT inp.tenant,
                                           ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C" AS scope
                                    FROM input AS inp
                                ) AS d
                                LEFT JOIN gen ON gen.tenant = d.tenant AND gen.scope = d.scope
                                WHERE gen.tenant IS NULL
                                ORDER BY d.tenant COLLATE "C", d.scope COLLATE "C"
                                OFFSET 0
                            ) AS missing
                            CROSS JOIN LATERAL (
                                SELECT g.tenant, g.scope
                                FROM bifrost_allocation.generation AS g
                                WHERE g.tenant = missing.tenant
                                  AND g.scope >= missing.scope
                                  AND g.scope <= missing.scope
                                  AND g.generation = 1
                                ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
                                LIMIT 1
                                FOR SHARE
                            ) AS gl
                        ),
                        inserted AS MATERIALIZED (
                            INSERT INTO bifrost_server.workflow_run (
                                tenant, workflow_name, workflow_version, scope, run_id,
                                deployment_id, graph_digest, generation, revision, status, current_node,
                                operation_key, current_effect_scope, staged_dispatch, active_work_id,
                                started_at, updated_at, lease_id, lease_expires_at,
                                service_schema, run_origin, format
                            )
                            SELECT inp.tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.run_id,
                                   inp.dep_id, inp.digest, 1, 1, inp.status, NULLIF(inp.next_node, ''),
                                   NULLIF(inp.op_key, ''),
                                   CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                                   inp.staged,
                                   CASE WHEN inp.can_direct THEN inp.step1_work_id END,
                                   t.now, t.now,
                                   CASE WHEN inp.can_direct THEN inp.step1_lease_id END,
                                   CASE WHEN inp.can_direct THEN t.now + $37::interval END,
                                   COALESCE($40, ''),
                                   inp.origin_envelope,
                                   inp.format
                            FROM input AS inp
                            LEFT JOIN gen
                              ON gen.tenant = inp.tenant
                             AND gen.scope = ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C"
                            LEFT JOIN gen_existing AS ge
                              ON ge.tenant = inp.tenant
                             AND ge.scope = ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C"
                            CROSS JOIN timing AS t
                            WHERE gen.tenant IS NOT NULL OR ge.tenant IS NOT NULL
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
                            SELECT ins.tenant, ins.active_work_id, inp.step1_inv_id, $32::text, ins.workflow_name, ins.workflow_version,
                                   ins.scope, ins.started_at
                            FROM inserted AS ins
                            JOIN input AS inp ON inp.run_id = ins.run_id
                            WHERE ins.lease_id IS NOT NULL
                        ),
                        sleep_queued AS (
                            INSERT INTO bifrost_server.workflow_queue
                                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                            SELECT $32::text, ins.tenant, ins.workflow_name, ins.workflow_version, ins.scope, inp.step1_inv_id, ins.started_at,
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
                                   NULLIF(origin_json, '')::jsonb AS origin_envelope,
                                   COALESCE(fmt, 0::smallint) AS format
                            FROM unnest(
                                $13::int[], $14::text[], $15::text[], $16::int[], $17::text[], $18::uuid[],
                                $19::text[], $20::text[], $21::text[], $22::text[], $23::text[], $24::text[],
                                $25::text[], $26::text[], $27::text[],
                                $28::bool[], $29::uuid[], $30::uuid[], $31::uuid[],
                                COALESCE($41, array_fill(NULL::text, ARRAY[cardinality($13)])),
                                COALESCE(p_formats, array_fill(NULL::smallint, ARRAY[cardinality($13)])))
                                AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                                     next_node, state_json, loops_json, op_key, effect_scope, staged_json,
                                     can_direct, step1_inv_id, step1_work_id, step1_lease_id, origin_json, fmt)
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
                                service_schema, run_origin, format
                            )
                            SELECT inp.tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.run_id,
                                   inp.dep_id, inp.digest, 1, 1, inp.status, NULLIF(inp.next_node, ''),
                                   NULLIF(inp.op_key, ''),
                                   CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                                   inp.staged,
                                   CASE WHEN inp.can_direct THEN inp.step1_work_id END,
                                   t.now, t.now,
                                   CASE WHEN inp.can_direct THEN inp.step1_lease_id END,
                                   CASE WHEN inp.can_direct THEN t.now + $37::interval END,
                                   COALESCE($40, ''),
                                   inp.origin_envelope,
                                   inp.format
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
                            SELECT ins.tenant, ins.active_work_id, inp.step1_inv_id, $32::text, ins.workflow_name, ins.workflow_version,
                                   ins.scope, ins.started_at
                            FROM inserted AS ins
                            JOIN input AS inp ON inp.run_id = ins.run_id
                            WHERE ins.lease_id IS NOT NULL
                        ),
                        sleep_queued AS (
                            INSERT INTO bifrost_server.workflow_queue
                                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                            SELECT $32::text, ins.tenant, ins.workflow_name, ins.workflow_version, ins.scope, inp.step1_inv_id, ins.started_at,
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
                    v_pool_pending := 0;
                    IF $39 AND $33 > 0 AND $33 < 2147483647 THEN
                        v_pool_pending := greatest(0, COALESCE((
                            SELECT sum(pc.pending_count)::integer
                            FROM bifrost_server.workflow_pool_pending_count AS pc
                            WHERE pc.pool = $32::text), 0));
                        IF v_pool_pending < $33 THEN
                            v_pool_pending := v_pool_pending + (
                                SELECT count(*)::int FROM (
                                    (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.dispatch_stripe = -2 LIMIT $33::integer)
                                    UNION ALL
                                    (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.dispatch_stripe = -1 LIMIT $33::integer)
                                    UNION ALL
                                    (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.dispatch_stripe >= 0 LIMIT $33::integer)
                                ) AS wp_lim);
                        END IF;
                    END IF;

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
                               NULLIF(origin_json, '')::jsonb AS origin_envelope,
                                   COALESCE(fmt, 0::smallint) AS format
                        FROM unnest(
                            $13::int[], $14::text[], $15::text[], $16::int[], $17::text[], $18::uuid[],
                            $19::text[], $20::text[], $21::text[], $22::text[], $23::text[], $24::text[],
                            $25::text[], $26::text[], $27::text[],
                            $28::bool[], $29::uuid[], $30::uuid[], $31::uuid[],
                            COALESCE($41, array_fill(NULL::text, ARRAY[cardinality($13)])),
                                COALESCE(p_formats, array_fill(NULL::smallint, ARRAY[cardinality($13)])))
                            AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                                 next_node, state_json, loops_json, op_key, effect_scope, staged_json,
                                 can_direct, step1_inv_id, step1_work_id, step1_lease_id, origin_json, fmt)
                    ),
                    direct_candidates AS (
                        SELECT inp.ord, inp.tenant,
                               row_number() OVER (PARTITION BY inp.tenant ORDER BY inp.ord) AS tenant_rank
                        FROM input AS inp
                        WHERE inp.can_direct
                    ),
                    tenant_open AS MATERIALIZED (
                        SELECT dt.tenant,
                               CASE WHEN $36::integer >= $35::integer THEN 0 ELSE (
                                   coalesce((SELECT pta.active_count FROM bifrost_allocation.pool_tenant_active AS pta WHERE pta.pool = $32::text AND pta.tenant = dt.tenant), 0) - (SELECT count(*)::integer FROM unnest(v_fin_pools, v_fin_tenants) AS freed(pool, tenant) WHERE freed.pool = $32::text AND freed.tenant = dt.tenant)
                                   + (SELECT count(*)::int FROM (
                                       SELECT 1 FROM bifrost_allocation.open_work AS ti
                                       WHERE ti.pool = $32::text AND ti.tenant = dt.tenant
                                         AND (ti.supervisor_retry_at IS NULL OR ti.supervisor_retry_at <= clock_timestamp())
                                       LIMIT $36::integer) AS trows)
                                   + (SELECT count(*)::int FROM (
                                       SELECT 1 FROM bifrost_server.workflow_queue AS tq
                                       WHERE tq.pool = $32::text AND tq.tenant = dt.tenant
                                         AND tq.not_before IS NOT NULL AND tq.not_before <= clock_timestamp()
                                         AND tq.queue_kind = 1
                                       LIMIT $36::integer) AS tdrows)
                               ) END AS open_cnt
                        FROM (SELECT DISTINCT tenant FROM direct_candidates) AS dt
                    ),
                    direct_admitted AS (
                        SELECT dc.ord,
                               row_number() OVER (ORDER BY dc.ord) AS pool_rank
                        FROM direct_candidates AS dc
                        JOIN tenant_open AS to_cnt ON to_cnt.tenant = dc.tenant
                        WHERE v_pool_room > 0
                          AND (to_cnt.open_cnt + dc.tenant_rank) <= $36::integer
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
                        WHERE $39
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
                              FROM (
                                  SELECT 1
                                  FROM bifrost_allocation.generation AS g
                                  WHERE NOT $43
                                    AND g.tenant = inp.tenant
                                    AND g.scope >= inp.scope
                                    AND g.scope <= inp.scope
                                  ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
                                  LIMIT 1
                              ) AS existing_gen)
                    ),
                    tenant_pending AS MATERIALIZED (
                        SELECT dt.tenant,
                               greatest(0, COALESCE((
                                   SELECT sum(ptc.pending_count)::integer
                                   FROM bifrost_server.workflow_pool_tenant_pending_count AS ptc
                                   WHERE ptc.pool = $32::text AND ptc.tenant = dt.tenant), 0))
                               + (SELECT count(*)::int FROM (
                                   (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.tenant = dt.tenant AND wp.dispatch_stripe = -2 LIMIT $34::integer)
                                   UNION ALL
                                   (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.tenant = dt.tenant AND wp.dispatch_stripe = -1 LIMIT $34::integer)
                                   UNION ALL
                                   (SELECT 1 FROM bifrost_allocation.workflow_pending AS wp WHERE wp.pool = $32::text AND wp.tenant = dt.tenant AND wp.dispatch_stripe >= 0 LIMIT $34::integer)
                               ) AS wpt_lim) AS pending_cnt
                        FROM (
                            SELECT DISTINCT qc.tenant
                            FROM queue_candidates AS qc
                            WHERE $39 AND $34 > 0 AND $34 < 2147483647
                        ) AS dt
                    ),
                    rejected_full AS MATERIALIZED (
                        SELECT qc.ord
                        FROM queue_candidates AS qc
                        LEFT JOIN tenant_pending AS tp ON tp.tenant = qc.tenant
                        WHERE $39
                          AND (
                              ($33::integer > 0 AND $33::integer < 2147483647 AND qc.q_pool_rank > greatest(0, $33::integer - v_pool_pending))
                              OR ($34::integer > 0 AND $34::integer < 2147483647 AND qc.q_tenant_rank > greatest(0, $34::integer - COALESCE(tp.pending_cnt, 0)))
                          )
                    ),
                    gen AS MATERIALIZED (
                        INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
                        SELECT d.tenant, d.scope, 1
                        FROM (
                            SELECT DISTINCT inp.tenant,
                                   CASE WHEN $43 THEN ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C" ELSE inp.scope END AS scope
                            FROM input AS inp
                            LEFT JOIN rejected_full AS rf ON rf.ord = inp.ord
                            WHERE rf.ord IS NULL
                        ) AS d
                        ORDER BY d.tenant COLLATE "C", d.scope COLLATE "C"
                        ON CONFLICT (tenant, scope) DO NOTHING
                        RETURNING tenant, scope
                    ),
                    gen_existing AS MATERIALIZED (
                        SELECT gl.tenant, gl.scope
                        FROM (
                            SELECT d.tenant, d.scope
                            FROM (
                                SELECT DISTINCT inp.tenant,
                                       ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C" AS scope
                                FROM input AS inp
                                LEFT JOIN rejected_full AS rf ON rf.ord = inp.ord
                                WHERE $43 AND rf.ord IS NULL
                            ) AS d
                            LEFT JOIN gen ON gen.tenant = d.tenant AND gen.scope = d.scope
                            WHERE gen.tenant IS NULL
                            ORDER BY d.tenant COLLATE "C", d.scope COLLATE "C"
                            OFFSET 0
                        ) AS missing
                        CROSS JOIN LATERAL (
                            SELECT g.tenant, g.scope
                            FROM bifrost_allocation.generation AS g
                            WHERE g.tenant = missing.tenant
                              AND g.scope >= missing.scope
                              AND g.scope <= missing.scope
                              AND g.generation = 1
                            ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
                            LIMIT 1
                            FOR SHARE
                        ) AS gl
                    ),
                    inserted AS MATERIALIZED (
                        INSERT INTO bifrost_server.workflow_run (
                            tenant, workflow_name, workflow_version, scope, run_id,
                            deployment_id, graph_digest, generation, revision, status, current_node,
                            operation_key, current_effect_scope, staged_dispatch, active_work_id,
                            started_at, updated_at, lease_id, lease_expires_at,
                            service_schema, run_origin, format
                        )
                        SELECT inp.tenant, inp.wf_name, inp.wf_ver, inp.scope, inp.run_id,
                               inp.dep_id, inp.digest, 1, 1, inp.status, NULLIF(inp.next_node, ''),
                               NULLIF(inp.op_key, ''),
                               CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                               inp.staged,
                               CASE WHEN adm.ord IS NOT NULL THEN inp.step1_work_id END,
                               t.now, t.now,
                               CASE WHEN adm.ord IS NOT NULL THEN inp.step1_lease_id END,
                               CASE WHEN adm.ord IS NOT NULL THEN t.now + $37::interval END,
                               COALESCE($40, ''),
                               inp.origin_envelope,
                                   inp.format
                        FROM input AS inp
                        LEFT JOIN admitted AS adm ON adm.ord = inp.ord
                        LEFT JOIN rejected_full AS rf ON rf.ord = inp.ord
                        LEFT JOIN gen
                          ON gen.tenant = inp.tenant
                         AND gen.scope = CASE WHEN $43 THEN ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C" ELSE inp.scope END
                        LEFT JOIN gen_existing AS ge
                          ON $43
                         AND ge.tenant = inp.tenant
                         AND ge.scope = ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C"
                        CROSS JOIN timing AS t
                        WHERE rf.ord IS NULL
                          AND (gen.tenant IS NOT NULL OR ($43 AND ge.tenant IS NOT NULL))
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
                        SELECT ins.tenant, ins.active_work_id, inp.step1_inv_id, $32::text, ins.workflow_name, ins.workflow_version,
                               ins.scope, ins.started_at
                        FROM inserted AS ins
                        JOIN input AS inp ON inp.run_id = ins.run_id
                        WHERE ins.lease_id IS NOT NULL
                    ),
                    queued AS (
                        INSERT INTO bifrost_server.workflow_queue
                            (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
                        SELECT $32::text,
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
                        WHERE ($39 AND ins.lease_id IS NULL AND inp.can_direct)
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
                    SELECT $32, a.tenant, 1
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
            SELECT 7::smallint, b.ord, NULL::timestamptz, NULL::timestamptz
            FROM unnest(v_busy_ords) AS b(ord);

            RETURN QUERY
            SELECT CASE WHEN s.rejected THEN 4::smallint ELSE 2::smallint END,
                   s.ord, s.started_at, s.admitted_at
            FROM unnest(v_st_ords, v_st_started, v_st_admitted, v_st_rejected) AS s(ord, started_at, admitted_at, rejected);
        END
        $kernel$;
        """;

    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(SchemaObjects);
        migrationBuilder.Sql(AdvanceLeases);
    }

    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
