// =============================================================================
// <copyright file="20270102000026_FencedAdmissionAndJoinRecovery.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Bifrost.Schema.Workflow.Migrations;

/// <summary>Bound open-run reads, reserve pending capacity until commit and recover a lost final-arm reply.</summary>
[DbContext(typeof(WorkflowContext))]
[Migration("20270102000026_FencedAdmissionAndJoinRecovery")]
internal sealed class FencedAdmissionAndJoinRecovery : Microsoft.EntityFrameworkCore.Migrations.Migration
{
    private const string OpenRuns = """
        DROP TRIGGER workflow_parked_run_ins ON bifrost_server.workflow_run;
        DROP TRIGGER workflow_parked_run_upd ON bifrost_server.workflow_run;
        DROP TRIGGER workflow_parked_run_del ON bifrost_server.workflow_run;
        DROP FUNCTION bifrost_server.sync_workflow_parked_run_v1();
        DROP TABLE bifrost_server.workflow_parked_run;
        ALTER TABLE bifrost_server.workflow_run SET (fillfactor = 28);

        -- Status in an index or a partial predicate on workflow_run would disable HOT.
        -- Keep only open keys here. A negative open lookup must not walk completed history.
        -- A first grant already stores the full key and start time in workflow_slot. Reuse
        -- it until release instead of logging another heap tuple and three index entries.
        CREATE TABLE bifrost_server.workflow_open_run (
            tenant text COLLATE "C" NOT NULL,
            workflow_name text COLLATE "C" NOT NULL,
            workflow_version integer NOT NULL,
            scope text COLLATE "C" NOT NULL,
            service_schema text COLLATE "C" NOT NULL,
            started_at timestamptz NOT NULL,
            PRIMARY KEY (tenant, workflow_name, workflow_version, scope)
        );

        INSERT INTO bifrost_server.workflow_open_run
            (tenant, workflow_name, workflow_version, scope, service_schema, started_at)
        SELECT tenant, workflow_name, workflow_version, scope, service_schema, started_at
        FROM bifrost_server.workflow_run
        WHERE status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired');

        CREATE INDEX workflow_open_run_tenant_idx
            ON bifrost_server.workflow_open_run (tenant, workflow_name, workflow_version, started_at DESC);

        CREATE INDEX workflow_open_run_workflow_idx
            ON bifrost_server.workflow_open_run (workflow_name, workflow_version, started_at DESC);

        CREATE INDEX workflow_slot_workflow_idx
            ON bifrost_server.workflow_slot (workflow_name, workflow_version, tenant);

        -- A restored or migrated run may already have both keys. The durable projection
        -- wins, so the query always returns that run once. Later grants need not have the
        -- original start time and therefore never supply an ordering timestamp.
        CREATE VIEW bifrost_server.workflow_open_run_keys WITH (security_invoker = true) AS
        SELECT tenant, workflow_name, workflow_version, scope, service_schema, started_at
        FROM bifrost_server.workflow_open_run
        UNION ALL
        SELECT s.tenant, s.workflow_name, s.workflow_version, s.scope, r.service_schema, s.taken_at
        FROM bifrost_server.workflow_slot AS s
        CROSS JOIN LATERAL (
            SELECT wr.service_schema
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = s.tenant AND wr.workflow_name = s.workflow_name
              AND wr.workflow_version = s.workflow_version
              AND wr.scope >= s.scope AND wr.scope <= s.scope
              AND wr.active_work_id = s.work_id AND wr.status = 'Running'
              AND wr.started_at = s.taken_at
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            LIMIT 1
        ) AS r
        WHERE NOT EXISTS (
            SELECT 1 FROM bifrost_server.workflow_open_run AS k
            WHERE k.tenant = s.tenant AND k.workflow_name = s.workflow_name
              AND k.workflow_version = s.workflow_version AND k.scope = s.scope);

        CREATE FUNCTION bifrost_server.sync_workflow_open_run_v1()
        RETURNS trigger
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        BEGIN
            IF TG_OP = 'TRUNCATE' THEN
                DELETE FROM bifrost_server.workflow_open_run;
                RETURN NULL;
            END IF;
            IF TG_OP <> 'INSERT' THEN
                DELETE FROM bifrost_server.workflow_open_run
                WHERE tenant = OLD.tenant AND workflow_name = OLD.workflow_name
                  AND workflow_version = OLD.workflow_version AND scope = OLD.scope;
            END IF;
            IF TG_OP <> 'DELETE' AND NEW.status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired') THEN
                IF NEW.status = 'Running' AND NEW.active_work_id IS NOT NULL AND EXISTS (
                    SELECT 1 FROM bifrost_server.workflow_slot AS s
                    WHERE s.tenant = NEW.tenant AND s.work_id = NEW.active_work_id
                      AND s.workflow_name = NEW.workflow_name AND s.workflow_version = NEW.workflow_version
                      AND s.scope = NEW.scope AND s.taken_at = NEW.started_at)
                THEN
                    RETURN NULL;
                END IF;
                INSERT INTO bifrost_server.workflow_open_run
                    (tenant, workflow_name, workflow_version, scope, service_schema, started_at)
                VALUES (NEW.tenant, NEW.workflow_name, NEW.workflow_version, NEW.scope, NEW.service_schema, NEW.started_at)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope)
                DO UPDATE SET service_schema = EXCLUDED.service_schema, started_at = EXCLUDED.started_at;
            END IF;
            RETURN NULL;
        END;
        $kernel$;

        CREATE TRIGGER workflow_open_run_insert AFTER INSERT ON bifrost_server.workflow_run
            FOR EACH ROW WHEN (NEW.status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired'))
            EXECUTE FUNCTION bifrost_server.sync_workflow_open_run_v1();

        CREATE TRIGGER workflow_open_run_delete AFTER DELETE ON bifrost_server.workflow_run
            FOR EACH ROW WHEN (OLD.status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired'))
            EXECUTE FUNCTION bifrost_server.sync_workflow_open_run_v1();

        -- Leave the projection alone for every normal visit, retry and wake.
        CREATE TRIGGER workflow_open_run_update
            AFTER UPDATE OF status, tenant, workflow_name, workflow_version, scope, service_schema, started_at, active_work_id
            ON bifrost_server.workflow_run FOR EACH ROW
            WHEN (
                (OLD.status = 'Running' AND (NEW.status <> 'Running' OR OLD.active_work_id IS DISTINCT FROM NEW.active_work_id))
                OR (OLD.status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired')) <>
                (NEW.status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired'))
                OR (NEW.status IN ('Running', 'Waiting', 'Paused', 'ReviewRequired') AND (
                    OLD.tenant IS DISTINCT FROM NEW.tenant
                    OR OLD.workflow_name IS DISTINCT FROM NEW.workflow_name
                    OR OLD.workflow_version IS DISTINCT FROM NEW.workflow_version
                    OR OLD.scope IS DISTINCT FROM NEW.scope
                    OR OLD.service_schema IS DISTINCT FROM NEW.service_schema
                    OR OLD.started_at IS DISTINCT FROM NEW.started_at))
            )
            EXECUTE FUNCTION bifrost_server.sync_workflow_open_run_v1();

        CREATE TRIGGER workflow_open_run_truncate AFTER TRUNCATE ON bifrost_server.workflow_run
            FOR EACH STATEMENT EXECUTE FUNCTION bifrost_server.sync_workflow_open_run_v1();

        -- A release that leaves the run open must retain its original position. The
        -- matching work ID and start time exclude old or transferred grants.
        CREATE FUNCTION bifrost_server.keep_open_run_on_slot_release_v1()
        RETURNS trigger
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        BEGIN
            IF TG_OP = 'TRUNCATE' THEN
                INSERT INTO bifrost_server.workflow_open_run
                SELECT tenant, workflow_name, workflow_version, scope, service_schema, started_at
                FROM bifrost_server.workflow_run
                WHERE status = 'Running' AND active_work_id IS NOT NULL
                ON CONFLICT DO NOTHING;
                RETURN NULL;
            END IF;

            INSERT INTO bifrost_server.workflow_open_run
            SELECT wr.tenant, wr.workflow_name, wr.workflow_version, wr.scope, wr.service_schema, wr.started_at
            FROM bifrost_server.workflow_run AS wr
            WHERE wr.tenant = OLD.tenant AND wr.workflow_name = OLD.workflow_name
              AND wr.workflow_version = OLD.workflow_version
              AND wr.scope >= OLD.scope AND wr.scope <= OLD.scope
              AND wr.status = 'Running' AND wr.active_work_id = OLD.work_id
              AND wr.started_at = OLD.taken_at
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            LIMIT 1
            FOR NO KEY UPDATE
            ON CONFLICT DO NOTHING;
            RETURN NULL;
        END;
        $kernel$;

        CREATE TRIGGER workflow_open_run_release AFTER DELETE ON bifrost_server.workflow_slot
            FOR EACH ROW EXECUTE FUNCTION bifrost_server.keep_open_run_on_slot_release_v1();
        CREATE TRIGGER workflow_open_run_transfer AFTER UPDATE ON bifrost_server.workflow_slot
            FOR EACH ROW WHEN (
                OLD.work_id IS DISTINCT FROM NEW.work_id OR OLD.taken_at IS DISTINCT FROM NEW.taken_at
                OR OLD.tenant IS DISTINCT FROM NEW.tenant OR OLD.workflow_name IS DISTINCT FROM NEW.workflow_name
                OR OLD.workflow_version IS DISTINCT FROM NEW.workflow_version OR OLD.scope IS DISTINCT FROM NEW.scope)
            EXECUTE FUNCTION bifrost_server.keep_open_run_on_slot_release_v1();
        CREATE TRIGGER workflow_open_run_clear AFTER TRUNCATE ON bifrost_server.workflow_slot
            FOR EACH STATEMENT EXECUTE FUNCTION bifrost_server.keep_open_run_on_slot_release_v1();
        """;

    private const string Admission = """
        -- Callers share one reader fence against a bounded start batch. They never wait for
        -- another open caller's counter update. Each request holds a unique, transaction-local
        -- ticket per finite dimension until commit, rollback or savepoint rollback. Advisory
        -- tickets use the two-int namespace, distinct from the one-bigint batch fence.
        CREATE FUNCTION bifrost_server.reserve_caller_ticket_v1(
            p_pool text, p_tenant text, p_limit integer)
        RETURNS boolean
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        DECLARE
            bucket integer := hashtext(jsonb_build_array('workflow/ticket', p_pool, p_tenant)::text);
            db oid := (SELECT oid FROM pg_database WHERE datname = current_database());
            held bigint;
            ticket integer;
            queued bigint;
        BEGIN
            IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 2147483646 THEN
                RETURN true;
            END IF;

            LOOP
                SELECT count(*), (coalesce(max(l.objid::bigint), 0) + 1)::integer
                INTO held, ticket
                FROM pg_locks AS l
                WHERE l.locktype = 'advisory' AND l.database = db AND l.classid = bucket::oid
                  AND l.objsubid = 2 AND l.granted;

                IF held >= p_limit THEN
                    RETURN false;
                END IF;
                EXIT WHEN pg_try_advisory_xact_lock(bucket, ticket);
            END LOOP;

            -- Count tickets BEFORE a fresh READ COMMITTED snapshot of committed queue
            -- entries. A concurrent commit can briefly count twice, never zero times.
            -- The caller's savepoint releases both tickets on any refusal.
            SELECT count(*) INTO held
            FROM pg_locks AS l
            WHERE l.locktype = 'advisory' AND l.database = db AND l.classid = bucket::oid
              AND l.objsubid = 2 AND l.granted;

            IF p_tenant IS NULL THEN
                SELECT coalesce((SELECT sum(pending_count) FROM bifrost_server.workflow_pool_pending_count
                                   WHERE pool = p_pool), 0) +
                       (SELECT count(*) FROM (
                           SELECT 1 FROM bifrost_allocation.workflow_pending AS wp
                           WHERE wp.pool = p_pool LIMIT p_limit
                        ) AS bounded)
                INTO queued;
            ELSE
                SELECT coalesce((SELECT sum(pending_count) FROM bifrost_server.workflow_pool_tenant_pending_count
                                   WHERE pool = p_pool AND tenant = p_tenant), 0) +
                       (SELECT count(*) FROM (
                           SELECT 1 FROM bifrost_allocation.workflow_pending AS wp
                           WHERE wp.pool = p_pool AND wp.tenant = p_tenant LIMIT p_limit
                        ) AS bounded)
                INTO queued;
            END IF;
            RETURN held + queued <= p_limit;
        END;
        $kernel$;

        -- Kind 7 exists only inside the staging transaction. The counters follow the transition
        -- to ordinary initial dispatch (0) in the same commit, after the caller's own writes.
        CREATE FUNCTION bifrost_server.commit_caller_ticket_v1()
        RETURNS trigger
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        BEGIN
            UPDATE bifrost_server.workflow_queue AS q SET queue_kind = 0
            WHERE q.tenant = NEW.tenant AND q.workflow_name = NEW.workflow_name
              AND q.workflow_version = NEW.workflow_version AND q.scope = NEW.scope
              AND q.invocation_id = NEW.invocation_id AND q.queue_kind = 7;
            RETURN NULL;
        END;
        $kernel$;

        CREATE CONSTRAINT TRIGGER commit_caller_ticket
            AFTER INSERT ON bifrost_server.workflow_queue
            DEFERRABLE INITIALLY DEFERRED
            FOR EACH ROW WHEN (NEW.queue_kind = 7)
            EXECUTE FUNCTION bifrost_server.commit_caller_ticket_v1();
        """;

    private const string JoinRecovery = """
        ALTER TABLE bifrost_server.workflow_join_barrier ADD COLUMN inline_claim_until timestamptz;
        CREATE INDEX workflow_inline_join_due
            ON bifrost_server.workflow_join_barrier (pool, inline_claim_until, barrier_id)
            WHERE inline_claim_until IS NOT NULL AND NOT joined;

        CREATE FUNCTION bifrost_server.release_expired_inline_joins_v1(p_barriers uuid[])
        RETURNS SETOF bifrost_server.workflow_join_barrier
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        BEGIN
            RETURN QUERY
            WITH expired AS (
                SELECT id FROM unnest(p_barriers) AS x(id) GROUP BY id
            )
            UPDATE bifrost_server.workflow_join_barrier AS b
            SET inline_claim_until = NULL
            FROM expired AS e
            WHERE b.barrier_id = e.id AND NOT b.joined AND b.remaining_arms = 0
              AND b.inline_claim_until <= statement_timestamp()
            RETURNING b.*;
        END;
        $kernel$;
        """;

    private const string AdvanceLeasesV2 = """
        CREATE OR REPLACE FUNCTION bifrost_server.advance_leases_v2(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], integer[], text[], text[], integer[], text[], uuid[], text[], text[], text[], text[], text[], text[], text[], text[], text[], boolean[], uuid[], uuid[], uuid[], text, integer, integer, integer, integer, interval, integer, boolean DEFAULT false, text DEFAULT ''::text, text[] DEFAULT NULL::text[], text DEFAULT 'fifo:1'::text, boolean DEFAULT true, p_wait boolean DEFAULT false, p_formats smallint[] DEFAULT NULL::smallint[], p_side_ord integer[] DEFAULT NULL::integer[], p_side_kind smallint[] DEFAULT NULL::smallint[], p_side_uuid1 uuid[] DEFAULT NULL::uuid[], p_side_uuid2 uuid[] DEFAULT NULL::uuid[], p_side_uuid3 uuid[] DEFAULT NULL::uuid[], p_side_int integer[] DEFAULT NULL::integer[], p_side_big bigint[] DEFAULT NULL::bigint[], p_side_text1 text[] DEFAULT NULL::text[], p_side_text2 text[] DEFAULT NULL::text[], p_side_text3 text[] DEFAULT NULL::text[], p_side_text4 text[] DEFAULT NULL::text[], p_side_text5 text[] DEFAULT NULL::text[], p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint, p_wake_at timestamp with time zone[] DEFAULT NULL::timestamp with time zone[])
         RETURNS TABLE(o_kind smallint, o_ord integer, o_started_at timestamp with time zone, o_admitted_at timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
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

            -- A bounded batch counts after earlier caller admissions commit. Take this fence
            -- before locking a run or pool. Unbounded lanes need no admission fence.
            IF cardinality($13) > 0 AND $39 AND ($33 BETWEEN 1 AND 2147483646 OR $34 BETWEEN 1 AND 2147483646) THEN
                PERFORM pg_advisory_xact_lock(hashtextextended('workflow/admission/' || $32::text, 0));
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
                               inp.state_json,
                               COALESCE(NULLIF(inp.loops_json, ''), '{}'),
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
                               inp.state_json,
                               COALESCE(NULLIF(inp.loops_json, ''), '{}'),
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
                                   NULLIF(staged_json, '') AS staged,
                                   can_direct, step1_inv_id, step1_work_id, step1_lease_id,
                                   NULLIF(origin_json, '') AS origin_envelope,
                                   COALESCE(fmt, 0::smallint) AS format, wake_at
                            FROM unnest(
                                $13::int[], $14::text[], $15::text[], $16::int[], $17::text[], $18::uuid[],
                                $19::text[], $20::text[], $21::text[], $22::text[], $23::text[], $24::text[],
                                $25::text[], $26::text[], $27::text[],
                                $28::bool[], $29::uuid[], $30::uuid[], $31::uuid[],
                                COALESCE($41, array_fill(NULL::text, ARRAY[cardinality($13)])),
                                COALESCE(p_formats, array_fill(NULL::smallint, ARRAY[cardinality($13)])),
                                COALESCE(p_wake_at, array_fill(NULL::timestamptz, ARRAY[cardinality($13)])))
                                AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                                     next_node, state_json, loops_json, op_key, effect_scope, staged_json,
                                     can_direct, step1_inv_id, step1_work_id, step1_lease_id, origin_json, fmt, wake_at)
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
                            SELECT g.tenant, g.scope
                            FROM (
                                SELECT DISTINCT inp.tenant,
                                       ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C" AS scope
                                FROM input AS inp
                            ) AS d
                            LEFT JOIN gen ON gen.tenant = d.tenant AND gen.scope = d.scope
                            JOIN bifrost_allocation.generation AS g
                              ON g.tenant = d.tenant AND g.scope = d.scope
                            WHERE gen.tenant IS NULL
                              AND g.generation = 1
                            ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
                            FOR SHARE OF g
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
                                   inp.state_json,
                                   COALESCE(NULLIF(inp.loops_json, ''), '{}'),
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
                                   inp.wake_at, 2::smallint
                            FROM inserted AS ins
                            JOIN input AS inp ON inp.run_id = ins.run_id
                            WHERE NOT inp.can_direct
                              AND inp.status = 'Waiting'
                              AND inp.wake_at IS NOT NULL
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
                                   NULLIF(staged_json, '') AS staged,
                                   can_direct, step1_inv_id, step1_work_id, step1_lease_id,
                                   NULLIF(origin_json, '') AS origin_envelope,
                                   COALESCE(fmt, 0::smallint) AS format, wake_at
                            FROM unnest(
                                $13::int[], $14::text[], $15::text[], $16::int[], $17::text[], $18::uuid[],
                                $19::text[], $20::text[], $21::text[], $22::text[], $23::text[], $24::text[],
                                $25::text[], $26::text[], $27::text[],
                                $28::bool[], $29::uuid[], $30::uuid[], $31::uuid[],
                                COALESCE($41, array_fill(NULL::text, ARRAY[cardinality($13)])),
                                COALESCE(p_formats, array_fill(NULL::smallint, ARRAY[cardinality($13)])),
                                COALESCE(p_wake_at, array_fill(NULL::timestamptz, ARRAY[cardinality($13)])))
                                AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                                     next_node, state_json, loops_json, op_key, effect_scope, staged_json,
                                     can_direct, step1_inv_id, step1_work_id, step1_lease_id, origin_json, fmt, wake_at)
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
                                   inp.state_json,
                                   COALESCE(NULLIF(inp.loops_json, ''), '{}'),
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
                                   inp.wake_at, 2::smallint
                            FROM inserted AS ins
                            JOIN input AS inp ON inp.run_id = ins.run_id
                            WHERE NOT inp.can_direct
                              AND inp.status = 'Waiting'
                              AND inp.wake_at IS NOT NULL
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
                               NULLIF(staged_json, '') AS staged,
                               can_direct, step1_inv_id, step1_work_id, step1_lease_id,
                               NULLIF(origin_json, '') AS origin_envelope,
                                   COALESCE(fmt, 0::smallint) AS format, wake_at
                        FROM unnest(
                            $13::int[], $14::text[], $15::text[], $16::int[], $17::text[], $18::uuid[],
                            $19::text[], $20::text[], $21::text[], $22::text[], $23::text[], $24::text[],
                            $25::text[], $26::text[], $27::text[],
                            $28::bool[], $29::uuid[], $30::uuid[], $31::uuid[],
                            COALESCE($41, array_fill(NULL::text, ARRAY[cardinality($13)])),
                                COALESCE(p_formats, array_fill(NULL::smallint, ARRAY[cardinality($13)])),
                                COALESCE(p_wake_at, array_fill(NULL::timestamptz, ARRAY[cardinality($13)])))
                            AS u(ord, tenant, wf_name, wf_ver, scope, run_id, dep_id, digest, status,
                                 next_node, state_json, loops_json, op_key, effect_scope, staged_json,
                                 can_direct, step1_inv_id, step1_work_id, step1_lease_id, origin_json, fmt, wake_at)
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
                              FROM bifrost_allocation.generation AS g
                              WHERE NOT $43
                                AND g.tenant = inp.tenant
                                AND g.scope = inp.scope)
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
                        SELECT g.tenant, g.scope
                        FROM (
                            SELECT DISTINCT inp.tenant,
                                   ('wf:' || inp.wf_name || '@' || inp.wf_ver::text || ':' || inp.scope) COLLATE "C" AS scope
                            FROM input AS inp
                            LEFT JOIN rejected_full AS rf ON rf.ord = inp.ord
                            WHERE $43 AND rf.ord IS NULL
                        ) AS d
                        LEFT JOIN gen ON gen.tenant = d.tenant AND gen.scope = d.scope
                        JOIN bifrost_allocation.generation AS g
                          ON g.tenant = d.tenant AND g.scope = d.scope
                        WHERE gen.tenant IS NULL
                          AND g.generation = 1
                        ORDER BY g.tenant COLLATE "C", g.scope COLLATE "C"
                        FOR SHARE OF g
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
                               inp.state_json,
                               COALESCE(NULLIF(inp.loops_json, ''), '{}'),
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
                               CASE WHEN NOT inp.can_direct AND inp.status = 'Waiting' AND inp.wake_at IS NOT NULL
                                    THEN inp.wake_at
                                    ELSE NULL::timestamptz END,
                               CASE WHEN NOT inp.can_direct AND inp.status = 'Waiting' AND inp.wake_at IS NOT NULL
                                    THEN 2::smallint
                                    ELSE 0::smallint END
                        FROM inserted AS ins
                        JOIN input AS inp ON inp.run_id = ins.run_id
                        WHERE ($39 AND ins.lease_id IS NULL AND inp.can_direct)
                           OR (NOT inp.can_direct AND inp.status = 'Waiting' AND inp.wake_at IS NOT NULL)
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
        $function$;
        """;

    private const string ClaimDueWaitsV2 = """
        CREATE OR REPLACE FUNCTION bifrost_server.claim_due_waits_v2(p_pool text, p_claim_duration interval, p_limit integer DEFAULT 256, p_check_generation boolean DEFAULT false, p_service_schema text DEFAULT ''::text, p_own_work uuid[] DEFAULT '{}'::uuid[], p_own_leases uuid[] DEFAULT '{}'::uuid[], p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS TABLE(o_is_horizon boolean, o_queue_kind smallint, o_tenant text, o_wf_name text, o_wf_ver integer, o_scope text, o_invocation_id uuid, o_deployment_id text, o_graph_digest text, o_generation bigint, o_revision integer, o_current_node text, o_effect_scope text, o_state_json text, o_loops_json text, o_staged_json text, o_origin_json text, o_next_due_at timestamp with time zone, o_earliest_lease_expires_at timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
        #variable_conflict use_column
        BEGIN
            IF p_recovery_installation IS NOT NULL THEN
                PERFORM bifrost_server.require_recovery_epoch_v1(p_recovery_installation, p_recovery_epoch);
            END IF;

            -- An inline join consumes no runnable queue entry. Restore the normal ready
            -- row if the host lost the finish reply or stopped before applying the join.
            WITH expired AS MATERIALIZED (
                SELECT b.barrier_id
                FROM bifrost_server.workflow_join_barrier AS b
                WHERE b.pool = p_pool AND NOT b.joined AND b.inline_claim_until IS NOT NULL
                  AND b.inline_claim_until <= statement_timestamp()
                  AND (p_service_schema = '' OR b.service_schema = p_service_schema)
                ORDER BY b.inline_claim_until, b.barrier_id
                LIMIT p_limit
                FOR NO KEY UPDATE SKIP LOCKED
            ),
            released AS (
                SELECT * FROM bifrost_server.release_expired_inline_joins_v1(ARRAY(SELECT barrier_id FROM expired))
            )
            INSERT INTO bifrost_server.workflow_queue
                (pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at, not_before, queue_kind)
            SELECT b.pool, b.tenant, b.workflow_name, b.workflow_version, b.scope, b.barrier_id,
                   statement_timestamp(), statement_timestamp(), 6::smallint
            FROM released AS b
            CROSS JOIN LATERAL (
                SELECT 1
                FROM bifrost_server.workflow_run AS wr0
                WHERE wr0.tenant = b.tenant AND wr0.workflow_name = b.workflow_name
                  AND wr0.workflow_version = b.workflow_version
                  AND wr0.scope >= b.scope AND wr0.scope <= b.scope
                  AND wr0.run_id = b.parent_run_id AND wr0.generation = b.generation
                  AND wr0.revision = b.parent_revision AND wr0.status = 'Waiting'
                ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                LIMIT 1
            ) AS parent
            ORDER BY b.tenant COLLATE "C", b.workflow_name COLLATE "C", b.workflow_version, b.scope COLLATE "C"
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING;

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
                SELECT LEAST((
                    SELECT b.inline_claim_until
                    FROM bifrost_server.workflow_join_barrier AS b
                    WHERE b.pool = p_pool AND NOT b.joined AND b.inline_claim_until IS NOT NULL
                      AND (p_service_schema = '' OR b.service_schema = p_service_schema)
                    ORDER BY b.inline_claim_until, b.barrier_id
                    LIMIT 1
                ), (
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
                            AND wrh.service_schema = p_service_schema
                          ORDER BY wrh.tenant COLLATE "C", wrh.workflow_name COLLATE "C", wrh.workflow_version, wrh.scope COLLATE "C"
                          LIMIT 1))
                    ORDER BY wq.not_before ASC, wq.queued_seq ASC
                    LIMIT 1
                )) AS next_due_at,
                (
                    SELECT min(wr.lease_expires_at)
                    FROM bifrost_server.workflow_slot AS s
                    CROSS JOIN LATERAL (
                        SELECT wr0.lease_expires_at, wr0.lease_id
                        FROM bifrost_server.workflow_run AS wr0
                        WHERE wr0.tenant = s.tenant
                          AND wr0.workflow_name = s.workflow_name
                          AND wr0.workflow_version = s.workflow_version
                          AND wr0.scope >= s.scope
                          AND wr0.scope <= s.scope
                          AND wr0.active_work_id = s.work_id
                          AND wr0.status = 'Running'
                          AND wr0.lease_expires_at IS NOT NULL
                          AND (p_service_schema = '' OR wr0.service_schema = p_service_schema)
                        ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                        LIMIT 1
                    ) AS wr
                    WHERE s.pool = p_pool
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
        $function$;
        """;

    private const string EnqueueCallerTxRunV1 = """
        DROP FUNCTION bifrost_server.enqueue_caller_tx_run_v1(text, text, text, text, integer, text, uuid, text, text, smallint, text, text, text, text, text, text, text, text, uuid, boolean, uuid, text, text, integer, text, text, text, text);
        CREATE OR REPLACE FUNCTION bifrost_server.enqueue_caller_tx_run_v1(p_service_schema text, p_pool text, p_tenant text, p_wf_name text, p_wf_ver integer, p_scope text, p_run_id uuid, p_deployment_id text, p_graph_digest text, p_format smallint, p_status text, p_next_node text, p_op_key text, p_effect_scope text, p_state_json text, p_loops_json text, p_staged_json text, p_origin_json text, p_invocation_id uuid, p_prefix_generation_scope boolean DEFAULT true, p_emission_id uuid DEFAULT NULL::uuid, p_emission_end_node text DEFAULT NULL::text, p_emission_schema text DEFAULT NULL::text, p_emission_version integer DEFAULT NULL::integer, p_emission_codec_digest text DEFAULT NULL::text, p_emission_payload_digest text DEFAULT NULL::text, p_emission_receipt_json text DEFAULT NULL::text, p_initial_state_json text DEFAULT NULL::text, p_pool_limit integer DEFAULT 2147483647, p_tenant_limit integer DEFAULT 2147483647)
         RETURNS TABLE(o_admitted boolean, o_run_id uuid, o_started_at timestamp with time zone, o_full boolean)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
        #variable_conflict use_column
        DECLARE
            v_now timestamptz;
            v_gen_scope text;
            v_existing_gen bigint;
            v_inserted_run uuid;
            v_kind smallint := 0;
        BEGIN
            v_gen_scope := CASE
                WHEN p_prefix_generation_scope THEN ('wf:' || p_wf_name || '@' || p_wf_ver::text || ':' || p_scope) COLLATE "C"
                ELSE p_scope
            END;

            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES (p_tenant, v_gen_scope, 1)
            ON CONFLICT (tenant, scope) DO NOTHING
            RETURNING generation INTO v_existing_gen;

            IF v_existing_gen IS NULL THEN
                SELECT g.generation
                INTO v_existing_gen
                FROM bifrost_allocation.generation AS g
                WHERE g.tenant = p_tenant AND g.scope = v_gen_scope
                FOR SHARE;
            END IF;

            v_now := clock_timestamp();

            IF v_existing_gen IS DISTINCT FROM 1 THEN
                RETURN QUERY SELECT false, NULL::uuid, v_now, false;
                RETURN;
            END IF;

            IF p_initial_state_json IS NOT NULL AND p_status = 'Running' THEN
                IF p_pool_limit BETWEEN 1 AND 2147483646 OR p_tenant_limit BETWEEN 1 AND 2147483646 THEN
                    IF current_setting('transaction_isolation') <> 'read committed' THEN
                        RAISE EXCEPTION 'Bounded caller admission requires READ COMMITTED.';
                    END IF;
                    PERFORM pg_advisory_xact_lock_shared(hashtextextended('workflow/admission/' || p_pool, 0));
                    IF NOT bifrost_server.reserve_caller_ticket_v1(p_pool, NULL, p_pool_limit) OR
                       NOT bifrost_server.reserve_caller_ticket_v1(p_pool, p_tenant, p_tenant_limit) THEN
                        RETURN QUERY SELECT false, NULL::uuid, v_now, true;
                        RETURN;
                    END IF;
                    v_kind := 7;
                END IF;
            END IF;

            INSERT INTO bifrost_server.workflow_run (
                tenant, workflow_name, workflow_version, scope, run_id,
                deployment_id, graph_digest, generation, revision, status, current_node,
                operation_key, current_effect_scope, staged_dispatch, active_work_id,
                started_at, updated_at, lease_id, lease_expires_at,
                service_schema, run_origin, format)
            VALUES (
                p_tenant, p_wf_name, p_wf_ver, p_scope, p_run_id,
                p_deployment_id, p_graph_digest, 1, 1, p_status, NULLIF(p_next_node, ''),
                NULLIF(p_op_key, ''),
                CASE WHEN COALESCE(p_next_node, '') <> '' THEN p_effect_scope END,
                NULLIF(p_staged_json, ''), NULL,
                v_now, v_now, NULL, NULL,
                COALESCE(p_service_schema, ''),
                NULLIF(p_origin_json, ''),
                COALESCE(p_format, 0::smallint))
            ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING
            RETURNING run_id INTO v_inserted_run;

            IF v_inserted_run IS NULL THEN
                RETURN QUERY SELECT false, NULL::uuid, v_now, false;
                RETURN;
            END IF;

            INSERT INTO bifrost_server.workflow_checkpoint (
                run_id, revision, generation, node_key, effect_scope,
                state_envelope, loop_iterations, staged_dispatch, recorded_at)
            VALUES
                (
                    v_inserted_run, 0, 1, NULL, NULL,
                    COALESCE(NULLIF(p_initial_state_json, ''), p_state_json),
                    COALESCE(NULLIF(p_loops_json, ''), '{}'),
                    NULL, v_now
                ),
                (
                    v_inserted_run, 1, 1, NULLIF(p_next_node, ''),
                    CASE WHEN COALESCE(p_next_node, '') <> '' THEN p_effect_scope END,
                    p_state_json,
                    COALESCE(NULLIF(p_loops_json, ''), '{}'),
                    NULLIF(p_staged_json, ''),
                    v_now
                );

            IF p_status = 'Running' AND COALESCE(p_next_node, '') <> '' THEN
                INSERT INTO bifrost_server.workflow_queue (
                    pool, tenant, workflow_name, workflow_version, scope,
                    invocation_id, queued_at, not_before, queue_kind)
                VALUES (
                    p_pool, p_tenant, p_wf_name, p_wf_ver, p_scope,
                    p_invocation_id, v_now, NULL::timestamptz, v_kind)
                ON CONFLICT (tenant, workflow_name, workflow_version, scope) DO NOTHING;
            END IF;

            IF p_emission_id IS NOT NULL THEN
                INSERT INTO bifrost_server.workflow_emission_receipt (
                    service_schema, emission_id, tenant, scope, generation,
                    workflow_name, workflow_version, end_node, revision,
                    message_schema, message_version, codec_digest, payload_digest,
                    payload, recorded_at, relay_state)
                VALUES (
                    COALESCE(p_service_schema, ''), p_emission_id, p_tenant, p_scope, 1,
                    p_wf_name, p_wf_ver, COALESCE(p_emission_end_node, ''), 1,
                    COALESCE(p_emission_schema, ''), COALESCE(p_emission_version, 1),
                    COALESCE(p_emission_codec_digest, ''), COALESCE(p_emission_payload_digest, ''),
                    p_emission_receipt_json::jsonb, v_now, 0)
                ON CONFLICT (service_schema, emission_id) DO NOTHING;
            END IF;

            RETURN QUERY SELECT true, v_inserted_run, v_now, false;
        END;
        $function$;
        """;

    private const string MemoWinners = """
        CREATE OR REPLACE FUNCTION bifrost_server.write_attempt_step_memos_batch_v1(p_ord integer[], p_tenant text[], p_invocation_id uuid[], p_generation bigint[], p_work_id uuid[], p_lease_id uuid[], p_effect_scope text[], p_step_key text[], p_schema_id text[], p_payload text[])
         RETURNS TABLE(o_ord integer, o_applied boolean, o_payload text, o_schema_id text, o_forbidden boolean)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
        #variable_conflict use_column
        DECLARE
            v_eligible integer[];
            v_created boolean[];
        BEGIN
            WITH req AS MATERIALIZED (
                SELECT u.ord, u.tenant, u.invocation_id, u.generation, u.work_id, u.lease_id,
                       u.effect_scope, u.step_key, u.schema_id, u.payload
                FROM unnest(p_ord, p_tenant, p_invocation_id, p_generation, p_work_id, p_lease_id,
                            p_effect_scope, p_step_key, p_schema_id, p_payload)
                     AS u(ord, tenant, invocation_id, generation, work_id, lease_id,
                          effect_scope, step_key, schema_id, payload)
            ),
            distinct_leases AS MATERIALIZED (
                SELECT DISTINCT r.tenant, r.invocation_id, r.generation, r.work_id, r.lease_id
                FROM req AS r
            ),
            carrier_lease AS MATERIALIZED (
                SELECT i.tenant, i.invocation_id, i.generation, i.work_id, i.lease_id, i.lease_expires_at
                FROM bifrost_allocation.intent AS i
                JOIN distinct_leases AS d
                  ON i.tenant = d.tenant
                 AND i.invocation_id = d.invocation_id
                 AND i.generation = d.generation
                 AND i.work_id = d.work_id
                 AND i.lease_id = d.lease_id
                WHERE i.outcome_kind IS NULL
                ORDER BY i.tenant COLLATE "C", i.work_id
                FOR SHARE OF i
            ),
            kernel_slots AS MATERIALIZED (
                SELECT s.tenant, s.invocation_id, s.work_id, s.workflow_name, s.workflow_version, s.scope,
                       d.generation, d.lease_id
                FROM distinct_leases AS d
                JOIN bifrost_server.workflow_slot AS s
                  ON s.tenant = d.tenant
                 AND s.work_id = d.work_id
                 AND s.invocation_id = d.invocation_id
                ORDER BY s.tenant COLLATE "C", s.workflow_name COLLATE "C", s.workflow_version, s.scope COLLATE "C"
            ),
            kernel_lease AS MATERIALIZED (
                SELECT s.tenant, s.invocation_id, wr.generation, s.work_id, wr.lease_id, wr.lease_expires_at
                FROM kernel_slots AS s
                CROSS JOIN LATERAL (
                    SELECT wr0.generation, wr0.lease_id, wr0.lease_expires_at
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = s.tenant
                      AND wr0.workflow_name = s.workflow_name
                      AND wr0.workflow_version = s.workflow_version
                      AND wr0.scope >= s.scope
                      AND wr0.scope <= s.scope
                      AND wr0.active_work_id = s.work_id
                      AND wr0.generation = s.generation
                      AND wr0.lease_id = s.lease_id
                      AND wr0.status = 'Running'
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR SHARE OF wr0
                ) AS wr
            ),
            locked AS MATERIALIZED (
                SELECT cl.tenant, cl.invocation_id, cl.generation, cl.work_id, cl.lease_id, cl.lease_expires_at FROM carrier_lease AS cl
                UNION ALL
                SELECT kl.tenant, kl.invocation_id, kl.generation, kl.work_id, kl.lease_id, kl.lease_expires_at FROM kernel_lease AS kl
            ),
            timing AS MATERIALIZED (
                SELECT clock_timestamp() AS observed_at
                FROM (SELECT count(*) AS locked_rows FROM locked) AS lock_barrier
            ),
            checked AS MATERIALIZED (
                SELECT l.tenant, l.invocation_id, l.generation, l.work_id, l.lease_id, l.lease_expires_at,
                       t.observed_at
                FROM locked AS l
                CROSS JOIN timing AS t
            ),
            active_leases AS MATERIALIZED (
                SELECT DISTINCT c.tenant, c.invocation_id, c.generation, c.work_id, c.lease_id
                FROM checked AS c
                WHERE c.lease_expires_at > c.observed_at
            ),
            eligible AS MATERIALIZED (
                SELECT r.*
                FROM req AS r
                JOIN active_leases AS a
                  ON a.tenant = r.tenant
                 AND a.invocation_id = r.invocation_id
                 AND a.generation = r.generation
                 AND a.work_id = r.work_id
                 AND a.lease_id = r.lease_id
            ),
            inserted AS MATERIALIZED (
                INSERT INTO bifrost_effects.attempt_step_memo (tenant, effect_scope, step_key, schema_id, payload)
                SELECT d.tenant, d.effect_scope, d.step_key, d.schema_id, d.payload::jsonb
                FROM (
                    SELECT DISTINCT ON (e.tenant, e.effect_scope, e.step_key)
                           e.tenant, e.effect_scope, e.step_key, e.schema_id, e.payload
                    FROM eligible AS e
                    ORDER BY e.tenant, e.effect_scope, e.step_key, e.ord ASC
                ) AS d
                ON CONFLICT (tenant, effect_scope, step_key) DO NOTHING
                RETURNING tenant, effect_scope, step_key
            )
            SELECT array_agg(e.ord ORDER BY e.ord), array_agg(ins.tenant IS NOT NULL ORDER BY e.ord)
            INTO v_eligible, v_created
            FROM eligible AS e
            LEFT JOIN inserted AS ins
              ON ins.tenant = e.tenant
             AND ins.effect_scope = e.effect_scope
             AND ins.step_key = e.step_key;

            -- ON CONFLICT can wait for a winner outside the INSERT snapshot. This command
            -- gets a fresh READ COMMITTED snapshot while retaining the original lease locks.
            RETURN QUERY
            SELECT
                r.ord,
                (ex.tenant IS NOT NULL) AS o_applied,
                ex.payload::text AS o_payload,
                ex.schema_id AS o_schema_id,
                CASE
                    WHEN el.ord IS NOT NULL
                         AND NOT el.created
                         AND ex.schema_id = 'bifrost:operation-quota.v1'
                         AND length(r.effect_scope) = 32 THEN EXISTS (
                        SELECT 1
                        FROM bifrost_effects.attempt_step_memo AS bm
                        WHERE bm.tenant = r.tenant
                          AND bm.effect_scope = ''
                          AND bm.step_key = 'bind:' || r.effect_scope || ':' || r.step_key
                    )
                    ELSE false
                END AS o_forbidden
            FROM unnest(p_ord, p_tenant, p_effect_scope, p_step_key) AS r(ord, tenant, effect_scope, step_key)
            LEFT JOIN unnest(v_eligible, v_created) AS el(ord, created) ON el.ord = r.ord
            LEFT JOIN bifrost_effects.attempt_step_memo AS ex
              ON el.ord IS NOT NULL
             AND ex.tenant = r.tenant
             AND ex.effect_scope = r.effect_scope
             AND ex.step_key = r.step_key
            ORDER BY r.ord;
        END;
        $function$;
        """;

    private const string FinishParallelArmsV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.finish_parallel_arms_v1(integer[], text[], text[], integer[], text[], bigint[], integer[], uuid[], uuid[], text[], text[], text[], integer[], text[], text[], integer[], text[], uuid[], text[], text[], text[], text[], text[], text[], text[], text[], text[], boolean[], uuid[], uuid[], uuid[], text, integer, integer, integer, integer, interval, integer, boolean DEFAULT false, text DEFAULT '', text[] DEFAULT NULL, text DEFAULT 'fifo:1', boolean DEFAULT true, p_wait boolean DEFAULT false, p_formats smallint[] DEFAULT NULL, p_side_ord integer[] DEFAULT NULL, p_side_kind smallint[] DEFAULT NULL, p_side_uuid1 uuid[] DEFAULT NULL, p_side_uuid2 uuid[] DEFAULT NULL, p_side_uuid3 uuid[] DEFAULT NULL, p_side_int integer[] DEFAULT NULL, p_side_big bigint[] DEFAULT NULL, p_side_text1 text[] DEFAULT NULL, p_side_text2 text[] DEFAULT NULL, p_side_text3 text[] DEFAULT NULL, p_side_text4 text[] DEFAULT NULL, p_side_text5 text[] DEFAULT NULL, p_recovery_installation text DEFAULT NULL, p_recovery_epoch bigint DEFAULT NULL, p_wake_at timestamptz[] DEFAULT NULL)
        RETURNS TABLE (
            o_kind smallint, o_ord integer, o_started_at timestamptz, o_admitted_at timestamptz,
            o_barrier uuid, o_tenant text, o_wf_name text, o_wf_ver integer, o_scope text,
            o_deployment text, o_digest text, o_generation bigint, o_revision integer, o_until timestamptz)
        LANGUAGE plpgsql
        SET enable_seqscan = off
        SET jit = off
        SET plan_cache_mode = force_generic_plan
        AS $kernel$
        #variable_conflict use_column
        DECLARE
            kinds smallint[];
            ords integer[];
            starts timestamptz[];
            admissions timestamptz[];
        BEGIN
            -- Finish all arms first. The claim query needs a fresh snapshot of the
            -- ready rows and parent revisions produced by this batch.
            SELECT array_agg(a.o_kind), array_agg(a.o_ord), array_agg(a.o_started_at), array_agg(a.o_admitted_at)
            INTO kinds, ords, starts, admissions
            FROM bifrost_server.advance_leases_v2($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34, $35, $36, $37, $38, $39, $40, $41, $42, $43, $44, $45, $46, $47, $48, $49, $50, $51, $52, $53, $54, $55, $56, $57, $58, $59, p_wake_at) AS a;

            RETURN QUERY
            WITH results AS MATERIALIZED (
                SELECT * FROM unnest(kinds, ords, starts, admissions) WITH ORDINALITY
                    AS r(kind, ord, started, admitted, position)
            ),
            winners AS (
                -- Several arms in this batch can complete the same barrier. Only
                -- one successful ordinal may take its parent from the ready queue.
                SELECT s.barrier_id, min(s.ord) AS ord
                FROM unnest(p_side_ord, p_side_kind, p_side_uuid1) AS s(ord, kind, barrier_id)
                JOIN results AS r ON r.ord = s.ord AND r.kind = 1
                WHERE s.kind = 3 AND $37 > interval '0'
                GROUP BY s.barrier_id
            ),
            eligible AS MATERIALIZED (
                SELECT w.ord, b.barrier_id, b.tenant, b.workflow_name, b.workflow_version, b.scope,
                       wr.deployment_id, wr.graph_digest, wr.generation, wr.revision
                FROM winners AS w
                JOIN bifrost_server.workflow_join_barrier AS b ON b.barrier_id = w.barrier_id
                CROSS JOIN LATERAL (
                    SELECT wr0.deployment_id, wr0.graph_digest, wr0.generation, wr0.revision
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = b.tenant AND wr0.workflow_name = b.workflow_name
                      AND wr0.workflow_version = b.workflow_version
                      AND wr0.scope >= b.scope AND wr0.scope <= b.scope
                      AND wr0.run_id = b.parent_run_id AND wr0.generation = b.generation
                      AND wr0.revision = b.parent_revision AND wr0.status = 'Waiting'
                      AND wr0.active_work_id IS NULL AND wr0.lease_id IS NULL
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE SKIP LOCKED
                ) AS wr
                WHERE b.pool = $32 AND b.remaining_arms = 0 AND NOT b.joined AND b.inline_claim_until IS NULL
                ORDER BY b.barrier_id
            ),
            claimed AS (
                DELETE FROM bifrost_server.workflow_queue AS q
                USING eligible AS e
                WHERE q.tenant = e.tenant AND q.workflow_name = e.workflow_name
                  AND q.workflow_version = e.workflow_version AND q.scope = e.scope
                  AND q.invocation_id = e.barrier_id AND q.pool = $32 AND q.queue_kind = 6
                  AND q.not_before <= clock_timestamp()
                RETURNING e.*
            ),
            held AS (
                UPDATE bifrost_server.workflow_join_barrier AS b
                SET inline_claim_until = clock_timestamp() + $37
                FROM claimed AS c
                WHERE b.barrier_id = c.barrier_id
                RETURNING c.*, b.inline_claim_until
            )
            SELECT r.kind, r.ord, r.started, r.admitted, h.barrier_id, h.tenant, h.workflow_name,
                   h.workflow_version, h.scope, h.deployment_id, h.graph_digest, h.generation, h.revision,
                   h.inline_claim_until
            FROM results AS r
            LEFT JOIN held AS h ON h.ord = r.ord AND r.kind = 1
            ORDER BY r.position;
        END;
        $kernel$;
        """;

    private const string RotateStepLeasesBatchV1 = """
        CREATE OR REPLACE FUNCTION bifrost_server.rotate_step_leases_batch_v1(p_ord integer[], p_tenant text[], p_wf_name text[], p_wf_ver integer[], p_scope text[], p_work_id uuid[], p_cur_lease uuid[], p_next_lease uuid[], p_duration interval[], p_recovery_installation text DEFAULT NULL::text, p_recovery_epoch bigint DEFAULT NULL::bigint)
         RETURNS TABLE(o_ord integer, o_rotated boolean, o_lease_expires_at timestamp with time zone)
         LANGUAGE plpgsql
         SET enable_seqscan TO 'off'
         SET jit TO 'off'
         SET plan_cache_mode TO 'force_generic_plan'
        AS $function$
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
            ordered_req AS MATERIALIZED (
                SELECT r.ord, r.tenant COLLATE "C" AS tenant, r.wf_name COLLATE "C" AS wf_name,
                       r.wf_ver, r.scope COLLATE "C" AS scope, r.work_id, r.cur_lease, r.next_lease, r.duration
                FROM req AS r
                ORDER BY r.tenant COLLATE "C", r.wf_name COLLATE "C", r.wf_ver, r.scope COLLATE "C", r.ord
            ),
            locked AS MATERIALIZED (
                SELECT r.ord, wr.tid, wr.run_id, wr.lease_expires_at, r.tenant, r.work_id, r.next_lease, r.duration
                FROM ordered_req AS r
                CROSS JOIN LATERAL (
                    SELECT wr0.ctid AS tid, wr0.run_id, wr0.lease_expires_at
                    FROM bifrost_server.workflow_run AS wr0
                    WHERE wr0.tenant = r.tenant
                      AND wr0.workflow_name = r.wf_name
                      AND wr0.workflow_version = r.wf_ver
                      AND wr0.scope >= r.scope
                      AND wr0.scope <= r.scope
                      AND wr0.active_work_id = r.work_id
                      AND wr0.lease_id = r.cur_lease
                      AND wr0.status = 'Running'
                    ORDER BY wr0.tenant COLLATE "C", wr0.workflow_name COLLATE "C", wr0.workflow_version, wr0.scope COLLATE "C"
                    LIMIT 1
                    FOR NO KEY UPDATE OF wr0
                ) AS wr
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
                WHERE wr.ctid = l.tid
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
        $function$;
        """;

    /// <inheritdoc/>
    protected override void Up(MigrationBuilder migrationBuilder)
    {
        migrationBuilder.Sql(OpenRuns);
        migrationBuilder.Sql(Admission);
        migrationBuilder.Sql(JoinRecovery);
        migrationBuilder.Sql(AdvanceLeasesV2);
        migrationBuilder.Sql(ClaimDueWaitsV2);
        migrationBuilder.Sql(EnqueueCallerTxRunV1);
        migrationBuilder.Sql(MemoWinners);
        migrationBuilder.Sql(FinishParallelArmsV1);
        migrationBuilder.Sql(RotateStepLeasesBatchV1);
    }

    /// <inheritdoc/>
    protected override void Down(MigrationBuilder migrationBuilder) =>
        throw new NotSupportedException("Restore a verified backup to undo a store migration.");
}
