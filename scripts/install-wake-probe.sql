\set ON_ERROR_STOP on
-- Run with psql as a deployment administrator, after storage migrations.
-- Use two pre-provisioned, unprivileged roles. No passwords are required here.
-- Variables: owner, reader, service, limits, queues, calendar, budget (empty if absent).
-- Server probes use the same grace as the recovery sweep. The default is for leases >= 2 s.
\if :{?checkpoint_grace_ms}
\else
    \set checkpoint_grace_ms 2000
\endif
BEGIN;
SET LOCAL search_path = pg_catalog;
SELECT count(*) = 2 AND bool_and(
    NOT (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls)
    AND rolcanlogin = (rolname = :'reader')
    AND NOT EXISTS (SELECT FROM pg_auth_members WHERE member = r.oid)
    AND NOT has_database_privilege(r.oid, current_database(), 'CREATE')
    AND NOT EXISTS (
        SELECT FROM pg_namespace n
        WHERE n.nspname NOT LIKE 'pg\_%' AND n.nspname <> 'information_schema'
          AND ((n.nspname <> 'bifrost_probe' OR rolname = :'reader')
               AND has_schema_privilege(r.oid, n.oid, 'CREATE')
            OR rolname = :'reader' AND n.nspname NOT IN ('bifrost_probe', 'public')
               AND has_schema_privilege(r.oid, n.oid, 'USAGE')))
    AND (rolname <> :'reader' OR NOT EXISTS (
        SELECT FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname NOT LIKE 'pg\_%' AND n.nspname <> 'information_schema'
          AND c.relkind IN ('r','p','f','v','m')
          AND (has_any_column_privilege(r.oid, c.oid, 'SELECT,INSERT,UPDATE,REFERENCES')
            OR has_table_privilege(r.oid, c.oid, 'DELETE,TRUNCATE,TRIGGER')))))
    AS roles_safe
FROM pg_roles r WHERE rolname IN (:'owner', :'reader') \gset
\if :roles_safe
\else
    DO $$ BEGIN
        RAISE EXCEPTION 'A dedicated NOLOGIN function owner and a LOGIN reader without workflow access are required';
    END $$;
\endif

CREATE SCHEMA IF NOT EXISTS bifrost_probe AUTHORIZATION :"owner";
REVOKE ALL ON SCHEMA bifrost_probe FROM PUBLIC;
GRANT USAGE ON SCHEMA bifrost_server, bifrost_allocation TO :"owner";
GRANT EXECUTE ON FUNCTION bifrost_server.read_wake_plan_v1(text,text[],integer[],integer[],text[],text,text,interval) TO :"owner";
SELECT :'service' = '' AS server \gset
\if :server
    GRANT SELECT (run_id, revision, staged_dispatch) ON bifrost_server.workflow_checkpoint TO :"owner";
\endif
GRANT EXECUTE ON FUNCTION bifrost_allocation.read_work_outcomes(text,uuid) TO :"owner";
GRANT SELECT ON
    bifrost_server.workflow_queue, bifrost_server.workflow_slot, bifrost_server.workflow_run,
    bifrost_server.workflow_emission_receipt, bifrost_server.domain_invocation_outbox,
    bifrost_server.workflow_child_link, bifrost_server.workflow_join_barrier, bifrost_server.workflow_arm_outcome,
    bifrost_allocation.supervisor_launch, bifrost_allocation.outcome,
    bifrost_allocation.capacity_transfer_outbox, bifrost_allocation.generation,
    bifrost_allocation.pool, bifrost_allocation.pool_tenant_active, bifrost_allocation.open_work,
    bifrost_allocation.shard_held_work, bifrost_allocation.intent, bifrost_allocation.workflow_pending,
    bifrost_allocation.batch_group, bifrost_allocation.internal_message
TO :"owner";
SELECT :'calendar' <> '' AS scheduled \gset
\if :scheduled
    GRANT USAGE ON SCHEMA bifrost_schedule TO :"owner";
    GRANT SELECT ON bifrost_schedule.schedule, bifrost_schedule.occurrence TO :"owner";
\endif

SET LOCAL ROLE :"owner";
-- pg_temp comes last on purpose. Unnamed, it is searched first, and a caller's temporary table could shadow a catalog.
-- A fixed deployment and a single text column. The login cannot choose pools or read row contents.
SELECT format(
    'CREATE OR REPLACE FUNCTION bifrost_probe.read_wake_plan_v1()
        RETURNS TABLE(wake_after_ms text)
        LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS %L',
    format($body$
        DECLARE
            sampled timestamptz;
            due timestamptz;
        BEGIN
            SELECT observed_at, wake_at INTO STRICT sampled, due
            FROM bifrost_server.read_wake_plan_v1(
                %L, %L::text[], %L::integer[], %L::integer[], %L::text[], %L, %L,
                %L::double precision * interval '1 millisecond');
            IF sampled IS NULL OR NOT isfinite(sampled) THEN
                RAISE EXCEPTION 'No primary sample';
            END IF;
            RETURN QUERY SELECT CASE WHEN due IS NULL THEN NULL
                WHEN due <= sampled THEN '0'
                WHEN NOT isfinite(due) THEN '31536000000'
                ELSE least(31536000000, greatest(0, floor(extract(epoch FROM (due - sampled)) * 1000)))::text END;
        END
    $body$,
            :'service', array_agg(pool ORDER BY pool), array_agg(slots ORDER BY pool),
            array_agg(per_tenant ORDER BY pool), :'queues'::text[], nullif(:'calendar',''), nullif(:'budget',''),
            :'checkpoint_grace_ms'::double precision))
FROM jsonb_to_recordset(:'limits'::jsonb) AS scope(pool text, slots integer, per_tenant integer)
\gexec
REVOKE ALL ON FUNCTION bifrost_probe.read_wake_plan_v1() FROM PUBLIC;
GRANT USAGE ON SCHEMA bifrost_probe TO :"reader";
GRANT EXECUTE ON FUNCTION bifrost_probe.read_wake_plan_v1() TO :"reader";
RESET ROLE;
-- CREATE OR REPLACE retains old grants and new objects can inherit default
-- grants. Never silently expose a new deployment scope to a previous reader.
WITH grants AS (
    SELECT n.nspowner AS owner, 'USAGE' AS allowed, a.*
    FROM pg_namespace n, aclexplode(coalesce(n.nspacl, acldefault('n', n.nspowner))) a
    WHERE n.nspname = 'bifrost_probe'
    UNION ALL
    SELECT p.proowner, 'EXECUTE', a.*
    FROM pg_proc p, aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a
    WHERE p.oid = 'bifrost_probe.read_wake_plan_v1()'::regprocedure
)
SELECT bool_and(owner = (SELECT oid FROM pg_roles WHERE rolname = :'owner')
    AND (grantee = owner OR (grantee = (SELECT oid FROM pg_roles WHERE rolname = :'reader')
        AND privilege_type = allowed AND NOT is_grantable))) AS grants_safe FROM grants \gset
\if :grants_safe
\else
    DO $$ BEGIN
        RAISE EXCEPTION 'Remove unexpected grants on the probe schema and function before changing scope';
    END $$;
\endif
SET LOCAL ROLE :"reader";
-- Fail the installation on missing scope, missing stores or a replica.
SELECT count(*) FROM bifrost_probe.read_wake_plan_v1();
COMMIT;
