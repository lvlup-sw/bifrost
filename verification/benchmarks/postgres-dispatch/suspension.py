"""Measure waking from a fresh session on an isolated migrated PostgreSQL schema.

Only SQL schema dumps from disposable test clusters are inputs. Every trial
creates a private Unix-socket cluster. It cannot attach to an existing server.
"""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
import statistics
import subprocess
import tempfile

from placement_report import paired_interval


ROOT = Path(__file__).resolve().parents[3]
HORIZON = ROOT / "src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.Recovery.cs"
CLOCK = "2030-01-01 00:00:00+00"
CASES = {
    "empty": ("NULL", 0, None),
    "null-ready": ("NULL", 1, 0),
    "timed": ("interval '5 min'", 1, 300),
    "burst": ("interval '5 min'", 1000, 300),
    "lease": ("interval '2 min'", 1, 120),
    "orphan": ("interval '2 min'", 1, 0),
}
JOIN = """JOIN bifrost_server.workflow_run r
          USING (tenant, workflow_name, workflow_version, scope)"""
# The reference scans the pool for slots the recovery sweep can release immediately.
LEASE = f"""SELECT least(
    (SELECT $3 FROM bifrost_server.workflow_slot s WHERE s.pool=$1 AND NOT EXISTS
        (SELECT FROM bifrost_server.workflow_run r WHERE r.tenant=s.tenant AND r.workflow_name=s.workflow_name
         AND r.workflow_version=s.workflow_version AND r.scope=s.scope AND r.active_work_id=s.work_id
         AND r.status='Running' AND r.lease_expires_at IS NOT NULL) LIMIT 1),
    (SELECT min(r.lease_expires_at) FROM bifrost_server.workflow_slot s
    {JOIN} WHERE s.pool=$1 AND r.service_schema=$2 AND r.status='Running'
    AND s.work_id=r.active_work_id))"""
SCAN = f"""SELECT least((SELECT min(coalesce(q.not_before, $3)) FROM bifrost_server.workflow_queue q
    {JOIN} WHERE q.pool=$1 AND r.service_schema=$2), ({LEASE}))"""
SPLIT = f"""SELECT least(
    (SELECT $3 FROM bifrost_server.workflow_queue q {JOIN}
     WHERE q.pool=$1 AND r.service_schema=$2 AND q.not_before IS NULL LIMIT 1),
    (SELECT q.not_before FROM bifrost_server.workflow_queue q {JOIN}
     WHERE q.pool=$1 AND r.service_schema=$2 AND q.not_before IS NOT NULL
       AND q.queue_kind IN (0,1,3) ORDER BY q.not_before, q.queued_seq LIMIT 1),
    (SELECT q.not_before FROM bifrost_server.workflow_queue q {JOIN}
     WHERE q.pool=$1 AND r.service_schema=$2 AND q.not_before IS NOT NULL
       AND q.queue_kind IN (2,4,5,6) ORDER BY q.not_before, q.queued_seq LIMIT 1),
    ({LEASE}))"""


def seed(pool, count, delay, leased):
    until = "NULL" if delay == "NULL" else f"'{CLOCK}'::timestamptz + {delay}"
    scope = f"'{pool}' || n::text"
    work = "gen_random_uuid()" if leased else "NULL"
    expiration = until if leased else "NULL"
    runs = f"""
        INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
        SELECT 'tenant', {scope}, 1 FROM generate_series(1,{count}) n;
        INSERT INTO bifrost_server.workflow_run
            (tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest,
             generation, revision, status, service_schema, active_work_id, lease_id, lease_expires_at)
        SELECT 'tenant', 'Review', 1, {scope}, gen_random_uuid(), 'deployment', 'digest',
               1, 1, 'Running', '{pool}', {work}, {work}, {expiration}
        FROM generate_series(1,{count}) n;
    """
    if leased:
        return runs + f"""
            INSERT INTO bifrost_server.workflow_slot
            SELECT tenant,active_work_id,gen_random_uuid(),'{pool}',workflow_name,workflow_version,
                   scope,clock_timestamp() FROM bifrost_server.workflow_run WHERE service_schema='{pool}';
        """
    return runs + f"""
        INSERT INTO bifrost_server.workflow_queue
            (pool,tenant,workflow_name,workflow_version,scope,invocation_id,queued_at,not_before)
        SELECT '{pool}','tenant','Review',1,{scope},gen_random_uuid(),clock_timestamp(),{until}
        FROM generate_series(1,{count}) n;
    """


def sample(sql, name, unrelated, blocks, calls):
    delay, count, expected = CASES[name]
    setup = seed("noise", unrelated, "interval '-1 min'", False)
    setup += seed("target", count, delay, name in ("lease", "orphan"))
    if name == "orphan":
        setup += """
            UPDATE bifrost_server.workflow_run SET status='Succeeded', lease_expires_at=NULL,
                lease_id=NULL, active_work_id=NULL WHERE service_schema='target';
            INSERT INTO bifrost_allocation.pool(pool,workflow_capacity,workflow_tenant_capacity,virtual_policy,active_count)
            VALUES ('target',1,1,'fifo:1',1);
            INSERT INTO bifrost_allocation.pool_tenant_active(pool,tenant,active_count)
            VALUES ('target','tenant',1);
        """
    old = HORIZON.read_text().split('private const string ReadTimedHorizonSql = """')[1].split('"""')[0]
    setup += f"""
        ANALYZE bifrost_allocation.generation;
        ANALYZE bifrost_server.workflow_run;
        ANALYZE bifrost_server.workflow_queue;
        ANALYZE bifrost_server.workflow_slot;
        SET plan_cache_mode='force_generic_plan';
        PREPARE resident(text,text,uuid[],uuid[]) AS {old};
        PREPARE scan(text,text,timestamptz) AS {SCAN};
        PREPARE split(text,text,timestamptz) AS {SPLIT};
        PREPARE deployment(text) AS
            SELECT CASE WHEN wake_at = observed_at THEN '{CLOCK}'::timestamptz ELSE wake_at END
            FROM bifrost_server.read_wake_plan_v1($1, ARRAY[$1], ARRAY[1], ARRAY[1], ARRAY[]::text[], NULL, 'test');
        EXECUTE resident('target','target','{{}}','{{}}');
    """
    for arm in ("scan", "split"):
        setup += f"EXECUTE {arm}('target','target','{CLOCK}');\n"
    setup += "EXECUTE deployment('target');\n"
    rows = sql(setup).splitlines()
    baseline, scan, split, deployment = rows[-4:]
    if scan != split or scan != deployment or scan != ("" if expected is None else f"2030-01-01 00:{expected//60:02}:00+00"):
        raise ValueError(f"mismatched {name}: {baseline!r}, {scan!r}, {split!r}, {deployment!r}")
    # Retain cold and warm plans separately. Timing windows start after warmup.
    # The deployment arm includes every enabled non-calendar source.
    setup = setup[setup.index("SET plan_cache_mode"):setup.index("EXECUTE resident")]
    results = {"case": name, "unrelated": unrelated, "resident": baseline, "due": scan}
    # Record the first plan and the same query after repeated reads, then check it
    # again after vacuum updates statistics. Fresh writes must be visible immediately.
    inspect = "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON) EXECUTE deployment('target');"
    fresh = json.loads(sql(setup + inspect))[0]
    results["deployment_fresh"] = fresh
    results["fresh_buffers"] = fresh["Plan"]["Shared Hit Blocks"] + fresh["Plan"]["Shared Read Blocks"]
    recent = setup + "\n\\o /dev/null\n" + "EXECUTE deployment('target');\n" * 8 + "\n\\o\n" + inspect
    before_vacuum = json.loads(sql(recent))[0]
    results["deployment_before_vacuum"] = before_vacuum
    results["recent_buffers"] = before_vacuum["Plan"]["Shared Hit Blocks"] + before_vacuum["Plan"]["Shared Read Blocks"]
    sql("VACUUM (ANALYZE) bifrost_server.workflow_run;")
    if sql(setup + "EXECUTE deployment('target');").strip() != scan:
        raise ValueError(f"Deployment changed after vacuum: {name}")
    formats = {"resident": "('target','target','{}','{}')",
               "scan": f"('target','target','{CLOCK}')",
               "split": f"('target','target','{CLOCK}')",
               "deployment": "('target')"}
    order = [*formats, *reversed(formats)] * blocks
    for arm, params in formats.items():
        command = f"EXECUTE {arm}{params};"
        explain = "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON) " + command
        results[arm + "_cold"] = json.loads(sql(setup + explain))[0]
        warm = setup + "\n\\o /dev/null\n" + (command + "\n") * 8 + "\\o\n" + explain
        plan = json.loads(sql(warm))[0]
        results[arm + "_warm"] = plan
        results[arm + "_buffers"] = plan["Plan"]["Shared Hit Blocks"] + plan["Plan"]["Shared Read Blocks"]
    program = setup + "\n\\o /dev/null\n"
    for arm, params in formats.items():
        program += f"EXECUTE {arm}{params};\n" * 8
    program += "\\timing on\n"
    for arm in order:
        program += f"EXECUTE {arm}{formats[arm]};\n" * calls
    data = [float(x) * 1000 for x in re.findall(r"Time: ([0-9.]+) ms", sql(program))]
    if len(data) != calls * len(order):
        raise ValueError(f"Expected {calls * len(order)} timing rows, received {len(data)}")
    for arm in formats:
        windows = [data[i*calls:(i+1)*calls] for i, a in enumerate(order) if a == arm]
        medians = [statistics.median(w) for w in windows]
        results[arm + "_us"] = {
            "median": statistics.median(medians),
            "p95": statistics.quantiles(sum(windows, []), n=100, method="inclusive")[94],
            "p99": statistics.quantiles(sum(windows, []), n=100, method="inclusive")[98],
            "median_cv": round(statistics.pstdev(medians) / statistics.mean(medians), 4),
            "windows": medians,
        }
        results[arm + "_raw_us"] = windows
    sql("""
        TRUNCATE bifrost_server.workflow_queue, bifrost_server.workflow_slot, bifrost_server.workflow_run;
        DELETE FROM bifrost_allocation.generation;
        DELETE FROM bifrost_allocation.pool_tenant_active WHERE pool='target';
        DELETE FROM bifrost_allocation.pool WHERE pool='target';
    """)
    return results


def projection_screen(sql, blocks, calls):
    """One deployment, one writer kind. The cached arm serializes updates and recomputes before commit.

    This measures the read/write exchange rate. Other writers deliberately do not participate.
    A stale projection is unsafe, even when the one-writer benchmark wins on latency.
    """
    read = "SELECT wake_at FROM bifrost_server.read_wake_plan_v1('target', '{target}', '{1}', '{1}', '{}', NULL, 'test')"
    sql(seed("target", 1, "interval '5 min'", False) + f"""
        CREATE TABLE bench_minimum (deployment text PRIMARY KEY, due timestamptz);
        INSERT INTO bench_minimum VALUES ('target', ({read}));
        CREATE FUNCTION bench_write(materialize boolean) RETURNS void LANGUAGE plpgsql AS $$
        BEGIN
            IF materialize THEN
                PERFORM FROM bench_minimum WHERE deployment='target' FOR UPDATE;
            END IF;
            UPDATE bifrost_server.workflow_queue SET not_before=not_before + interval '1 ms' WHERE pool='target';
            IF materialize THEN
                UPDATE bench_minimum SET due=({read}) WHERE deployment='target';
            END IF;
        END $$;
        ANALYZE bifrost_allocation.generation;
        ANALYZE bifrost_server.workflow_run;
        ANALYZE bifrost_server.workflow_queue;
        ANALYZE bench_minimum;
    """)
    cached = "SELECT due FROM bench_minimum WHERE deployment='target'"
    compare = f"SELECT ({cached}) IS NOT DISTINCT FROM ({read});"
    evidence = sql(f"""
        BEGIN;
        SELECT bench_write(true);
        {compare}
        ROLLBACK;
        {compare}
        BEGIN;
        UPDATE bifrost_server.workflow_queue SET not_before=NULL WHERE pool='target';
        {compare}
        ROLLBACK;
        {compare}
    """).split()
    if evidence != ["t", "t", "f", "t"]:
        raise ValueError(f"Projection or bypass negative control failed: {evidence}")
    windows = {}
    for op, arms in [("read", (read, cached)), ("write", ("SELECT bench_write(false)", "SELECT bench_write(true)"))]:
        for choice in [0, 1, 1, 0] * blocks:
            arm = "projected" if choice else "direct"
            query = arms[choice]
            # Restore equivalence after unprojected writes before each observation.
            program = rf"""
                SET plan_cache_mode='force_generic_plan';
                UPDATE bench_minimum SET due=({read}) WHERE deployment='target';
                PREPARE bench AS {query};
                \o /dev/null
                """ + "EXECUTE bench;\n" * 8 + r"""
                \o
                SELECT pg_current_wal_insert_lsn() AS before \gset
                \o /dev/null
                \timing on
                """ + "EXECUTE bench;\n" * calls + r"""
                \timing off
                \o
                SELECT pg_current_wal_insert_lsn() - :'before'::pg_lsn;
            """
            raw = sql(program)
            latency = [float(x) * 1000 for x in re.findall(r"Time: ([0-9.]+) ms", raw)]
            if len(latency) != calls:
                raise ValueError("Incomplete projection timing window")
            if choice and sql(compare).strip() != "t":
                raise ValueError("Projection diverged after a committed update")
            windows.setdefault(op + "_" + arm, []).append({
                "us": latency, "median_us": statistics.median(latency),
                "wal_bytes_per_call": int(raw.strip().splitlines()[-1]) / calls,
            })
    return {"equivalence": evidence, "windows": windows}


def projection_costs(windows, blocks):
    """Pair the two direct and two projected windows in each ABBA block."""
    if blocks <= 0 or any(len(group) != 2 * blocks for group in windows.values()):
        raise ValueError("Incomplete projection block")
    result = {}
    for operation, metric in (("read", "median_us"), ("write", "median_us"), ("write", "wal_bytes_per_call")):
        baseline = windows[operation + "_direct"]
        candidate = windows[operation + "_projected"]
        pairs = [(statistics.mean(w[metric] for w in baseline[i:i + 2]),
                  statistics.mean(w[metric] for w in candidate[i:i + 2])) for i in range(0, blocks * 2, 2)]
        if any(value <= 0 or not math.isfinite(value) for pair in pairs for value in pair):
            raise ValueError("Invalid projection measurement")
        logs = [math.log(b / a) for a, b in pairs]
        result[operation + "_" + metric] = {
            "ratio": math.exp(statistics.mean(logs)), "ci95": paired_interval(logs),
            "direct": statistics.median(w[metric] for w in baseline),
            "projected": statistics.median(w[metric] for w in candidate),
        }
    return result


def verify_slot_limits(sql, install):
    """Compare the deployed, execute-only scope with the actual grant under different limits."""
    stub = '[{"pool":"target","slots":1,"per_tenant":1}]'
    assert stub in install
    rejected = []
    for label, invalid in [
        ("empty", []),
        ("missing", [{"pool": "target", "slots": 2}]),
        ("zero", [{"pool": "target", "slots": 0, "per_tenant": 1}]),
        ("duplicate", json.loads(stub) * 2),
    ]:
        try:
            sql(install.replace(stub, json.dumps(invalid)))
        except RuntimeError as error:
            if "complete deployment scope" not in str(error):
                raise
            rejected.append(label)
        else:
            raise ValueError(f"Accepted invalid pool budgets: {label}")
    results = []
    for pending, slots, tenant_slots, tenant, expected in [
        (128, 1, 1, "b", 0), (128, 2, 1, "a", 0), (128, 2, 1, "b", 1),
        (1, 2, 2, "a", 1), (1, 3, 2, "a", 1),
    ]:
        limits = [{"pool": "target", "slots": slots, "per_tenant": tenant_slots},
                  {"pool": "other", "slots": 7, "per_tenant": 6}]
        sql(install.replace(stub, json.dumps(limits)))
        def enqueue(owner, scope):
            return f"""
                INSERT INTO bifrost_allocation.generation(tenant,scope,generation) VALUES ('{owner}','{scope}',1);
                INSERT INTO bifrost_server.workflow_run(tenant,workflow_name,workflow_version,scope,run_id,deployment_id,
                    graph_digest,generation,revision,status,service_schema)
                VALUES ('{owner}','job',1,'{scope}',gen_random_uuid(),'deployment','graph',1,1,'Running','target');
                INSERT INTO bifrost_server.workflow_checkpoint(revision,run_id,loop_iterations,state_envelope,generation)
                SELECT 1,run_id,'{{}}','{{}}',1 FROM bifrost_server.workflow_run WHERE scope='{scope}';
                INSERT INTO bifrost_server.workflow_queue(pool,tenant,workflow_name,workflow_version,scope,invocation_id,
                    queued_at,not_before,queue_kind)
                VALUES ('target','{owner}','job',1,'{scope}',gen_random_uuid(),clock_timestamp(),NULL,0);
            """
        grant = f"""
            SELECT count(*) FROM bifrost_server.claim_queued_leases_v2('target',{pending},{pending},
                {slots},{tenant_slots},interval '2 minutes',1,'fifo:1',false,'target');
        """
        observed = sql(f"""
            BEGIN;
            INSERT INTO bifrost_allocation.pool(pool,workflow_capacity,workflow_tenant_capacity,virtual_policy)
            VALUES ('target',{pending},{pending},'fifo:1');
            {enqueue("a", "first")}
            {grant}
            {enqueue(tenant, "second")}
            SET LOCAL ROLE probe_reader;
            SELECT wake_after_ms FROM bifrost_probe.read_wake_plan_v1();
            RESET ROLE;
            {grant}
            ROLLBACK;
        """).splitlines()
        if len(observed) != 3 or observed[0] != "1" or observed[2] != str(expected):
            raise ValueError(f"Unexpected claim {observed}")
        delay = int(observed[1])
        if not (delay == 0 if expected else 0 < delay <= 120000):
            raise ValueError(f"Wake and claim disagree {observed}")
        results.append(dict(pending=pending, slots=slots, per_tenant=tenant_slots,
                            tenant=tenant, delay_ms=delay, grants=expected))
    sql(install)
    return {"invalid": rejected, "observations": results}


def checkpoint_screen(sql, blocks, calls):
    """Measure the cold server probe when only a committed checkpoint can wake it."""
    reports = []
    for unrelated in (0, 10000):
        setup = f"""
            BEGIN;
            INSERT INTO bifrost_server.workflow_run
                (tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest,
                 generation, revision, status, updated_at)
            SELECT 'tenant', 'job', 1, n::text, gen_random_uuid(), 'deployment', 'graph', 1, 1,
                   CASE WHEN n=0 THEN 'Running' ELSE 'Succeeded' END,
                   statement_timestamp() - interval '5 seconds'
            FROM generate_series(0, {unrelated}) n;
            INSERT INTO bifrost_server.workflow_checkpoint
                (revision, run_id, loop_iterations, state_envelope, generation, staged_dispatch)
            SELECT 1, run_id, '{{}}', '{{}}', 1, '{{}}' FROM bifrost_server.workflow_run;
            ANALYZE bifrost_server.workflow_run;
            ANALYZE bifrost_server.workflow_checkpoint;
            SET LOCAL plan_cache_mode = force_generic_plan;
            PREPARE cold AS
                SELECT CASE WHEN wake_at IS NULL THEN 'idle' WHEN wake_at <= observed_at THEN 'ready' ELSE 'later' END
                FROM bifrost_server.read_wake_plan_v1('', ARRAY['target'], ARRAY[1], ARRAY[1], ARRAY[]::text[]);
        """
        # Every completed history also has a staged payload. It cannot force a wake.
        settle = "UPDATE bifrost_server.workflow_run SET status='Succeeded' WHERE scope='0';"
        if sql(setup + "EXECUTE cold;" + settle + "EXECUTE cold; ROLLBACK;").splitlines() != ["ready", "idle"]:
            raise ValueError("Server probe missed a checkpoint or revived a completed run")
        for name in ("staged", "settled"):
            prefix = setup + (settle if name == "settled" else "")
            explain = "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE cold;"
            plan = json.loads(sql(prefix + explain + "ROLLBACK;"))[0]
            hot = prefix + "\n\\o /dev/null\n" + "EXECUTE cold;\n" * 8
            warm = json.loads(sql(hot + "\\o\n" + explain + "ROLLBACK;"))[0]
            program = hot + "\\timing on\n"
            program += "EXECUTE cold;\n" * (blocks * calls) + "\\timing off\nROLLBACK;"
            data = [float(x) * 1000 for x in re.findall(r"Time: ([0-9.]+) ms", sql(program))]
            if len(data) != blocks * calls:
                raise ValueError("Incomplete server probe timings")
            reports.append(dict(case=name, unrelated=unrelated, plan=plan, warm=warm, raw_us=data,
                                median_us=statistics.median(data),
                                p95_us=statistics.quantiles(data, n=100, method="inclusive")[94],
                                p99_us=statistics.quantiles(data, n=100, method="inclusive")[98]))
    return reports


def verify_staged_dispatch(sql, install):
    """Only the owner reads the latest checkpoint. A caller sees just its recovery delay."""
    server = install.replace(r"\set service target", r"\set service ''")
    sql("\\set checkpoint_grace_ms 375\n" + server)
    observed = sql("""
        BEGIN;
        INSERT INTO bifrost_server.workflow_run
            (tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest,
             generation, revision, status, service_schema, updated_at)
        VALUES ('a','job',1,'staged',gen_random_uuid(),'deployment','graph',1,1,'Running','',
                clock_timestamp() + interval '1 minute');
        INSERT INTO bifrost_server.workflow_checkpoint
            (revision, run_id, loop_iterations, state_envelope, generation, staged_dispatch)
        SELECT 1, run_id, '{}', '{}', 1, '{}' FROM bifrost_server.workflow_run WHERE scope='staged';
        DO $$ BEGIN
            PERFORM set_config('test.staged', updated_at::text, true)
            FROM bifrost_server.workflow_run WHERE scope='staged';
        END $$;
        SELECT has_column_privilege('probe_owner','bifrost_server.workflow_checkpoint','staged_dispatch','SELECT'),
               has_column_privilege('probe_owner','bifrost_server.workflow_checkpoint','state_envelope','SELECT'),
               has_any_column_privilege('probe_reader','bifrost_server.workflow_checkpoint','SELECT');
        SET LOCAL ROLE probe_reader;
        SELECT wake_after_ms::bigint - floor(extract(epoch FROM
            (current_setting('test.staged')::timestamptz - statement_timestamp())) * 1000)
        FROM bifrost_probe.read_wake_plan_v1();
        RESET ROLE;
        UPDATE bifrost_server.workflow_run SET updated_at = clock_timestamp() - interval '1 second';
        SET LOCAL ROLE probe_reader;
        SELECT wake_after_ms FROM bifrost_probe.read_wake_plan_v1();
        ROLLBACK;
    """).splitlines()
    if observed != ["t|f|f", "375", "0"]:
        raise ValueError(f"Incorrect checkpoint access or recovery grace: {observed}")
    sql(install)
    return observed


def verify_reader(sql):
    """Exercise exactly the fixed, execute-only read used by the provider."""
    installer = (ROOT / "scripts/install-wake-probe.sql").read_text()
    sql("CREATE ROLE probe_owner NOLOGIN; CREATE ROLE probe_reader LOGIN; CREATE ROLE previous_reader LOGIN;")
    install = r"""
        \set owner probe_owner
        \set reader probe_reader
        \set service target
        \set limits '[{"pool":"target","slots":1,"per_tenant":1}]'
        \set queues '{inbox}'
        \set calendar ''
        \set budget 'test'
    """ + installer
    sql(install)
    sql(install)
    # A successful reinstall must not preserve a stale reader's access or
    # accept a login that has another way to read application data.
    unsafe_grants = []
    for name, setup, undo, expected in (
        ("stale-schema", "GRANT USAGE ON SCHEMA bifrost_probe TO previous_reader",
         "REVOKE USAGE ON SCHEMA bifrost_probe FROM previous_reader", "Remove unexpected grants"),
        ("stale-function", "GRANT EXECUTE ON FUNCTION bifrost_probe.read_wake_plan_v1() TO previous_reader",
         "REVOKE EXECUTE ON FUNCTION bifrost_probe.read_wake_plan_v1() FROM previous_reader", "Remove unexpected grants"),
        ("grant-option", "GRANT USAGE ON SCHEMA bifrost_probe TO probe_reader WITH GRANT OPTION",
         "REVOKE GRANT OPTION FOR USAGE ON SCHEMA bifrost_probe FROM probe_reader", "Remove unexpected grants"),
        ("raw-column", "GRANT SELECT(scope) ON bifrost_server.workflow_run TO probe_reader",
         "REVOKE SELECT(scope) ON bifrost_server.workflow_run FROM probe_reader", "A dedicated NOLOGIN"),
        ("application", "CREATE SCHEMA app; GRANT USAGE ON SCHEMA app TO probe_reader",
         "DROP SCHEMA app", "A dedicated NOLOGIN"),
        ("ddl", "GRANT CREATE ON SCHEMA public TO probe_reader",
         "REVOKE CREATE ON SCHEMA public FROM probe_reader", "A dedicated NOLOGIN"),
    ):
        sql(setup + ";")
        try:
            sql(install)
        except RuntimeError as exc:
            if expected not in str(exc):
                raise
            unsafe_grants.append(name)
        else:
            raise ValueError("Accepted unsafe probe grant: " + name)
        finally:
            sql(undo + ";")
    sql(install)
    result = sql("""
        BEGIN;
        SET LOCAL ROLE probe_reader;
        SELECT has_schema_privilege(current_user, 'bifrost_server', 'USAGE'),
               has_schema_privilege(current_user, 'bifrost_allocation', 'USAGE'),
               has_schema_privilege(current_user, 'bifrost_probe', 'CREATE');
        SELECT coalesce(wake_after_ms, 'idle') FROM bifrost_probe.read_wake_plan_v1();
        RESET ROLE;
        INSERT INTO bifrost_allocation.internal_message
            (service_schema, message_id, queue_name, message_kind, payload, not_before)
        VALUES ('target', gen_random_uuid(), 'other', 'test', '{}', now()),
               ('target', gen_random_uuid(), 'inbox', 'test', '{}', now()+interval '1 hour');
        SET LOCAL ROLE probe_reader;
        SELECT wake_after_ms FROM bifrost_probe.read_wake_plan_v1();
        RESET ROLE;
        UPDATE bifrost_allocation.internal_message SET not_before = 'infinity';
        SET LOCAL ROLE probe_reader;
        SELECT wake_after_ms FROM bifrost_probe.read_wake_plan_v1();
        RESET ROLE;
        UPDATE bifrost_allocation.internal_message SET not_before = '-infinity';
        SET LOCAL ROLE probe_reader;
        SELECT wake_after_ms FROM bifrost_probe.read_wake_plan_v1();
        RESET ROLE;
        UPDATE bifrost_allocation.internal_message SET not_before = now();
        SET LOCAL ROLE probe_reader;
        SELECT wake_after_ms FROM bifrost_probe.read_wake_plan_v1();
        ROLLBACK;
    """).splitlines()
    if (len(result) != 6 or result[:2] != ["f|f|f", "idle"] or not 0 < int(result[2]) <= 3600000
            or result[3:] != ["31536000000", "0", "0"]):
        raise ValueError(f"Restricted reader returned {result}")
    # Check that missing, contradictory or unclocked evidence can never become idle at
    # the restricted boundary. Roll back each function replacement on this private cluster.
    rejected = []
    for name, rows, error in (
        ("missing", "SELECT now(), NULL::timestamptz WHERE false", "P0002"),
        ("conflicting", "SELECT now(), now() UNION ALL SELECT now(), NULL", "P0003"),
        ("unclocked", "SELECT NULL::timestamptz, NULL::timestamptz", "P0001"),
        ("infinite-clock", "SELECT 'infinity'::timestamptz, NULL::timestamptz", "P0001"),
    ):
        sql(f"""
            BEGIN;
            CREATE OR REPLACE FUNCTION bifrost_server.read_wake_plan_v1(
                service_key text, pools text[], pool_slots integer[], tenant_slots integer[],
                queues text[], schedule_service text DEFAULT NULL, supervisor_budget text DEFAULT NULL,
                checkpoint_grace interval DEFAULT interval '2 seconds')
            RETURNS TABLE(observed_at timestamptz, wake_at timestamptz)
            LANGUAGE sql STABLE AS $fn$ {rows} $fn$;
            SET LOCAL ROLE probe_reader;
            DO $$
            BEGIN
                PERFORM wake_after_ms FROM bifrost_probe.read_wake_plan_v1();
                RAISE EXCEPTION USING ERRCODE = 'XX000', MESSAGE = 'Invalid plan accepted';
            EXCEPTION WHEN SQLSTATE '{error}' THEN NULL;
            END $$;
            ROLLBACK;
        """)
        rejected.append(name)
    return {"installer": hashlib.sha256(installer.encode()).hexdigest(), "refused_grants": unsafe_grants,
            "observations": result, "rejected": rejected, "capacity": verify_slot_limits(sql, install),
            "staged": verify_staged_dispatch(sql, install)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bin", required=True, type=Path)
    parser.add_argument("--schema", type=Path, required=True, help="schema-only dump of migrated test database")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--blocks", type=int, default=4)
    parser.add_argument("--calls", type=int, default=50)
    args = parser.parse_args()
    if args.blocks < 1 or args.calls < 2:
        parser.error("use at least one block and two calls per window")
    environment = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
    environment["LC_ALL"] = "C"
    with tempfile.TemporaryDirectory(prefix="wake-") as path:
        home = Path(path)
        def run(binary, *opts, stdin=None):
            result = subprocess.run([args.pg_bin / binary, *opts], input=stdin, text=True,
                                    capture_output=True, env=environment, cwd=home, timeout=180)
            if result.returncode:
                raise RuntimeError(f"{binary}: {result.stderr[-1500:]}")
            return result.stdout
        def sql(program):
            return run("psql", "-XqAt", "-h", path, "-p", "54781", "-d", "postgres",
                       "-v", "ON_ERROR_STOP=1", stdin="SET timezone='UTC';\n" + program)
        run("initdb", "-D", "store", "--locale=C", "-E", "UTF8", "-A", "trust")
        run("pg_ctl", "-D", "store", "-l", "pg.log", "-o",
            f"-c listen_addresses='' -p 54781 -k {path}", "-w", "start")
        try:
            schema = args.schema.read_text()
            sql(schema)
            report = {"reader": verify_reader(sql),
                      "server": run("postgres", "--version").strip(),
                      "source": hashlib.sha256(HORIZON.read_bytes()).hexdigest(),
                      "schema": hashlib.sha256(schema.encode()).hexdigest(),
                      "blocks": args.blocks, "calls": args.calls, "results": []}
            report["checkpoints"] = checkpoint_screen(sql, args.blocks, args.calls)
            for unrelated in (0, 10000):
                for name in CASES:
                    row = sample(sql, name, unrelated, args.blocks, args.calls)
                    report["results"].append(row)
                    print(name, unrelated, *(row[k + "_us"]["median"] for k in ("resident", "scan", "split", "deployment")),
                          flush=True)
            report["projection"] = projection_screen(sql, args.blocks, args.calls)
            report["projection"]["summary"] = projection_costs(report["projection"]["windows"], args.blocks)
            args.out.write_text(json.dumps(report, indent=2) + "\n")
        finally:
            run("pg_ctl", "-D", "store", "-m", "fast", "-w", "stop")


if __name__ == "__main__":
    main()
