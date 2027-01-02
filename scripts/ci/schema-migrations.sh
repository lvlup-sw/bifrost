#!/usr/bin/env bash
# Requires a disposable local PostgreSQL service with createdb and psql, and an installed tool.
set -euo pipefail
: "${SCHEMA_TEST_INDEPENDENT_CONTAINER:?Set the independent PostgreSQL witness container id}"
: "${SCHEMA_TEST_CONTAINER:?Set the disposable PostgreSQL container id}"
: "${SCHEMA_TEST_CONNECTION:?Set the PostgreSQL connection string without a Database key}"
: "${SCHEMA_TEST_TOOL:?Set the path to the installed bifrost-schema executable}"
engine=${SCHEMA_TEST_ENGINE:-docker}
pg=("$engine" exec -i "$SCHEMA_TEST_CONTAINER")
root=$(git rev-parse --show-toplevel)
fixtures="$root/tests/Bifrost.Durable.Tests/Fixtures/SchemaBeforeEf"
suffix="${BASHPID}_$RANDOM"
template_db="bifrost_schema_template_$suffix"
candidate_db="bifrost_schema_candidate_$suffix"
test_role="bifrost_schema_dml_$suffix"
legacy_logs=$(mktemp -d)
legacy_pids=()
preflight_pid=
sql() { "${pg[@]}" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d "$1" "${@:2}"; }
create() { "${pg[@]}" createdb -U postgres "$@"; }
drop() { "${pg[@]}" dropdb -U postgres --if-exists "$1"; }
cleanup() {
    local pid
    for pid in "${legacy_pids[@]}"; do
        kill "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    done
    if [[ -n "$preflight_pid" ]]; then
        kill "$preflight_pid" 2>/dev/null || true
        wait "$preflight_pid" 2>/dev/null || true
        cat "$legacy_logs/preflight.log" >&2
    fi
    rm -rf -- "$legacy_logs"
    drop "$candidate_db"
    drop "$template_db"
    sql postgres -c "DROP ROLE IF EXISTS $test_role"
}
trap cleanup EXIT

run_tool() {
    BIFROST_SCHEMA_CONNECTION="$SCHEMA_TEST_CONNECTION;Database=$candidate_db" "$SCHEMA_TEST_TOOL" "$@"
}
reject() {
    if "$@"; then
        echo "Expected failure: $*" >&2
        exit 1
    fi
}
target_for() { run_tool plan "$1" | jq -er '.Plan.Target'; }
assert_current() { run_tool status "$1" | jq -e '.Plan.State=="current"' >/dev/null; }
seed_intent() {
    sql "$1" <<'SQL'
INSERT INTO bifrost_allocation.generation VALUES ('tenant','scope',1);
INSERT INTO bifrost_allocation.intent
(tenant,invocation_id,scope,generation,pool,operation_key,request_fingerprint,payload,deadline)
VALUES ('tenant','00000000-0000-0000-0000-000000000001','scope',1,'pool','delivery',decode(repeat('ab',32),'hex'),'original',now()+interval '1 day');
SQL
}

# The preflight matrix owns a separate database and reader role. Run it beside the
# legacy stores and require both results before the populated workflow upgrade.
bash "$root/scripts/ci/workflow-preflight.sh" >"$legacy_logs/preflight.log" 2>&1 &
preflight_pid=$!

export BIFROST_SCHEMA_WORKLOAD_SYSTEM
BIFROST_SCHEMA_WORKLOAD_SYSTEM=$("$engine" exec "$SCHEMA_TEST_INDEPENDENT_CONTAINER" psql -XAtq -U postgres -c 'SELECT system_identifier FROM pg_control_system()')
create "$candidate_db"
same_system=$(sql "$candidate_db" -c 'SELECT system_identifier FROM pg_control_system()')
[[ "$same_system" != "$BIFROST_SCHEMA_WORKLOAD_SYSTEM" ]]
BIFROST_SCHEMA_WORKLOAD_SYSTEM="$same_system" reject run_tool apply catalog 20261204000001_InitialCatalog
[[ $(sql "$candidate_db" -c "SELECT to_regnamespace('bifrost_recovery') IS NULL") == t ]]
for store in allocator effects scheduler control catalog runner; do
    target=$(target_for "$store")
    case "$store" in
        allocator)
            catalog=$(run_tool plan allocator | jq -ec '.Plan.Apply | select(length >= 2)')
            run_tool apply allocator 20261204000002_AllocationAndRetention
            run_tool plan allocator | jq -e --argjson catalog "$catalog" '.Plan.State=="pending" and .Plan.Apply==$catalog[1:]' >/dev/null
            run_tool apply allocator "$target"
            reject run_tool apply allocator 20261204000002_AllocationAndRetention
            ;;
        runner)
            run_tool apply "$store" "$target" & first=$!
            run_tool apply "$store" "$target"
            wait "$first"
            ;;
        *) run_tool apply "$store" "$target" ;;
    esac
    assert_current "$store"
done
create "$template_db"
bash "$root/tests/legacy-approval-drain/verify-dependencies.sh" "$template_db"
drop "$template_db"
bash "$root/tests/legacy-approval-drain/verify.sh" "$candidate_db"
drop "$candidate_db"

verify_legacy_store() (
    store=$1
    template_db="${template_db}_$store"
    candidate_db="${candidate_db}_$store"
    trap 'drop "$candidate_db"; drop "$template_db"' EXIT
    create "$template_db"
    if [[ "$store" == effects ]]; then
        for file in "$fixtures"/allocator/*.sql; do sql "$template_db" --single-transaction -f - <"$file"; done
        seed_intent "$template_db"
    fi
    count=0
    for file in "$fixtures/$store"/*.sql; do
        sql "$template_db" --single-transaction -f - <"$file"
        (( count += 1 ))
        if [[ "$count" == 1 ]]; then
            case "$store" in
                allocator) seed_intent "$template_db"; check="SELECT payload='original' FROM bifrost_allocation.intent" ;;
                effects)
                    sql "$template_db" -c "INSERT INTO bifrost_effects.review_case(tenant,scope,generation,invocation_id,case_id,kind) VALUES('tenant','scope',1,'00000000-0000-0000-0000-000000000001','00000000-0000-0000-0000-000000000002',0)"
                    check="SELECT revision=1 FROM bifrost_effects.review_case" ;;
                scheduler)
                    sql "$template_db" -c "INSERT INTO bifrost_schedule.schedule VALUES('svc','tenant','schedule',1,'digest',NULL,'{}')"
                    check="SELECT fingerprint='digest' FROM bifrost_schedule.schedule" ;;
                control)
                    sql "$template_db" -c "INSERT INTO bifrost_recovery_control.installation VALUES('installation','workload',7,2)"
                    check="SELECT epoch=7 AND phase=2 FROM bifrost_recovery_control.installation" ;;
                catalog)
                    sql "$template_db" -c "INSERT INTO bifrost_recovery.point VALUES('source',1,'0/CAFE',decode('b0','hex'),repeat('a',64),now()+interval '1 day',now())"
                    check="SELECT encode(payload,'hex')='b0' FROM bifrost_recovery.point" ;;
                runner)
                    sql "$template_db" -c "INSERT INTO bifrost_worker_runner.launch(launch_id,request,deployment) VALUES('00000000-0000-0000-0000-000000000001','{}','{}')"
                    check="SELECT NOT stopping FROM bifrost_worker_runner.launch" ;;
            esac
        fi
        if [[ "$file" == *012_ExternalRecheck.sql ]]; then
            sql "$template_db" -c 'UPDATE bifrost_allocation.intent SET external_recheck_at=now()'
        fi
        if [[ "$file" == *014_LeaseProvenance.sql ]]; then
            sql "$template_db" <<'SQL'
INSERT INTO bifrost_allocation.pool(pool,workflow_capacity,workflow_tenant_capacity) VALUES ('pool',64,16);
INSERT INTO bifrost_allocation.workflow_pending(tenant,invocation_id,pool,priority)
SELECT tenant,invocation_id,pool,17 FROM bifrost_allocation.intent;
SQL
            check="SELECT p.virtual_time IS NULL AND p.priority=17 AND pool.virtual_policy IS NULL AND i.payload='original' FROM bifrost_allocation.workflow_pending p JOIN bifrost_allocation.pool pool USING(pool) JOIN bifrost_allocation.intent i USING(tenant,invocation_id)"
        fi
        create -T "$template_db" "$candidate_db"
        plan=$(run_tool plan "$store")
        jq -e --argjson count "$count" '.Plan.State=="legacy" and (.Plan.Adopt | length)==$count' <<<"$plan" >/dev/null
        run_tool apply "$store" "$(jq -r '.Plan.Target' <<<"$plan")"
        assert_current "$store"
        [[ $(sql "$candidate_db" -c "$check") == t ]]
        if [[ "$file" == *012_ExternalRecheck.sql ]]; then
            [[ $(sql "$candidate_db" -c 'SELECT supervisor_waiting AND ever_leased IS NULL FROM bifrost_allocation.intent') == t ]]
            sql "$candidate_db" -c "UPDATE bifrost_allocation.intent SET work_id=gen_random_uuid(),admitted_at=now(),lease_id=gen_random_uuid(),lease_expires_at=now()+interval '1 minute'"
            [[ $(sql "$candidate_db" -c 'SELECT ever_leased FROM bifrost_allocation.intent') == t ]]
        fi
        echo "Adopted $store $(basename "$file") and retained its data"
        drop "$candidate_db"
    done
)

# The allocator has most of the fixtures. Check the other independent stores alongside it.
verify_legacy_store allocator >"$legacy_logs/allocator.log" 2>&1 &
legacy_pids+=($!)
(
    for store in effects scheduler control catalog runner; do
        verify_legacy_store "$store"
    done
) >"$legacy_logs/other.log" 2>&1 &
legacy_pids+=($!)
legacy_status=0
for pid in "${legacy_pids[@]}"; do
    wait "$pid" || legacy_status=$?
done
legacy_pids=()
cat "$legacy_logs/allocator.log" "$legacy_logs/other.log"
(( legacy_status == 0 )) || exit "$legacy_status"

# A v4.0.0 database keeps its strategos_* schemas. Apply renames each store, rewrites routine bodies that name it,
# and must reproduce the current fingerprint. Effects waits for the allocator because its routines name it.
v4_fixture="$root/tests/Bifrost.Durable.Tests/Fixtures/SchemaV4/v4.0.0.sql"
create "$candidate_db"
sql "$candidate_db" --single-transaction -f - <"$v4_fixture"
for store in allocator effects scheduler control catalog runner; do
    run_tool plan "$store" | jq -e '.Plan.State=="rename" and (.Plan.RenameFrom|startswith("strategos_")) and (.Plan.Adopt|length)==0' >/dev/null
done
reject run_tool apply effects "$(target_for effects)"
[[ $(sql "$candidate_db" -c "SELECT to_regnamespace('strategos_effects') IS NOT NULL AND to_regnamespace('bifrost_effects') IS NULL") == t ]]
for store in allocator effects scheduler control catalog runner; do
    run_tool apply "$store" "$(target_for "$store")"
    assert_current "$store"
done
[[ $(sql "$candidate_db" -c "SELECT count(*) FROM pg_namespace WHERE nspname LIKE 'strategos%'") == 0 ]]
[[ $(sql "$candidate_db" -c "SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname LIKE 'bifrost%' AND p.prosrc LIKE '%strategos%'") == 0 ]]
[[ $(sql "$candidate_db" -c "SELECT payload='original' FROM bifrost_allocation.intent") == t ]]
[[ $(sql "$candidate_db" -c "SELECT revision=1 FROM bifrost_effects.review_case") == t ]]
[[ $(sql "$candidate_db" -c "SELECT epoch=7 AND phase=2 FROM bifrost_recovery_control.installation") == t ]]
[[ $(sql "$candidate_db" -c "SELECT encode(payload,'hex')='b0' FROM bifrost_recovery.point") == t ]]
[[ $(sql "$candidate_db" -c "SELECT NOT stopping FROM bifrost_worker_runner.launch") == t ]]
sql "$candidate_db" -c "INSERT INTO bifrost_schedule.schedule(service,tenant,schedule_key,generation,fingerprint,body) VALUES('svc','tenant','renamed',1,'digest','{}')"
[[ $(sql "$candidate_db" -c "SELECT count(*) FROM bifrost_schedule.calendar_change WHERE schedule_key='renamed'") == 1 ]]
drop "$candidate_db"
create "$candidate_db"
sql "$candidate_db" --single-transaction -f - <"$v4_fixture"
run_tool apply runner "$(target_for runner)"
sql "$candidate_db" -c "CREATE SCHEMA strategos_worker_runner"
if dual=$(run_tool plan runner 2>&1); then
    echo "Expected failure: plan runner with both schemas" >&2
    exit 1
fi
grep -Fq "Both strategos_worker_runner (v4.0.0) and bifrost_worker_runner exist" <<<"$dual"
drop "$candidate_db"
echo "Renamed every v4.0.0 store and retained its data"

# Pre-v10 rejections contain no recorded cause. A generic rejection must survive the scheduler upgrade as unknown.
create "$candidate_db"
run_tool apply scheduler 20261204000009_CleanupFence
sql "$candidate_db" <<'SQL'
INSERT INTO bifrost_schedule.schedule VALUES('svc','tenant','scheduled',1,'digest',NULL,'{}');
INSERT INTO bifrost_schedule.occurrence(id,service,tenant,schedule_key,generation,nominal_at,deadline,available_at,body,disposition)
VALUES ('old-rejection','svc','tenant','scheduled',1,now(),now()+interval '1 hour',now(),'{}',4);
SQL
run_tool apply scheduler 20261204000010_OccurrenceReason
run_tool apply scheduler 20261204000011_ScheduleChangeHistory
run_tool apply scheduler 20261204000012_RuntimeCalendarRequests
run_tool apply scheduler 20261204000013_CalendarOwnership
run_tool apply scheduler 20261204000014_CalendarReplica
assert_current scheduler
[[ $(sql "$candidate_db" -c "SELECT count(*) FROM bifrost_schedule.calendar_change") == 0 ]]
[[ $(sql "$candidate_db" -c "SELECT reason IS NULL AND disposition=4 FROM bifrost_schedule.occurrence WHERE id='old-rejection'") == t ]]
echo "Retained the prior rejection and its unknown cause across scheduler EF9 to EF10"
drop "$candidate_db"

# A database already owned by EF retains its populated queue, receipt and active lease across v15.
create "$candidate_db"
run_tool apply allocator 20261204000014_LeaseProvenance
[[ $(sql "$candidate_db" -c 'SELECT count(*) FROM bifrost_allocator_history.history') == 13 ]]
SCHEMA_TEST_EF14_CONNECTION="$SCHEMA_TEST_CONNECTION;Database=$candidate_db" \
    dotnet "$root/tests/Bifrost.Durable.Tests/bin/Release/net10.0/Bifrost.Durable.Tests.dll" \
    --treenode-filter '/*/*/VirtualPrioritySchemaUpgradeTests/PopulatedEf14HandsOverPendingWorkReceiptAndLiveLeaseToEf15'
[[ $(sql "$candidate_db" -c 'SELECT max(version) FROM bifrost_allocation.migration') == 15 ]]
# EF15 may contain an admitted item with a live EF14 lease and a virtual-time pending row.
sql "$candidate_db" -c "UPDATE bifrost_allocation.workflow_pending SET virtual_time=4123"
run_tool apply allocator 20261204000016_FirstGrantEligibility
run_tool apply allocator 20261204000017_WorkHistory
run_tool apply allocator 20261204000018_KeyedPriority
sql "$candidate_db" <<'SQL'
INSERT INTO bifrost_allocation.generation VALUES ('turn-tenant','turn-scope',1);
INSERT INTO bifrost_allocation.pool(pool,workflow_capacity,workflow_tenant_capacity,fairness_pending,fairness_concurrency)
VALUES ('turn-pool',64,16,16,1);
WITH visits AS (
    INSERT INTO bifrost_allocation.intent(tenant,invocation_id,scope,generation,pool,operation_key,request_fingerprint,payload,deadline,fairness_key)
    SELECT 'turn-tenant',gen_random_uuid(),'turn-scope',1,'turn-pool',job,decode(repeat('ab',32),'hex'),'input',now()+interval '1 hour',job
    FROM unnest(ARRAY['hot','cold']) job RETURNING *)
INSERT INTO bifrost_allocation.workflow_pending(tenant,invocation_id,pool,priority,key_turn)
SELECT tenant,invocation_id,pool,3,CASE WHEN fairness_key='hot' THEN 50 END FROM visits;
SQL
run_tool apply allocator 20261204000019_IndexedKeyTurns
[[ $(sql "$candidate_db" -c "SELECT count(*)=2 AND count(*) FILTER (WHERE key='hot' AND last_turn=50)=1 FROM bifrost_allocation.workflow_key_turn WHERE pool='turn-pool'") == t ]]
[[ $(sql "$candidate_db" -c "SELECT bool_and(dispatch_scope='turn-scope' AND dispatch_generation=1 AND dispatch_stripe=0) FROM bifrost_allocation.workflow_pending WHERE pool='turn-pool'") == t ]]
run_tool apply allocator 20261204000020_SetBasedWorkflowDispatch
[[ $(sql "$candidate_db" -c "SELECT count(*)=2 AND count(*) FILTER (WHERE key='hot' AND last_turn=50)=1 AND count(*) FILTER (WHERE key='cold' AND last_turn=0)=1 FROM bifrost_allocation.workflow_key_turn WHERE pool='turn-pool'") == t ]]
[[ $(sql "$candidate_db" -c "SELECT bool_and(dispatch_rank=-3 AND dispatch_scope='turn-scope' AND dispatch_generation=1 AND dispatch_stripe=0) FROM bifrost_allocation.workflow_pending WHERE pool='turn-pool'") == t ]]
run_tool apply allocator 20261204000021_StripeShardedRelaxedDispatch
[[ $(sql "$candidate_db" -c "SELECT count(*)=0 FROM bifrost_allocation.pool_shard") == t ]]
[[ $(sql "$candidate_db" -c "SELECT bool_and(dispatch_rank=-3 AND dispatch_scope='turn-scope' AND dispatch_generation=1 AND dispatch_stripe=0) FROM bifrost_allocation.workflow_pending WHERE pool='turn-pool'") == t ]]
run_tool apply allocator 20261204000022_CompactDispatchWal
run_tool apply allocator 20261225000055_DropCoordinatorRecord
sql "$candidate_db" <<'SQL'
INSERT INTO bifrost_allocation.work_result (service_schema, result_id, payload)
VALUES ('migration', 'raw', jsonb_build_object(
    'Id', 'raw', 'Address', '{"Tenant":"orders"}'::jsonb, 'ActivationId', 'a', 'Schema', 'v1',
    'Digest', 'original', 'Json', '{"longer":1.00e+2, "a":"abcdef"}')),
       ('migration', 'structured', '{"Id":"structured","Json":"","Payload":{"a":true}}'::jsonb);
SQL
run_tool apply allocator "$(target_for allocator)"
assert_current allocator
[[ $(sql "$candidate_db" <<'SQL'
WITH results AS (
    SELECT result_id, convert_from(payload, 'UTF8')::json AS doc
    FROM bifrost_allocation.work_result WHERE service_schema='migration'
)
SELECT count(*)=2 AND bool_and(doc->'Json' IS NULL AND coalesce(CASE result_id
    WHEN 'raw' THEN (doc->'Payload')::text = '{"longer":1.00e+2, "a":"abcdef"}'
        AND doc->>'Digest'='original' AND doc#>>'{Address,Tenant}'='orders'
    WHEN 'structured' THEN (doc->'Payload')::jsonb = '{"a":true}'::jsonb
    ELSE false END, false)) FROM results;
SQL
) == t ]]
[[ $(sql "$candidate_db" -c "SELECT count(*) FROM bifrost_allocation.work_history") == 0 ]]
[[ $(sql "$candidate_db" -c "SELECT bool_and(first_grant_after IS NULL) AND count(*)=2 FROM bifrost_allocation.intent WHERE tenant='old-tenant'") == t ]]
[[ $(sql "$candidate_db" -c "SELECT virtual_time=4123 FROM bifrost_allocation.workflow_pending WHERE tenant='old-tenant'") == t ]]
SCHEMA_TEST_HANDOVER_CURRENT_CONNECTION="$SCHEMA_TEST_CONNECTION;Database=$candidate_db" \
    dotnet "$root/tests/Bifrost.Durable.Tests/bin/Release/net10.0/Bifrost.Durable.Tests.dll" \
    --treenode-filter '/*/*/VirtualPrioritySchemaUpgradeTests/HandedOverEf14LeaseCompletesOnlyWithItsOwnLeaseOnTheCurrentStore'
[[ $(sql "$candidate_db" -c "SELECT work_id IS NOT NULL AND outcome_kind IS NOT NULL FROM bifrost_allocation.intent WHERE tenant='old-tenant' AND operation_key='accepted'") == t ]]
echo "Preserved the populated EF14 receipt, live lease and ranked queue through the current allocator schema"
drop "$candidate_db"
create "$candidate_db"
sql "$candidate_db" < "$fixtures/runner/20261204000001_InitialRunner.sql"
target=$(target_for runner)
reject run_tool apply runner unrecognized-target
sql "$candidate_db" -c 'ALTER TABLE bifrost_worker_runner.launch DROP CONSTRAINT launch_check'
reject run_tool apply runner "$target"
[[ $(sql "$candidate_db" -c "SELECT to_regclass('bifrost_runner_history.history') IS NULL") == t ]]
drop "$candidate_db"
create "$candidate_db"

# A failing transaction after legacy adoption must roll back both EF history and the forward DDL.
sql "$candidate_db" < "$fixtures/allocator/20261204000002_AllocationAndRetention.sql"
target=$(target_for allocator)
seed_intent "$candidate_db"
sql "$candidate_db" -c "SET session_replication_role=replica; DELETE FROM bifrost_allocation.generation"
reject run_tool apply allocator "$target"
[[ $(sql "$candidate_db" -c "SELECT to_regclass('bifrost_allocator_history.history') IS NULL") == t ]]
sql "$candidate_db" -c "INSERT INTO bifrost_allocation.generation VALUES('tenant','scope',1)"
sql "$candidate_db" <<'SQL'
CREATE FUNCTION public.interrupt_upgrade() RETURNS event_trigger LANGUAGE plpgsql AS $$
BEGIN IF EXISTS(SELECT 1 FROM pg_event_trigger_ddl_commands() WHERE object_identity = 'bifrost_allocation.workflow_pending')
    THEN RAISE EXCEPTION 'simulated migration interruption'; END IF; END $$;
CREATE EVENT TRIGGER interrupt_upgrade ON ddl_command_end EXECUTE FUNCTION public.interrupt_upgrade();
SQL
reject run_tool apply allocator "$target"
[[ $(sql "$candidate_db" -c "SELECT to_regclass('bifrost_allocator_history.history') IS NULL AND to_regclass('bifrost_allocation.workflow_pending') IS NULL") == t ]]
sql "$candidate_db" -c 'DROP EVENT TRIGGER interrupt_upgrade'
run_tool apply allocator "$target"
assert_current allocator
sql "$candidate_db" -c 'DELETE FROM bifrost_allocation.migration WHERE version=7'
reject run_tool plan allocator
sql "$candidate_db" -c 'INSERT INTO bifrost_allocation.migration VALUES (7), (99)'
reject run_tool plan allocator
sql "$candidate_db" -c 'DELETE FROM bifrost_allocation.migration WHERE version=99'
sql "$candidate_db" -c "INSERT INTO bifrost_allocator_history.history VALUES('unknown','10.0.4')"
reject run_tool status allocator
sql "$candidate_db" -c "DELETE FROM bifrost_allocator_history.history WHERE \"MigrationId\"='unknown'"
sql postgres -c "CREATE ROLE $test_role LOGIN PASSWORD '$suffix'"
sql "$candidate_db" -c "GRANT USAGE ON SCHEMA bifrost_allocation,bifrost_allocator_history TO $test_role; GRANT SELECT ON ALL TABLES IN SCHEMA bifrost_allocation,bifrost_allocator_history TO $test_role; GRANT INSERT,UPDATE ON bifrost_allocation.generation TO $test_role"
# Later user/password keywords select the DML-only login regardless of the operator login above.
BIFROST_SCHEMA_CONNECTION="$SCHEMA_TEST_CONNECTION;Database=$candidate_db;Username=$test_role;Password=$suffix" "$SCHEMA_TEST_TOOL" status allocator | jq -e '.Plan.State=="current"'
sql "$candidate_db" -c "SET ROLE $test_role; INSERT INTO bifrost_allocation.generation VALUES('runtime','scope',1)"
echo "Verified concurrent apply, drift, invalid histories, atomic retry and DML-only access."
SCHEMA_TEST_OWNER_CONN="$SCHEMA_TEST_CONNECTION;Database=$candidate_db" \
SCHEMA_TEST_RUNTIME_CONN="$SCHEMA_TEST_CONNECTION;Database=$candidate_db;Username=$test_role;Password=$suffix" \
    dotnet "$root/tests/Bifrost.Durable.Tests/bin/Release/net10.0/Bifrost.Durable.Tests.dll" --treenode-filter '/*/*/DmlOnlySchemaHostTests/*'
preflight_status=0
wait "$preflight_pid" || preflight_status=$?
preflight_pid=
cat "$legacy_logs/preflight.log"
(( preflight_status == 0 )) || exit "$preflight_status"
# A populated v4.1.0 workflow store (migrations 1 to 3) keeps its runs, signals and checkpoints through the upgrade.
BIFROST_ALLOCATION_TEST_CONN="$SCHEMA_TEST_CONNECTION;Database=postgres" \
    dotnet "$root/tests/Bifrost.Server.Tests/bin/Release/net10.0/Bifrost.Server.Tests.dll" --treenode-filter '/*/*/WorkflowStoreUpgradeTests/*'

# Fresh and v4.1.0-upgraded 4-store databases must validate after logical pg_dump/pg_restore and physical copy,
# while real schema drift (changed type, missing column, reordered columns) is still rejected (#743).
verify_logical_and_physical_restore() (
    src_db="bifrost_restore_src_$suffix"
    logical_db="bifrost_restore_logical_$suffix"
    physical_db="bifrost_restore_physical_$suffix"
    dump_file="/tmp/bifrost_restore_$suffix.dump"
    trap '"${pg[@]}" rm -f "$dump_file"; drop "$src_db"; drop "$logical_db"; drop "$physical_db"' EXIT

    run_on() {
        local db=$1
        shift
        BIFROST_SCHEMA_CONNECTION="$SCHEMA_TEST_CONNECTION;Database=$db" "$SCHEMA_TEST_TOOL" "$@"
    }
    assert_current_on() {
        local db=$1 store=$2
        run_on "$db" status "$store" | jq -e '.Plan.State=="current"' >/dev/null
    }

    # 1. Fresh 4-store install -> logical pg_dump/pg_restore and physical template copy.
    create "$src_db"
    for store in allocator effects workflow scheduler; do
        target=$(run_on "$src_db" plan "$store" | jq -er '.Plan.Target')
        run_on "$src_db" apply "$store" "$target"
        assert_current_on "$src_db" "$store"
    done
    [[ $(sql "$src_db" -c "SELECT attnum FROM pg_attribute WHERE attrelid='bifrost_server.workflow_checkpoint'::regclass AND attname='generation'") == 5 ]]

    "${pg[@]}" pg_dump -U postgres -Fc -d "$src_db" -f "$dump_file"
    create "$logical_db"
    "${pg[@]}" pg_restore -U postgres --exit-on-error --single-transaction -d "$logical_db" "$dump_file"
    [[ $(sql "$logical_db" -c "SELECT attnum FROM pg_attribute WHERE attrelid='bifrost_server.workflow_checkpoint'::regclass AND attname='generation'") == 1 ]]
    for store in allocator effects workflow scheduler; do
        assert_current_on "$logical_db" "$store"
    done

    create -T "$src_db" "$physical_db"
    [[ $(sql "$physical_db" -c "SELECT attnum FROM pg_attribute WHERE attrelid='bifrost_server.workflow_checkpoint'::regclass AND attname='generation'") == 5 ]]
    for store in allocator effects workflow scheduler; do
        assert_current_on "$physical_db" "$store"
    done

    # Negative drift controls on the logically restored copy: changed type, missing column, reordered columns.
    sql "$logical_db" -c "ALTER TABLE bifrost_server.workflow_run ALTER COLUMN format TYPE bigint"
    reject run_on "$logical_db" plan workflow
    sql "$logical_db" -c "ALTER TABLE bifrost_server.workflow_run ALTER COLUMN format TYPE smallint"
    assert_current_on "$logical_db" workflow

    sql "$logical_db" -c "ALTER TABLE bifrost_server.workflow_run DROP COLUMN derived_history"
    reject run_on "$logical_db" plan workflow

    sql "$logical_db" -c "ALTER TABLE bifrost_server.workflow_run DROP COLUMN format"
    sql "$logical_db" -c "ALTER TABLE bifrost_server.workflow_run ADD COLUMN derived_history boolean NOT NULL DEFAULT false, ADD COLUMN format smallint NOT NULL DEFAULT 0"
    reject run_on "$logical_db" plan workflow

    drop "$logical_db"
    drop "$physical_db"
    drop "$src_db"

    # 2. Populated v4.1.0 -> current upgrade across all 4 stores -> logical pg_dump/pg_restore.
    create "$src_db"
    for store in allocator effects scheduler; do
        target=$(run_on "$src_db" plan "$store" | jq -er '.Plan.Target')
        run_on "$src_db" apply "$store" "$target"
    done
    run_on "$src_db" apply workflow 20261204000003_IndexPinnedWorkflowRunPlans
    sql "$src_db" <<'SQL'
INSERT INTO bifrost_server.deployment (tenant, deployment_id, deployment_name, base_uri, protocol_version, graph_digest, manifest)
VALUES ('tenant-r', 'dep-r', 'orders', 'https://worker.test', '1', 'digest', '{}'::jsonb);
INSERT INTO bifrost_server.workflow_run
    (tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest, generation, revision, status, current_node)
VALUES ('tenant-r', 'orders', 1, 'scope-r', '00000000-0000-0000-0000-0000000000b1', 'dep-r', 'digest', 2, 3, 'Waiting', 'approve');
INSERT INTO bifrost_server.workflow_checkpoint
    (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations)
VALUES ('00000000-0000-0000-0000-0000000000b1', 3, 2, 'approve', 'effect', '{"order":9}'::jsonb, '{}'::jsonb);
SQL
    run_on "$src_db" apply workflow "$(run_on "$src_db" plan workflow | jq -er '.Plan.Target')"
    assert_current_on "$src_db" workflow

    "${pg[@]}" pg_dump -U postgres -Fc -d "$src_db" -f "$dump_file"
    create "$logical_db"
    "${pg[@]}" pg_restore -U postgres --exit-on-error --single-transaction -d "$logical_db" "$dump_file"
    [[ $(sql "$logical_db" -c "SELECT attnum FROM pg_attribute WHERE attrelid='bifrost_server.workflow_checkpoint'::regclass AND attname='generation'") == 1 ]]
    for store in allocator effects workflow scheduler; do
        assert_current_on "$logical_db" "$store"
    done
    [[ $(sql "$logical_db" -c "SELECT count(*)=1 FROM bifrost_server.workflow_run WHERE scope='scope-r' AND revision=3 AND generation=2") == t ]]
    [[ $(sql "$logical_db" -c "SELECT count(*)=1 FROM bifrost_server.workflow_checkpoint WHERE state_envelope::jsonb='{\"order\":9}'::jsonb AND revision=3") == t ]]
    echo "Verified fresh and v4.1.0-upgraded 4-store logical pg_dump/pg_restore, physical copy, and drift rejection."
)
verify_logical_and_physical_restore
