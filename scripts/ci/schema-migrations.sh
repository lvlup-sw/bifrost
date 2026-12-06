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
sql() { "${pg[@]}" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d "$1" "${@:2}"; }
create() { "${pg[@]}" createdb -U postgres "$@"; }
drop() { "${pg[@]}" dropdb -U postgres --if-exists "$1"; }
cleanup() {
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
INSERT INTO strategos_allocation.generation VALUES ('tenant','scope',1);
INSERT INTO strategos_allocation.intent
(tenant,invocation_id,scope,generation,pool,operation_key,request_fingerprint,payload,deadline)
VALUES ('tenant','00000000-0000-0000-0000-000000000001','scope',1,'pool','delivery',decode(repeat('ab',32),'hex'),'original',now()+interval '1 day');
SQL
}

export BIFROST_SCHEMA_WORKLOAD_SYSTEM
BIFROST_SCHEMA_WORKLOAD_SYSTEM=$("$engine" exec "$SCHEMA_TEST_INDEPENDENT_CONTAINER" psql -XAtq -U postgres -c 'SELECT system_identifier FROM pg_control_system()')
create "$candidate_db"
same_system=$(sql "$candidate_db" -c 'SELECT system_identifier FROM pg_control_system()')
[[ "$same_system" != "$BIFROST_SCHEMA_WORKLOAD_SYSTEM" ]]
BIFROST_SCHEMA_WORKLOAD_SYSTEM="$same_system" reject run_tool apply catalog 20261204000001_InitialCatalog
[[ $(sql "$candidate_db" -c "SELECT to_regnamespace('strategos_recovery') IS NULL") == t ]]
for store in allocator effects scheduler control catalog runner; do
    target=$(target_for "$store")
    case "$store" in
        allocator)
            run_tool apply allocator 20261204000002_AllocationAndRetention
            run_tool plan allocator | jq -e '.Plan.State=="pending" and (.Plan.Apply|length)==17' >/dev/null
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

for store in allocator effects scheduler control catalog runner; do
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
                allocator) seed_intent "$template_db"; check="SELECT payload='original' FROM strategos_allocation.intent" ;;
                effects)
                    sql "$template_db" -c "INSERT INTO strategos_effects.review_case(tenant,scope,generation,invocation_id,case_id,kind) VALUES('tenant','scope',1,'00000000-0000-0000-0000-000000000001','00000000-0000-0000-0000-000000000002',0)"
                    check="SELECT revision=1 FROM strategos_effects.review_case" ;;
                scheduler)
                    sql "$template_db" -c "INSERT INTO strategos_schedule.schedule VALUES('svc','tenant','schedule',1,'digest',NULL,'{}')"
                    check="SELECT fingerprint='digest' FROM strategos_schedule.schedule" ;;
                control)
                    sql "$template_db" -c "INSERT INTO strategos_recovery_control.installation VALUES('installation','workload',7,2)"
                    check="SELECT epoch=7 AND phase=2 FROM strategos_recovery_control.installation" ;;
                catalog)
                    sql "$template_db" -c "INSERT INTO strategos_recovery.point VALUES('source',1,'0/CAFE',decode('b0','hex'),repeat('a',64),now()+interval '1 day',now())"
                    check="SELECT encode(payload,'hex')='b0' FROM strategos_recovery.point" ;;
                runner)
                    sql "$template_db" -c "INSERT INTO strategos_worker_runner.launch(launch_id,request,deployment) VALUES('00000000-0000-0000-0000-000000000001','{}','{}')"
                    check="SELECT NOT stopping FROM strategos_worker_runner.launch" ;;
            esac
        fi
        if [[ "$file" == *012_ExternalRecheck.sql ]]; then
            sql "$template_db" -c 'UPDATE strategos_allocation.intent SET external_recheck_at=now()'
        fi
        if [[ "$file" == *014_LeaseProvenance.sql ]]; then
            sql "$template_db" <<'SQL'
INSERT INTO strategos_allocation.pool(pool,workflow_capacity,workflow_tenant_capacity) VALUES ('pool',64,16);
INSERT INTO strategos_allocation.workflow_pending(tenant,invocation_id,pool,priority)
SELECT tenant,invocation_id,pool,17 FROM strategos_allocation.intent;
SQL
            check="SELECT p.virtual_time IS NULL AND p.priority=17 AND pool.virtual_policy IS NULL AND i.payload='original' FROM strategos_allocation.workflow_pending p JOIN strategos_allocation.pool pool USING(pool) JOIN strategos_allocation.intent i USING(tenant,invocation_id)"
        fi
        create -T "$template_db" "$candidate_db"
        plan=$(run_tool plan "$store")
        jq -e --argjson count "$count" '.Plan.State=="legacy" and (.Plan.Adopt | length)==$count' <<<"$plan" >/dev/null
        run_tool apply "$store" "$(jq -r '.Plan.Target' <<<"$plan")"
        assert_current "$store"
        [[ $(sql "$candidate_db" -c "$check") == t ]]
        if [[ "$file" == *012_ExternalRecheck.sql ]]; then
            [[ $(sql "$candidate_db" -c 'SELECT supervisor_waiting AND ever_leased IS NULL FROM strategos_allocation.intent') == t ]]
            sql "$candidate_db" -c "UPDATE strategos_allocation.intent SET work_id=gen_random_uuid(),admitted_at=now(),lease_id=gen_random_uuid(),lease_expires_at=now()+interval '1 minute'"
            [[ $(sql "$candidate_db" -c 'SELECT ever_leased FROM strategos_allocation.intent') == t ]]
        fi
        echo "Adopted $store $(basename "$file") and retained its data"
        drop "$candidate_db"
    done
    drop "$template_db"
done

# Pre-v10 rejections contain no recorded cause. A generic rejection must survive the scheduler upgrade as unknown.
create "$candidate_db"
run_tool apply scheduler 20261204000009_CleanupFence
sql "$candidate_db" <<'SQL'
INSERT INTO strategos_schedule.schedule VALUES('svc','tenant','scheduled',1,'digest',NULL,'{}');
INSERT INTO strategos_schedule.occurrence(id,service,tenant,schedule_key,generation,nominal_at,deadline,available_at,body,disposition)
VALUES ('old-rejection','svc','tenant','scheduled',1,now(),now()+interval '1 hour',now(),'{}',4);
SQL
run_tool apply scheduler 20261204000010_OccurrenceReason
run_tool apply scheduler 20261204000011_ScheduleChangeHistory
assert_current scheduler
[[ $(sql "$candidate_db" -c "SELECT count(*) FROM strategos_schedule.calendar_change") == 0 ]]
[[ $(sql "$candidate_db" -c "SELECT reason IS NULL AND disposition=4 FROM strategos_schedule.occurrence WHERE id='old-rejection'") == t ]]
echo "Retained the prior rejection and its unknown cause across scheduler EF9 to EF10"
drop "$candidate_db"

# A database already owned by EF retains its populated queue, receipt and active lease across v15.
create "$candidate_db"
run_tool apply allocator 20261204000014_LeaseProvenance
[[ $(sql "$candidate_db" -c 'SELECT count(*) FROM bifrost_allocator_history.history') == 13 ]]
SCHEMA_TEST_EF14_CONNECTION="$SCHEMA_TEST_CONNECTION;Database=$candidate_db" \
    dotnet "$root/tests/Bifrost.Durable.Tests/bin/Release/net10.0/Strategos.Durable.Tests.dll" --treenode-filter '/*/*/VirtualPrioritySchemaUpgradeTests/*'
[[ $(sql "$candidate_db" -c 'SELECT max(version) FROM strategos_allocation.migration') == 15 ]]
# EF15 may contain an admitted item, a completed receipt and a virtual-time pending row.
sql "$candidate_db" -c "UPDATE strategos_allocation.workflow_pending SET virtual_time=4123"
run_tool apply allocator 20261204000016_FirstGrantEligibility
run_tool apply allocator 20261204000017_WorkHistory
run_tool apply allocator 20261204000018_KeyedPriority

# A populated v18 pool has stamped siblings and later arrivals that have no stamp.
# Use the same key across both tenants and pools to check the scope of the backfill.
sql "$candidate_db" <<'SQL'
SET search_path TO strategos_allocation;
INSERT INTO generation VALUES ('t1','upgrade',1),('t2','upgrade',1);
INSERT INTO pool(pool,workflow_capacity,workflow_tenant_capacity,fairness_pending,fairness_concurrency)
VALUES ('p1',64,16,8,4),('p2',64,16,8,4),('fifo',64,16,8,4);
UPDATE pool SET virtual_policy='' WHERE pool='p2';
UPDATE pool SET virtual_policy='fifo:1' WHERE pool='fifo';
INSERT INTO intent(tenant,invocation_id,scope,generation,pool,operation_key,request_fingerprint,payload,deadline,fairness_key)
SELECT tenant,gen_random_uuid(),'upgrade',1,pool,key || suffix,decode(repeat('ab',32),'hex'),'',now()+interval '1 hour',key
FROM (VALUES ('t1','p1','hot'),('t1','p1','cold'),('t2','p1','hot'),('t1','p2','hot'),('t1','fifo','hot')) AS groups(tenant,pool,key)
CROSS JOIN (VALUES ('first'),('sibling'),('late')) AS ops(suffix);
INSERT INTO workflow_pending(tenant,invocation_id,pool,priority)
SELECT tenant,invocation_id,pool,0 FROM intent WHERE scope='upgrade' AND operation_key NOT LIKE '%late';
WITH turns AS MATERIALIZED (
    SELECT groups.*, nextval(pg_get_serial_sequence('workflow_pending','position')) AS turn
    FROM (SELECT DISTINCT pool,tenant,fairness_key FROM intent WHERE scope='upgrade' AND fairness_key='hot' AND pool<>'fifo') AS groups
)
UPDATE workflow_pending p SET key_turn=t.turn FROM intent i JOIN turns t USING(pool,tenant,fairness_key)
WHERE p.tenant=i.tenant AND p.invocation_id=i.invocation_id;
INSERT INTO workflow_pending(tenant,invocation_id,pool,priority)
SELECT tenant,invocation_id,pool,0 FROM intent WHERE scope='upgrade' AND operation_key LIKE '%late';
SQL
v18_scores=$(sql "$candidate_db" -c 'SELECT position,greatest(position,key_turn) FROM strategos_allocation.workflow_pending ORDER BY position')
run_tool apply allocator 20261204000019_KeyTurnMarker
assert_current allocator
v19_scores=$(sql "$candidate_db" -c '
    SELECT p.position,greatest(p.position,t.last_turn)
    FROM strategos_allocation.workflow_pending p JOIN strategos_allocation.intent i USING(tenant,invocation_id)
    LEFT JOIN strategos_allocation.workflow_key_turn t ON (t.pool,t.tenant,t.fairness_key)=(p.pool,p.tenant,i.fairness_key)
    ORDER BY p.position')
[[ "$v18_scores" == "$v19_scores" ]]
[[ $(sql "$candidate_db" -c "SELECT count(*) FROM strategos_allocation.workflow_key_turn WHERE pool='fifo'") == 0 ]]
# An old writer cannot silently create a reservation without v19 turn accounting.
sql "$candidate_db" <<'SQL'
DO $$
DECLARE rejected_column text;
BEGIN
    INSERT INTO strategos_allocation.workflow_pending(tenant,invocation_id,pool,priority)
        SELECT tenant,invocation_id,pool,0 FROM strategos_allocation.intent
        WHERE tenant='old-tenant' AND operation_key='accepted';
    RAISE EXCEPTION 'Accepted a v18 writer after migration';
EXCEPTION WHEN not_null_violation THEN
    GET STACKED DIAGNOSTICS rejected_column = COLUMN_NAME;
    IF rejected_column <> 'rotates_keys' THEN RAISE; END IF;
END $$;
SQL
echo "Preserved pending turn order across EF18 to EF19 for old siblings, late arrivals and independent keys."
[[ $(sql "$candidate_db" -c "SELECT count(*) FROM strategos_allocation.work_history") == 0 ]]
[[ $(sql "$candidate_db" -c "SELECT bool_and(first_grant_after IS NULL) AND count(*)=2 FROM strategos_allocation.intent WHERE tenant='old-tenant'") == t ]]
[[ $(sql "$candidate_db" -c "SELECT virtual_time=4123 FROM strategos_allocation.workflow_pending WHERE tenant='old-tenant'") == t ]]
[[ $(sql "$candidate_db" -c "SELECT work_id IS NOT NULL AND outcome_kind IS NOT NULL FROM strategos_allocation.intent WHERE tenant='old-tenant' AND operation_key='accepted'") == t ]]
echo "Preserved populated EF14 to EF15 and EF15 to EF16 receipt, grant history and ranked queue"
drop "$candidate_db"
create "$candidate_db"
sql "$candidate_db" < "$fixtures/runner/20261204000001_InitialRunner.sql"
target=$(target_for runner)
reject run_tool apply runner unrecognized-target
sql "$candidate_db" -c 'ALTER TABLE strategos_worker_runner.launch DROP CONSTRAINT launch_check'
reject run_tool apply runner "$target"
[[ $(sql "$candidate_db" -c "SELECT to_regclass('bifrost_runner_history.history') IS NULL") == t ]]
drop "$candidate_db"
create "$candidate_db"

# A failing transaction after legacy adoption must roll back both EF history and the forward DDL.
sql "$candidate_db" < "$fixtures/allocator/20261204000002_AllocationAndRetention.sql"
target=$(target_for allocator)
seed_intent "$candidate_db"
sql "$candidate_db" -c "SET session_replication_role=replica; DELETE FROM strategos_allocation.generation"
reject run_tool apply allocator "$target"
[[ $(sql "$candidate_db" -c "SELECT to_regclass('bifrost_allocator_history.history') IS NULL") == t ]]
sql "$candidate_db" -c "INSERT INTO strategos_allocation.generation VALUES('tenant','scope',1)"
sql "$candidate_db" <<'SQL'
CREATE FUNCTION public.interrupt_upgrade() RETURNS event_trigger LANGUAGE plpgsql AS $$
BEGIN IF EXISTS(SELECT 1 FROM pg_event_trigger_ddl_commands() WHERE object_identity = 'strategos_allocation.workflow_pending')
    THEN RAISE EXCEPTION 'simulated migration interruption'; END IF; END $$;
CREATE EVENT TRIGGER interrupt_upgrade ON ddl_command_end EXECUTE FUNCTION public.interrupt_upgrade();
SQL
reject run_tool apply allocator "$target"
[[ $(sql "$candidate_db" -c "SELECT to_regclass('bifrost_allocator_history.history') IS NULL AND to_regclass('strategos_allocation.workflow_pending') IS NULL") == t ]]
sql "$candidate_db" -c 'DROP EVENT TRIGGER interrupt_upgrade'
run_tool apply allocator "$target"
assert_current allocator
sql "$candidate_db" -c 'DELETE FROM strategos_allocation.migration WHERE version=7'
reject run_tool plan allocator
sql "$candidate_db" -c 'INSERT INTO strategos_allocation.migration VALUES (7), (99)'
reject run_tool plan allocator
sql "$candidate_db" -c 'DELETE FROM strategos_allocation.migration WHERE version=99'
sql "$candidate_db" -c "INSERT INTO bifrost_allocator_history.history VALUES('unknown','10.0.4')"
reject run_tool status allocator
sql "$candidate_db" -c "DELETE FROM bifrost_allocator_history.history WHERE \"MigrationId\"='unknown'"
sql postgres -c "CREATE ROLE $test_role LOGIN PASSWORD '$suffix'"
sql "$candidate_db" -c "GRANT USAGE ON SCHEMA strategos_allocation,bifrost_allocator_history TO $test_role; GRANT SELECT ON ALL TABLES IN SCHEMA strategos_allocation,bifrost_allocator_history TO $test_role; GRANT INSERT,UPDATE ON strategos_allocation.generation TO $test_role"
# Later user/password keywords select the DML-only login regardless of the operator login above.
BIFROST_SCHEMA_CONNECTION="$SCHEMA_TEST_CONNECTION;Database=$candidate_db;Username=$test_role;Password=$suffix" "$SCHEMA_TEST_TOOL" status allocator | jq -e '.Plan.State=="current"'
sql "$candidate_db" -c "SET ROLE $test_role; INSERT INTO strategos_allocation.generation VALUES('runtime','scope',1)"
echo "Verified concurrent apply, drift, invalid histories, atomic retry and DML-only access."
SCHEMA_TEST_OWNER_CONN="$SCHEMA_TEST_CONNECTION;Database=$candidate_db" \
SCHEMA_TEST_RUNTIME_CONN="$SCHEMA_TEST_CONNECTION;Database=$candidate_db;Username=$test_role;Password=$suffix" \
    dotnet "$root/tests/Bifrost.Durable.Tests/bin/Release/net10.0/Strategos.Durable.Tests.dll" --treenode-filter '/*/*/DmlOnlySchemaHostTests/*'
