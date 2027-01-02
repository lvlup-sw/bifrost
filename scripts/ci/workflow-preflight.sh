#!/usr/bin/env bash
# Test the installed tool and the operator guide against the registry of this checkout.
set -euo pipefail
: "${SCHEMA_TEST_CONTAINER:?requires a disposable PostgreSQL container}"
: "${SCHEMA_TEST_CONNECTION:?requires a workload connection without Database}"
: "${SCHEMA_TEST_TOOL:?requires the installed tool}"
root=$(git rev-parse --show-toplevel)
db="preflight_${BASHPID}_$RANDOM"
reader="reader_$db"
work=$(mktemp -d)
pg=("${SCHEMA_TEST_ENGINE:-docker}" exec -i "$SCHEMA_TEST_CONTAINER")
sql() { "${pg[@]}" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d "$db" "$@"; }
cleanup() {
    if [[ -n "${LOCKER_PID:-}" ]]; then
        printf 'ROLLBACK;\n\\q\n' >&"${LOCKER[1]}" || true
        wait "$LOCKER_PID" || true
    fi
    if [[ -n "${inspector:-}" ]]; then wait "$inspector" || true; fi
    "${pg[@]}" dropdb -U postgres --if-exists "$db"
    "${pg[@]}" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -c "DROP ROLE IF EXISTS $reader"
    rm -rf -- "$work"
}
trap cleanup EXIT
"${pg[@]}" createdb -U postgres "$db"
export BIFROST_SCHEMA_CONNECTION="$SCHEMA_TEST_CONNECTION;Database=$db"
tool() { "$SCHEMA_TEST_TOOL" "$@"; }
target() { tool plan "$1" | jq -er '.Plan.Target'; }
registry() {
    python3 - "$root/src/Bifrost.Schema/StoreDefinition.cs" "$1" <<'PY'
import json, re, sys
from pathlib import Path
source = Path(sys.argv[1]).read_text()
section = source.split(f'"{sys.argv[2]}" => new(', 1)[1].split(']),', 1)[0]
ids = re.findall(r'\("([0-9]{14}_\w+)"', section)
if not ids or ids != sorted(set(ids)):
    raise SystemExit("Invalid migration registry")
print(json.dumps(ids))
PY
}
check_history() {
    local store=$1 chain actual
    chain=$(registry "$store")
    actual=$(sql -c "SELECT json_agg(\"MigrationId\" ORDER BY \"MigrationId\") FROM bifrost_${store}_history.history")
    tool status "$store" | jq -e --argjson chain "$chain" --argjson actual "$actual" \
        '.Plan.State == "current" and .Plan.Apply == [] and .Plan.Adopt == [] and .Plan.Target == $chain[-1] and $chain == $actual' >/dev/null
}
guide_matches() {
    python3 - "$1" "$2" <<'PY'
import re, sys
from pathlib import Path
body = Path(sys.argv[1]).read_text().split("## Cut over from 4.1.0 to 4.2.0", 1)[1].split("\n## ", 1)[0]
if 'bifrost-schema plan STORE' not in body or '.Plan.Target' not in body or '.Plan.State' not in body:
    raise SystemExit("The guide must require plan, exact target and status.")
literal = re.findall(r'bifrost-schema apply workflow ([0-9]{14}_\w+)', body)
if any(target != sys.argv[2] for target in literal):
    raise SystemExit("The guide contains a stale workflow migration.")
PY
}
expect_exit() {
    local expected=$1 code=0
    shift
    "$@" >"$work/result" 2>"$work/diagnostic" || code=$?
    cat "$work/diagnostic" >&2
    echo "Observed exit $code for $1" >&2
    if [[ "$code" != "$expected" ]]; then
        cat "$work/result" >&2
        echo "Expected exit $expected, got $code" >&2
        exit 1
    fi
}
make_manifest() {
    jq "$1" "$work/registrations" > "$work/current"
    tool target-manifest workflow --registrations "$work/current" > "$work/target"
}
scan() {
    BIFROST_SCHEMA_CONNECTION="$BIFROST_SCHEMA_CONNECTION;Username=$reader;Password=$db" \
        tool preflight workflow --target-manifest "$work/target"
}
reason() {
    expect_exit "$1" scan
    jq -e --arg reason "$2" 'any(.Groups[]?; .Reason == $reason) or .Reason == $reason' "$work/result" >/dev/null
    echo "Rejected $2 with exit $1"
}
fingerprint() {
    sql -c "SELECT md5(string_agg(c.oid || ':' || c.relfilenode,',' ORDER BY c.oid))
            FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname LIKE 'bifrost_%'"
    sql -c "SELECT format('SELECT %L, count(*), md5(string_agg(md5(t::text), %L ORDER BY md5(t::text))) FROM %I.%I t;',
                    schemaname || '.' || tablename, ',',schemaname,tablename)
            FROM pg_tables WHERE schemaname LIKE 'bifrost_%' OR schemaname='old_docs' ORDER BY 1" | sql
}

jq '[.[] | select(.name=="step-expression/valid")][0] as $sample |
    ($sample.canonical|fromjson) as $graph |
    ($graph.schemas|map({key:.id,value:.digest})|from_entries) as $schemas |
    ["alpha","beta"] | map({Tenant: ., DeploymentId:"discovery-1",
        Readers:{"order.v1":[1]}, WorkerBindings:{"charge@1":"orders.charge","settle@1":"orders.settle"},
        Discovery:{protocolVersion:"1.0",supportedProtocolVersions:["1.0"],deploymentName:"orders",capabilities:["portable-jobs.v1"],
        serviceDefinitionsJson:[$sample.canonical],jobs:["charge@1","settle@1"],bindings:[],upcasters:[],
        jobContracts:($graph.jobs|map({jobName:.key.name,jobVersion:.key.version,requestSchemaId:.inputSchema,
           requestSchemaDigest:$schemas[.inputSchema],resultSchemaId:.resultSchema,resultSchemaDigest:$schemas[.resultSchema]}))}})' \
    "$root/src/Bifrost.Platform.Contracts/fixtures/service-definition-v4/cases.json" >"$work/registrations"
for broken in 'del(.[0].Discovery.capabilities)' '.[1].Discovery.jobContracts += [.[1].Discovery.jobContracts[0]]' \
              '.[0].Discovery.jobContracts[0].resultSchemaDigest="malformed"'; do
    jq "$broken" "$work/registrations" > "$work/current"
    expect_exit 3 tool target-manifest workflow --registrations "$work/current"
    jq -e '.State=="unknown" and (.Complete|not)' "$work/result" >/dev/null
done
make_manifest '.'
sql -c "CREATE ROLE $reader LOGIN PASSWORD '$db'; ALTER ROLE $reader SET default_transaction_read_only = on"
expect_exit 0 scan
jq -e '.State=="compatible" and .ActiveKernel==0 and .Plan.State=="empty" and .Samples==[]' "$work/result" >/dev/null
expect_exit 64 tool preflight tenant --target-manifest "$work/target"
expect_exit 64 tool status
for store in allocator effects workflow scheduler; do
    chain=$(registry "$store")
    tool plan "$store" | jq -e --argjson chain "$chain" '.Plan.Target==$chain[-1] and .Plan.Apply==$chain' >/dev/null
    if [[ "$store" == workflow ]]; then
        tool apply workflow "$(jq -r '.[2]' <<<"$chain")" >/dev/null
        break
    fi
    tool apply "$store" "$(target "$store")" >/dev/null
    check_history "$store"
done
final=$(target workflow)
guide="$root/docs/operations/service-release.md"
guide_matches "$guide" "$final"
sql -v graph="$(jq -r '.Manifest.Workflows[0].Digest' "$work/target")" <<'SQL'
INSERT INTO bifrost_server.workflow_run(tenant, workflow_name, workflow_version, scope, run_id,
    deployment_id, graph_digest, generation, revision, status, current_node)
SELECT t, 'parent', 2, 'private-scope', gen_random_uuid(), 'discovery-1', :'graph', 1, 3, 'Running', 'prepare'
FROM unnest(ARRAY['alpha','beta']) t;
INSERT INTO bifrost_server.workflow_checkpoint(run_id, revision, generation, node_key, state_envelope, loop_iterations)
SELECT run_id, revision, generation, current_node,
    '{"schemaId":"order.v1","schemaVersion":1,"payload":{"note":"do-not-print"}}', '{}'::jsonb
FROM bifrost_server.workflow_run;
CREATE SCHEMA old_docs;
CREATE TABLE old_docs.mt_doc_workflowrundocument(id uuid PRIMARY KEY, data jsonb NOT NULL);
INSERT INTO old_docs.mt_doc_workflowrundocument VALUES
    (gen_random_uuid(), '{"Run":{"Tenant":"beta"},"Revision":1,"TerminalOutcome":null}');
SQL
reason 3 incomplete-visibility
sql -c "GRANT USAGE ON SCHEMA bifrost_server,bifrost_workflow_history,bifrost_allocation,old_docs TO $reader;
    GRANT SELECT ON bifrost_allocation.generation TO $reader;
    GRANT SELECT ON ALL TABLES IN SCHEMA bifrost_server,bifrost_workflow_history,old_docs TO $reader"
reason 3 missing-metadata
sql -c "INSERT INTO bifrost_allocation.generation(tenant,scope,generation)
    SELECT tenant,'wf:'||workflow_name||'@'||workflow_version::text||':'||scope,generation FROM bifrost_server.workflow_run"
reason 2 unfinished-document
sql -c "UPDATE old_docs.mt_doc_workflowrundocument SET data=data-'TerminalOutcome'"
reason 3 missing-metadata
sql -c "UPDATE old_docs.mt_doc_workflowrundocument SET data=jsonb_set(data,'{Run,GraphDigest}','\"graph\"') || '{\"NextNode\":\"approve\",\"Revision\":3000000000}'"
reason 2 unfinished-document
sql -c "UPDATE old_docs.mt_doc_workflowrundocument SET data=jsonb_set(data,'{TerminalOutcome}','9')"
reason 2 unfinished-document
sql -c "UPDATE old_docs.mt_doc_workflowrundocument SET data=jsonb_set(data,'{TerminalOutcome}','7')"
reason 3 missing-metadata
sql -c "UPDATE old_docs.mt_doc_workflowrundocument SET data=data-'NextNode'"
expect_exit 0 scan
sql -c "UPDATE old_docs.mt_doc_workflowrundocument SET data=jsonb_set(data,'{TerminalOutcome}','0')"
sql -c "UPDATE bifrost_allocation.generation SET generation=2 WHERE tenant='alpha'"
reason 2 generation-mismatch
sql -c "UPDATE bifrost_allocation.generation SET generation=1 WHERE tenant='alpha'"
wait_target() {
    local service graph
    service=$(jq -er --arg name "$1/valid" '.[]|select(.name==$name)|.canonical' \
        "$root/src/Bifrost.Platform.Contracts/fixtures/service-definition-v4/cases.json")
    jq --arg service "$service" '.[0].Discovery.serviceDefinitionsJson=[$service]' "$work/registrations" >"$work/current"
    tool target-manifest workflow --registrations "$work/current" >"$work/target"
    graph=$(jq -er '.Manifest.Workflows[]|select(.Tenant=="alpha" and .Name=="parent")|.Digest' "$work/target")
    sql -v graph="$graph" -v node="$2" <<'SQL'
UPDATE bifrost_server.workflow_run SET graph_digest=:'graph', status='Waiting', current_node=:'node' WHERE tenant='alpha';
SQL
}
# A 4.1 server persisted a waiting node before visit tables existed. Keep the
# original timestamp, flag dynamic sleeps, and never ask a worker for a duration.
wait_target approval-route approve
sql -c "UPDATE bifrost_server.workflow_run SET updated_at='2026-05-03T11:00:00Z' WHERE tenant='alpha'"
BIFROST_SCHEMA_SAMPLE_IDS=1 expect_exit 0 scan
jq -e 'any(.Samples[]; .State=="AwaitingAdoption" and .Deadline=="2026-05-03T12:00:00.0000000+00:00"
       and .WaitEnteredAt=="2026-05-03T11:00:00.000000Z")' "$work/result" >/dev/null
sql -c "UPDATE bifrost_server.workflow_run SET revision=4 WHERE tenant='alpha'"
reason 3 missing-metadata
sql -c "UPDATE bifrost_server.workflow_run SET revision=3 WHERE tenant='alpha'"
wait_target sleep-duration nap
reason 3 missing-metadata
make_manifest '.'
sql -v graph="$(jq -r '.Manifest.Workflows[0].Digest' "$work/target")" <<'SQL'
UPDATE bifrost_server.workflow_run SET current_node='prepare',status='Running',graph_digest=:'graph' WHERE tenant='alpha';
SQL
fingerprint >"$work/before"
expect_exit 0 scan
jq -e '.Plan.State=="pending" and .ActiveKernel==2 and .ActiveDocuments==0 and .Complete
       and (.Groups|map(.Tenant)|sort)==["alpha","beta"] and .Samples==[]' "$work/result" >/dev/null
original=$(jq -r .SourceDigest "$work/result")
BIFROST_SCHEMA_SAMPLE_IDS=1 expect_exit 0 scan
jq -e '(.Samples|length)==2 and .Samples[0].Revision==3' "$work/result" >/dev/null
if grep -Eq 'do-not-print|private-scope' "$work/result"; then exit 1; fi
fingerprint >"$work/after"
diff -u "$work/before" "$work/after"
make_manifest '.[0].Discovery.jobs=["renamed@1"]'
reason 2 missing-handler
make_manifest '.[1].Readers={"order.v1":[2]}'
reason 2 missing-reader
make_manifest '.[1].WorkerBindings={}'
reason 2 incompatible-binding
make_manifest 'del(.[0].Discovery.jobContracts)'
reason 3 missing-metadata
make_manifest '.[0].Discovery.jobContracts=[]'
reason 2 incompatible-payload
make_manifest '.[0:1]'
reason 2 missing-registration
make_manifest '.'
jq '.Manifest.Candidate="00000000-0000-0000-0000-000000000000"' "$work/target" > "$work/stale"
mv "$work/stale" "$work/target"
reason 3 invalid-or-stale-manifest
make_manifest '.'
sql -c "ALTER TABLE bifrost_server.workflow_run ENABLE ROW LEVEL SECURITY; CREATE POLICY partial ON bifrost_server.workflow_run USING(tenant='alpha')"
expect_exit 3 scan
sql -c 'DROP POLICY partial ON bifrost_server.workflow_run; ALTER TABLE bifrost_server.workflow_run DISABLE ROW LEVEL SECURITY'
# Stop the reader after the catalog snapshot and before the kernel read. A concurrent change
# must be invisible to this inspection but must invalidate its result on the next invocation.
coproc LOCKER { sql; }
locker_pid=$LOCKER_PID
echo "BEGIN; LOCK TABLE old_docs.mt_doc_workflowrundocument IN ACCESS EXCLUSIVE MODE; SELECT 'locked';" >&"${LOCKER[1]}"
read -rt 30 -u "${LOCKER[0]}" locked
[[ $locked == locked ]]
expect_exit 64 tool apply workflow "$final" --invalid-option 2>"$work/unknown-option"
expect_exit 1 tool apply workflow "$final" --exclusive
grep -F 'Exclusive cutover refused' "$work/diagnostic" || { cat "$work/diagnostic" >&2; exit 1; }
tool status workflow | jq -e '.Plan.State=="pending"' >/dev/null
# The inspector can read the history but cannot see this other role's session details.
# The apply must refuse at the fence, even before PostgreSQL would reject DDL.
BIFROST_SCHEMA_CONNECTION="$BIFROST_SCHEMA_CONNECTION;Username=$reader;Password=$db" \
    expect_exit 1 tool apply workflow "$final"
grep -F 'Cannot inspect other sessions' "$work/diagnostic" || { cat "$work/diagnostic" >&2; exit 1; }
scan >"$work/concurrent" &
inspector=$!
checks=0
until [[ $(sql -c "SELECT count(*) FROM pg_stat_activity WHERE usename='$reader' AND wait_event_type='Lock'") == 1 ]]; do
    kill -0 "$inspector" || exit 1
    if (( ++checks > 300 )); then echo "Reader never reached the barrier" >&2; exit 1; fi
    sleep 0.1
done
sql -c "UPDATE bifrost_server.workflow_run SET current_node='renamed' WHERE tenant='alpha'"
printf 'COMMIT;\n\\q\n' >&"${LOCKER[1]}"
wait "$locker_pid"
wait "$inspector"
unset inspector
jq -e --arg old "$original" '.State=="compatible" and .SourceDigest==$old' "$work/concurrent" >/dev/null
reason 2 incompatible-revision
sql -c "UPDATE bifrost_server.workflow_run SET current_node='prepare' WHERE tenant='alpha'"
expect_exit 0 scan
jq -e --arg old "$original" '.SourceDigest!=$old' "$work/result" >/dev/null
sql -c "UPDATE bifrost_server.workflow_checkpoint SET state_envelope='{}'"
reason 3 missing-metadata
sql -c "UPDATE bifrost_server.workflow_checkpoint SET state_envelope='{\"schemaId\":\"order.v1\",\"schemaVersion\":1}'"
reason 3 missing-metadata
sql -c "UPDATE bifrost_server.workflow_checkpoint SET state_envelope='{\"schemaId\":\"order.v1\",\"payload\":{}}'"
for stop in 10 13; do
    stale=$(jq -r --argjson stop "$stop" '.[$stop]' <<<"$chain")
    sed "/^## Cut over from 4.1.0 to 4.2.0/a bifrost-schema apply workflow $stale" "$guide" >"$work/stale-guide"
    expect_exit 1 guide_matches "$work/stale-guide" "$final"
    tool apply workflow "$stale" >/dev/null
    [[ $(sql -c "SELECT to_regproc('bifrost_server.record_no_progress_fault_v1') IS NULL") == t ]]
    if check_history workflow; then echo "Accepted stale target $stale" >&2; exit 1; fi
    tool status workflow | jq -e --arg target "$final" '.Plan.State=="pending" and .Plan.Target==$target' >/dev/null
done
tool apply workflow "$final" --exclusive >/dev/null
tool apply scheduler "$(target scheduler)" >/dev/null
check_history workflow
check_history scheduler
sql -c "GRANT SELECT ON ALL TABLES IN SCHEMA bifrost_server TO $reader"
expect_exit 0 scan
jq -e '.Plan.State=="current" and .ActiveKernel==2' "$work/result" >/dev/null
# A healthy view cannot lend a caller its owner's access. A change to the view's
# permission mode is schema drift even when it returns the same rows.
sql -c "REVOKE SELECT ON bifrost_server.workflow_open_run FROM $reader"
reason 3 incomplete-visibility
jq -e '.State=="unknown" and (.Complete|not)' "$work/result" >/dev/null
sql -c "GRANT SELECT ON bifrost_server.workflow_open_run TO $reader"
sql -c "ALTER VIEW bifrost_server.workflow_open_run_keys SET (security_invoker=false)"
reason 3 unrecognized-history-or-registration
jq -e '.State=="unknown" and (.Complete|not)' "$work/result" >/dev/null
sql -c "ALTER VIEW bifrost_server.workflow_open_run_keys SET (security_invoker=true)"
expect_exit 0 scan
# A logical copy with missing, stale or orphaned keys must never let an operator open traffic.
sql -c "DELETE FROM bifrost_server.workflow_open_run WHERE tenant='alpha'"
reason 3 inconsistent-open-runs
sql -c "INSERT INTO bifrost_server.workflow_open_run
        SELECT tenant,workflow_name,workflow_version,scope,service_schema,started_at + interval '1 day'
        FROM bifrost_server.workflow_run WHERE tenant='alpha'"
reason 3 inconsistent-open-runs
sql -c "UPDATE bifrost_server.workflow_open_run SET started_at=started_at-interval '1 day' WHERE tenant='alpha';
        INSERT INTO bifrost_server.workflow_open_run
        SELECT 'orphan',workflow_name,workflow_version,scope,service_schema,started_at
        FROM bifrost_server.workflow_run WHERE tenant='alpha'"
reason 3 inconsistent-open-runs
sql -c "DELETE FROM bifrost_server.workflow_open_run WHERE tenant='orphan'"
expect_exit 0 scan
# Use a compiled dispatch workflow to validate the durable command independently of the state reader.
dispatch=$(jq -er '.[]|select(.name=="dispatch-request/valid")|.canonical' \
    "$root/src/Bifrost.Platform.Contracts/fixtures/service-definition-v4/cases.json")
jq --arg service "$dispatch" '.[0].Discovery.serviceDefinitionsJson=[$service]' "$work/registrations" > "$work/current"
tool target-manifest workflow --registrations "$work/current" > "$work/target"
sql -v graph="$(jq -r '.Manifest.Workflows[]|select(.Tenant=="alpha" and .Name=="parent")|.Digest' "$work/target")" <<'SQL'
UPDATE bifrost_server.workflow_run SET current_node='charge',graph_digest=:'graph',
  staged_dispatch='{"jobName":"charge","jobVersion":1,"requestSchemaId":"order.v1","pool":"main",
  "request":{"note":"never-return-this"},"operationKey":"hold","deadlineUtc":"2030-02-03T04:05:06Z"}' WHERE tenant='alpha';
INSERT INTO bifrost_server.workflow_queue(pool,tenant,workflow_name,workflow_version,scope,invocation_id,queued_at)
SELECT 'main',tenant,workflow_name,workflow_version,scope,gen_random_uuid(),now()
FROM bifrost_server.workflow_run WHERE tenant='alpha';
UPDATE bifrost_server.workflow_run SET status='ReviewRequired' WHERE tenant='beta';
SQL
BIFROST_SCHEMA_SAMPLE_IDS=1 expect_exit 0 scan
jq -e 'any(.Samples[]; .State=="Queued" and (.StagedDeadline|startswith("2030-02-03T04:05:06")))
       and any(.Groups[]; .State=="ReviewRequired")' "$work/result" >/dev/null
if grep -Eq 'never-return-this|private-scope' "$work/result"; then exit 1; fi
sql -c "UPDATE bifrost_server.workflow_queue SET not_before=now()+interval '30 seconds'"
expect_exit 0 scan
jq -e 'any(.Groups[]; .State=="Retrying")' "$work/result" >/dev/null
sql -c "UPDATE bifrost_server.workflow_run SET staged_dispatch=(staged_dispatch::jsonb||'{\"jobName\":\"old\"}')::text WHERE tenant='alpha'"
reason 2 missing-handler
sql -c "UPDATE bifrost_server.workflow_run SET staged_dispatch=(staged_dispatch::jsonb||'{\"jobName\":\"charge\",\"pool\":\"wrong\"}')::text WHERE tenant='alpha'"
reason 2 incompatible-binding
sql -c "UPDATE bifrost_server.workflow_run SET staged_dispatch=(staged_dispatch::jsonb||'{\"pool\":\"main\",\"requestSchemaId\":\"old\"}')::text WHERE tenant='alpha'"
reason 2 incompatible-payload
sql -c "UPDATE bifrost_server.workflow_run SET staged_dispatch=(staged_dispatch::jsonb-'deadlineUtc')::text WHERE tenant='alpha'"
reason 3 missing-metadata
# The server stores compact commands in checkpoints and omits v for the first version.
sql <<'SQL'
DELETE FROM bifrost_server.workflow_queue;
UPDATE bifrost_server.workflow_run SET staged_dispatch=NULL, lease_id=gen_random_uuid(),
  active_work_id=gen_random_uuid(),lease_expires_at='2030-02-03T04:01:00Z' WHERE tenant='alpha';
UPDATE bifrost_server.workflow_checkpoint SET staged_dispatch=
  '{"j":"charge","k":"hold","s":"order.v1","u":"2030-02-03T04:05:06.1234567+00:00","q":{"note":"unpublished"},"o":"main"}'
WHERE run_id=(SELECT run_id FROM bifrost_server.workflow_run WHERE tenant='alpha');
INSERT INTO bifrost_server.workflow_slot(tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
SELECT tenant,active_work_id,gen_random_uuid(),'main',workflow_name,workflow_version,scope,now()
FROM bifrost_server.workflow_run WHERE tenant='alpha';
SQL
BIFROST_SCHEMA_SAMPLE_IDS=1 expect_exit 0 scan
jq -e 'any(.Samples[]; .State=="InFlight" and .Pool=="main" and (.StagedDeadline|startswith("2030-02-03T04:05:06.1234567")))' "$work/result" >/dev/null
if grep -Fq unpublished "$work/result"; then exit 1; fi
sql -c "UPDATE bifrost_server.workflow_checkpoint SET staged_dispatch=(staged_dispatch::jsonb || '{\"v\":2}')::text WHERE staged_dispatch IS NOT NULL"
reason 2 missing-handler
sql -c "UPDATE bifrost_server.workflow_checkpoint SET staged_dispatch=(staged_dispatch::jsonb-'v'-'q')::text WHERE staged_dispatch IS NOT NULL"
reason 3 missing-metadata
# A marker must identify exactly one source. The original checkpoint and the
# digest of the registered program are still required.
for source in s p; do
    sql -c "UPDATE bifrost_server.workflow_checkpoint SET staged_dispatch=(jsonb_set(staged_dispatch::jsonb,'{r}',to_jsonb('$source'::text)))::text WHERE staged_dispatch IS NOT NULL"
    expect_exit 0 scan
done
sql -c "UPDATE bifrost_server.workflow_checkpoint SET staged_dispatch=(staged_dispatch::jsonb||'{\"r\":\"x\"}')::text WHERE staged_dispatch IS NOT NULL"
reason 3 missing-metadata
sql -c "UPDATE bifrost_server.workflow_checkpoint SET staged_dispatch=(staged_dispatch::jsonb||'{\"r\":\"s\",\"q\":{}}')::text WHERE staged_dispatch IS NOT NULL"
reason 3 missing-metadata
sql -c "DELETE FROM bifrost_server.workflow_slot; UPDATE bifrost_server.workflow_checkpoint SET staged_dispatch=NULL;
        UPDATE bifrost_server.workflow_run SET lease_id=NULL,active_work_id=NULL,lease_expires_at=NULL,status='Waiting' WHERE tenant='alpha'"
reason 3 missing-metadata
sql -c "UPDATE bifrost_server.workflow_run SET status='Running' WHERE tenant='alpha'"
wait_target sleep-duration nap
reason 3 missing-metadata
sql <<'SQL'
INSERT INTO bifrost_server.workflow_timer(timer_id,tenant,workflow_name,workflow_version,scope,generation,revision,node_key,due_at,opened_at,pool)
SELECT gen_random_uuid(),tenant,workflow_name,workflow_version,scope,generation,revision,current_node,'2030-05-03T11:00:00Z',now(),'default'
FROM bifrost_server.workflow_run WHERE tenant='alpha';
SQL
reason 3 missing-metadata
sql <<'SQL'
INSERT INTO bifrost_server.workflow_queue(pool,tenant,workflow_name,workflow_version,scope,invocation_id,queued_at,not_before,queue_kind)
SELECT pool,tenant,workflow_name,workflow_version,scope,timer_id,now(),due_at+interval '1 hour',2
FROM bifrost_server.workflow_timer;
SQL
reason 3 missing-metadata
sql -c "UPDATE bifrost_server.workflow_queue SET not_before=not_before-interval '1 hour'"
BIFROST_SCHEMA_SAMPLE_IDS=1 expect_exit 0 scan
jq -e 'any(.Samples[]; .State=="Sleeping" and .Deadline=="2030-05-03T11:00:00.000000Z")' "$work/result" >/dev/null
sql -c "UPDATE bifrost_server.workflow_timer SET due_at=now()-interval '1 minute';
        UPDATE bifrost_server.workflow_queue SET not_before=now()+interval '30 seconds'"
expect_exit 0 scan
sql -c "UPDATE bifrost_server.workflow_timer SET node_key='stale'"
reason 2 incompatible-revision
sql -c "DELETE FROM bifrost_server.workflow_queue; DELETE FROM bifrost_server.workflow_timer"
wait_target signal-reducer wait
sql <<'SQL'
INSERT INTO bifrost_server.workflow_signal_cursor(cursor_id,tenant,workflow_name,workflow_version,scope,generation,revision,
    node_key,signal_name,payload_schema,timeout_at,opened_at)
SELECT gen_random_uuid(),tenant,workflow_name,workflow_version,scope,generation,revision,current_node,
    'confirmed','order.v1','2030-05-03T11:00:00Z',now()
FROM bifrost_server.workflow_run WHERE tenant='alpha';
SQL
expect_exit 0 scan
jq -e 'any(.Groups[]; .State=="Waiting" and .Tenant=="alpha")' "$work/result" >/dev/null
sql -c "UPDATE bifrost_server.workflow_signal_cursor SET signal_name='changed'"
reason 2 incompatible-payload
sql -c "DELETE FROM bifrost_server.workflow_signal_cursor"
wait_target approval-route approve
expect_exit 0 scan
jq -e 'any(.Groups[]; .State=="AwaitingAdoption" and .Tenant=="alpha")' "$work/result" >/dev/null
sql -c "UPDATE bifrost_server.workflow_run SET current_effect_scope='already-registered' WHERE tenant='alpha'"
reason 3 missing-metadata
sql -c "UPDATE bifrost_server.workflow_run SET current_effect_scope=NULL WHERE tenant='alpha'"
sql <<'SQL'
INSERT INTO bifrost_server.workflow_approval(approval_id,tenant,workflow_name,workflow_version,scope,generation,revision,
    node_key,required_grant,timeout_at,opened_at)
SELECT gen_random_uuid(),tenant,workflow_name,workflow_version,scope,generation,revision,current_node,
    'orders.approve','2030-05-03T11:00:00Z',now()
FROM bifrost_server.workflow_run WHERE tenant='alpha';
SQL
BIFROST_SCHEMA_SAMPLE_IDS=1 expect_exit 0 scan
jq -e 'any(.Samples[]; .State=="Waiting" and .Deadline=="2030-05-03T11:00:00.000000Z")' "$work/result" >/dev/null
sql -c "UPDATE bifrost_server.workflow_approval SET required_grant='stale'"
reason 2 incompatible-binding
sql -c "UPDATE bifrost_server.workflow_approval SET required_grant='orders.approve',timeout_at=NULL"
reason 3 missing-metadata
sql -c "DELETE FROM bifrost_server.workflow_approval"
echo "Verified in-flight, queued, retrying, review, sleeping, signal and approval states including compact server checkpoints."
make_manifest '.'
sql -v graph="$(jq -r '.Manifest.Workflows[0].Digest' "$work/target")" <<'SQL'
DELETE FROM bifrost_server.workflow_queue;
UPDATE bifrost_server.workflow_run SET staged_dispatch=NULL, graph_digest=:'graph', current_node='prepare', status='Running';
INSERT INTO bifrost_server.workflow_signal(tenant,workflow_name,workflow_version,scope,deduplication_id,signal_name,payload,payload_schema)
SELECT tenant,workflow_name,workflow_version,scope,'pending','old','{}','old.v1'
FROM bifrost_server.workflow_run WHERE tenant='beta';
SQL
reason 2 incompatible-payload
buffered=$(jq -r .SourceDigest "$work/result")
sql -c "UPDATE bifrost_server.workflow_signal SET payload='{\"note\":\"do-not-print\"}'"
reason 2 incompatible-payload
jq -e --arg old "$buffered" '.SourceDigest!=$old' "$work/result" >/dev/null
sql -c "DELETE FROM bifrost_server.workflow_signal"
expect_exit 0 scan
out=$(sql 2>&1 <<'SQL'
LISTEN bifrost_pool_wake;
UPDATE bifrost_server.workflow_run
SET active_work_id = gen_random_uuid(), lease_id = gen_random_uuid(), lease_expires_at = now() + interval '5 minutes'
WHERE tenant='alpha';
INSERT INTO bifrost_server.workflow_slot(tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
SELECT tenant, active_work_id, gen_random_uuid(), 'direct', workflow_name, workflow_version, scope, now()
FROM bifrost_server.workflow_run WHERE tenant='alpha';
INSERT INTO bifrost_server.workflow_queue(pool, tenant, workflow_name, workflow_version, scope, invocation_id, queued_at)
SELECT 'direct',tenant,workflow_name,workflow_version,scope,gen_random_uuid(),now()
FROM bifrost_server.workflow_run WHERE tenant='beta';
DO $$
DECLARE
    original bifrost_server.workflow_run%ROWTYPE;
    result record;
BEGIN
    SELECT * INTO STRICT original FROM bifrost_server.workflow_run WHERE tenant='alpha';
    SELECT * INTO STRICT result FROM bifrost_server.record_no_progress_fault_v1(
        original.service_schema, original.tenant, original.workflow_name, original.workflow_version, original.scope,
        original.generation, original.revision, 0::smallint, original.active_work_id, gen_random_uuid(),
        NULL::smallint, 'stale', original.current_node, 'input', 2);
    IF result.applied THEN RAISE EXCEPTION 'Stale owner consumed fault budget'; END IF;
    SELECT * INTO STRICT result FROM bifrost_server.record_no_progress_fault_v1(
        original.service_schema, original.tenant, original.workflow_name, original.workflow_version, original.scope,
        original.generation, original.revision, 0::smallint, original.active_work_id, original.lease_id,
        NULL::smallint, 'first', original.current_node, 'input', 2);
    IF NOT result.applied OR result.moved_to_review OR result.fault_count <> 1 OR
        (SELECT no_progress_faults FROM bifrost_server.workflow_run WHERE tenant='alpha') <> 1 THEN
        RAISE EXCEPTION 'Live owner failed to record its first no-progress fault';
    END IF;
END $$;
DELETE FROM bifrost_server.workflow_slot WHERE tenant='alpha';
SELECT 'released';
SQL
)
printf '%s\n' "$out"
grep -Fq '__pool_place:direct' <<<"$out"
echo "Verified a peer wake on slot release and exactly one fault after stale and live leases."
sql -c "INSERT INTO bifrost_workflow_history.history VALUES('unknown','10.0.4')"
expect_exit 3 scan
expect_exit 1 tool status workflow
echo "Verified the installed plan and full store histories, stale targets, document drain, visibility, reader and handler checks."
