#!/usr/bin/env bash
set -euo pipefail
database=${1:?Pass a fresh disposable rehearsal database}
root=$(git rev-parse --show-toplevel)
pg=("${SCHEMA_TEST_ENGINE:-docker}" exec -i "$SCHEMA_TEST_CONTAINER" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d "$database")
export BIFROST_SCHEMA_CONNECTION="$SCHEMA_TEST_CONNECTION;Database=$database"
reject() { if "$@"; then echo 'Expected dependency drain refusal' >&2; exit 1; fi; }
"${pg[@]}" < "$root/tests/Bifrost.Quartz.Tests/Fixtures/BifrostInboxRetention.sql"
sed 's/bifrost_v3\./bifrost_v3_drain./g;s/CREATE SCHEMA bifrost_v3;/CREATE SCHEMA bifrost_v3_drain;/' \
    "$root/tests/Bifrost.Durable.Tests/Fixtures/ArchivedPortableJournal.sql" | "${pg[@]}"
# The archived operator fixture omits the runtime generation and retained-permit tables.
"${pg[@]}" <<'SQL'
CREATE TABLE bifrost_v3_drain.runtime_namespace (
    singleton boolean PRIMARY KEY CHECK (singleton), namespace_name text NOT NULL, schema_version integer NOT NULL,
    provider text NOT NULL CHECK (provider='postgresql'), generation uuid NOT NULL UNIQUE);
INSERT INTO bifrost_v3_drain.runtime_namespace VALUES(true,'bifrost_v3_drain',4,'postgresql',gen_random_uuid());
CREATE TABLE bifrost_v3_drain.retained_dependency_permit (
    dependency_key text NOT NULL REFERENCES bifrost_v3_drain.dependency(key), effect_id uuid NOT NULL, work_id uuid NOT NULL UNIQUE,
    pool text NOT NULL, tenant text NOT NULL, recorded_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    PRIMARY KEY(dependency_key,effect_id), FOREIGN KEY(pool,tenant,work_id) REFERENCES bifrost_v3_drain.work(pool,tenant,work_id));
SQL
for schema in bifrost_durable bifrost_v3_drain; do
    gate=("$SCHEMA_TEST_TOOL" verify-dependency-drain "$schema" render 1 2 0.25)
    "${pg[@]}" -c "INSERT INTO $schema.dependency VALUES('render',1,2,0.25,0,statement_timestamp())"
    reject "${gate[@]}"
    "${pg[@]}" -c "UPDATE $schema.dependency SET tokens=2, refilled_at=statement_timestamp()+interval '1 hour'"
    reject "${gate[@]}"
    "${pg[@]}" -c "UPDATE $schema.dependency SET refilled_at=statement_timestamp()"
    reject "$SCHEMA_TEST_TOOL" verify-dependency-drain "$schema" render 1 3 0.25
    reject "$SCHEMA_TEST_TOOL" verify-dependency-drain "$schema" missing 1 2 0.25
    "${pg[@]}" -c "INSERT INTO $schema.pool(name) VALUES('fixture')"
    extra=""; values=""
    if [[ $schema == bifrost_v3_drain ]]; then extra=",policy_generation,virtual_rank,stripe"; values=",1,0,0"; fi
    "${pg[@]}" -c "INSERT INTO $schema.work(work_id,pool,tenant,source,request_id,schema_version,work_class,payload,accepted_at,state,dependency_key$extra)
        VALUES('00000000-0000-0000-0000-000000000001','fixture','tenant',0,'request',1,0,'{}',now(),0,'render'$values)"
    reject "${gate[@]}"
    "${pg[@]}" -c "UPDATE $schema.work SET state=5"
    reject "${gate[@]}"
    "${pg[@]}" -c "UPDATE $schema.work SET state=3"
    if [[ $schema == bifrost_v3_drain ]]; then
        "${pg[@]}" -c "INSERT INTO $schema.retained_dependency_permit(dependency_key,effect_id,work_id,pool,tenant) SELECT 'render',work_id,work_id,pool,tenant FROM $schema.work"
        reject "${gate[@]}"
        "${pg[@]}" -c "DELETE FROM $schema.retained_dependency_permit; UPDATE $schema.work SET external_may_be_running=true, external_lifetime_ticks=1000, external_deadline=accepted_at+interval '1 hour'"
        reject "${gate[@]}"
        "${pg[@]}" -c "UPDATE $schema.work SET external_may_be_running=false"
    fi
    "${gate[@]}" | jq -e '.AvailableTokens==2 and .MaximumConcurrent==1 and .SettledWork==1 and .StartsPerSecond==0.25'
done
