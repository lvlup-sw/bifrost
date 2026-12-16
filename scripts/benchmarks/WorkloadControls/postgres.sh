#!/usr/bin/env bash
# Use a new database per arm. Build tests/Bifrost.Durable.Tests -c Release in both checkouts first.
set -euo pipefail
base=$(realpath "${1:?Pass the baseline checkout}")
out=${2:?Pass a new output directory}
mkdir -- "$out"
out=$(realpath "$out")
root=$(git rev-parse --show-toplevel)
cd "$root"
source scripts/ci/lib.sh
source scripts/ci/services.sh
engine=${CONTAINER_ENGINE:-podman}
export DOTNET_PROCESSOR_COUNT=4 POSTGRES_PASSWORD
POSTGRES_PASSWORD=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
containers=()
cleanup() {
    local id
    for id in "${containers[@]}"; do "$engine" rm -fv "$id" >/dev/null; done
}
trap cleanup EXIT
workload=$("$engine" run -d -p 127.0.0.1::5432 -e POSTGRES_PASSWORD "$vector_image" \
    -c shared_preload_libraries=pg_stat_statements -c pg_stat_statements.track_planning=on)
containers+=("$workload")
wait_postgres "$workload"
port=$(service_port "$workload" 5432)
sql() { "$engine" exec "$workload" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d "$1" -c "$2"; }
sql postgres "SELECT version(), current_setting('fsync'), current_setting('synchronous_commit')" > "$out/server.txt"
prepare_database() {
    sql postgres "CREATE DATABASE $1"
    sql "$1" "CREATE EXTENSION pg_stat_statements"
    export BIFROST_ALLOCATION_TEST_CONN="Host=127.0.0.1;Port=$port;Database=$1;Username=postgres;Password=$POSTGRES_PASSWORD"
    initial=$(sql postgres "SELECT pg_database_size('$1')")
}
dll=tests/Bifrost.Durable.Tests/bin/Release/net10.0/Bifrost.Durable.Tests.dll
for ((round=0; round<=${PASSES:-7}; round++)); do
    if ((round % 2)); then order=(main candidate); else order=(candidate main); fi
    for variant in "${order[@]}"; do
        checkout=$root
        if [[ $variant == main ]]; then checkout=$base; fi
        db="r${round}${variant}"
        echo "$db"
        prepare_database "$db"
        BIFROST_PG_CLIENTS=4 BIFROST_PG_ROUND="$round" BIFROST_PG_GRANT_MODE=next \
            BIFROST_PG_DISPATCH_CSV="$out/$db.csv" BIFROST_PG_PROFILE_CSV="$out/$db-profile.csv" \
            dotnet "$checkout/$dll" --treenode-filter '/*/*/PostgresDispatchBenchmark/MeasureDispatchPolicies' > "$out/$db.log"
        if [[ ! -f "$out/dispatch.csv" ]]; then
            echo "variant,$(head -1 "$out/$db.csv"),statements,lock_samples,db_growth_bytes" > "$out/dispatch.csv"
        fi
        counts=$(awk -F, '$5=="statement"{s+=$8} $5=="sample"&&$7=="Lock"{l+=$8} END{print s+0 "," l+0}' "$out/$db-profile.csv")
        growth=$(sql postgres "SELECT pg_database_size('$db')-$initial")
        echo "$variant,$(tail -1 "$out/$db.csv"),$counts,$growth" >> "$out/dispatch.csv"
    done
done
witness=$("$engine" run -d -p 127.0.0.1::5432 -e POSTGRES_PASSWORD "$witness_image")
containers+=("$witness")
wait_postgres "$witness"
export BIFROST_RECOVERY_CONTROL_TEST_CONN
BIFROST_RECOVERY_CONTROL_TEST_CONN="Host=127.0.0.1;Port=$(service_port "$witness" 5432);Username=postgres;Password=$POSTGRES_PASSWORD;Database=postgres"
prepare_database importer
before=$(sql postgres 'SELECT pg_current_wal_insert_lsn()')
dotnet "$root/$dll" --treenode-filter '/*/*/WorkflowCoordinatorTests/WorkloadRecoveryCombines*' \
    --report-trx --results-directory "$out" > "$out/importer.log"
echo 'statements,wal_bytes,db_growth_bytes' > "$out/importer.csv"
sql importer "SELECT sum(calls)||','||pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$before')||','||(pg_database_size('importer')-$initial)
    FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname='importer')" >> "$out/importer.csv"
