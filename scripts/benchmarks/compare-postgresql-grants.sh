#!/usr/bin/env bash
# Run from a checkout with .NET 10, Python 3 and a local PostgreSQL 16 container image.
set -euo pipefail
out=${1:?Pass a new output directory for per-round results and server lock profiles}
mkdir -- "$out"
out=$(realpath "$out")
root=$(git rev-parse --show-toplevel)
project="$root/tests/Bifrost.Durable.Tests"
dotnet build "$project" -c Release --nologo -m:1
engine=${CONTAINER_ENGINE:-podman}
export POSTGRES_PASSWORD
POSTGRES_PASSWORD=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
container=$("$engine" run -d -p 127.0.0.1::5432 -e POSTGRES_PASSWORD docker.io/library/postgres:16 \
    -c logging_collector=on -c log_destination=jsonlog -c log_filename=bench \
    -c log_parameter_max_length=0 -c shared_preload_libraries=pg_stat_statements \
    -c pg_stat_statements.track_planning=on)
trap '"$engine" rm -fv "$container" >/dev/null' EXIT
port=$("$engine" port "$container" 5432/tcp)
sql() { "$engine" exec "$container" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d "$1" -c "$2"; }
for ((i=0; i<150; i++)); do
    if "$engine" exec "$container" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
    sleep 0.2
done
sql postgres "SELECT version(), current_setting('fsync'), current_setting('synchronous_commit')" > "$out/server.txt"
[[ $(sql postgres "SELECT current_setting('fsync')='on' AND current_setting('synchronous_commit')='on'") == t ]]
# Round zero warms the server. Score 1–3. Use 4–5 for separate lock profiles.
for round in {0..5}; do
    for clients in 4 16; do
        modes=(poll next)
        if (( (round + clients / 16) % 2 )); then modes=(next poll); fi
        for mode in "${modes[@]}"; do
            db="r${round}c${clients}${mode}"
            echo "$db"
            sql postgres "CREATE DATABASE $db"
            sql "$db" "CREATE EXTENSION pg_stat_statements"
            if (( round >= 4 )); then sql postgres "ALTER DATABASE $db SET log_min_duration_statement=0"; fi
            export STRATEGOS_ALLOCATION_TEST_CONN="Host=127.0.0.1;Port=${port##*:};Database=$db;Username=postgres;Password=$POSTGRES_PASSWORD"
            BIFROST_PG_CLIENTS="$clients" BIFROST_PG_ROUND="$round" BIFROST_PG_GRANT_MODE="$mode" \
                BIFROST_PG_DISPATCH_CSV="$out/$db.csv" dotnet "$project/bin/Release/net10.0/Strategos.Durable.Tests.dll" \
                --treenode-filter '/*/*/PostgresDispatchBenchmark/MeasureDispatchPolicies' > "$out/$db.log"
        done
    done
done
logfile=$(sql postgres "SELECT pg_current_logfile('jsonlog')")
"$engine" exec "$container" cat "/var/lib/postgresql/data/$logfile" | \
    python3 "$root/scripts/benchmarks/postgres-grant-locks.py" "$out" > "$out/lock-holds.csv"
