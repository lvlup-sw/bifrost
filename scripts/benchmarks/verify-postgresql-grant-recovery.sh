#!/usr/bin/env bash
# Pass a PostgresAllocatorTests crash case to exercise a benchmark overlay.
set -euo pipefail
root=$(git rev-parse --show-toplevel)
project="$root/tests/Bifrost.Durable.Tests"
dotnet build "$project" -c Release --nologo
engine=${CONTAINER_ENGINE:-podman}
signals=$(mktemp -d)
container=
test_pid=
cleanup() {
    if [[ -n "$test_pid" ]]; then kill "$test_pid" 2>/dev/null || true; fi
    if [[ -n "$container" ]]; then "$engine" rm -fv "$container" >/dev/null; fi
    rm -rf -- "$signals"
}
trap cleanup EXIT
# The fresh container is the only server this script can stop. Only loopback can reach it.
password=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
container=$("$engine" run -d -p 127.0.0.1::5432 -e POSTGRES_PASSWORD="$password" docker.io/library/postgres:16)
port=$("$engine" port "$container" 5432/tcp)
sql() { "$engine" exec "$container" psql -U postgres -XAtq -v ON_ERROR_STOP=1 -c "$1"; }
wait_for_server() {
    for ((i=0; i<150; i++)); do
        if "$engine" exec "$container" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then return; fi
        sleep 0.2
    done
    return 1
}
wait_for_server
[[ $(sql "SELECT current_setting('fsync')='on' AND current_setting('synchronous_commit')='on'") == t ]]
started=$(sql 'SELECT pg_postmaster_start_time()')
echo "PostgreSQL $(sql 'SHOW server_version') with fsync and synchronous_commit enabled"
export STRATEGOS_ALLOCATION_TEST_CONN="Host=127.0.0.1;Port=${port##*:};Database=postgres;Username=postgres;Password=$password;Pooling=false"
export BIFROST_GRANT_CRASH_SIGNALS="$signals"
dotnet "$project/bin/Release/net10.0/Strategos.Durable.Tests.dll" \
    --treenode-filter "/*/*/${2:-PostgresAllocatorTests}/${1:-KeyedGrantRecoversAfterServerCrashWithOneTransactionOpen}" &
test_pid=$!
for ((i=0; i<600; i++)); do
    [[ -e "$signals/ready" ]] && break
    kill -0 "$test_pid" 2>/dev/null || { echo 'Test exited before staging the grant' >&2; exit 1; }
    sleep 0.1
done
[[ -e "$signals/ready" ]]
"$engine" kill --signal KILL "$container" >/dev/null
"$engine" start "$container" >/dev/null
wait_for_server
[[ $(sql 'SELECT pg_postmaster_start_time()') != "$started" ]]
touch "$signals/restarted"
wait "$test_pid"
test_pid=
