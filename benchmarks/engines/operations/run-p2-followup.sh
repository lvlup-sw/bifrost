#!/usr/bin/env bash
# Supply BIFROST_BROWSER_CONTROL from prepare-p2-control.sh and BIFROST_INSPECTOR_PLAYWRIGHT.
# Allocate separate CPUs for PostgreSQL and the browser workload on an idle host.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
: "${BIFROST_BROWSER_CONTROL:?Prepare the archived control first}"
: "${BIFROST_INSPECTOR_PLAYWRIGHT:?Supply the Playwright CLI}"
out=$(realpath -m "${1:?Pass a new output directory}")
mkdir "$out"
git rev-parse HEAD > "$out/revision"
export DOTNET_PROCESSOR_COUNT=3
POSTGRES_PASSWORD=$(openssl rand -hex 24)
export POSTGRES_PASSWORD
instance=$(podman run --rm --entrypoint /usr/bin/taskset -e POSTGRES_PASSWORD -e POSTGRES_DB=bifrost \
    -p 127.0.0.1::5432 -d docker.io/library/postgres:17.12 -c "${POSTGRES_CPU:-16}" \
    /usr/local/bin/docker-entrypoint.sh postgres -c shared_preload_libraries=pg_stat_statements -c shared_buffers=256MB)
trap 'podman stop "$instance" >/dev/null' EXIT
timeout 60 podman exec "$instance" sh -c 'until pg_isready -h 127.0.0.1 -U postgres -d bifrost; do sleep 1; done'
port=$(podman port "$instance" 5432 | cut -d: -f2)
export BIFROST_ALLOCATION_TEST_CONN="Host=127.0.0.1;Port=$port;Username=postgres;Database=bifrost;Password=$POSTGRES_PASSWORD"
unset POSTGRES_PASSWORD
podman exec "$instance" taskset -pc 1
result=0
for mode in diagnostics default; do
    if [[ "$mode" == diagnostics ]]; then
        export BIFROST_COMPARE_DIAGNOSTICS=1
    else
        unset BIFROST_COMPARE_DIAGNOSTICS
    fi
    taskset -c "${CLIENT_CPUS:-21-24}" python3 verification/consumer-needs/p2.py "$out/$mode" --ids 313 \
        >"$out/$mode.log" 2>&1 || result=1
done
exit "$result"
