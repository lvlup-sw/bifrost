#!/usr/bin/env bash
# Run on an idle Linux host with ten dedicated logical CPUs.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
base=${FIRST_CPU:-16}
out=$(realpath -m "${1:?Pass a new output directory}")
mkdir "$out"
dotnet build tests/Bifrost.Durable.Tests -c Release
binary=tests/Bifrost.Durable.Tests/bin/Release/net10.0/Bifrost.Durable.Tests.dll
git rev-parse HEAD >"$out/revision"
dotnet --info >"$out/sdk"
lscpu >"$out/cpus"
containers=()
cleanup() {
    for instance in "${containers[@]}"; do podman rm -f "$instance" >/dev/null; done
}
trap cleanup EXIT
for i in {0..4}; do
    instance=$(podman run --entrypoint /usr/bin/taskset -e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=bifrost \
        -p 127.0.0.1::5432 -d docker.io/library/postgres:17.12 -c "$((base+i))" /usr/local/bin/docker-entrypoint.sh postgres \
        -c shared_preload_libraries=pg_stat_statements -c shared_buffers=256MB)
    containers+=("$instance")
done
pids=()
for i in {0..4}; do
    (
        instance=${containers[i]}
        timeout 60 podman exec "$instance" sh -c 'until pg_isready -h 127.0.0.1 -U postgres -d bifrost; do sleep 1; done'
        port=$(podman port "$instance" 5432 | cut -d: -f2)
        export BIFROST_ALLOCATION_TEST_CONN="Host=127.0.0.1;Port=$port;Username=postgres;Database=bifrost"
        export BIFROST_INSPECTION_BENCH="$out" BIFROST_INSPECTION_PAIR="$i" DOTNET_PROCESSOR_COUNT=1
        for scale in 70 700; do
            export BIFROST_INSPECTION_SCALE="$scale"
            for test in SearchScalesToSevenHundred FrequentReadsAreBounded; do
                taskset -c "$((base+5+i))" dotnet "$binary" --treenode-filter "/*/*/OperationsPerformanceTests/$test" \
                    --results-directory "$out/report-$scale-$i-$test" --report-trx --report-trx-filename bench.trx \
                    >"$out/$scale-$i-$test.log" 2>&1
            done
        done
    ) &
    pids+=("$!")
done
result=0
for pid in "${pids[@]}"; do wait "$pid" || result=1; done
(( result == 0 )) || exit 1
python3 verification/benchmarks/operations/grade.py "$out"
