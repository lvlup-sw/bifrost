#!/usr/bin/env bash
# The tests of the cross-engine benchmark harness. They check that it works, and they measure no speed.
#
#   dispatch-benchmarks.sh           build each driver, start PostgreSQL and run the Go, C# and Python tests
#   dispatch-benchmarks.sh drivers   only build the C# drivers, for a change of the product that could break them
#   dispatch-benchmarks.sh python    run only the Python tests, which use a stub driver and need no build or server
source "$(dirname "$0")/lib.sh"
source "$(dirname "$0")/services.sh"

bench=benchmarks/engines/postgres-dispatch
go_modules=(DbosBench RestateGoBench)
go_version=1.26.12
go_sha256_amd64=625e6b3f7170876645a980a9c5813c1bba8b3182ba2d06f002b8dcbb599b9f1f
go_sha256_arm64=f9d17b1a3568a74cf5ff519f43de64dd6b90460fb0fc875324b3df8aba991428

python_tests() {
  local directory
  python3 --version
  for directory in "$bench" benchmarks/probes; do
    python3 -B -m unittest discover -s "$directory" -p 'test_*.py'
  done
}

# bifrost.slnx does not have the drivers, because they need packages of the other engines.
build_drivers() {
  local project slnx
  mkdir -p "$OUT"
  slnx="$OUT/bench-drivers.slnx"
  {
    printf '<Solution>\n'
    for project in "$bench"/*/*.csproj verification/distributed-workflows/CombinerBench/CombinerBench.csproj; do
      printf '  <Project Path="%s/%s" />\n' "$PWD" "$project"
    done
    printf '</Solution>\n'
  } > "$slnx"
  echo "--- Building benchmark drivers via $slnx"
  dotnet build "$slnx" -c Release
}

case "${1:-all}" in
  python) python_tests; exit 0 ;;
  drivers) build_drivers; exit 0 ;;
  all) ;;
  *) die 'Usage: dispatch-benchmarks.sh [drivers|python]' ;;
esac

engine=${CONTAINER_ENGINE:-docker}
"$engine" info >/dev/null || die "The benchmark tests need a running container engine ($engine)"
work=$(mktemp -d)
containers=()
cleanup() {
  if (( ${#containers[@]} > 0 )); then
    "$engine" rm --force --volumes "${containers[@]}" >/dev/null || true
  fi
  chmod -R u+w "$work"
  rm -rf -- "$work"
}
trap cleanup EXIT

# The Go of the image, if it is 1.26 or later or can select the version of go.mod. Otherwise the pinned archive, which must
# have its checksum.
require_go() {
  local found architecture checksum
  found=$(cd "$bench/${go_modules[0]}" && go env GOVERSION 2>/dev/null) || found=
  if [[ -n "$found" && $(printf '%s\n' "$found" "go${go_version%.*}" | sort -V | head -n 1) == "go${go_version%.*}" ]]; then
    return
  fi
  case $(uname -m) in
    x86_64) architecture=amd64 checksum=$go_sha256_amd64 ;;
    aarch64 | arm64) architecture=arm64 checksum=$go_sha256_arm64 ;;
    *) die "No pinned Go for $(uname -m)" ;;
  esac
  echo "--- Installing Go $go_version"
  curl -fsSL --retry 3 "https://dl.google.com/go/go$go_version.linux-$architecture.tar.gz" -o "$work/go.tar.gz"
  echo "$checksum  $work/go.tar.gz" | sha256sum -c --quiet
  tar -C "$work" -xzf "$work/go.tar.gz"
  export PATH="$work/go/bin:$PATH" GOTOOLCHAIN=local
}

# A server for one test project. The counters of the C# tests need an idle one.
start_bench_postgres() {
  start_postgres "$1" "$vector_image" -c shared_preload_libraries=pg_stat_statements -c autovacuum=off "${@:2}"
}

ready_bench_postgres() {
  wait_postgres "$1"
  "$engine" exec "$1" psql -q -v ON_ERROR_STOP=1 -h 127.0.0.1 -U postgres -c 'CREATE EXTENSION pg_stat_statements'
}

go_server=
counter_server=
start_bench_postgres go_server
start_bench_postgres counter_server -c pg_stat_statements.max=100

require_go
for module in "${go_modules[@]}"; do
  echo "--- Building $module"
  (cd "$bench/$module" && go version && go vet ./... && go build -o "$work/bin/" .)
done
echo '--- Checking InngestBench'
(
  cd "$bench/InngestBench"
  node --version
  npm ci --no-audit --no-fund
  for script in *.mjs; do
    node --check "$script"
  done
)
build_drivers
echo '--- Building the C# tests'
dotnet build tests/Bifrost.DispatchBenchmarks.Tests/Bifrost.DispatchBenchmarks.Tests.csproj -c Release

ready_bench_postgres "$go_server"
ready_bench_postgres "$counter_server"
export BENCH_REQUIRE_SERVER=1
# Neither value names a database, as in the store.json of a session.
BENCH_TEST_POSTGRES="postgres://postgres@127.0.0.1:$(service_port "$go_server" 5432)"
SUITE_TEST_NPGSQL="Host=127.0.0.1;Port=$(service_port "$counter_server" 5432);Username=postgres"
export BENCH_TEST_POSTGRES SUITE_TEST_NPGSQL
for module in "${go_modules[@]}"; do
  echo "--- Testing $module"
  (cd "$bench/$module" && go test -count=1 ./...)
done
echo '--- Testing the C# library'
dotnet tests/Bifrost.DispatchBenchmarks.Tests/bin/Release/net10.0/Bifrost.DispatchBenchmarks.Tests.dll
echo '--- Testing the harness, the gate and the site data'
python_tests
