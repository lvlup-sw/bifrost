#!/usr/bin/env bash
# Original Bifrost CI receipts use the earlier class roster and per-assembly line and branch floors.
# Recheck a saved results directory with: dotnet run --project eng/Bifrost.Coverage -- coverage DIRECTORY
# Check one saved run with: dotnet run --project eng/Bifrost.Coverage -- trx FILE
# Build once, run every coverage test project, and gate merged line coverage.
# --build-only and --test-only split the two phases, so durable-validation.sh
# can start its PostgreSQL checks while the tests run.
#
# The gate counts exact Cobertura line counters over the Bifrost shipping
# assemblies (test, JasperFx, Wolverine, Marten, Weasel and Npgsql assemblies
# are filtered out) and fails below THRESHOLD percent. Every project must run
# and pass at least one test.
#
# PostgreSQL: Bifrost.Generators.Behavioral.Tests needs a database named
# bifrost_behavioral, passed as an Npgsql connection string in
# BIFROST_BEHAVIORAL_TEST_CONN. When that variable is unset, this script
# starts a throwaway PostgreSQL server on 127.0.0.1 for the duration of the run.
# That needs either PostgreSQL server binaries in the image (initdb, pg_ctl,
# createdb), or root with apt-get and package network access, in which case it
# installs the distribution's PostgreSQL package first. The local server also
# supplies an allocation database for the Durable and Quartz suites. When the
# worker injects only its disposable behavioral database, both suites use it
# unless given a separate allocation binding. The local setup starts a second
# server for recovery when no independent control connection was supplied.
# As root, the server runs as the postgres user.
source "$(dirname "$0")/lib.sh"
export DOTNET_HOSTBUILDER__RELOADCONFIGONCHANGE=false

coverage_dll=eng/Bifrost.Coverage/bin/Release/net10.0/Bifrost.Coverage.dll
coverage_gate=(dotnet "$coverage_dll")

THRESHOLD=80
# Bound each test project and stop the other lanes on the first failure.
SOLUTION=bifrost.slnx
ASSEMBLY_FILTERS='-*Tests;-JasperFx*;-Wolverine*;-Marten*;-Weasel*;-Npgsql*'
PG_PORT=55432
GENERATOR_PARALLELISM=2
DURABLE_PARALLELISM=4
SERVER_PARALLELISM=3
BEHAVIORAL_PARALLELISM=2
if command -v nproc >/dev/null && (( $(nproc) >= 8 )); then
  GENERATOR_PARALLELISM=4
  DURABLE_PARALLELISM=8
  SERVER_PARALLELISM=4
  BEHAVIORAL_PARALLELISM=4
fi

# Adding or removing a test project must change this list, so the gate cannot
# shrink without a reviewed scripts/ci change. The two Benchmarks.Tests projects are out
# of scope: durable-validation.sh runs them. Contracts.Tests runs in the contracts step.
PROJECTS=(
  tests/Bifrost.Concurrency.Tests/Bifrost.Concurrency.Tests.csproj
  tests/Bifrost.Agents.AgentFramework.Npgsql.Tests/Bifrost.Agents.AgentFramework.Npgsql.Tests.csproj
  tests/Bifrost.Agents.AgentFramework.Tests/Bifrost.Agents.AgentFramework.Tests.csproj
  tests/Bifrost.Agents.Mcp.Tests/Bifrost.Agents.Mcp.Tests.csproj
  tests/Bifrost.Agents.Tests/Bifrost.Agents.Tests.csproj
  tests/Bifrost.Analyzers.Tests/Bifrost.Analyzers.Tests.csproj
  tests/Bifrost.Architecture.Tests/Bifrost.Architecture.Tests.csproj
  tests/Bifrost.Caching.Fusion.Tests/Bifrost.Caching.Fusion.Tests.csproj
  tests/Bifrost.Transport.Tests/Bifrost.Transport.Tests.csproj
  tests/Bifrost.Durable.Net11.Tests/Bifrost.Durable.Net11.Tests.csproj
  tests/Bifrost.Durable.Tests/Bifrost.Durable.Tests.csproj
  tests/Bifrost.Durable.Redis.Tests/Bifrost.Durable.Redis.Tests.csproj
  tests/Bifrost.Durable.Wolverine.Tests/Bifrost.Durable.Wolverine.Tests.csproj
  tests/Bifrost.EnumJson.SourceGeneration.Tests/Bifrost.EnumJson.SourceGeneration.Tests.csproj
  tests/Bifrost.Generators.Tests/Bifrost.Generators.Tests.csproj
  tests/Bifrost.Inspector.Tests/Bifrost.Inspector.Tests.csproj
  tests/Bifrost.Infrastructure.Tests/Bifrost.Infrastructure.Tests.csproj
  tests/Bifrost.Ontology.Embeddings.Tests/Bifrost.Ontology.Embeddings.Tests.csproj
  tests/Bifrost.Ontology.Generators.Tests/Bifrost.Ontology.Generators.Tests.csproj
  tests/Bifrost.Ontology.MCP.Hosting.Tests/Bifrost.Ontology.MCP.Hosting.Tests.csproj
  tests/Bifrost.Ontology.MCP.Tests/Bifrost.Ontology.MCP.Tests.csproj
  tests/Bifrost.Ontology.Npgsql.Tests/Bifrost.Ontology.Npgsql.Tests.csproj
  tests/Bifrost.Ontology.Tests/Bifrost.Ontology.Tests.csproj
  tests/Bifrost.Quartz.Tests/Bifrost.Quartz.Tests.csproj
  tests/Bifrost.SampleCatalogs.Tests/Bifrost.SampleCatalogs.Tests.csproj
  tests/Bifrost.Scenarios/Bifrost.Scenarios.csproj
  tests/Bifrost.Server.Sdk.Tests/Bifrost.Server.Sdk.Tests.csproj
  tests/Bifrost.Server.Tests/Bifrost.Server.Tests.csproj
  tests/Bifrost.Services.Tests/Bifrost.Services.Tests.csproj
  tests/Bifrost.Templates.Tests/Bifrost.Templates.Tests.csproj
  tests/Bifrost.Testing.Tests/Bifrost.Testing.Tests.csproj
  tests/Bifrost.Tests/Bifrost.Tests.csproj
  tests/Bifrost.WorkerRunner.Docker.Tests/Bifrost.WorkerRunner.Docker.Tests.csproj
  tests/Bifrost.WorkerRunner.Testing.Tests/Bifrost.WorkerRunner.Testing.Tests.csproj
)

check_roster() {
  python3 -I scripts/ci/coverage_roster.py "${PROJECTS[@]}"
}

pg_bindir() {
  local initdb
  initdb=$(find /usr/lib/postgresql -path '*/bin/initdb' 2>/dev/null | sort -V | tail -n 1)
  [[ -n "$initdb" ]] || initdb=$(command -v initdb) || return 1
  dirname "$initdb"
}

start_postgres() {
  if [[ -n "${BIFROST_BEHAVIORAL_TEST_CONN:-}" ]]; then
    export BIFROST_ALLOCATION_TEST_CONN="${BIFROST_ALLOCATION_TEST_CONN:-$BIFROST_BEHAVIORAL_TEST_CONN}"
    return
  fi

  local bin
  bin=$(pg_bindir || true)
  if [[ -z "$bin" && "$(id -u)" == 0 ]] && command -v apt-get >/dev/null; then
    echo '--- Installing PostgreSQL'
    apt-get update -qq
    DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends postgresql >/dev/null
    bin=$(pg_bindir || true)
  fi
  [[ -n "$bin" ]] || die 'PostgreSQL server binaries are unavailable; set BIFROST_BEHAVIORAL_TEST_CONN or run as root with apt-get'

  local as_pg=()
  if [[ "$(id -u)" == 0 ]]; then
    id postgres >/dev/null 2>&1 || die 'running as root requires a postgres user to own the server'
    as_pg=(runuser -u postgres --)
  fi

  echo '--- Starting PostgreSQL'
  PG_DIR=$(mktemp -d)
  local password
  password=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
  printf '%s\n' "$password" >"$PG_DIR/password"
  [[ ${#as_pg[@]} -eq 0 ]] || chown -R postgres "$PG_DIR"
  "${as_pg[@]}" "$bin/initdb" -D "$PG_DIR/data" -U postgres --pwfile="$PG_DIR/password" \
    --auth=scram-sha-256 -E UTF8 >/dev/null
  "${as_pg[@]}" "$bin/pg_ctl" -D "$PG_DIR/data" -l "$PG_DIR/server.log" -w \
    -o "-c listen_addresses=127.0.0.1 -p $PG_PORT -k $PG_DIR -c max_connections=400" start >/dev/null
  PG_STOP=("${as_pg[@]}" "$bin/pg_ctl" -D "$PG_DIR/data" -m fast stop)
  trap '"${PG_STOP[@]}" >/dev/null || true' EXIT

  # A recovery witness must have a different PostgreSQL system identifier.
  # Use a private socket so the second server needs no additional TCP port.
  if [[ -z "${BIFROST_RECOVERY_CONTROL_TEST_CONN:-}" ]]; then
    local witness="$PG_DIR/witness"
    "${as_pg[@]}" mkdir "$witness"
    "${as_pg[@]}" "$bin/initdb" -D "$witness/data" -U postgres --pwfile="$PG_DIR/password" \
      --auth=scram-sha-256 -E UTF8 >/dev/null
    "${as_pg[@]}" "$bin/pg_ctl" -D "$witness/data" -l "$witness/server.log" -w \
      -o "-c listen_addresses='' -p $PG_PORT -k $witness" start >/dev/null
    RECOVERY_STOP=("${as_pg[@]}" "$bin/pg_ctl" -D "$witness/data" -m fast stop)
    trap '"${RECOVERY_STOP[@]}" >/dev/null || true; "${PG_STOP[@]}" >/dev/null || true' EXIT
    export BIFROST_RECOVERY_CONTROL_TEST_CONN="Host=$witness;Port=$PG_PORT;Username=postgres;Password=$password;Database=postgres"
  fi
  PGPASSWORD="$password" "$bin/createdb" -h 127.0.0.1 -p "$PG_PORT" -U postgres bifrost_behavioral
  export BIFROST_BEHAVIORAL_TEST_CONN="Host=127.0.0.1;Port=$PG_PORT;Username=postgres;Password=$password;Maximum Pool Size=4;Database=bifrost_behavioral"
  if [[ -z "${BIFROST_ALLOCATION_TEST_CONN:-}" ]]; then
    PGPASSWORD="$password" "$bin/createdb" -h 127.0.0.1 -p "$PG_PORT" -U postgres bifrost_allocation
    export BIFROST_ALLOCATION_TEST_CONN="Host=127.0.0.1;Port=$PG_PORT;Username=postgres;Password=$password;Maximum Pool Size=8;Database=bifrost_allocation"
  fi
}

# Bifrost.Server.Tests runs the TypeScript SDK worker and client in Node against a real
# server (DR-13). Those cases fail, and do not skip, when Node or the built SDK is missing,
# so the build phase builds the contracts package and the SDK.
# The SDK supports Node 22 and 24 only. The CI image must give one of them, so that the acceptance
# cases below run on a supported Node; another major version fails the step before the build.
require_supported_node() {
  local version major
  command -v node >/dev/null || die 'Bifrost.Server.Tests needs Node 22 or 24 for the TypeScript SDK cases'
  version=$(node --version)
  major=${version#v}
  major=${major%%.*}
  [[ "$major" == 22 || "$major" == 24 ]] || die "Bifrost.Server.Tests needs Node 22 or 24 for the TypeScript SDK cases, not $version"
  echo "$version"
}

build_sdk() {
  local version
  version=$(require_supported_node)
  echo "--- Building the TypeScript SDK with Node $version"
  (cd src/Bifrost.Platform.Contracts && npm ci --no-audit --no-fund)
  (cd contracts && npm ci --no-audit --no-fund && npm run build)
  (cd contracts/sdk && npm ci --no-audit --no-fund && npm run build)
}

# The acceptance test of the release (task 5.13, DR-15) runs in Bifrost.Server.Tests. Each case
# must be in the results of this step and must pass, for the C# and the TypeScript author. A
# filter, a skip or a rename that drops a case fails the step here, not in silence.
ACCEPTANCE_CASES=(
  'TheInvoiceWorkflowOfEachAuthorRunsAcrossReplacedServersAndTwoVersions(csharp)'
  'TheInvoiceWorkflowOfEachAuthorRunsAcrossReplacedServersAndTwoVersions(typescript)'
  'TheInvoiceAcceptanceTestFailsWithoutNode(csharp)'
  'TheInvoiceAcceptanceTestFailsWithoutNode(typescript)'
)

require_acceptance_cases() {
  local trx=$1 name results
  [[ -f "$trx" ]] || die "the results of Bifrost.Server.Tests are missing: $trx"
  results=$(grep -o '<UnitTestResult [^>]*>' "$trx")
  for name in "${ACCEPTANCE_CASES[@]}"; do
    grep -F "testName=\"$name\"" <<<"$results" | grep -qF 'outcome="Passed"' \
      || die "the acceptance case $name did not pass in $trx"
  done
}

reportgenerator() {
  if [[ -x /tools/reportgenerator ]]; then
    /tools/reportgenerator "$@"
  else
    command reportgenerator "$@"
  fi
}

run_project() {
  local index=$1 results=$2
  local project=${PROJECTS[$index]} output assembly
  assembly=${project##*/}
  assembly="${project%/*}/bin/Release/net10.0/${assembly%.csproj}.dll"
  output=$(printf '%s/project-%02d' "$results" "$index")
  mkdir "$output" || return
  echo "--- Testing $project"

  local parallel=() project_timeout=10m
  case "$project" in
    */Bifrost.Durable.Tests.csproj)
      # A full run takes nine to ten minutes, so the default limit stops healthy runs.
      parallel=(--maximum-parallel-tests "$DURABLE_PARALLELISM")
      project_timeout=15m
      ;;
    */Bifrost.Server.Tests.csproj)
      # Template DB cloning removes redundant per-test migrations; scale parallelism with runner vCPUs.
      parallel=(--maximum-parallel-tests "$SERVER_PARALLELISM")
      project_timeout=20m
      ;;
    */Bifrost.Concurrency.Tests.csproj|*/Bifrost.Server.Sdk.Tests.csproj) parallel=(--maximum-parallel-tests 2) ;;
    */Bifrost.Generators.Tests.csproj) parallel=(--maximum-parallel-tests "$GENERATOR_PARALLELISM") ;;
    */Bifrost.Generators.Behavioral.Tests.csproj|*/Bifrost.Ontology.Generators.Tests.csproj) parallel=(--maximum-parallel-tests "$BEHAVIORAL_PARALLELISM") ;;
  esac
  local environment=()
  case "$project" in
    */Bifrost.Agents.AgentFramework.Npgsql.Tests.csproj|*/Bifrost.Durable.Tests.csproj|*/Bifrost.Server.Tests.csproj)
      [[ -n "${BIFROST_ALLOCATION_TEST_CONN:-}" ]] || die 'The lock-wait cases need BIFROST_ALLOCATION_TEST_CONN'
      environment=("BIFROST_LOCK_WAIT_LEDGER=$output/lock-wait-ledger.tsv")
      ;;
  esac
  local coverage_args=()
  case "$project" in
    */Bifrost.Architecture.Tests.csproj|*/Bifrost.Analyzers.Tests.csproj) ;;
    *)
      coverage_args=(
        --coverage --coverage-settings "$PWD/scripts/ci/coverage-settings.xml"
        --coverage-output-format cobertura --coverage-output "$output/coverage.cobertura.xml"
      )
      ;;
  esac
  env "${environment[@]}" dotnet "$assembly" \
    "${coverage_args[@]}" \
    --report-trx --report-trx-filename tests.trx --results-directory "$output" \
    --timeout "${BIFROST_COVERAGE_PROJECT_TIMEOUT:-$project_timeout}" --fail-fast "${parallel[@]}" || return
  if (( ${#environment[@]} > 0 )); then
    require_lock_wait_cases "$output/lock-wait-ledger.tsv" "$(basename "$project" .csproj)"
  fi
  case "$project" in
    */Bifrost.Scenarios.csproj) python3 -I scripts/ci/coverage_roster.py --scenarios "$output/tests.trx" || return ;;
    */Bifrost.Server.Tests.csproj) require_acceptance_cases "$output/tests.trx" ;;
  esac
}

# Each lane runs its projects in order and stops at the first failure. Lanes
# run at the same time after the deadline-sensitive projects have run alone.
run_lane() {
  local name=$1 results=$2 project index status=0
  shift 2
  for project in "$@"; do
    index=$(project_index "$project")
    run_project "$index" "$results" || { status=$?; break; }
  done
  echo "lane $name exited $status" >>"$results/lane-$name.log"
  return "$status"
}

project_index() {
  local index
  for index in "${!PROJECTS[@]}"; do
    if [[ "${PROJECTS[$index]}" == */"$1".csproj ]]; then
      echo "$index"
      return
    fi
  done
  die "$1 is missing from the coverage roster"
}

# Transport and Concurrency have one-second deadlines. Redis measures an
# 800 ms fallback with the wake suppressed. Run only those short deadline-sensitive
# suites before the four parallel lanes:
# - durable: Scenarios, Durable, Net11, Wolverine, Quartz and Templates share the allocation database.
# - roslyn: Generators, Analyzers, Services and Ontology use private binaries and no database.
# - behavioral: AgentFramework, Architecture and the remaining small suites.
# - core: Server and the remaining larger suites.
# Every roster project must be in exactly one lane, and heavy suites never serialize into SOLO;
# coverage_roster.py --schedule enforces both here and in PipelineCostGuardTests.
SOLO=(Bifrost.Concurrency.Tests Bifrost.Transport.Tests Bifrost.Durable.Redis.Tests)
LANE_DURABLE=(Bifrost.Scenarios Bifrost.Durable.Tests Bifrost.Durable.Net11.Tests Bifrost.Durable.Wolverine.Tests Bifrost.Quartz.Tests Bifrost.Templates.Tests)
LANE_ROSLYN=(Bifrost.Generators.Tests Bifrost.Analyzers.Tests Bifrost.Services.Tests Bifrost.Ontology.Tests)
LANE_BEHAVIORAL=(Bifrost.Agents.AgentFramework.Npgsql.Tests Bifrost.Agents.AgentFramework.Tests Bifrost.Agents.Mcp.Tests Bifrost.Agents.Tests
  Bifrost.Architecture.Tests Bifrost.Caching.Fusion.Tests Bifrost.EnumJson.SourceGeneration.Tests
  Bifrost.Inspector.Tests Bifrost.Infrastructure.Tests Bifrost.Ontology.Embeddings.Tests
  Bifrost.Server.Sdk.Tests Bifrost.Testing.Tests
  Bifrost.WorkerRunner.Docker.Tests Bifrost.WorkerRunner.Testing.Tests)
LANE_CORE=(Bifrost.Server.Tests Bifrost.Tests Bifrost.Ontology.Generators.Tests
  Bifrost.Ontology.MCP.Hosting.Tests Bifrost.Ontology.MCP.Tests Bifrost.Ontology.Npgsql.Tests Bifrost.SampleCatalogs.Tests)

join_csv() {
  local IFS=,
  echo "$*"
}

validate_schedule() {
  python3 -I scripts/ci/coverage_roster.py --schedule \
    "PROJECTS=$(join_csv "${PROJECTS[@]}")" \
    "SOLO=$(join_csv "${SOLO[@]}")" \
    "LANE_DURABLE=$(join_csv "${LANE_DURABLE[@]}")" \
    "LANE_ROSLYN=$(join_csv "${LANE_ROSLYN[@]}")" \
    "LANE_BEHAVIORAL=$(join_csv "${LANE_BEHAVIORAL[@]}")" \
    "LANE_CORE=$(join_csv "${LANE_CORE[@]}")"
}

print_schedule() {
  validate_schedule
  printf 'PROJECTS=%s\n' "$(join_csv "${PROJECTS[@]}")"
  printf 'SOLO=%s\n' "$(join_csv "${SOLO[@]}")"
  printf 'LANE_DURABLE=%s\n' "$(join_csv "${LANE_DURABLE[@]}")"
  printf 'LANE_ROSLYN=%s\n' "$(join_csv "${LANE_ROSLYN[@]}")"
  printf 'LANE_BEHAVIORAL=%s\n' "$(join_csv "${LANE_BEHAVIORAL[@]}")"
  printf 'LANE_CORE=%s\n' "$(join_csv "${LANE_CORE[@]}")"
}

run_tests() {
  local results=$1 project
  validate_schedule

  for project in "${SOLO[@]}"; do
    run_project "$(project_index "$project")" "$results"
  done

  echo '--- Running the remaining test projects in four lanes'
  local -A pids=()
  run_lane durable "$results" "${LANE_DURABLE[@]}" >"$results/lane-durable.log" 2>&1 &
  pids[durable]=$!
  DOTNET_PROCESSOR_COUNT="$GENERATOR_PARALLELISM" run_lane roslyn "$results" "${LANE_ROSLYN[@]}" >"$results/lane-roslyn.log" 2>&1 &
  pids[roslyn]=$!
  run_lane behavioral "$results" "${LANE_BEHAVIORAL[@]}" >"$results/lane-behavioral.log" 2>&1 &
  pids[behavioral]=$!
  run_lane core "$results" "${LANE_CORE[@]}" >"$results/lane-core.log" 2>&1 &
  pids[core]=$!

  local lane finished pid status=0 lane_status
  while (( ${#pids[@]} > 0 )); do
    lane_status=0
    wait -n -p finished "${pids[@]}" || lane_status=$?
    for lane in "${!pids[@]}"; do
      [[ "${pids[$lane]}" == "$finished" ]] && break
    done
    unset 'pids[$lane]'
    echo "--- Lane $lane"
    cat "$results/lane-$lane.log"
    if (( lane_status != 0 )); then
      status=1
      for pid in "${pids[@]}"; do
        kill_tree "$pid"
      done
      for lane in "${!pids[@]}"; do
        wait "${pids[$lane]}" 2>/dev/null || true
        echo "--- Lane $lane (stopped after another lane failed)"
        cat "$results/lane-$lane.log"
      done
      pids=()
    fi
  done
  return "$status"
}

kill_tree() {
  local child
  for child in $(pgrep -P "$1" || true); do
    kill_tree "$child"
  done
  kill "$1" 2>/dev/null || true
}

main() {
  if [[ "${1:-}" == "--print-schedule" && $# -eq 1 ]]; then
    print_schedule
    return 0
  fi

  if [[ ! -f "$coverage_dll" ]]; then
    dotnet build eng/Bifrost.Coverage --configuration Release
  fi
  full_history
  check_roster
  validate_schedule

  local results="$OUT/coverage" scope="$SOLUTION" full=false phase=all argument
  local -a projects=("${PROJECTS[@]}")
  mkdir -p "$OUT"
  for argument in "$@"; do
    case "$argument" in
      --full-solution) full=true ;;
      --validation)
        projects+=(
          samples/Bifrost.ManagedWork/Bifrost.ManagedWork.csproj
          samples/Bifrost.RuntimeParity/Bifrost.RuntimeParity.csproj
          src/Bifrost.Schema.Tool/Bifrost.Schema.Tool.csproj
          tests/Bifrost.Benchmarks.Tests/Bifrost.Benchmarks.Tests.csproj
          tests/Bifrost.DispatchBenchmarks.Tests/Bifrost.DispatchBenchmarks.Tests.csproj
        )
        ;;
      --build-only) phase='build' ;;
      --test-only) phase='test' ;;
      *) die 'Usage: coverage.sh [--full-solution|--validation] [--build-only|--test-only] | --print-schedule' ;;
    esac
  done
  if [[ "$full" == false ]]; then
    scope="$OUT/coverage.slnf"
    jq -n --arg path "$PWD/$SOLUTION" '{solution: {path: $path, projects: $ARGS.positional}}' \
      --args "${projects[@]}" >"$scope"
  fi

  if [[ "$phase" != test ]]; then
    echo "--- Building $(basename "$scope")"
    # The architecture tests read project.assets.json for every src project,
    # including tools outside the coverage filter. Only build the selected projects.
    dotnet restore "$SOLUTION"
    dotnet build "$scope" -c Release --no-restore &
    local build_pid=$!
    build_sdk &
    local sdk_pid=$!
    start_postgres
    local build_status=0 sdk_status=0
    wait "$build_pid" || build_status=$?
    wait "$sdk_pid" || sdk_status=$?
    (( build_status == 0 )) || return "$build_status"
    (( sdk_status == 0 )) || return "$sdk_status"
    [[ "$phase" != build ]] || return 0
  else
    require_supported_node >/dev/null
    [[ -f contracts/sdk/dist/index.js ]] || build_sdk
    start_postgres
  fi

  mkdir "$results"
  run_tests "$results"

  local -a batch_entries=()
  local idx output entry
  for idx in "${!PROJECTS[@]}"; do
    output=$(printf '%s/project-%02d' "$results" "$idx")
    case "${PROJECTS[$idx]}" in
      */Bifrost.Architecture.Tests.csproj|*/Bifrost.Analyzers.Tests.csproj)
        entry="$output/tests.trx|TRX_ONLY"
        ;;
      *)
        entry="$output/tests.trx|$output/coverage.cobertura.xml"
        ;;
    esac
    batch_entries+=("$entry")
  done
  "${coverage_gate[@]}" batch --slow-allowlist "$PWD/scripts/ci/slow-test-cases.tsv" "${batch_entries[@]}"

  echo '--- Merging coverage'
  reportgenerator "-reports:$results/project-*/coverage.cobertura.xml" "-targetdir:$results" \
    -reporttypes:Cobertura -verbosity:Warning "-assemblyfilters:$ASSEMBLY_FILTERS"
  "${coverage_gate[@]}" merged "$results/Cobertura.xml" --threshold "$THRESHOLD"
}

main "$@"
