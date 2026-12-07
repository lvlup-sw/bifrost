#!/usr/bin/env bash
# Original Bifrost CI receipts use the earlier class roster and per-assembly line and branch floors.
# Recheck a saved results directory with: dotnet run --project eng/Bifrost.Coverage -- coverage DIRECTORY
# Check one saved run with: dotnet run --project eng/Bifrost.Coverage -- trx FILE
# Build once, run every coverage test project, and gate merged line coverage.
# --build-only and --test-only split the two phases, so durable-validation.sh
# can start its PostgreSQL checks while the tests run.
#
# The gate counts exact Cobertura line counters over the Strategos shipping
# assemblies (test, JasperFx, Wolverine, Marten, Weasel and Npgsql assemblies
# are filtered out) and fails below THRESHOLD percent. Every project must run
# and pass at least one test.
#
# PostgreSQL: Strategos.Generators.Behavioral.Tests needs a database named
# strategos_behavioral, passed as an Npgsql connection string in
# STRATEGOS_BEHAVIORAL_TEST_CONN. When that variable is unset, this script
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

dotnet build eng/Bifrost.Coverage --configuration Release
coverage_gate=(dotnet eng/Bifrost.Coverage/bin/Release/net10.0/Bifrost.Coverage.dll)

THRESHOLD=80
SOLUTION=bifrost.slnx
ASSEMBLY_FILTERS='-*Tests;-JasperFx*;-Wolverine*;-Marten*;-Weasel*;-Npgsql*'
PG_PORT=55432

# Adding or removing a test project must change this list, so the gate cannot
# shrink without a reviewed scripts/ci change. Benchmarks.Tests is out of scope
# and Contracts.Tests runs in the contracts step.
PROJECTS=(
  tests/Bifrost.Concurrency.Tests/Bifrost.Concurrency.Tests.csproj
  tests/Bifrost.Agents.Mcp.Tests/Strategos.Agents.Mcp.Tests.csproj
  tests/Bifrost.Agents.Tests/Strategos.Agents.Tests.csproj
  tests/Bifrost.Architecture.Tests/Strategos.Architecture.Tests.csproj
  tests/Bifrost.Transport.Tests/Strategos.Bifrost.Transport.Tests.csproj
  tests/Bifrost.Durable.Tests/Strategos.Durable.Tests.csproj
  tests/Bifrost.EnumJson.SourceGeneration.Tests/Strategos.EnumJson.SourceGeneration.Tests.csproj
  tests/Bifrost.Generators.Behavioral.Tests/Strategos.Generators.Behavioral.Tests.csproj
  tests/Bifrost.Generators.Tests/Strategos.Generators.Tests.csproj
  tests/Bifrost.Identity.Abstractions.Tests/Strategos.Identity.Abstractions.Tests.csproj
  tests/Bifrost.Infrastructure.Tests/Strategos.Infrastructure.Tests.csproj
  tests/Bifrost.Ontology.Embeddings.Tests/Strategos.Ontology.Embeddings.Tests.csproj
  tests/Bifrost.Ontology.Generators.Tests/Strategos.Ontology.Generators.Tests.csproj
  tests/Bifrost.Ontology.MCP.Hosting.Tests/Strategos.Ontology.MCP.Hosting.Tests.csproj
  tests/Bifrost.Ontology.MCP.Tests/Strategos.Ontology.MCP.Tests.csproj
  tests/Bifrost.Ontology.Npgsql.Tests/Strategos.Ontology.Npgsql.Tests.csproj
  tests/Bifrost.Ontology.Tests/Strategos.Ontology.Tests.csproj
  tests/Bifrost.Quartz.Tests/Strategos.Quartz.Tests.csproj
  tests/Bifrost.Rag.Tests/Strategos.Rag.Tests.csproj
  tests/Bifrost.SampleCatalogs.Tests/Bifrost.SampleCatalogs.Tests.csproj
  tests/Bifrost.Services.Tests/Strategos.Services.Tests.csproj
  tests/Bifrost.Testing.Tests/Strategos.Testing.Tests.csproj
  tests/Bifrost.Tests/Strategos.Tests.csproj
)

check_roster() {
  local discovered expected
  discovered=$(find tests -mindepth 2 -maxdepth 2 -path 'tests/*Tests/*.csproj' \
    ! -path '*Benchmarks.Tests*' ! -path '*Contracts.Tests*' | LC_ALL=C sort)
  expected=$(printf '%s\n' "${PROJECTS[@]}" | LC_ALL=C sort)
  if [[ "$discovered" != "$expected" ]]; then
    diff <(echo "$expected") <(echo "$discovered") >&2 || true
    die 'test projects differ from the coverage roster in scripts/ci/coverage.sh'
  fi
}

pg_bindir() {
  local initdb
  initdb=$(find /usr/lib/postgresql -path '*/bin/initdb' 2>/dev/null | sort -V | tail -n 1)
  [[ -n "$initdb" ]] || initdb=$(command -v initdb) || return 1
  dirname "$initdb"
}

start_postgres() {
  if [[ -n "${STRATEGOS_BEHAVIORAL_TEST_CONN:-}" ]]; then
    export STRATEGOS_ALLOCATION_TEST_CONN="${STRATEGOS_ALLOCATION_TEST_CONN:-$STRATEGOS_BEHAVIORAL_TEST_CONN}"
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
  [[ -n "$bin" ]] || die 'PostgreSQL server binaries are unavailable; set STRATEGOS_BEHAVIORAL_TEST_CONN or run as root with apt-get'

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
    -o "-c listen_addresses=127.0.0.1 -p $PG_PORT -k $PG_DIR" start >/dev/null
  PG_STOP=("${as_pg[@]}" "$bin/pg_ctl" -D "$PG_DIR/data" -m fast stop)
  trap '"${PG_STOP[@]}" >/dev/null || true' EXIT

  # A recovery witness must have a different PostgreSQL system identifier.
  # Use a private socket so the second server needs no additional TCP port.
  if [[ -z "${STRATEGOS_RECOVERY_CONTROL_TEST_CONN:-}" ]]; then
    local witness="$PG_DIR/witness"
    "${as_pg[@]}" mkdir "$witness"
    "${as_pg[@]}" "$bin/initdb" -D "$witness/data" -U postgres --pwfile="$PG_DIR/password" \
      --auth=scram-sha-256 -E UTF8 >/dev/null
    "${as_pg[@]}" "$bin/pg_ctl" -D "$witness/data" -l "$witness/server.log" -w \
      -o "-c listen_addresses='' -p $PG_PORT -k $witness" start >/dev/null
    RECOVERY_STOP=("${as_pg[@]}" "$bin/pg_ctl" -D "$witness/data" -m fast stop)
    trap '"${RECOVERY_STOP[@]}" >/dev/null || true; "${PG_STOP[@]}" >/dev/null || true' EXIT
    export STRATEGOS_RECOVERY_CONTROL_TEST_CONN="Host=$witness;Port=$PG_PORT;Username=postgres;Password=$password;Database=postgres"
  fi
  PGPASSWORD="$password" "$bin/createdb" -h 127.0.0.1 -p "$PG_PORT" -U postgres strategos_behavioral
  export STRATEGOS_BEHAVIORAL_TEST_CONN="Host=127.0.0.1;Port=$PG_PORT;Username=postgres;Password=$password;Maximum Pool Size=4;Database=strategos_behavioral"
  if [[ -z "${STRATEGOS_ALLOCATION_TEST_CONN:-}" ]]; then
    PGPASSWORD="$password" "$bin/createdb" -h 127.0.0.1 -p "$PG_PORT" -U postgres strategos_allocation
    export STRATEGOS_ALLOCATION_TEST_CONN="Host=127.0.0.1;Port=$PG_PORT;Username=postgres;Password=$password;Maximum Pool Size=8;Database=strategos_allocation"
  fi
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

  local parallel=() allow_empty=()
  case "$project" in
    */Strategos.Durable.Tests.csproj) parallel=(--maximum-parallel-tests 8) ;;
    */Bifrost.Concurrency.Tests.csproj) parallel=(--maximum-parallel-tests 2) ;;
    */Strategos.Generators.Tests.csproj) parallel=(--maximum-parallel-tests 2) ;;
    */Strategos.Architecture.Tests.csproj) allow_empty=(--allow-empty) ;;
  esac
  dotnet "$assembly" \
    --coverage --coverage-settings "$PWD/scripts/ci/coverage-settings.xml" \
    --coverage-output-format cobertura --coverage-output "$output/coverage.cobertura.xml" \
    --report-trx --report-trx-filename tests.trx --results-directory "$output" "${parallel[@]}" || return

  "${coverage_gate[@]}" project "$output/tests.trx" "$output/coverage.cobertura.xml" "${allow_empty[@]}"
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

# Transport and Concurrency tests have one-second deadlines, so they run alone
# first. Then four lanes share the runner:
# - durable: Durable and Quartz share the allocation database, so they stay in
#   one lane.
# - roslyn: the Roslyn suite uses private test binaries and no database. It
#   gets two processors.
# - behavioral: the PostgreSQL generator suite, then the small suites.
# - core: the remaining larger suites.
# Every roster project must be in exactly one lane; run_tests checks that.
SOLO=(Bifrost.Concurrency.Tests Strategos.Bifrost.Transport.Tests)
LANE_DURABLE=(Strategos.Durable.Tests Strategos.Quartz.Tests)
LANE_ROSLYN=(Strategos.Generators.Tests)
LANE_BEHAVIORAL=(Strategos.Generators.Behavioral.Tests Strategos.Agents.Mcp.Tests Strategos.Agents.Tests
  Strategos.Architecture.Tests Strategos.EnumJson.SourceGeneration.Tests Strategos.Identity.Abstractions.Tests
  Strategos.Infrastructure.Tests Strategos.Ontology.Embeddings.Tests Strategos.Rag.Tests Strategos.Testing.Tests)
LANE_CORE=(Strategos.Tests Strategos.Services.Tests Strategos.Ontology.Tests Strategos.Ontology.Generators.Tests
  Strategos.Ontology.MCP.Hosting.Tests Strategos.Ontology.MCP.Tests Strategos.Ontology.Npgsql.Tests Bifrost.SampleCatalogs.Tests)

run_tests() {
  local results=$1 project
  local scheduled
  scheduled=$(printf '%s\n' "${SOLO[@]}" "${LANE_DURABLE[@]}" "${LANE_ROSLYN[@]}" "${LANE_BEHAVIORAL[@]}" \
    "${LANE_CORE[@]}" | LC_ALL=C sort)
  if [[ "$scheduled" != "$(printf '%s\n' "${PROJECTS[@]}" | sed 's#.*/##; s#\.csproj$##' | LC_ALL=C sort)" ]]; then
    die 'the coverage lanes in scripts/ci/coverage.sh do not schedule every roster project exactly once'
  fi

  for project in "${SOLO[@]}"; do
    run_project "$(project_index "$project")" "$results"
  done

  echo '--- Running the remaining test projects in four lanes'
  local -A pids=()
  run_lane durable "$results" "${LANE_DURABLE[@]}" >"$results/lane-durable.log" 2>&1 &
  pids[durable]=$!
  DOTNET_PROCESSOR_COUNT=2 run_lane roslyn "$results" "${LANE_ROSLYN[@]}" >"$results/lane-roslyn.log" 2>&1 &
  pids[roslyn]=$!
  run_lane behavioral "$results" "${LANE_BEHAVIORAL[@]}" >"$results/lane-behavioral.log" 2>&1 &
  pids[behavioral]=$!
  run_lane core "$results" "${LANE_CORE[@]}" >"$results/lane-core.log" 2>&1 &
  pids[core]=$!

  local lane status=0
  for lane in durable roslyn behavioral core; do
    wait "${pids[$lane]}" || status=1
    echo "--- Lane $lane"
    cat "$results/lane-$lane.log"
  done
  return "$status"
}

main() {
  full_history
  check_roster

  local results="$OUT/coverage" scope="$SOLUTION" full=false phase=all argument
  local -a projects=("${PROJECTS[@]}")
  mkdir -p "$OUT"
  for argument in "$@"; do
    case "$argument" in
      --full-solution) full=true ;;
      --validation)
        projects+=(
          samples/Bifrost.ManagedWork/Strategos.ManagedWork.csproj
          samples/Bifrost.RuntimeParity/Strategos.RuntimeParity.csproj
          src/Bifrost.Schema.Tool/Bifrost.Schema.Tool.csproj
          tests/Bifrost.Benchmarks.Tests/Strategos.Benchmarks.Tests.csproj
        )
        ;;
      --build-only) phase='build' ;;
      --test-only) phase='test' ;;
      *) die 'Usage: coverage.sh [--full-solution|--validation] [--build-only|--test-only]' ;;
    esac
  done
  if [[ "$full" == false ]]; then
    scope="$OUT/coverage.slnf"
    jq -n --arg path "$PWD/$SOLUTION" '{solution: {path: $path, projects: $ARGS.positional}}' \
      --args "${projects[@]}" >"$scope"
  fi

  if [[ "$phase" != test ]]; then
    echo "--- Building $(basename "$scope")"
    dotnet restore "$scope"
    dotnet build "$scope" -c Release --no-restore &
    local build_pid=$!
    start_postgres
    wait "$build_pid"
    dotnet build-server shutdown
    [[ "$phase" != build ]] || return 0
  else
    start_postgres
  fi

  mkdir "$results"
  run_tests "$results"

  echo '--- Merging coverage'
  reportgenerator "-reports:$results/project-*/coverage.cobertura.xml" "-targetdir:$results" \
    -reporttypes:Cobertura -verbosity:Warning "-assemblyfilters:$ASSEMBLY_FILTERS"
  "${coverage_gate[@]}" merged "$results/Cobertura.xml" --threshold "$THRESHOLD"
}

main "$@"
