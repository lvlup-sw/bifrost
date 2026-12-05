#!/usr/bin/env bash
# Original Bifrost CI receipts use the earlier class roster and per-assembly line and branch floors.
# Recheck a saved results directory with: dotnet run --project eng/Bifrost.Coverage -- coverage DIRECTORY
# Check one saved run with: dotnet run --project eng/Bifrost.Coverage -- trx FILE
# Build once, run every coverage test project, and gate merged line coverage.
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

# Shared build inputs, samples and benchmarks need the whole solution. Other
# changes build only the coverage projects and their references.
complete_solution() {
  local path
  while IFS= read -r path; do
    case "$path" in
      samples/* | src/Bifrost.Benchmarks/* | *.sln | *.slnx | *.props | *.targets | global.json)
        return 0
        ;;
    esac
  done <<<"$1"
  return 1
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
  local project=${PROJECTS[$index]} output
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
  dotnet run --project "$project" -c Release --no-build --no-restore -- \
    --coverage --coverage-settings "$PWD/scripts/ci/coverage-settings.xml" \
    --coverage-output-format cobertura --coverage-output "$output/coverage.cobertura.xml" \
    --report-trx --report-trx-filename tests.trx --results-directory "$output" "${parallel[@]}" || return

  "${coverage_gate[@]}" project "$output/tests.trx" "$output/coverage.cobertura.xml" "${allow_empty[@]}"
}

run_durable_and_generators() {
  local durable_index=$1 generators_index=$2 results=$3
  # Roslyn uses private test binaries and no database. Pair it only with the
  # durable suite, so transport tests with one-second deadlines run alone.
  echo '--- Starting Roslyn coverage alongside the durable test suite'
  DOTNET_PROCESSOR_COUNT=2 run_project "$generators_index" "$results" >"$results/generators.log" 2>&1 &
  local generators_pid=$! test_status=0
  run_project "$durable_index" "$results" || test_status=$?
  wait "$generators_pid" || test_status=$?
  echo '--- Roslyn coverage results'
  cat "$results/generators.log"
  return "$test_status"
}

main() {
  full_history
  check_roster

  local changed results="$OUT/coverage" scope="$SOLUTION"
  changed=$(changed_files)
  mkdir -p "$OUT"
  mkdir "$results"
  if ! complete_solution "$changed"; then
    scope="$OUT/coverage.slnf"
    jq -n --arg path "$PWD/$SOLUTION" '{solution: {path: $path, projects: $ARGS.positional}}' \
      --args "${PROJECTS[@]}" >"$scope"
  fi

  echo "--- Building $(basename "$scope")"
  dotnet restore "$scope"
  dotnet build "$scope" -c Release --no-restore --disable-build-servers

  start_postgres

  local index generators_index=
  for index in "${!PROJECTS[@]}"; do
    if [[ "${PROJECTS[$index]}" == */Strategos.Generators.Tests.csproj ]]; then
      generators_index=$index
      break
    fi
  done
  [[ -n "$generators_index" ]] || die 'The Roslyn test project is missing from the coverage roster'

  for index in "${!PROJECTS[@]}"; do
    case "${PROJECTS[$index]}" in
      */Strategos.Generators.Tests.csproj) continue ;;
      */Strategos.Durable.Tests.csproj) run_durable_and_generators "$index" "$generators_index" "$results" ;;
      *) run_project "$index" "$results" ;;
    esac
  done

  echo '--- Merging coverage'
  reportgenerator "-reports:$results/project-*/coverage.cobertura.xml" "-targetdir:$results" \
    -reporttypes:Cobertura -verbosity:Warning "-assemblyfilters:$ASSEMBLY_FILTERS"
  "${coverage_gate[@]}" merged "$results/Cobertura.xml" --threshold "$THRESHOLD"
}

main "$@"
