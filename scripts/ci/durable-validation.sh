#!/usr/bin/env bash
# Durable PR and main checks use fresh, pinned service containers on the runner.
source "$(dirname "$0")/lib.sh"
source "$(dirname "$0")/services.sh"

engine=${CONTAINER_ENGINE:-docker}
mode=${1:-}
case "$mode" in
  source|source-with-coverage|schema-migrations|installed|installed-with-consumers) ;;
  *) die 'Usage: durable-validation.sh source|source-with-coverage|schema-migrations|installed|installed-with-consumers' ;;
esac

"$engine" info >/dev/null || die 'A local container engine is required for durable validation'
full_history
work=$(mktemp -d)
containers=()
replay_pid=
background=()
cleanup() {
  local pid
  for pid in $replay_pid "${background[@]}"; do
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  if (( ${#containers[@]} > 0 )); then
    "$engine" rm -f "${containers[@]}" >/dev/null || true
  fi
  dotnet build-server shutdown >/dev/null 2>&1 || true
  rm -rf -- "$work"
}
trap cleanup EXIT
if [[ "$mode" == installed* || "$mode" == source-with-coverage ]]; then
  use_dual_target_sdk "$work"
fi

# Print a background check's log, then fail if the check failed.
# True when the tested merge changes a path matching the extended regex, or
# when there is no PR base to compare with.
touches() {
  local base
  base=$(base_sha 2>/dev/null) || return 0
  git diff --name-only "$base" HEAD | grep -E "$1" >/dev/null
}

finish() {
  local name=$1 pid=$2 status=0
  wait "$pid" || status=$?
  echo "--- $name"
  cat "$work/$name.log"
  if (( status != 0 )); then
    echo "$name failed with exit status $status" >&2
    return "$status"
  fi
}

# The source run needs the full Durable suite. Collect its ledger there because some kernel cases
# live outside the LockWait classes. The server's kernel protocol suite has the same requirement.
test_durable_and_lock_wait_cases() {
  local ledger="$work/lock-wait-ledger.tsv"
  [[ -n "${BIFROST_ALLOCATION_TEST_CONN:-}" ]] || die 'The lock-wait cases need BIFROST_ALLOCATION_TEST_CONN'
  BIFROST_LOCK_WAIT_LEDGER="$ledger" dotnet tests/Bifrost.Durable.Tests/bin/Release/net10.0/Bifrost.Durable.Tests.dll \
    --maximum-parallel-tests 8
  require_lock_wait_cases "$ledger" Bifrost.Durable.Tests
  BIFROST_LOCK_WAIT_LEDGER="$ledger" dotnet tests/Bifrost.Server.Tests/bin/Release/net10.0/Bifrost.Server.Tests.dll \
    --treenode-filter '/*/*/(*LockWait*|WorkflowKernelProtocolSqlTests)/*'
  require_lock_wait_cases "$ledger" Bifrost.Server.Tests
}

# Use the EF version actually resolved for the schema build, including on an older worker image.
dotnet_ef_tool() {
  local tools_dir=$1 version executable
  version=$(jq -er '
    [.libraries | keys[] | select(startswith("Microsoft.EntityFrameworkCore/")) | split("/")[1]]
    | if length == 1 then .[0] else error("Expected one EF runtime version") end
  ' src/Bifrost.Schema/obj/project.assets.json) || return 1
  for executable in /tools/dotnet-ef "$(command -v dotnet-ef || true)" "$tools_dir/dotnet-ef"; do
    if [[ -x "$executable" ]] && [[ $("$executable" --version | tail -1) == "$version" ]]; then
      echo "$executable"
      return
    fi
  done
  dotnet tool install --tool-path "$tools_dir" dotnet-ef --version "$version" >&2 || return 1
  [[ $("$tools_dir/dotnet-ef" --version | tail -1) == "$version" ]] || return 1
  echo "$tools_dir/dotnet-ef"
}

verify_schema_fast_guards() {
  local tools="$work/schema-tools" ef model
  bash scripts/ci/schema-ownership.sh
  ef=$(dotnet_ef_tool "$tools")
  "$ef" --version
  for model in Allocator Effects Scheduler Catalog Control Runner; do
    "$ef" migrations has-pending-model-changes --framework net10.0 --configuration Release --project src/Bifrost.Schema --context "${model}Context" --no-build
  done
}

verify_migrations() {
  local feed="$work/schema-feed" tools="$work/schema-tools" version
  version="3.0.0-ci.g$(git rev-parse --short=12 HEAD)"
  dotnet pack src/Bifrost.Schema.Tool -c Release --no-build -p:MinVerVersionOverride="$version" -o "$feed"
  dotnet tool install --tool-path "$tools" --source "$feed" LevelUp.Bifrost.Schema.Tool --version "$version"
  verify_schema_fast_guards
  SCHEMA_TEST_TOOL="$tools/bifrost-schema" bash scripts/ci/schema-migrations.sh
}

workload=
witness=
password_server=
scheduler=
redis=
valkey=
dragonfly=
if [[ "$mode" == source || "$mode" == source-with-coverage ]]; then
  start_source_services
else
  start_postgres workload "$native_image"
fi
start_postgres witness "$witness_image"

export_service_connections

if [[ "$mode" == schema-migrations ]]; then
  echo "--- Building schema tool and durable migration tests"
  dotnet build src/Bifrost.Schema.Tool/Bifrost.Schema.Tool.csproj -c Release
  dotnet build tests/Bifrost.Durable.Tests/Bifrost.Durable.Tests.csproj -c Release
  dotnet build tests/Bifrost.Server.Tests/Bifrost.Server.Tests.csproj -c Release
  wait_postgres "$workload"
  wait_postgres "$witness"
  export SCHEMA_TEST_CONTAINER="$workload"
  export SCHEMA_TEST_INDEPENDENT_CONTAINER="$witness"
  export SCHEMA_TEST_CONNECTION="$workload_conn"
  echo "--- Verifying installed migrations"
  verify_migrations
  exit 0
fi

if [[ "$mode" == source || "$mode" == source-with-coverage ]]; then
  provision_source_services
  mkdir -p "$OUT"

  if [[ "$mode" == source-with-coverage ]]; then
    bash scripts/ci/coverage.sh --validation --build-only
    # Before the tests, because some of them have deadlines of one second.
    bash scripts/ci/dispatch-benchmarks.sh drivers
  else
    echo "--- Building the full solution"
    dotnet build bifrost.slnx --configuration Release
  fi

  # The replay uses SQLite and the emulator, independently of the PostgreSQL migrations.
  if [[ "$mode" == source-with-coverage ]]; then
    dotnet samples/Bifrost.ManagedWork/bin/Release/net10.0/Bifrost.ManagedWork.dll verify-replay --runtime both >"$work/replay.log" 2>&1 &
    replay_pid=$!
  fi

  verify_queue_mutations() {
    dotnet run --project eng/Bifrost.QueueMutationProof -c Release -- "$OUT/queue-mutation-results"
  }

  if [[ "$mode" == source-with-coverage ]]; then
    # Historical 31-migration PostgreSQL upgrade rehearsal and queue mutation proof
    # run in their own path-gated Buildkite steps so coverage keeps all 4 vCPUs.
    # Keep fast DDL ownership and EF model-drift guards always-on here.
    bash scripts/ci/schema-ownership.sh
    if touches '^(src/Bifrost\.Schema|Directory\.Packages\.props|Directory\.Build\.|global\.json)'; then
      verify_schema_fast_guards >"$work/schema-guards.log" 2>&1 &
      background+=($!)
      checks=(schema-guards)
    else
      checks=()
    fi
    coverage_status=0
    bash scripts/ci/coverage.sh --full-solution --test-only || coverage_status=$?
    for index in "${!checks[@]}"; do
      finish "${checks[$index]}" "${background[$index]}"
    done
    background=()
    (( coverage_status == 0 )) || exit "$coverage_status"
  else
    echo "--- Verifying installed migrations"
    verify_migrations
    echo "--- Verifying local dispatch"
    verify_queue_mutations
  fi

  echo "--- Verifying scheduler replay"
  dotnet tests/Bifrost.Benchmarks.Tests/bin/Release/net10.0/Bifrost.Benchmarks.Tests.dll
  echo "--- Verifying the benchmark harness library"
  dotnet tests/Bifrost.DispatchBenchmarks.Tests/bin/Release/net10.0/Bifrost.DispatchBenchmarks.Tests.dll
  # The protected PR coverage and samples jobs run these checks on code changes.
  if [[ "$mode" == source ]]; then
    dotnet tests/Bifrost.Concurrency.Tests/bin/Release/net10.0/Bifrost.Concurrency.Tests.dll --maximum-parallel-tests 2
    dotnet tests/Bifrost.Services.Tests/bin/Release/net10.0/Bifrost.Services.Tests.dll
    dotnet samples/Bifrost.EntityFrameworkCore/bin/Release/net10.0/Bifrost.EntityFrameworkCore.dll
    dotnet samples/Bifrost.AgentFramework/bin/Release/net10.0/Bifrost.AgentFramework.dll
    dotnet run --project samples/AgenticCoder --configuration Release
    dotnet run --project samples/MultiModelRouter --configuration Release
    dotnet run --project samples/ContentPipeline --configuration Release
    dotnet run --project samples/ContentPipeline --configuration Release -- --reject
    dotnet samples/Bifrost.RelaxedDispatch/bin/Release/net10.0/Bifrost.RelaxedDispatch.dll
    dotnet samples/Bifrost.RelaxedDispatch/bin/Release/net10.0/Bifrost.RelaxedDispatch.dll 16
  fi
  parity_options=()
  if [[ "$mode" == source-with-coverage ]]; then
    parity_options=(--no-build)
  fi
  bash samples/Bifrost.RuntimeParity/verify.sh memory "${parity_options[@]}"
  if [[ "$mode" == source-with-coverage ]]; then
    replay_status=0
    wait "$replay_pid" || replay_status=$?
    replay_pid=
    cat "$work/replay.log"
    (( replay_status == 0 )) || exit "$replay_status"
  else
    dotnet samples/Bifrost.ManagedWork/bin/Release/net10.0/Bifrost.ManagedWork.dll verify-replay --runtime both
  fi

  # The default test host exercises the compatibility wrapper. Also persist a native union
  # when the change touches authoring, contracts, generators, durable runtime or build config.
  if [[ $(dotnet --version) == 11.* ]] && {
    [[ "$mode" != source-with-coverage ]] ||
    touches '^(src/(Bifrost|Bifrost\.Contracts|Bifrost\.Generators|Bifrost\.Durable|Bifrost\.Schema)/|tests/Bifrost\.Durable\.Net11\.Tests/|Directory\.(Build|Packages)|global\.json)'
  }; then
    echo "--- Verifying C# 15 payment decisions on PostgreSQL"
    dotnet tests/Bifrost.Durable.Net11.Tests/bin/Release/net11.0/Bifrost.Durable.Net11.Tests.dll
  fi

  echo "--- Verifying PostgreSQL runtimes"
  if [[ "$mode" == source ]]; then
    # The coverage run already checks each assembly's ledger during its full test run.
    test_durable_and_lock_wait_cases
    for suite in Quartz Ontology.Npgsql Ontology.MCP.Hosting Generators Bifrost.Transport; do
      test_folder="Bifrost.${suite#Bifrost.}.Tests"
      dotnet "tests/$test_folder/bin/Release/net10.0/Bifrost.${suite#Bifrost.}.Tests.dll"
    done
  fi
  bash samples/Bifrost.RuntimeParity/verify.sh postgres "${parity_options[@]}"
  # The PR installed check runs these same pilots against the actual package artifacts.
  if [[ "$mode" == source ]]; then
    "$engine" exec "$workload" createdb -U postgres order_export
    "$engine" exec "$workload" createdb -U postgres pr_assurance
    BIFROST_SAMPLE_POSTGRES="$workload_conn;Database=order_export" \
      dotnet samples/OrderExport/bin/Release/net10.0/OrderExport.dll --verify
    BIFROST_ALLOCATION_TEST_CONN="$workload_conn;Database=pr_assurance" \
      dotnet samples/Bifrost.PrAssurance/bin/Release/net10.0/Bifrost.PrAssurance.dll --verify
  fi
else
  export BIFROST_ALLOCATION_TEST_CONN="$workload_conn;Database=schedule_roles"
  export BIFROST_NATIVE_RID=linux-x64
  export BIFROST_PACKAGED_ORDER_EXPORT_CONN="$workload_conn;Database=order_export"
  export BIFROST_PACKAGED_PR_ASSURANCE_CONN="$workload_conn;Database=pr_assurance"

  echo "--- Verifying release profiles and rejecting archive substitution"
  dotnet run -c Release --project tests/Bifrost.Release.Verification
  wait_postgres "$workload"
  wait_postgres "$witness"
  echo "--- Verifying the installed package consumers"
  commit=$(git rev-parse --short=12 HEAD)
  packages="$work/bifrost-native-packages"
  dotnet pack eng/release/pack.slnf -c Release -p:MinVerVersionOverride="3.0.0-r3.g$commit" -o "$packages"
  stage_external_nuget_fallback "$work/external-nuget-fallback"
  export NUGET_HTTP_CACHE_PATH="$work/nuget-http-cache"
  for database in order_export pr_assurance schedule_roles primitive_roles schema_archives durable_worker; do
    "$engine" exec "$workload" createdb -U postgres "$database"
  done
  for database in primitive_roles schema_archives; do
    "$engine" exec "$witness" createdb -U postgres "$database"
  done

  verify_public_consumers() {
    bash scripts/verify-bifrost-queue.sh "$packages" || return
    BIFROST_ALLOCATION_TEST_CONN="$workload_conn;Database=primitive_roles" \
      BIFROST_RECOVERY_CONTROL_TEST_CONN="Host=127.0.0.1;Port=$witness_port;Username=postgres;Database=primitive_roles" \
      bash scripts/verify-bifrost-primitive-roles.sh "$packages" || return
    bash scripts/verify-bifrost-one-job.sh "$packages"
  }

  verify_installed_recovery() {
    BIFROST_ALLOCATION_TEST_CONN="$workload_conn;Database=schema_archives" \
      BIFROST_RECOVERY_CONTROL_TEST_CONN="Host=127.0.0.1;Port=$witness_port;Username=postgres;Database=schema_archives" \
      bash scripts/ci/installed-schema-archives.sh "$packages" "3.0.0-r3.g$commit" || return
    local role="bifrost_schema_dml_$BASHPID"
    "$engine" exec "$workload" psql -v ON_ERROR_STOP=1 -U postgres -c "CREATE ROLE $role LOGIN" || return
    BIFROST_ALLOCATION_TEST_CONN="$workload_conn;Database=durable_worker" \
      BIFROST_DEPENDENCY_TEST_DML_CONN="$workload_conn;Database=durable_worker;Username=$role" \
      bash scripts/ci/installed-durable-worker.sh "$packages" "3.0.0-r3.g$commit"
  }

  # Keep probe package directories alive for the full job so shared VBCSCompiler stays warm across all lanes.
  export BIFROST_PROBE_PACKAGES_DIR="$work/shared-probe-packages"
  mkdir -p "$BIFROST_PROBE_PACKAGES_DIR"

  # Each lane reads the same immutable archives and uses its own probe directories and databases.
  checks=(physical-recovery public-consumers role-pilots installed-recovery)
  CONTAINER_ENGINE="$engine" bash scripts/ci/recovery-hook.sh "$native_image" "$packages" >"$work/physical-recovery.log" 2>&1 &
  background+=($!)
  verify_public_consumers >"$work/public-consumers.log" 2>&1 &
  background+=($!)
  bash scripts/verify-bifrost-role-packages.sh "$packages" --pilots >"$work/role-pilots.log" 2>&1 &
  background+=($!)
  verify_installed_recovery >"$work/installed-recovery.log" 2>&1 &
  background+=($!)
  if [[ "$mode" == installed-with-consumers ]]; then
    bash scripts/ci/package-consumers.sh "$packages" >"$work/package-consumers.log" 2>&1 &
    background+=($!)
    checks+=(package-consumers)
  fi

  status=0
  for index in "${!checks[@]}"; do
    finish "${checks[$index]}" "${background[$index]}" || status=1
  done
  background=()
  exit "$status"
fi
