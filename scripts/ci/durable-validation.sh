#!/usr/bin/env bash
# Durable PR and main checks use fresh, pinned service containers on the runner.
source "$(dirname "$0")/lib.sh"

engine=${CONTAINER_ENGINE:-docker}
mode=${1:-}
case "$mode" in
  source|source-with-coverage|installed|installed-with-consumers) ;;
  *) die 'Usage: durable-validation.sh source|source-with-coverage|installed|installed-with-consumers' ;;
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
  rm -rf -- "$work"
}
trap cleanup EXIT

scheduler_image=mcr.microsoft.com/dts/dts-emulator@sha256:82ceb7df2fdfc2e22b0013c7b87b7a8e443bcd220d4fb37c32ced8ee23438719
vector_image=docker.io/pgvector/pgvector@sha256:018b4a92e634c3a5715f613dd43497e3d8028ae051be7ba6fd127bcffb0e7957
native_image=docker.io/library/postgres@sha256:e8a7960781a4aeb21928aa4565124f0e469bd27e0bcc4321d8b9102145312f84
witness_image=docker.io/library/postgres@sha256:a2f7e20374cd8fd8ed4a588b79549e10589bea7b1686e77922f5ac741b80b8a1

start_service() {
  local destination=$1 internal_port=$2 image=$3 container
  shift 3
  container=$("$engine" run --detach --publish "127.0.0.1::$internal_port" "$@" "$image")
  containers+=("$container")
  printf -v "$destination" '%s' "$container"
}

start_postgres() {
  local destination=$1 image=$2
  start_service "$destination" 5432 "$image" --env POSTGRES_HOST_AUTH_METHOD=trust
}

service_port() {
  "$engine" port "$1" "$2/tcp" | awk -F: '/^127\.0\.0\.1:/ { print $NF }'
}

wait_postgres() {
  local container=$1
  for ((attempt = 0; attempt < 60; ++attempt)); do
    if "$engine" exec "$container" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then
      return
    fi
    sleep 1
  done
  "$engine" logs "$container" >&2
  die 'PostgreSQL did not become ready'
}

# Print a background check's log, then fail if the check failed.
# True when the tested merge changes a path matching the extended regex, or
# when there is no PR base to compare with.
touches() {
  local base
  base=$(base_sha 2>/dev/null) || return 0
  git diff --name-only "$base" HEAD | grep -Eq "$1"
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

workload=
witness=
scheduler=
if [[ "$mode" == source || "$mode" == source-with-coverage ]]; then
  start_postgres workload "$vector_image"
  start_service scheduler 8080 "$scheduler_image"
else
  start_postgres workload "$native_image"
fi
start_postgres witness "$witness_image"

workload_port=$(service_port "$workload" 5432)
witness_port=$(service_port "$witness" 5432)
[[ -n "$workload_port" && -n "$witness_port" ]] || die 'PostgreSQL did not publish a loopback port'
workload_conn="Host=127.0.0.1;Port=$workload_port;Username=postgres"
export SOURCE_WORKLOAD_CONTAINER="$workload"
export STRATEGOS_RECOVERY_CONTROL_TEST_CONN="Host=127.0.0.1;Port=$witness_port;Username=postgres;Database=postgres"
export SCHEMA_TEST_ENGINE="$engine"

if [[ "$mode" == source || "$mode" == source-with-coverage ]]; then
  wait_postgres "$workload"
  wait_postgres "$witness"

  export SCHEMA_TEST_CONTAINER="$workload"
  export SCHEMA_TEST_INDEPENDENT_CONTAINER="$witness"
  export SCHEMA_TEST_CONNECTION="$workload_conn"
  export STRATEGOS_ALLOCATION_TEST_CONN="$workload_conn;Database=allocation"
  export STRATEGOS_PG_TEST_CONN="$workload_conn;Database=ontology"
  export STRATEGOS_BEHAVIORAL_TEST_CONN="$workload_conn;Database=legacy"
  export STRATEGOS_PARITY_POSTGRES="$workload_conn;Database=runtime_parity"
  scheduler_port=$(service_port "$scheduler" 8080)
  [[ -n "$scheduler_port" ]] || die 'The scheduler emulator did not publish a loopback port'
  export DURABLE_TASK_SCHEDULER_CONNECTION_STRING="Endpoint=http://127.0.0.1:$scheduler_port;TaskHub=default;Authentication=None"
  mkdir -p "$OUT"

  for database in allocation ontology legacy runtime_parity; do
    "$engine" exec "$SOURCE_WORKLOAD_CONTAINER" createdb -U postgres "$database"
  done
  "$engine" exec "$SOURCE_WORKLOAD_CONTAINER" psql -v ON_ERROR_STOP=1 -U postgres -d ontology \
    -c 'CREATE EXTENSION IF NOT EXISTS vector' -c 'CREATE EXTENSION IF NOT EXISTS btree_gist'

  if [[ "$mode" == source-with-coverage ]]; then
    bash scripts/ci/coverage.sh --validation --build-only
  else
    echo "--- Building the full solution"
    dotnet build bifrost.slnx --configuration Release
  fi

  # The replay uses SQLite and the emulator, independently of the PostgreSQL migrations.
  if [[ "$mode" == source-with-coverage ]]; then
    dotnet samples/Bifrost.ManagedWork/bin/Release/net10.0/Strategos.ManagedWork.dll verify-replay --runtime both >"$work/replay.log" 2>&1 &
    replay_pid=$!
  fi

  verify_migrations() {
    local feed="$work/schema-feed" tools="$work/schema-tools" version model
    version="3.0.0-ci.g$(git rev-parse --short=12 HEAD)"
    dotnet pack src/Bifrost.Schema.Tool -c Release --no-restore -p:MinVerVersionOverride="$version" -o "$feed"
    dotnet tool install --tool-path "$tools" --source "$feed" LevelUp.Bifrost.Schema.Tool --version "$version"
    dotnet tool install --tool-path "$tools" dotnet-ef --version 10.0.4
    for model in Allocator Effects Scheduler Catalog Control Runner; do
      "$tools/dotnet-ef" migrations has-pending-model-changes --configuration Release --project src/Bifrost.Schema --context "${model}Context" --no-build
    done
    bash scripts/ci/schema-ownership.sh
    SCHEMA_TEST_TOOL="$tools/bifrost-schema" bash scripts/ci/schema-migrations.sh
  }
  verify_queue_mutations() {
    dotnet run --project eng/Bifrost.QueueMutationProof -c Release -- "$OUT/queue-mutation-results"
  }

  if [[ "$mode" == source-with-coverage ]]; then
    # The migration and mutation checks use their own databases and source
    # copy, so they run while the coverage lanes run. On a PR they run only
    # when their inputs change; main runs both every time.
    checks=()
    if touches '^(src/Bifrost\.Schema|tests/Bifrost\.Durable\.Tests/Fixtures/|tests/legacy-approval-drain/|scripts/ci/(schema-|durable-validation\.sh|lib\.sh)|Directory\.Packages\.props|global\.json)'; then
      verify_migrations >"$work/installed-migrations.log" 2>&1 &
      background+=($!)
      checks+=(installed-migrations)
    else
      echo '--- Skipping installed migrations: no schema input changed'
    fi
    if touches '^(contracts/Concurrency/|tests/Bifrost\.Concurrency\.Tests/|eng/Bifrost\.QueueMutationProof/|scripts/ci/(durable-validation\.sh|lib\.sh)|Directory\.Packages\.props|global\.json)'; then
      verify_queue_mutations >"$work/queue-mutations.log" 2>&1 &
      background+=($!)
      checks+=(queue-mutations)
    else
      echo '--- Skipping queue mutations: no queue input changed'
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
  dotnet tests/Bifrost.Benchmarks.Tests/bin/Release/net10.0/Strategos.Benchmarks.Tests.dll
  # The protected PR coverage and samples jobs run these checks on code changes.
  if [[ "$mode" == source ]]; then
    dotnet tests/Bifrost.Concurrency.Tests/bin/Release/net10.0/Bifrost.Concurrency.Tests.dll --maximum-parallel-tests 2
    dotnet tests/Bifrost.Services.Tests/bin/Release/net10.0/Strategos.Services.Tests.dll
    dotnet samples/Bifrost.EntityFrameworkCore/bin/Release/net10.0/Strategos.EntityFrameworkCore.dll
    dotnet samples/Bifrost.AgentFramework/bin/Release/net10.0/Strategos.AgentFramework.dll
    dotnet run --project samples/AgenticCoder --configuration Release
    dotnet run --project samples/MultiModelRouter --configuration Release
    dotnet run --project samples/ContentPipeline --configuration Release
    dotnet run --project samples/ContentPipeline --configuration Release -- --reject
    dotnet samples/Bifrost.RelaxedDispatch/bin/Release/net10.0/Strategos.RelaxedDispatch.dll
    dotnet samples/Bifrost.RelaxedDispatch/bin/Release/net10.0/Strategos.RelaxedDispatch.dll 16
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
    dotnet samples/Bifrost.ManagedWork/bin/Release/net10.0/Strategos.ManagedWork.dll verify-replay --runtime both
  fi

  echo "--- Verifying PostgreSQL runtimes"
  if [[ "$mode" == source ]]; then
    for suite in Durable Quartz Ontology.Npgsql Ontology.MCP.Hosting Generators.Behavioral Bifrost.Transport; do
      parallel=()
      if [[ "$suite" == Durable ]]; then parallel=(--maximum-parallel-tests 8); fi
      test_folder="Bifrost.${suite#Bifrost.}.Tests"
      dotnet "tests/$test_folder/bin/Release/net10.0/Strategos.$suite.Tests.dll" "${parallel[@]}"
    done
  fi
  bash samples/Bifrost.RuntimeParity/verify.sh postgres "${parity_options[@]}"
  # The PR installed check runs these same pilots against the actual package artifacts.
  if [[ "$mode" == source ]]; then
    "$engine" exec "$workload" createdb -U postgres order_export
    "$engine" exec "$workload" createdb -U postgres pr_assurance
    STRATEGOS_SAMPLE_POSTGRES="$workload_conn;Database=order_export" \
      dotnet samples/OrderExport/bin/Release/net10.0/OrderExport.dll --verify
    STRATEGOS_ALLOCATION_TEST_CONN="$workload_conn;Database=pr_assurance" \
      dotnet samples/Bifrost.PrAssurance/bin/Release/net10.0/Strategos.PrAssurance.dll --verify
  fi
else
  export STRATEGOS_ALLOCATION_TEST_CONN="$workload_conn;Database=schedule_roles"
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
  dotnet pack bifrost.slnx -c Release -m:1 -p:MinVerVersionOverride="3.0.0-r3.g$commit" -o "$packages"
  for database in order_export pr_assurance schedule_roles primitive_roles schema_archives durable_worker; do
    "$engine" exec "$workload" createdb -U postgres "$database"
  done
  for database in primitive_roles schema_archives; do
    "$engine" exec "$witness" createdb -U postgres "$database"
  done

  verify_public_consumers() {
    bash scripts/verify-bifrost-queue.sh "$packages" || return
    STRATEGOS_ALLOCATION_TEST_CONN="$workload_conn;Database=primitive_roles" \
      STRATEGOS_RECOVERY_CONTROL_TEST_CONN="Host=127.0.0.1;Port=$witness_port;Username=postgres;Database=primitive_roles" \
      bash scripts/verify-bifrost-primitive-roles.sh "$packages" || return
    bash scripts/verify-bifrost-one-job.sh "$packages"
  }

  verify_installed_recovery() {
    STRATEGOS_ALLOCATION_TEST_CONN="$workload_conn;Database=schema_archives" \
      STRATEGOS_RECOVERY_CONTROL_TEST_CONN="Host=127.0.0.1;Port=$witness_port;Username=postgres;Database=schema_archives" \
      bash scripts/ci/installed-schema-archives.sh "$packages" "3.0.0-r3.g$commit" || return
    local role="bifrost_schema_dml_$BASHPID"
    "$engine" exec "$workload" psql -v ON_ERROR_STOP=1 -U postgres -c "CREATE ROLE $role LOGIN" || return
    STRATEGOS_ALLOCATION_TEST_CONN="$workload_conn;Database=durable_worker" \
      STRATEGOS_DEPENDENCY_TEST_DML_CONN="$workload_conn;Database=durable_worker;Username=$role" \
      bash scripts/ci/installed-durable-worker.sh "$packages" "3.0.0-r3.g$commit"
  }

  # Roslyn's shared server can retain analyzer paths after a probe deletes its package directory.
  export UseSharedCompilation=false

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
