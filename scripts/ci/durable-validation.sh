#!/usr/bin/env bash
# Durable PR and main checks use fresh, pinned service containers on the runner.
source "$(dirname "$0")/lib.sh"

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
  rm -rf -- "$work"
}
trap cleanup EXIT
if [[ "$mode" == installed* || "$mode" == source-with-coverage ]]; then
  use_dual_target_sdk "$work"
fi

scheduler_image=mcr.microsoft.com/dts/dts-emulator@sha256:82ceb7df2fdfc2e22b0013c7b87b7a8e443bcd220d4fb37c32ced8ee23438719
vector_image=docker.io/pgvector/pgvector@sha256:018b4a92e634c3a5715f613dd43497e3d8028ae051be7ba6fd127bcffb0e7957
native_image=docker.io/library/postgres@sha256:e8a7960781a4aeb21928aa4565124f0e469bd27e0bcc4321d8b9102145312f84
witness_image=docker.io/library/postgres@sha256:a2f7e20374cd8fd8ed4a588b79549e10589bea7b1686e77922f5ac741b80b8a1
# RESP backends for Bifrost.Caching.Fusion.Tests (#373): redis:8, valkey/valkey:8, dragonfly v2.1.0.
redis_image=docker.io/library/redis@sha256:0bcd6f821eb9c2f05eb90b2442f3dde12785a76d006f57b1c524a2ced486ff96
valkey_image=docker.io/valkey/valkey@sha256:834e588e42f3fbed0a43899ce655e5426b5315752170c8f9d80056ec6b3f0c5f
dragonfly_image=ghcr.io/dragonflydb/dragonfly@sha256:94891bb22ce2fb0f7a5a3ff1bb3b2fbbc5830e2523293e47723d87fa3e5b1184

start_service() {
  local destination=$1 internal_port=$2 image=$3 container
  shift 3
  container=$("$engine" run --detach --publish "127.0.0.1::$internal_port" "$@" "$image")
  containers+=("$container")
  printf -v "$destination" '%s' "$container"
}

start_postgres() {
  local destination=$1 image=$2 container
  container=$("$engine" run --detach --publish "127.0.0.1::5432" --env POSTGRES_HOST_AUTH_METHOD=trust "$image" -c max_connections=400)
  containers+=("$container")
  printf -v "$destination" '%s' "$container"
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

dotnet_ef_tool() {
  local tools_dir=$1
  if [[ -x /tools/dotnet-ef ]]; then
    echo /tools/dotnet-ef
    return
  fi
  if command -v dotnet-ef >/dev/null 2>&1; then
    command -v dotnet-ef
    return
  fi
  if [[ ! -x "$tools_dir/dotnet-ef" ]]; then
    dotnet tool install --tool-path "$tools_dir" dotnet-ef --version 10.0.4 >/dev/null
  fi
  echo "$tools_dir/dotnet-ef"
}

verify_schema_fast_guards() {
  local tools="$work/schema-tools" ef model
  bash scripts/ci/schema-ownership.sh
  ef=$(dotnet_ef_tool "$tools")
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
  start_postgres workload "$vector_image"
  start_service scheduler 8080 "$scheduler_image"
  start_service redis 6379 "$redis_image"
  start_service valkey 6379 "$valkey_image"
  # The operator profile from the caching docs, sized for a CI runner (DFLY_<flag> sets a flag).
  start_service dragonfly 6379 "$dragonfly_image" --ulimit memlock=-1 \
    --env DFLY_proactor_threads=2 --env DFLY_maxmemory=512mb --env DFLY_cache_mode=true --env DFLY_dbfilename=
  # The workload server trusts every login, so it cannot show that a password reached PostgreSQL. This one
  # requires SCRAM, for the tests whose subject is signing in with a password (bifrost#434).
  password_secret=$(od -An -tx1 -N16 /dev/urandom | tr -d ' \n')
  start_service password_server 5432 "$native_image" --env POSTGRES_PASSWORD="$password_secret" \
    --env POSTGRES_HOST_AUTH_METHOD=scram-sha-256 --env POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256
else
  start_postgres workload "$native_image"
fi
start_postgres witness "$witness_image"

workload_port=$(service_port "$workload" 5432)
witness_port=$(service_port "$witness" 5432)
[[ -n "$workload_port" && -n "$witness_port" ]] || die 'PostgreSQL did not publish a loopback port'
workload_conn="Host=127.0.0.1;Port=$workload_port;Username=postgres"
export SOURCE_WORKLOAD_CONTAINER="$workload"
export BIFROST_RECOVERY_CONTROL_TEST_CONN="Host=127.0.0.1;Port=$witness_port;Username=postgres;Database=postgres"
export SCHEMA_TEST_ENGINE="$engine"

if [[ "$mode" == schema-migrations ]]; then
  echo "--- Building schema tool and durable migration tests"
  dotnet build src/Bifrost.Schema.Tool/Bifrost.Schema.Tool.csproj -c Release
  dotnet build tests/Bifrost.Durable.Tests/Bifrost.Durable.Tests.csproj -c Release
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
  wait_postgres "$workload"
  wait_postgres "$witness"
  wait_postgres "$password_server"
  password_port=$(service_port "$password_server" 5432)
  [[ -n "$password_port" ]] || die 'The password-authenticated PostgreSQL did not publish a loopback port'
  export BIFROST_PASSWORD_AUTH_TEST_CONN="Host=127.0.0.1;Port=$password_port;Username=postgres;Password=$password_secret;Database=postgres"

  export SCHEMA_TEST_CONTAINER="$workload"
  export SCHEMA_TEST_INDEPENDENT_CONTAINER="$witness"
  export SCHEMA_TEST_CONNECTION="$workload_conn"
  export BIFROST_ALLOCATION_TEST_CONN="$workload_conn;Database=allocation"
  export BIFROST_PG_TEST_CONN="$workload_conn;Database=ontology"
  export BIFROST_BEHAVIORAL_TEST_CONN="$workload_conn;Database=legacy"
  export BIFROST_PARITY_POSTGRES="$workload_conn;Database=runtime_parity"
  scheduler_port=$(service_port "$scheduler" 8080)
  [[ -n "$scheduler_port" ]] || die 'The scheduler emulator did not publish a loopback port'
  export DURABLE_TASK_SCHEDULER_CONNECTION_STRING="Endpoint=http://127.0.0.1:$scheduler_port;TaskHub=default;Authentication=None"
  for backend in redis valkey dragonfly; do
    backend_port=$(service_port "${!backend}" 6379)
    [[ -n "$backend_port" ]] || die "$backend did not publish a loopback port"
    printf -v "BIFROST_${backend^^}_TEST_CONN" '127.0.0.1:%s' "$backend_port"
    export "BIFROST_${backend^^}_TEST_CONN"
  done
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

  # The default test host exercises the compatibility wrapper. Also persist a native union.
  if [[ $(dotnet --version) == 11.* ]]; then
    echo "--- Verifying C# 15 payment decisions on PostgreSQL"
    dotnet build tests/Bifrost.Durable.Tests -c Release -p:BifrostMultiTarget=true -f net11.0
    dotnet tests/Bifrost.Durable.Tests/bin/Release/net11.0/Bifrost.Durable.Tests.dll \
      --treenode-filter '/*/*/*/(Authoring*|PublicWorkflowSymbols*|CompiledExtensions*)'
  fi

  echo "--- Verifying PostgreSQL runtimes"
  if [[ "$mode" == source ]]; then
    for suite in Durable Quartz Ontology.Npgsql Ontology.MCP.Hosting Generators Bifrost.Transport; do
      parallel=()
      if [[ "$suite" == Durable ]]; then parallel=(--maximum-parallel-tests 8); fi
      test_folder="Bifrost.${suite#Bifrost.}.Tests"
      dotnet "tests/$test_folder/bin/Release/net10.0/Bifrost.${suite#Bifrost.}.Tests.dll" "${parallel[@]}"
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
  dotnet pack bifrost.slnx -c Release -p:MinVerVersionOverride="3.0.0-r3.g$commit" -o "$packages"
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
