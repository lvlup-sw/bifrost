# The pinned service containers of the PostgreSQL-backed tests. Source this file after lib.sh; do not run it.
# durable-validation.sh starts them for Buildkite, and test-services.sh starts them for local runs and Remit.
#
# The caller sets engine (docker or podman) and an array containers. Each started container id is
# appended to containers. Arguments in the array service_args go to every docker run, for labels.

scheduler_image=mcr.microsoft.com/dts/dts-emulator@sha256:82ceb7df2fdfc2e22b0013c7b87b7a8e443bcd220d4fb37c32ced8ee23438719
# PostgreSQL 19.0 with pgvector 1.0.0, Debian for native recovery and Alpine for the independent witness.
vector_image=docker.io/pgvector/pgvector@sha256:982950097fbc56a7e66f3e2a064d767c7421bd58cf879d9ea1e4be403e2bb837
native_image=$(<"$(dirname "${BASH_SOURCE[0]}")/postgres-image.txt")
witness_image=docker.io/library/postgres@sha256:6b82e2d3451fb17269ec8993e3aaad8e02f8d729c8c207a0a3cb83a3e938b6b8
# RESP backends for Bifrost.Caching.Fusion.Tests (#373): redis:8, valkey/valkey:8, dragonfly v2.1.0.
redis_image=docker.io/library/redis@sha256:0bcd6f821eb9c2f05eb90b2442f3dde12785a76d006f57b1c524a2ced486ff96
valkey_image=docker.io/valkey/valkey@sha256:834e588e42f3fbed0a43899ce655e5426b5315752170c8f9d80056ec6b3f0c5f
dragonfly_image=ghcr.io/dragonflydb/dragonfly@sha256:94891bb22ce2fb0f7a5a3ff1bb3b2fbbc5830e2523293e47723d87fa3e5b1184

service_args=()
# The RESP backends to start. A caller removes one that it cannot pull, and its tests skip.
resp_backends=(redis valkey dragonfly)

start_service() {
  local destination=$1 internal_port=$2 image=$3 container
  shift 3
  container=$("$engine" run --detach --publish "127.0.0.1::$internal_port" "${service_args[@]}" "$@" "$image")
  containers+=("$container")
  printf -v "$destination" '%s' "$container"
}

# start_postgres VARIABLE IMAGE [SERVER_OPTIONS...]
# Extra container flags (such as --tmpfs) can be supplied via postgres_run_args.
postgres_run_args=()
start_postgres() {
  local destination=$1 image=$2 container
  shift 2
  container=$("$engine" run --detach --publish "127.0.0.1::5432" "${service_args[@]}" "${postgres_run_args[@]}" \
    --env POSTGRES_HOST_AUTH_METHOD=trust "$image" -c max_connections=400 "$@")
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

# Start the services of the source tests, except the witness server: the workload server with
# pgvector, the performance test servers, the scheduler emulator, the three RESP backends and a password server.
start_source_services() {
  local tmpfs_size="${BIFROST_POSTGRES_TMPFS_SIZE:-2g}"
  if [[ "$tmpfs_size" != "0" && "$tmpfs_size" != "none" ]]; then
    # Keep fsync/synchronous_commit/full_page_writes at production defaults while
    # backing the disposable workload container with RAM to avoid overlayfs/EBS fsync stalls.
    postgres_run_args=(--tmpfs "/var/lib/postgresql:rw,size=$tmpfs_size")
    start_postgres workload "$vector_image" -c max_wal_size=512MB
    postgres_run_args=()
  else
    start_postgres workload "$vector_image"
  fi
  # WAL positions span databases, and other sessions can delay heap pruning.
  # The Server and Durable test lanes take these measurements concurrently.
  # Match the LZ4 full-page WAL compression of the v4.1.0 baseline on both performance servers.
  local performance_options=(-c wal_compression=lz4)
  start_postgres server_perf "$vector_image" "${performance_options[@]}"
  start_postgres durable_wal "$vector_image" "${performance_options[@]}"
  start_service scheduler 8080 "$scheduler_image"
  local backend
  for backend in "${resp_backends[@]}"; do
    case "$backend" in
      redis) start_service redis 6379 "$redis_image" ;;
      valkey) start_service valkey 6379 "$valkey_image" ;;
      # The operator profile from the caching docs, sized for a CI runner (DFLY_<flag> sets a flag).
      dragonfly)
        start_service dragonfly 6379 "$dragonfly_image" --ulimit memlock=-1 \
          --env DFLY_proactor_threads=2 --env DFLY_maxmemory=512mb --env DFLY_cache_mode=true --env DFLY_dbfilename=
        ;;
      *) die "Unknown RESP backend $backend" ;;
    esac
  done
  # The workload server trusts every login, so it cannot show that a password reached PostgreSQL. This one
  # requires SCRAM, for the tests whose subject is signing in with a password (bifrost#434).
  password_secret=$(od -An -tx1 -N16 /dev/urandom | tr -d ' \n')
  start_service password_server 5432 "$native_image" --env POSTGRES_PASSWORD="$password_secret" \
    --env POSTGRES_HOST_AUTH_METHOD=scram-sha-256 --env POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256
}

# Export the connection of the workload and witness servers, which every mode uses.
export_service_connections() {
  workload_port=$(service_port "$workload" 5432)
  witness_port=$(service_port "$witness" 5432)
  [[ -n "$workload_port" && -n "$witness_port" ]] || die 'PostgreSQL did not publish a loopback port'
  workload_conn="Host=127.0.0.1;Port=$workload_port;Username=postgres"
  export SOURCE_WORKLOAD_CONTAINER="$workload"
  export BIFROST_RECOVERY_CONTROL_TEST_CONN="Host=127.0.0.1;Port=$witness_port;Username=postgres;Database=postgres"
  export SCHEMA_TEST_ENGINE="$engine"
}

# The variables that provision_source_services can export, in the order a caller prints them.
source_service_variables=(
  SOURCE_WORKLOAD_CONTAINER BIFROST_RECOVERY_CONTROL_TEST_CONN SCHEMA_TEST_ENGINE
  BIFROST_PASSWORD_AUTH_TEST_CONN SCHEMA_TEST_CONTAINER SCHEMA_TEST_INDEPENDENT_CONTAINER SCHEMA_TEST_CONNECTION
  BIFROST_SERVER_PERF_TEST_CONN BIFROST_DURABLE_WAL_TEST_CONN
  BIFROST_ALLOCATION_TEST_CONN BIFROST_PG_TEST_CONN BIFROST_BEHAVIORAL_TEST_CONN BIFROST_PARITY_POSTGRES
  DURABLE_TASK_SCHEDULER_CONNECTION_STRING BIFROST_REDIS_TEST_CONN BIFROST_VALKEY_TEST_CONN BIFROST_DRAGONFLY_TEST_CONN
)

# Wait for the source services, export their connections and create the test databases.
# Run it after start_source_services and export_service_connections.
provision_source_services() {
  local backend backend_port database scheduler_port server_perf_port durable_wal_port
  wait_postgres "$workload"
  wait_postgres "$server_perf"
  wait_postgres "$durable_wal"
  server_perf_port=$(service_port "$server_perf" 5432)
  durable_wal_port=$(service_port "$durable_wal" 5432)
  [[ -n "$server_perf_port" && -n "$durable_wal_port" &&
     "$server_perf_port" != "$workload_port" && "$durable_wal_port" != "$workload_port" &&
     "$server_perf_port" != "$durable_wal_port" ]] || die 'Each performance test lane needs its own PostgreSQL server'
  export BIFROST_SERVER_PERF_TEST_CONN="Host=127.0.0.1;Port=$server_perf_port;Username=postgres;Database=postgres"
  export BIFROST_DURABLE_WAL_TEST_CONN="Host=127.0.0.1;Port=$durable_wal_port;Username=postgres;Database=postgres"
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
  for backend in "${resp_backends[@]}"; do
    backend_port=$(service_port "${!backend}" 6379)
    [[ -n "$backend_port" ]] || die "$backend did not publish a loopback port"
    printf -v "BIFROST_${backend^^}_TEST_CONN" '127.0.0.1:%s' "$backend_port"
    export "BIFROST_${backend^^}_TEST_CONN"
  done

  for database in allocation ontology legacy runtime_parity; do
    "$engine" exec "$workload" createdb -U postgres "$database"
  done
  "$engine" exec "$workload" psql -v ON_ERROR_STOP=1 -U postgres -d ontology \
    -c 'CREATE EXTENSION IF NOT EXISTS vector' -c 'CREATE EXTENSION IF NOT EXISTS btree_gist'
}
