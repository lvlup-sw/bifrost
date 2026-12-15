#!/usr/bin/env bash
# Start the pinned PostgreSQL, scheduler and RESP services that the source tests read, for this checkout.
# Remit runs it as verification.setup, and a person runs it before a local test run.
#
#   test-services.sh        start fresh services and print their connection variables
#   test-services.sh down   remove the services of this checkout
#
# When Remit sets REMIT_ENV, the KEY=VALUE lines go to that file and Remit passes them to every test leg.
# Without it, the script prints export lines: eval "$(scripts/ci/test-services.sh)".
# Each run replaces the services of this checkout, so no state stays from an earlier run. It also
# removes the services of checkouts that no longer exist. The services stay up until the next run or down.
source "$(dirname "$0")/lib.sh"
source "$(dirname "$0")/services.sh"

engine=${CONTAINER_ENGINE:-docker}
label=io.lvlup.bifrost.test-services
checkout=$PWD
containers=()

"$engine" info >/dev/null 2>&1 \
  || die "The PostgreSQL-backed tests need a running container engine ($engine). Start it, or set CONTAINER_ENGINE."

remove_services() {
  local ids
  ids=$("$engine" ps --all --quiet --filter "label=$label=$1")
  if [[ -n "$ids" ]]; then
    # shellcheck disable=SC2086 # one container id per word
    "$engine" rm --force $ids >/dev/null
  fi
}

remove_stale_services() {
  local path
  while read -r path; do
    if [[ -n "$path" && ! -d "$path" ]]; then
      remove_services "$path"
    fi
  done < <("$engine" ps --all --format "{{.Label \"$label\"}}" --filter "label=$label" | sort -u)
}

case "${1:-up}" in
  up) ;;
  down)
    remove_services "$checkout"
    exit 0
    ;;
  *) die 'Usage: test-services.sh [up|down]' ;;
esac

# Pull each image that is not present. Remit runs setup for each task, so a present image
# makes no registry call. A RESP image that cannot be pulled drops that backend, and its tests skip.
pull_image() {
  "$engine" image inspect "$1" >/dev/null 2>&1 || "$engine" pull --quiet "$1" >/dev/null
}

pull_images() {
  local image backend kept=()
  for image in "$vector_image" "$native_image" "$witness_image" "$scheduler_image"; do
    pull_image "$image" || die "Could not pull $image"
  done
  for backend in "${resp_backends[@]}"; do
    image="${backend}_image"
    if pull_image "${!image}"; then
      kept+=("$backend")
    else
      echo "warning: could not pull ${!image}; the $backend tests will skip" >&2
    fi
  done
  resp_backends=("${kept[@]}")
}

remove_services "$checkout"
remove_stale_services
pull_images
service_args=(--label "$label=$checkout")
trap 'remove_services "$checkout"' ERR
echo "--- Starting test services for $checkout" >&2
start_source_services >&2
start_postgres witness "$witness_image" >&2
export_service_connections
provision_source_services >&2

trap - ERR
for name in "${source_service_variables[@]}"; do
  [[ -v $name ]] || continue
  if [[ -n "${REMIT_ENV:-}" ]]; then
    printf '%s=%s\n' "$name" "${!name}" >>"$REMIT_ENV"
  else
    printf 'export %s=%q\n' "$name" "${!name}"
  fi
done
