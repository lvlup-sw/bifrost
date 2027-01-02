#!/usr/bin/env bash
# Run the Buildkite PR steps locally, from the same .buildkite/pipeline.yml, on a
# local tested merge, each in its own CI image with no secrets.
#
# Usage: scripts/ci/local.sh [options]
#   --list               print the steps if_changed selects, and stop
#   --step KEY           run one step by key (repeatable); ignores if_changed
#   --all                run every step; ignores if_changed
#   --trunk              read the pipeline from the base (today's gate), not the branch
#   --base REF           merge onto REF (default: origin/main, fetched first)
#   --no-fetch           do not fetch the base first
#   --worktree           include uncommitted changes to tracked files
#   --no-secret-scan     skip the mandatory trufflehog scan that CI runs first
#   --no-limits          do not cap CPU and memory to the step's queue
#   --keep               keep the merge worktree after the run
#   --no-pull            use images already present; do not pull
#   --docker-cli PATH    a Linux docker client to mount into images that lack one
#   -h, --help           show this help
#
# What it does, in the order PR admission does it:
#   1. merges HEAD onto the base with --no-ff, so HEAD^1 is the base and HEAD^2 the
#      branch, which is what scripts/ci/lib.sh expects (the PR build's refs/pull/N/merge);
#   2. writes the changed files (base..merge) and parses the pipeline with
#      buildkite-agent pipeline upload --dry-run --changed-files-path when
#      buildkite-agent 3.115 or later is installed, else scripts/ci/local_pipeline.py;
#   3. checks the parsed pipeline against .github's ci/policy.json when the image
#      carries the policy module at /opt/pilot/ci/workloads/pipeline_policy.py, or
#      BIFROST_CONTROL_CHECKOUT names a lvlup-sw/.github checkout; otherwise says so;
#   4. runs the secret scan, then each selected step in file order, in the step's own
#      image (digest kept), as root, with only CI=true, BUILDKITE=true and the step's
#      env, the docker socket, host networking, and the queue's CPU and memory.
#
# Steps run as hard failures locally, including any CI would run as a soft_fail
# preview. Artifacts land in ci-out/local/<key>/. Needs docker (or podman with its
# docker-compatible socket), git, jq and python3; PyYAML only without buildkite-agent.
set -euo pipefail
shopt -s inherit_errexit

usage() { sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'; }
die() { echo "error: $*" >&2; exit 1; }
note() { echo "--- $*" >&2; }

list=false run_all=false trunk=false fetch=true worktree=false secret_scan=true limits=true keep=false pull=true
base_ref=origin/main docker_cli=${BIFROST_LOCAL_DOCKER_CLI:-}
keys=()
while (( $# )); do
  case "$1" in
    --list) list=true ;;
    --step) [[ $# -ge 2 ]] || die '--step needs a key'; keys+=("$2"); shift ;;
    --all) run_all=true ;;
    --trunk) trunk=true ;;
    --base) [[ $# -ge 2 ]] || die '--base needs a ref'; base_ref=$2; shift ;;
    --no-fetch) fetch=false ;;
    --worktree) worktree=true ;;
    --no-secret-scan) secret_scan=false ;;
    --no-limits) limits=false ;;
    --keep) keep=true ;;
    --no-pull) pull=false ;;
    --docker-cli) [[ $# -ge 2 ]] || die '--docker-cli needs a path'; docker_cli=$2; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; die "unknown option $1" ;;
  esac
  shift
done

pull_flags=()
if [[ $pull == false ]]; then pull_flags+=(--pull=never); fi

for tool in git jq python3; do
  command -v "$tool" >/dev/null || die "$tool is required"
done
engine=${LOCAL_CI_ENGINE:-docker}
command -v "$engine" >/dev/null || die "$engine is required (set LOCAL_CI_ENGINE=podman to use podman)"

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
root=$(git -C "$here" rev-parse --show-toplevel)
common=$(cd "$(git -C "$root" rev-parse --git-common-dir)" && pwd)
cd "$root"

# 1. The tested merge.
if [[ $fetch == true && $base_ref == origin/* ]]; then
  note "Fetching ${base_ref#origin/}"
  git fetch --quiet origin "${base_ref#origin/}"
fi
base=$(git rev-parse --verify "${base_ref}^{commit}")
head=$(git rev-parse HEAD)
table() { awk -F '\t' '{ for (i = 1; i <= NF; i++) { cell[NR, i] = $i; if (length($i) > w[i]) w[i] = length($i) } if (NF > nf) nf = NF }
  END { for (r = 1; r <= NR; r++) { line = ""; for (i = 1; i <= nf; i++) line = line sprintf(i < nf ? "%-" w[i] + 2 "s" : "%s", cell[r, i]); print line } }'; }
if [[ $worktree == true ]]; then
  stashed=$(git stash create 'local.sh: uncommitted changes')
  if [[ -n $stashed ]]; then head=$stashed; fi
elif [[ -n $(git status --porcelain --untracked-files=no) ]]; then
  note 'Uncommitted changes are not included; commit them or pass --worktree'
fi

# One scratch area per clone, so two clones do not share a merge worktree.
state=${XDG_CACHE_HOME:-$HOME/.cache}/bifrost-ci/$(printf '%s' "$root" | cksum | cut -d ' ' -f1)
mkdir -p "$state"
merge="$state/merge"
out="$root/ci-out/local"
dry_run="$state/dry-run.json"
changed="$state/changed-files.txt"
plan="$state/plan.json"

if git merge-base --is-ancestor "$head" "$base"; then
  die "HEAD is already in ${base_ref}: nothing to test"
fi
git worktree remove --force "$merge" >/dev/null 2>&1 || rm -rf -- "$merge"
git worktree prune
git worktree add --quiet --detach "$merge" "$base"
current= watchdog=
cleanup() {
  local status=$?
  if [[ -n $watchdog ]]; then
    kill "$watchdog" 2>/dev/null || true
  fi
  rm -f "$state"/*.expired
  if [[ -n $current ]]; then
    "$engine" rm -f "$current" >/dev/null 2>&1 || true
  fi
  if [[ -d $merge && $list == false ]]; then
    # In rootless engines the owner of the host checkout maps to container root.
    # Chowning to the numeric host uid would transfer ownership to a subordinate uid.
    "$engine" run "${pull_flags[@]}" --rm --entrypoint sh -v "$merge:$merge" -v "$common:$common" \
      "$image_for_chown" -c '
        if [ "$(stat -c %u "$2")" = "$3" ]; then
          chown -R --from=0 "$3:$4" "$1" "$2"
        fi' sh "$merge" "$common" "$(id -u)" "$(id -g)" >/dev/null 2>&1 || true
  fi
  if [[ $keep == false ]]; then
    git -C "$root" worktree remove --force "$merge" >/dev/null 2>&1 || rm -rf -- "$merge"
  fi
  exit "$status"
}
image_for_chown=
trap cleanup EXIT
trap 'exit 130' INT TERM
git -C "$merge" -c user.name=local-ci -c user.email=local-ci@localhost \
  merge --quiet --no-ff --no-edit -m 'Local tested merge' "$head" \
  || die "HEAD does not merge cleanly onto ${base_ref}; the PR build would fail the same way"
merge_sha=$(git -C "$merge" rev-parse HEAD)
# Admission considers both the old and the new path. Git may quote either one in a line-based diff.
git -C "$merge" diff --name-only --no-renames -z "$base" "$merge_sha" >"$state/changed-files.nul"
while IFS= read -r -d '' path; do
  if [[ $path == *$'\n'* || $path == *$'\r'* ]]; then
    # The agent's changed-files format cannot represent this path. Keep all steps as admission does.
    run_all=true
    continue
  fi
  printf '%s\n' "$path"
done <"$state/changed-files.nul" >"$changed"
note "Tested merge $merge_sha: $(wc -l <"$changed" | tr -d ' ') changed files against $base_ref"

# 2. Parse the pipeline the way admission does.
pipeline="$merge/.buildkite/pipeline.yml"
if [[ $trunk == true ]]; then
  pipeline="$state/trunk-pipeline.yml"
  git show "$base:.buildkite/pipeline.yml" >"$pipeline"
fi
# 3.115 validates that the token option is nonempty even in dry-run mode.
# Isolate the parser from any inherited job, endpoint or credentials.
local_agent() {
  mkdir -p "$state/agent-home"
  env -i PATH="$PATH" HOME="$state/agent-home" TZ=UTC \
    BUILDKITE_AGENT_ACCESS_TOKEN=offline-parser BUILDKITE_AGENT_ENDPOINT=http://127.0.0.1:1 \
    buildkite-agent "$@"
}
agent_ok() {
  local version
  command -v buildkite-agent >/dev/null || return 1
  version=$(local_agent --version | grep -oE '[0-9]+\.[0-9]+\.[0-9]+' | head -n1)
  [[ -n $version ]] || return 1
  [[ $(printf '%s\n3.115.0\n' "$version" | sort -V | head -n1) == 3.115.0 ]]
}
if agent_ok; then
  parser='buildkite-agent'
  (cd "$merge" && local_agent pipeline upload --dry-run --format json --no-interpolation \
    --changed-files-path "$changed" "$pipeline") >"$dry_run"
else
  parser='local_pipeline.py (install buildkite-agent 3.115+ for the exact parser)'
  python3 -I "$here/local_pipeline.py" parse "$pipeline" --changed-files-path "$changed" >"$dry_run"
fi
plan_args=()
[[ $run_all == true ]] && plan_args+=(--all)
for key in "${keys[@]}"; do plan_args+=(--step "$key"); done
python3 -I "$here/local_pipeline.py" plan "$dry_run" "${plan_args[@]}" >"$plan"
note "Parsed $( [[ $trunk == true ]] && echo "the base's" || echo "the branch's" ) pipeline with $parser"

count=$(jq length "$plan")
if [[ $list == true ]]; then
  jq -r '.[] | [.key, (if .skip == "" then "run" else "skip" end), (.queue // "-"), .image] | @tsv' "$plan" | table
  exit 0
fi
image_for_chown=$(jq -r '.[0].image' "$plan")

# 3. Policy check, when the policy module is reachable.
policy_image=$image_for_chown
if [[ -n ${BIFROST_CONTROL_CHECKOUT:-} ]]; then
  note "Checking the pipeline against $BIFROST_CONTROL_CHECKOUT/ci/policy.json"
  (cd "$BIFROST_CONTROL_CHECKOUT" && python3 -m ci.workloads.pipeline_policy "$dry_run" --source "$pipeline") \
    || die 'the pipeline breaks ci/policy.json; PR admission would refuse it'
elif "$engine" run "${pull_flags[@]}" --rm --entrypoint test "$policy_image" -f /opt/pilot/ci/workloads/pipeline_policy.py 2>/dev/null; then
  note 'Checking the pipeline against the policy baked into the image'
  "$engine" run "${pull_flags[@]}" --rm -v "$state:$state:ro" -v "$merge:$merge:ro" --entrypoint python3 "$policy_image" \
    -m ci.workloads.pipeline_policy "$dry_run" --source "$pipeline" \
    || die 'the pipeline breaks ci/policy.json; PR admission would refuse it'
else
  note 'Policy check skipped: no /opt/pilot/ci/workloads/pipeline_policy.py in the image and no BIFROST_CONTROL_CHECKOUT'
fi

# 4. Run the steps.
socket=/var/run/docker.sock
if [[ ${DOCKER_HOST:-} == unix://* ]]; then socket=${DOCKER_HOST#unix://}; fi
host_cpus=$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 2)
declare -A has_cli=()
results=()
failed=0

run_in_image() {
  # run_in_image NAME IMAGE TIMEOUT_MINUTES QUEUE ENV_JSON SCRIPT
  local name=$1 image=$2 minutes=$3 queue=$4 env_json=$5 script=$6 args=() cpus memory status
  if [[ -z ${has_cli[$image]+set} ]]; then
    if "$engine" run "${pull_flags[@]}" --rm --entrypoint sh "$image" -c 'command -v docker' >/dev/null 2>&1; then
      has_cli[$image]=yes
    else
      has_cli[$image]=no
    fi
  fi
  # Use a process-local PR number to select the two-parent merge path in CI tools.
  args=(--rm --name "$name" --network host --workdir "$merge"
        -v "$merge:$merge" -v "$common:$common" -v "$socket:/var/run/docker.sock"
        -e CI=true -e BUILDKITE=true -e "BUILDKITE_COMMIT=$merge_sha" -e "BUILDKITE_REFSPEC=refs/pull/$$/merge"
        -e GIT_CONFIG_COUNT=2
        -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0='*'
        -e GIT_CONFIG_KEY_1=url.https://github.com/.insteadOf -e GIT_CONFIG_VALUE_1=git@github.com:)
  if [[ ${has_cli[$image]} == no ]]; then
    local cli=${docker_cli:-$(command -v docker || true)}
    if [[ -n $cli ]] && head -c 4 "$cli" 2>/dev/null | grep -q $'\x7fELF'; then
      args+=(-v "$cli:/usr/local/bin/docker:ro")
    else
      note "$image has no docker client; steps that start containers need --docker-cli <linux docker binary>"
    fi
  fi
  if [[ $limits == true ]]; then
    case "$queue" in
      pr-large) cpus=4 memory=16g ;;
      *) cpus=2 memory=4g ;;
    esac
    (( cpus > host_cpus )) && cpus=$host_cpus
    args+=(--cpus "$cpus" --memory "$memory")
  fi
  while IFS= read -r pair; do
    args+=(-e "$pair")
  done < <(jq -r 'to_entries[] | "\(.key)=\(.value)"' <<<"$env_json")
  # Like Buildkite, stop the job at timeout_in_minutes. Killing the client does not
  # stop its container, so the watchdog kills the container by name.
  local expired="$state/$name.expired"
  watchdog=
  rm -f "$expired"
  current=$name
  "$engine" run "${pull_flags[@]}" "${args[@]}" --entrypoint bash "$image" -e -c "$script" &
  local job=$!
  if [[ -n $minutes && $minutes != null ]]; then
    (
      exec </dev/null >/dev/null 2>&1
      trap 'kill "$nap" 2>/dev/null; exit 0' TERM
      sleep "$(( minutes * 60 ))" &
      nap=$!
      wait "$nap" && touch "$expired" && "$engine" kill "$name"
    ) &
    watchdog=$!
  fi
  set +e
  wait "$job"
  status=$?
  set -e
  if [[ -n $watchdog ]]; then
    kill "$watchdog" 2>/dev/null || true
    wait "$watchdog" 2>/dev/null || true
    watchdog=
  fi
  current=
  if [[ -f $expired ]]; then
    rm -f "$expired"
    note "timed out after ${minutes} minutes"
    status=124
  fi
  return "$status"
}

digest_of() {
  "$engine" image inspect --format '{{if .RepoDigests}}{{index .RepoDigests 0}}{{end}}' "$1" 2>/dev/null || true
}

if [[ $secret_scan == true ]]; then
  note 'Secret scan (the mandatory lvlup-secret-scan suite)'
  if run_in_image "local-ci-secret-scan-$$" ghcr.io/lvlup-sw/ci-worker-validation:stable 10 pr-small '{}' \
       "trufflehog git file://. --since-commit $base --branch $merge_sha --results=verified --fail --no-update"; then
    results+=("passed	lvlup-secret-scan	$(digest_of ghcr.io/lvlup-sw/ci-worker-validation:stable)")
  else
    results+=("failed	lvlup-secret-scan	$(digest_of ghcr.io/lvlup-sw/ci-worker-validation:stable)")
    failed=1
  fi
fi

shopt -s globstar nullglob
for (( i = 0; i < count; i++ )); do
  step=$(jq -c ".[$i]" "$plan")
  key=$(jq -r .key <<<"$step")
  label=$(jq -r .label <<<"$step")
  skip=$(jq -r .skip <<<"$step")
  if [[ -n $skip ]]; then
    results+=("skipped	$key	$skip")
    continue
  fi
  image=$(jq -r .image <<<"$step")
  note "$label ($key) in $image"
  if [[ $pull == true ]]; then
    "$engine" pull --quiet "$image" >/dev/null || die "cannot pull $image"
  fi
  script=$(jq -r '.commands | join("\n")' <<<"$step")
  rm -rf -- "${out:?}/$key"
  if run_in_image "local-ci-$key-$$" "$image" "$(jq -r '.timeout // empty' <<<"$step")" \
       "$(jq -r '.queue // "pr-small"' <<<"$step")" "$(jq -c .env <<<"$step")" "$script"; then
    outcome=passed
  else
    outcome=failed
    failed=1
  fi
  results+=("$outcome	$key	$(digest_of "$image")")
  while IFS= read -r pattern; do
    for match in "$merge"/$pattern; do
      relative=${match#"$merge"/}
      if [[ $relative == .lvlup/ts-conventions/fixes.patch && ! -e $match ]] &&
          jq -e '.patch.status == "empty" and .status == "clean"' "$merge/.lvlup/ts-conventions/summary.json" >/dev/null; then
        continue
      fi
      mkdir -p "$out/$key/$(dirname "$relative")"
      cp -R "$match" "$out/$key/$relative"
    done
  done < <(jq -r '.artifact_paths[]' <<<"$step")
done

echo
note "Results (tested merge $merge_sha)"
printf '%s\n' "${results[@]}" | table
exit "$failed"
