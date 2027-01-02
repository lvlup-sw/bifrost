# Shared helpers for the scripts in scripts/ci. Source this file; do not run it.
#
# A PR build tests refs/pull/N/merge. A merge group tests a chain of signed
# squash commits on main. Set BASE_SHA for an explicit local comparison.

set -euo pipefail
shopt -s inherit_errexit

cd "$(git rev-parse --show-toplevel)"

export DOTNET_CLI_TELEMETRY_OPTOUT=1
export DOTNET_NOLOGO=1

# PR checks pack local probe feeds only. Allow those packs on an SDK 10 image;
# release packing (eng/release) keeps the .NET 11 SDK requirement.
export BifrostAllowNet10OnlyPack=true

# Step outputs go here; .buildkite/pipeline.yml uploads them as artifacts.
OUT="$PWD/ci-out"

die() {
  echo "error: $*" >&2
  exit 1
}

# Fail unless the ledger of the lock-wait harness (tests/Shared/LockWaitHarness.cs) has every case that
# scripts/ci/lock-wait-cases.tsv names for an assembly. A case enters the ledger only after it saw the write blocked
# and database time pass the lease expiry. A missing database, a filter that selects no case, or a skipped, deleted or
# renamed case leaves its line missing and fails the job. The self-tests of the harness record other names, so they
# never count toward the gate.
require_lock_wait_cases() {
  local ledger=$1 assembly=$2 manifest=${3:-scripts/ci/lock-wait-cases.tsv} expected name missing=0
  expected=$(awk -F '\t' -v assembly="$assembly" '!/^#/ && $1 == assembly { print $2 }' "$manifest")
  [[ -n "$expected" ]] || die "$manifest names no lock-wait case for $assembly"
  [[ -s "$ledger" ]] || die "no lock-wait case ran for $assembly; the job needs a PostgreSQL database (BIFROST_ALLOCATION_TEST_CONN)"
  while IFS= read -r name; do
    if ! grep -q -x -F "$assembly"$'\t'"$name" "$ledger"; then
      echo "error: the lock-wait case '$name' of $assembly did not run to its release" >&2
      missing=1
    fi
  done <<<"$expected"
  (( missing == 0 )) || die "a lock-wait case named in $manifest is missing from the ledger of $assembly"
}

base_sha() {
  if [[ -n "${BASE_SHA:-}" ]]; then
    git rev-parse --verify "${BASE_SHA}^{commit}"
    return
  fi
  if [[ ${BUILDKITE_REFSPEC:-} == refs/heads/gh-readonly-queue/* ]]; then
    # Admission checks the signatures and approvals. Verify the checked-out
    # squash against its ref, then compare the entire group with trunk.
    local parent base
    [[ $BUILDKITE_REFSPEC =~ ^refs/heads/gh-readonly-queue/main/pr-[1-9][0-9]*-([0-9a-f]{40})$ ]] \
      || die 'Invalid merge queue refspec'
    parent=${BASH_REMATCH[1]}
    [[ ${BUILDKITE_BRANCH:-} == "${BUILDKITE_REFSPEC#refs/heads/}" &&
       $(git --no-replace-objects rev-list --parents -n 1 HEAD) == "${BUILDKITE_COMMIT:-} $parent" ]] \
      || die 'Queue checkout or parent differs from the admitted squash'
    base=$(git --no-replace-objects rev-parse --verify 'refs/remotes/origin/main^{commit}') \
      || die 'Missing origin/main for merge queue comparison'
    git --no-replace-objects merge-base --is-ancestor "$base" "$parent" \
      || die 'Queue parent is not based on origin/main'
    printf '%s\n' "$base"
    return
  fi
  git rev-parse --verify --quiet 'HEAD^2' >/dev/null \
    || die 'HEAD is not the tested merge commit; set BASE_SHA to the commit to compare against'
  git rev-parse 'HEAD^1'
}

changed_files() {
  local base
  base=$(base_sha)
  git diff --name-only "$base" HEAD
}

# MinVer reads version tags, and several checks diff against the base or the
# last v* tag, so they need complete history and every public tag.
full_history() {
  if [[ "$(git rev-parse --is-shallow-repository)" == true ]]; then
    git fetch --quiet --unshallow origin
  fi
  git fetch --quiet --tags origin
}

# Expose a read-only NuGet fallback directory holding only third-party packages
# from the CI image warmup cache and the current job's global-packages folder.
# Product packages (LevelUp.*) are excluded and asserted absent, so isolated
# consumer probes still restore product archives exclusively from the candidate
# feed under test while avoiding repeated third-party downloads and unpacking.
stage_external_nuget_fallback() {
  local dest=$1 root entry lower
  mkdir -p "$dest"
  for root in "${BIFROST_IMAGE_NUGET_CACHE:-/opt/nuget-packages}" "${NUGET_PACKAGES:-$HOME/.nuget/packages}"; do
    [[ -d "$root" ]] || continue
    for entry in "$root"/*; do
      [[ -d "$entry" ]] || continue
      lower=${entry##*/}
      lower=${lower,,}
      case "$lower" in
        levelup.*|.*) continue ;;
      esac
      [[ -e "$dest/$lower" ]] || ln -s "$entry" "$dest/$lower"
    done
  done
  if find "$dest" -mindepth 1 -maxdepth 1 -iname 'levelup.*' -print -quit | grep -q .; then
    die "staged external NuGet fallback $dest unexpectedly contains LevelUp.* product packages"
  fi
  export RestoreFallbackFolders="$dest"
}

use_dual_target_sdk() {
  if [[ $(dotnet --version) != 10.* ]]; then return; fi
  [[ -x /opt/dotnet11/dotnet ]] || die "SDK 11 is required for dual-target checks"
  # The SDK 11 root gets the image's .NET 10 runtimes and targeting packs beside it for net10.0,
  # the same layout lvlup-sw/.github ci/workloads/unified-release-pack.sh builds for a release.
  local sdk="$1/dotnet-sdk11" image_root kind version host_pack
  mkdir "$sdk"
  cp -a /opt/dotnet11/. "$sdk/"
  image_root=$(dirname "$(readlink -f "$(command -v dotnet)")")
  for kind in shared/Microsoft.NETCore.App shared/Microsoft.AspNetCore.App packs/Microsoft.NETCore.App.Ref packs/Microsoft.AspNetCore.App.Ref; do
    [[ -d "$image_root/$kind" ]] || continue
    mkdir -p "$sdk/$kind"
    for version in "$image_root/$kind"/*; do
      [[ -e "$sdk/$kind/${version##*/}" ]] || ln -s "$version" "$sdk/$kind/${version##*/}"
    done
  done
  for host_pack in "$image_root"/packs/Microsoft.NETCore.App.Host.*; do
    [[ -d "$host_pack" ]] || continue
    kind="packs/${host_pack##*/}"
    mkdir -p "$sdk/$kind"
    for version in "$host_pack"/*; do
      [[ -e "$sdk/$kind/${version##*/}" ]] || ln -s "$version" "$sdk/$kind/${version##*/}"
    done
  done
  export DOTNET_ROOT=$sdk PATH="$sdk:$PATH"
}
