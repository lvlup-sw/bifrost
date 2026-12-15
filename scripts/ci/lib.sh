# Shared helpers for the scripts in scripts/ci. Source this file; do not run it.
#
# Buildkite runs each step on a checkout of the tested merge (refs/pull/N/merge),
# so the merge's first parent is the PR base. Set BASE_SHA to run a script
# against some other commit, for example on a local branch.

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

base_sha() {
  if [[ -n "${BASE_SHA:-}" ]]; then
    git rev-parse --verify "${BASE_SHA}^{commit}"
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
  local sdk="$1/dotnet-sdk11" image_root kind version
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
  export DOTNET_ROOT=$sdk PATH="$sdk:$PATH"
}
