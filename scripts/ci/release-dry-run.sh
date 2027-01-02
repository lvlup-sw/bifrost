#!/usr/bin/env bash
# Release dry run (#434): runs eng/release/pack.sh for the product profile the way a
# release does, with a prerelease version and an explicit commit, from a checkout
# whose path ends in /src as the release container mounts it. It catches a broken
# release path (multi-targeting by absolute path, the license verifier, the roster
# and the archive record) before a real tag spends a version.
#
# It runs in the release image and packs with the .NET 11 SDK it carries at /opt/dotnet11, as
# the release does, so net11.0 and multi-targeting are built here too: lib.sh's net10.0-only
# allowance is for probe feeds, and pack.sh refuses it. The publish, the control's checks
# and the handoff live in lvlup-sw/.github.
source "$(dirname "$0")/lib.sh"
unset BifrostAllowNet10OnlyPack

root=$PWD
profile=product
tag="v0.0.0-dryrun.${BUILDKITE_BUILD_NUMBER:-1}"
if changed=$(changed_files 2>/dev/null) \
  && printf '%s\n' "$changed" | grep -qx 'eng/release/candidate.json' \
  && ! printf '%s\n' "$changed" | grep -qE '^(src/[^/]+/[^/]+\.csproj|Directory\.|bifrost\.slnx|eng/release/pack\.(sh|slnf)|eng/Bifrost\.Release/|scripts/ci/release-dry-run\.sh)'; then
  candidate_tag=$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1], encoding="utf-8")).get("tag", ""))' eng/release/candidate.json)
  if [[ "$candidate_tag" == bifrost-contracts-v* ]]; then
    profile=bifrost-contracts
    tag="$candidate_tag"
  fi
fi

work=$(mktemp -d)
created=false
cleanup() {
  git -C "$root" worktree remove --force "$work/src" >/dev/null 2>&1 || true
  if [ "$created" = true ]; then
    git -C "$root" tag -d "$tag" >/dev/null 2>&1 || true
  fi
  rm -rf -- "$work"
}
trap cleanup EXIT

[[ $(dotnet --version) == 11.* || -x /opt/dotnet11/dotnet ]] || die "the CI image lacks the .NET 11 SDK"
use_dual_target_sdk "$work"
dotnet --list-sdks

# A release tags the commit of its release PR, which rolls every PublicAPI baseline
# (eng/release/release.sh). Build that commit on top of HEAD, as release.sh would. Keep all refs untouched.
git worktree add --detach "$work/src" HEAD
if [[ "$profile" == product ]]; then
  (cd "$work/src" && python3 scripts/ship-public-api.py --all)
  git -C "$work/src" -c user.name='release dry run' -c user.email='release-dry-run@bifrost.invalid' \
    commit --quiet --no-verify --allow-empty -m "release: Roll PublicAPI baselines for $tag" -- src
  commit=$(git -C "$work/src" rev-parse HEAD)
  bash "$work/src/eng/release/pack.sh" product "$tag" "$work/archives" --rehearsal "$commit"
else
  if ! git rev-parse --verify --quiet "refs/tags/$tag^{commit}" >/dev/null; then
    git tag "$tag" "$(git -C "$work/src" rev-parse HEAD)"
    created=true
  fi
  bash "$work/src/eng/release/pack.sh" "$profile" "$tag" "$work/archives"
fi
echo "--- Release archives for $tag ($profile)"
ls -1 "$work/archives"

# The release control's own checks and handoff (lvlup-sw/.github ci/Bifrost.Certification, baked into the image):
# pack rows, archive inspection, the contract in eng/release/contract.json and the handoff manifest. Then this
# repository's handoff verifier checks that output as the publish workflow would.
certification=/opt/pilot/bifrost-certification/Bifrost.Certification.dll
[[ -f "$certification" ]] || die "the CI image lacks the release control's rehearsal tool at $certification"
image=$(sed -n 's/^    image: \(ghcr\.io\/lvlup-sw\/ci-worker-validation:[0-9a-f]\{40\}@sha256:[0-9a-f]\{64\}\)$/\1/p' .buildkite/pipeline.yml | head -n 1)
[[ -n "$image" ]] || die "the release dry run step does not pin the release image"
echo "--- Release control rehearsal"
dotnet "$certification" rehearse "$work/src" "$profile" "$work/rehearsal" --packed "$work/archives" --tag "$tag" --image "ghcr.io/lvlup-sw/ci-worker-validation@${image##*@}"
echo "--- Offline handoff verification"
dotnet "$work/src/eng/Bifrost.Release/bin/Release/net10.0/Bifrost.Release.dll" verify-offline "$profile" "$work/rehearsal"
