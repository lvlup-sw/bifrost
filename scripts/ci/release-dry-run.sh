#!/usr/bin/env bash
# Release dry run (#434): runs eng/release/pack.sh for the product profile the way a
# release does, against a throwaway local tag that is never pushed, from a checkout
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
tag="v0.0.0-dryrun.${BUILDKITE_BUILD_NUMBER:-1}"
work=$(mktemp -d)
created=false
cleanup() {
  git -C "$root" worktree remove --force "$work/src" >/dev/null 2>&1 || true
  # Delete only the tag this run created; a tag that already existed is left alone.
  if [ "$created" = true ]; then
    git -C "$root" tag -d "$tag" >/dev/null 2>&1 || true
  fi
  rm -rf -- "$work"
}
trap cleanup EXIT

[[ -x /opt/dotnet11/dotnet ]] || die "the CI image lacks the .NET 11 SDK at /opt/dotnet11"
# The SDK 11 root gets the image's .NET 10 runtimes and targeting packs beside it for net10.0,
# the same layout lvlup-sw/.github ci/workloads/unified-release-pack.sh builds for a release.
sdk="$work/dotnet-sdk11"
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
dotnet --list-sdks

# A release tags the commit of its release PR, which rolls every PublicAPI baseline
# (eng/release/release.sh). Build that commit on top of HEAD, as release.sh would, and tag it.
git worktree add --detach "$work/src" HEAD
(cd "$work/src" && python3 scripts/ship-public-api.py --all)
git -C "$work/src" -c user.name='release dry run' -c user.email='release-dry-run@bifrost.invalid' \
  commit --quiet --no-verify --allow-empty -m "release: Roll PublicAPI baselines for $tag" -- src
git tag "$tag" "$(git -C "$work/src" rev-parse HEAD)"
created=true
bash "$work/src/eng/release/pack.sh" product "$tag" "$work/archives"
echo "--- Release archives for $tag"
ls -1 "$work/archives"

# The release control's own checks and handoff (lvlup-sw/.github ci/Bifrost.Certification, baked into the image):
# pack rows, archive inspection, the contract in eng/release/contract.json and the handoff manifest. Then this
# repository's handoff verifier checks that output as the publish workflow would.
certification=/opt/pilot/bifrost-certification/Bifrost.Certification.dll
[[ -f "$certification" ]] || die "the CI image lacks the release control's rehearsal tool at $certification"
image=$(sed -n 's/^    image: \(ghcr\.io\/lvlup-sw\/ci-worker-validation:[0-9a-f]\{40\}@sha256:[0-9a-f]\{64\}\)$/\1/p' .buildkite/pipeline.yml | head -n 1)
[[ -n "$image" ]] || die "the release dry run step does not pin the release image"
echo "--- Release control rehearsal"
dotnet "$certification" rehearse "$work/src" product "$work/rehearsal" --packed "$work/archives" --tag "$tag" --image "ghcr.io/lvlup-sw/ci-worker-validation@${image##*@}"
echo "--- Offline handoff verification"
dotnet "$work/src/eng/Bifrost.Release/bin/Release/net10.0/Bifrost.Release.dll" verify-offline product "$work/rehearsal"
