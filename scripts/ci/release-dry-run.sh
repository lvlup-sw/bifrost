#!/usr/bin/env bash
# Release dry run (#434): runs eng/release/pack.sh for the product profile the way a
# release does, against a throwaway local tag that is never pushed, from a checkout
# whose path ends in /src as the release container mounts it. It catches a broken
# release path (multi-targeting by absolute path, the license verifier, the roster
# and the archive record) before a real tag spends a version.
#
# The publish, the control's checks and the handoff live in lvlup-sw/.github. This
# step runs on the PR image's SDK (lib.sh allows a net10.0-only pack there).
source "$(dirname "$0")/lib.sh"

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

git tag "$tag" HEAD
created=true
git worktree add --detach "$work/src" "$tag"
bash "$work/src/eng/release/pack.sh" product "$tag" "$work/archives"
echo "--- Release archives for $tag"
ls -1 "$work/archives"
