#!/usr/bin/env bash
set -euo pipefail

repo=https://github.com/lvlup-sw/bifrost.git
replay_ref=refs/tags/bifrost-contracts-v-replay-0.1.0-3
[[ "$GITHUB_REPOSITORY_ID" == 1128754495 && "$GITHUB_EVENT_NAME" == workflow_dispatch ]]
[[ "$GITHUB_REF" == refs/heads/main && "$GITHUB_SHA" == "$(git rev-parse HEAD)" ]]
[[ "$GITHUB_SHA" == "$(git ls-remote --exit-code "$repo" "$replay_ref" | cut -f1)" ]]
[[ "$RELEASE_TAG" == bifrost-contracts-v0.1.0 && "$RELEASE_COMMIT" == 35f0f27d86ff4347f125ec1c60da400281069e49 ]]
[[ "$RELEASE_COMMIT" == "$(git ls-remote --exit-code "$repo" "refs/tags/$RELEASE_TAG" | cut -f1)" ]]
git merge-base --is-ancestor "$RELEASE_COMMIT" "$GITHUB_SHA"
git rev-list --first-parent refs/remotes/origin/main | grep -Fx "$GITHUB_SHA" >/dev/null

cd certified
sha256sum --check <<'HASHES'
d678ca73cec3a913084cfd9bf3572db7d2ea439e97124a9e8c05aa891b3ff1ce  strategos-release-manifest.json
c7e363fbc2800342409f02499d312d83c18004551d83b24d3a00669351e00d54  strategos-packages.json
HASHES
jq -er '.packages[] | .sha256 + "  " + .file' strategos-packages.json | sha256sum --check
