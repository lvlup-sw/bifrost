#!/usr/bin/env bash
set -euo pipefail
tag_ref="refs/tags/$RELEASE_TAG"
manifest=$(jq -er .artifacts.manifest eng/release/contract.json)
expected=$(jq -er .tag_object "certified/$manifest")
[[ "$GITHUB_REF" == "$tag_ref" && "$RELEASE_COMMIT" == "$GITHUB_SHA" ]]
[[ "$expected" == "$(git ls-remote --exit-code origin "$tag_ref" | cut -f1)" ]]
