#!/usr/bin/env bash
set -euo pipefail
tag_ref="refs/tags/$RELEASE_TAG"
expected=$(jq -er .tag_object certified/strategos-release-manifest.json)
[[ "$GITHUB_REF" == "$tag_ref" && "$RELEASE_COMMIT" == "$GITHUB_SHA" ]]
[[ "$expected" == "$(git ls-remote --exit-code origin "$tag_ref" | cut -f1)" ]]
