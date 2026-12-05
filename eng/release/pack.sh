#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 3 ]]; then
  echo 'Usage: eng/release/pack.sh PROFILE TAG EMPTY_ARCHIVE_DIRECTORY' >&2
  exit 2
fi

profile=$1
tag=$2
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
mkdir -p -- "$3"
out=$(realpath -- "$3")
cd "$root"
[[ -z $(find "$out" -mindepth 1 -print -quit) ]]
printf -v tag_ref 'refs/tags/%s' "$tag"
commit=$(git rev-parse --verify "$tag_ref^{commit}")
[[ $(git rev-parse HEAD) == "$commit" ]]
if [[ -n $(git status --porcelain --untracked-files=all) ]]; then
  echo "Release archives require a clean checkout of the tagged commit." >&2
  exit 1
fi
dotnet build eng/Bifrost.Release -c Release
verifier=(dotnet eng/Bifrost.Release/bin/Release/net10.0/Bifrost.Release.dll)
version=$("${verifier[@]}" version "$profile" "$tag")
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT

case "$profile" in
  product)
    dotnet restore bifrost.slnx
    dotnet pack bifrost.slnx -c Release --no-restore -p:MinVerVersionOverride="$version" -o "$scratch"
    ;;
  bifrost-contracts)
    dotnet run -c Release --project tests/Bifrost.Contracts.Tests
    dotnet pack contracts/Bifrost.Contracts.csproj -c Release -o "$scratch"
    npm --prefix contracts ci
    npm --prefix contracts test
    (cd contracts && npm pack --pack-destination "$scratch")
    ;;
  strategos-contracts)
    baseline_dir=${STRATEGOS_PUBLISHED_CONTRACTS_SCHEMAS:?Set the independently retrieved published schema directory.}
    baseline_version=${STRATEGOS_PUBLISHED_CONTRACTS_VERSION:?Set the published schema version.}
    pinned=$(sed -n 's:.*<ContractsVersion>\([^<]*\)</ContractsVersion>.*:\1:p' src/Bifrost.Platform.Contracts/Strategos.Contracts.csproj)
    npm_version=$(node -p "require('./src/Bifrost.Platform.Contracts/package.json').version")
    if [[ "$version" != "$pinned" || "$version" != "$npm_version" ]]; then
      echo "The release tag must match the pinned NuGet and npm Contracts versions." >&2
      exit 1
    fi

    npm --prefix src/Bifrost.Platform.Contracts ci
    bash scripts/contracts-codegen.sh
    generated=(src/Bifrost.Platform.Contracts/Generated src/Bifrost.Platform.Contracts/schemas
      src/Bifrost.Ontology/Contracts/Generated docs/diagnostics)
    git diff --exit-code HEAD -- "${generated[@]}"
    if [[ -n $(git status --porcelain --untracked-files=all -- "${generated[@]}") ]]; then
      echo "Regeneration produced untracked Contracts artifacts." >&2
      exit 1
    fi
    node scripts/contracts-schema-diff.mjs "$baseline_dir" src/Bifrost.Platform.Contracts/schemas "$baseline_version" "$version" \
      --allowlist src/Bifrost.Platform.Contracts/schemas/breaking-changes.allowlist.json
    dotnet run -c Release --project tests/Bifrost.Platform.Contracts.Tests
    dotnet run -c Release --project tests/Bifrost.Tests -- --treenode-filter '/*/*/FixtureExportTests/*'
    jq -e '.count | type == "number" and . >= 100' artifacts/builder-fixtures/index.json >/dev/null
    dotnet pack src/Bifrost.Platform.Contracts/Strategos.Contracts.csproj -c Release -o "$scratch"
    (cd src/Bifrost.Platform.Contracts && npm pack --pack-destination "$scratch")
    ;;
esac

files=$("${verifier[@]}" files "$profile" "$version")
while IFS= read -r filename; do
    cp -- "$scratch/$filename" "$out/$filename"
done <<< "$files"
"${verifier[@]}" record --profile "$profile" --tag "$tag" --commit "$commit" --directory "$out"
