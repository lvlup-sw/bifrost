#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 3 ]]; then
  echo 'Usage: eng/release/pack.sh PROFILE TAG EMPTY_ARCHIVE_DIRECTORY' >&2
  exit 2
fi

if [[ ${BifrostAllowNet10OnlyPack:-} == [Tt]rue ]]; then
  echo 'Release archives need the .NET 11 SDK; unset BifrostAllowNet10OnlyPack.' >&2
  exit 1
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
    # The tag must list its whole public API as shipped, or every later PR fails the placement gate.
    bash scripts/check-public-api-rolled.sh
    dotnet restore eng/release/pack.slnf
    dotnet pack eng/release/pack.slnf -c Release --no-restore -p:MinVerVersionOverride="$version" -o "$scratch"
    # Verify the SDK offline. Only the certified roster below can select archives for the handoff.
    npm --prefix contracts ci
    npm --prefix src/Bifrost.Platform.Contracts ci
    npm --prefix contracts run build
    npm --prefix contracts/sdk ci
    npm --prefix contracts/sdk test
    node eng/release/pack-sdk.mjs "$version" "$scratch"
    "${verifier[@]}" verify-sdk "$tag" "$(node -p "require('./contracts/package.json').version")" "$scratch"
    ;;
  bifrost-contracts)
    [[ "$version" == "$(node -p "require('./contracts/package.json').version")" ]]
    npm --prefix contracts ci
    npm --prefix src/Bifrost.Platform.Contracts ci
    bash scripts/contracts-codegen.sh
    generated=(src/Bifrost.Platform.Contracts/Generated src/Bifrost.Platform.Contracts/schemas
      src/Bifrost.Ontology/Contracts/Generated docs/diagnostics)
    git diff --exit-code HEAD -- "${generated[@]}"
    if [[ -n $(git status --porcelain --untracked-files=all -- "${generated[@]}") ]]; then
      echo "Regeneration produced untracked Contracts artifacts." >&2
      exit 1
    fi
    bash scripts/ci/schema-diff.sh --published-only
    dotnet run -c Release --project tests/Bifrost.Platform.Contracts.Tests
    dotnet run -c Release --project tests/Bifrost.Tests -- --treenode-filter '/*/*/FixtureExportTests/*'
    jq -e '.count | type == "number" and . >= 100' artifacts/builder-fixtures/index.json >/dev/null
    dotnet run -c Release --project tests/Bifrost.Contracts.Tests
    dotnet pack src/Bifrost.Contracts/Bifrost.Contracts.csproj -c Release -o "$scratch"
    npm --prefix contracts test
    (cd contracts && npm pack --pack-destination "$scratch")
    ;;
esac

case "$profile" in
  product) python3 scripts/check-licenses.py all "$scratch" ;;
  bifrost-contracts) python3 scripts/check-licenses.py packages "$scratch" && python3 scripts/check-licenses.py npm ;;
esac

files=$("${verifier[@]}" files "$profile" "$version")
while IFS= read -r filename; do
    cp -- "$scratch/$filename" "$out/$filename"
done <<< "$files"
"${verifier[@]}" record --profile "$profile" --tag "$tag" --commit "$commit" --directory "$out"
