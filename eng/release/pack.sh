#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 3 && ( $# -ne 5 || $4 != --rehearsal ) ]]; then
  echo 'Usage: eng/release/pack.sh PROFILE TAG EMPTY_ARCHIVE_DIRECTORY [--rehearsal HEAD_SHA]' >&2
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
if [[ $# == 5 ]]; then
  # An offline rehearsal cannot name a stable version or shadow an existing release.
  [[ $profile == product && $tag =~ ^v([0-9]+\.[0-9]+\.[0-9]+-rc|0\.0\.0-dryrun)\.[1-9][0-9]*$ ]]
  [[ $5 =~ ^[0-9a-f]{40}$ ]] && [[ $5 == "$(git rev-parse --verify HEAD)" ]] || exit 2
  if git show-ref --verify --quiet "$tag_ref"; then
    echo "The requested rehearsal version already has a tag." >&2
    exit 2
  fi
  commit=$5
else
  commit=$(git rev-parse --verify "$tag_ref^{commit}")
fi
[[ $(git rev-parse HEAD) == "$commit" ]]
if [[ -n $(git status --porcelain --untracked-files=all) ]]; then
  echo "Release archives require a clean checkout of the selected commit." >&2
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
    contracts_version=$(dotnet msbuild src/Bifrost/Bifrost.csproj -getProperty:BifrostProductContractsVersion)
    [[ $contracts_version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]
    dotnet restore eng/release/pack.slnf -p:BifrostUsePublishedContracts=true
    dotnet pack eng/release/pack.slnf -c Release --no-restore -p:BifrostUsePublishedContracts=true -p:MinVerVersionOverride="$version" -o "$scratch"
    # Verify the SDK offline. Only the certified roster below can select archives for the handoff.
    npm --prefix contracts ci
    npm --prefix src/Bifrost.Platform.Contracts ci
    npm --prefix contracts run build
    npm --prefix contracts/sdk ci
    npm --prefix contracts/sdk test
    node eng/release/pack-sdk.mjs "$version" "$scratch" "$contracts_version"
    "${verifier[@]}" verify-sdk "$tag" "$contracts_version" "$scratch"
    if [[ $# == 5 ]]; then
      # The SDK still has no publication lane. Keep it separate from the certified product roster.
      mkdir "$out-sdk"
      cp "$scratch/lvlup-sw-bifrost-$version.tgz" "$out-sdk/"
    fi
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
