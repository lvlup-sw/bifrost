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
version=$(python3 - "$profile" "$tag" <<'PY'
import sys
sys.path.insert(0, 'eng/release')
from packages import release_version
print(release_version(*sys.argv[1:]))
PY
)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT

case "$profile" in
  product)
    dotnet restore strategos.slnx
    dotnet pack strategos.slnx -c Release --no-restore -p:MinVerVersionOverride="$version" -o "$scratch"
    ;;
  bifrost-contracts)
    dotnet run -c Release --project tests/Strategos.Bifrost.Contracts.Tests
    dotnet pack contracts/Bifrost.Contracts.csproj -c Release -o "$scratch"
    npm --prefix contracts ci
    npm --prefix contracts test
    (cd contracts && npm pack --pack-destination "$scratch")
    ;;
  strategos-contracts)
    baseline_dir=${STRATEGOS_PUBLISHED_CONTRACTS_SCHEMAS:?Set the independently retrieved published schema directory.}
    baseline_version=${STRATEGOS_PUBLISHED_CONTRACTS_VERSION:?Set the published schema version.}
    pinned=$(sed -n 's:.*<ContractsVersion>\([^<]*\)</ContractsVersion>.*:\1:p' src/Strategos.Contracts/Strategos.Contracts.csproj)
    npm_version=$(node -p "require('./src/Strategos.Contracts/package.json').version")
    if [[ "$version" != "$pinned" || "$version" != "$npm_version" ]]; then
      echo "The release tag must match the pinned NuGet and npm Contracts versions." >&2
      exit 1
    fi

    npm --prefix src/Strategos.Contracts ci
    bash scripts/contracts-codegen.sh
    generated=(src/Strategos.Contracts/Generated src/Strategos.Contracts/schemas
      src/Strategos.Ontology/Contracts/Generated docs/diagnostics)
    git diff --exit-code HEAD -- "${generated[@]}"
    if [[ -n $(git status --porcelain --untracked-files=all -- "${generated[@]}") ]]; then
      echo "Regeneration produced untracked Contracts artifacts." >&2
      exit 1
    fi
    node scripts/contracts-schema-diff.mjs "$baseline_dir" src/Strategos.Contracts/schemas "$baseline_version" "$version" \
      --allowlist src/Strategos.Contracts/schemas/breaking-changes.allowlist.json
    dotnet run -c Release --project tests/Strategos.Contracts.Tests
    dotnet run -c Release --project tests/Strategos.Tests -- --treenode-filter '/*/*/FixtureExportTests/*'
    python3 -c 'import json; assert json.load(open("artifacts/builder-fixtures/index.json"))["count"] >= 100'
    dotnet pack src/Strategos.Contracts/Strategos.Contracts.csproj -c Release -o "$scratch"
    (cd src/Strategos.Contracts && npm pack --pack-destination "$scratch")
    ;;
esac

python3 - "$profile" "$version" "$scratch" "$out" <<'PY'
from pathlib import Path
import shutil
import sys
sys.path.insert(0, 'eng/release')
from packages import expected_files
profile, version, source, target = sys.argv[1:]
for filename in expected_files(profile, version):
    shutil.copyfile(Path(source) / filename, Path(target) / filename)
PY
python3 eng/release/packages.py record --profile "$profile" --tag "$tag" --commit "$commit" --directory "$out"
