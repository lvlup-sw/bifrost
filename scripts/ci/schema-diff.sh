#!/usr/bin/env bash
# Classify the candidate Contracts schemas against the latest stable package on
# nuget.org and against the base. Breaking changes need a higher version in
# contracts/package.json and an entry in the breaking-changes allowlist.
source "$(dirname "$0")/lib.sh"

PROJECT=src/Bifrost.Platform.Contracts/Bifrost.Platform.Contracts.csproj
SCHEMAS=src/Bifrost.Platform.Contracts/schemas
ALLOWLIST=src/Bifrost.Platform.Contracts/schemas/breaking-changes.allowlist.json
PACKAGE=levelup.bifrost.contracts
FEED=https://api.nuget.org/v3-flatcontainer/$PACKAGE
STABLE='^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'

# Read the version of a base commit from before the platform merge, when the project held it.
legacy_version() {
  local version
  version=$(sed -n 's:.*<ContractsVersion>\(.*\)</ContractsVersion>.*:\1:p')
  version=${version%%$'\n'*}
  [[ "$version" =~ $STABLE ]] || die "cannot classify stable ContractsVersion '$version'"
  echo "$version"
}

candidate=$(node -p "require('./contracts/package.json').version")
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
latest=$(curl -fsSL --max-time 30 "$FEED/index.json" \
  | jq -r '.versions[]' | grep -E "$STABLE" | sort -V | tail -n 1)
[[ -n "$latest" ]] || die "no stable $PACKAGE version is published"
# The 0.1.0 and 0.2.0 job-only archives predate the platform merge.
if [[ "$latest" == '0.1.0' || "$latest" == '0.2.0' ]]; then
  PACKAGE=levelup.strategos.contracts
  FEED=https://api.nuget.org/v3-flatcontainer/$PACKAGE
  latest=0.19.1
fi
curl -fsSL --max-time 120 --max-filesize $((64 * 1024 * 1024)) \
  -o "$work/package.nupkg" "$FEED/$latest/$PACKAGE.$latest.nupkg"
echo "Published Contracts $latest, SHA-256 $(sha256sum "$work/package.nupkg" | cut -d' ' -f1)"

unzip -q "$work/package.nupkg" 'contentFiles/any/any/schemas/*' -d "$work/package" \
  || die 'the published package has no schema payload'
published_schemas="$work/package/contentFiles/any/any/schemas"
if [[ "$PACKAGE" == levelup.bifrost.contracts ]]; then
  published_schemas="$published_schemas/platform"
fi
if [[ "$latest" == "$candidate" ]]; then
  diff -qr --no-dereference "$published_schemas" "$SCHEMAS" \
    || die "Contracts $candidate differs from the published schema files. Increase the version in contracts/package.json."
  echo "Contracts $candidate schema files match the published package."
else
  node scripts/contracts-schema-diff.mjs "$published_schemas" "$SCHEMAS" \
    "$latest" "$candidate" --allowlist "$ALLOWLIST"
fi
if [[ "${1:-}" == --published-only ]]; then exit 0; fi
base=$(base_sha)
base_project=
for project in "$PROJECT" "${PROJECT%/*}/Strategos.Contracts.csproj" src/Strategos.Contracts/Strategos.Contracts.csproj; do
  if git cat-file -e "$base:$project" 2>/dev/null; then
    base_project=$project
    break
  fi
done
[[ -n "$base_project" ]] || die "Contracts project is missing from base $base"
base_directory=${base_project%/*}
base_schemas="$base_directory/schemas"

if git show "$base:eng/release/roster.json" | jq -e 'has("strategos-contracts")' >/dev/null; then
  baseline=$(git show "$base:$base_project" | legacy_version)
else
  baseline=$(git show "$base:contracts/package.json" | jq -r .version)
fi
mkdir "$work/base"
git archive "$base" "$base_schemas" | tar -x -C "$work/base"
node scripts/contracts-schema-diff.mjs "$work/base/$base_schemas" "$SCHEMAS" \
  "$baseline" "$candidate" --allowlist "$ALLOWLIST" --allow-equal-versions
