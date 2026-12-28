#!/usr/bin/env bash
# Build an isolated feed for the downstream agent consumer.
set -euo pipefail
FEED_DIR="${1:-./local-feed}"
SMOKE_VERSION="2.7.0-smoke"
# Resolve to absolute path so downstream messages are unambiguous, even
# if the script is invoked from a deeper cwd.
mkdir -p "$FEED_DIR"
FEED_DIR_ABS="$(cd "$FEED_DIR" && pwd)"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
CORE_CSPROJ="$REPO_ROOT/src/Bifrost/Bifrost.csproj"
AGENTS_CSPROJ="$REPO_ROOT/src/Bifrost.Agents/Bifrost.Agents.csproj"


echo "Feed: $FEED_DIR_ABS"

package_metadata_value() {
  local package_path="$1"
  local element_name="$2"

  unzip -p "$package_path" '*.nuspec' \
    | tr -d '\r' \
    | sed -n "s:.*<$element_name>\([^<]*\)</$element_name>.*:\1:p" \
    | head -1
}

package_dependency_version() {
  local package_path="$1"
  local dependency_id="$2"

  unzip -p "$package_path" '*.nuspec' \
    | tr -d '\r' \
    | sed -n "s:.*<dependency id=\"$dependency_id\" version=\"\([^\"]*\)\".*:\1:p" \
    | head -1
}

find_exact_package() {
  local expected_id="$1"
  local candidates=()
  local package_path
  local package_id

  while IFS= read -r package_path; do
    [[ "$package_path" == *.snupkg ]] && continue
    package_id="$(package_metadata_value "$package_path" id)"
    if [[ "$package_id" == "$expected_id" ]]; then
      candidates+=("$package_path")
    fi
  done < <(find "$FEED_DIR_ABS" -maxdepth 1 -type f -name '*.nupkg' -print | sort)

  if [[ ${#candidates[@]} -ne 1 ]]; then
    echo "expected exactly one $expected_id nupkg in $FEED_DIR_ABS; found ${#candidates[@]}" >&2
    return 1
  fi

  printf '%s\n' "${candidates[0]}"
}

remove_stale_package_artifacts() {
  local package_id="$1"
  local artifact_path
  local artifact_name

  while IFS= read -r artifact_path; do
    artifact_name="$(basename "$artifact_path")"
    case "$artifact_name" in
      "$package_id".[0-9]*.nupkg|"$package_id".[0-9]*.snupkg)
        rm -f "$artifact_path"
        ;;
    esac
  done < <(find "$FEED_DIR_ABS" -maxdepth 1 -type f \
    \( -name "$package_id.*.nupkg" -o -name "$package_id.*.snupkg" \) -print)
}

pack_project() {
  local project_path="$1"
  local package_id="$2"
  shift 2

  echo "Pack: $project_path"
  if ! dotnet pack "$project_path" \
         -c Release \
         -o "$FEED_DIR_ABS" \
         --nologo \
         --disable-build-servers \
         -m:1 \
         -v:m \
         "$@"; then
    echo "FAIL: dotnet pack of $package_id failed." >&2
    exit 2
  fi
}

assert_exact_artifact() {
  local package_id="$1"
  local package_version="$2"
  local package_path="$3"
  local expected_path="$FEED_DIR_ABS/$package_id.$package_version.nupkg"

  if [[ "$package_path" != "$expected_path" || ! -f "$expected_path" ]]; then
    echo "FAIL: expected exact artifact $expected_path; resolved $package_path." >&2
    exit 3
  fi
}

assert_dependency_version() {
  local package_path="$1"
  local dependency_id="$2"
  local expected_version="$3"
  local actual_version

  actual_version="$(package_dependency_version "$package_path" "$dependency_id")"
  if [[ "$actual_version" != "$expected_version" ]]; then
    echo "FAIL: $package_path declares $dependency_id '$actual_version'; expected '$expected_version'." >&2
    exit 3
  fi
}

for id in LevelUp.Bifrost.Contracts LevelUp.Bifrost LevelUp.Bifrost.Agents; do
  remove_stale_package_artifacts "$id"
done
pack_project "$REPO_ROOT/src/Bifrost.Contracts/Bifrost.Contracts.csproj" LevelUp.Bifrost.Contracts
pack_project "$CORE_CSPROJ" LevelUp.Bifrost
pack_project "$AGENTS_CSPROJ" LevelUp.Bifrost.Agents -p:AgentsSmokeVersion="$SMOKE_VERSION"
core=$(find_exact_package LevelUp.Bifrost)
agents=$(find_exact_package LevelUp.Bifrost.Agents)
contracts=$(find_exact_package LevelUp.Bifrost.Contracts)
assert_exact_artifact LevelUp.Bifrost.Agents "$SMOKE_VERSION" "$agents"
assert_dependency_version "$agents" LevelUp.Bifrost "$(package_metadata_value "$core" version)"
assert_dependency_version "$core" LevelUp.Bifrost.Contracts "$(package_metadata_value "$contracts" version)"
