#!/usr/bin/env bash
# -----------------------------------------------------------------------
# verify-basileus-smoke.sh
#
# Restores and runs the Basileus package-consumer smoke test from the local
# feed supplied by the caller. The feed can contain the release archives or
# the synthetic packages from pack-to-local-feed.sh. The restore uses a new, empty NuGet
# global-packages directory and isolated build outputs for each required target. It
# then compares every restored LevelUp.Bifrost nupkg byte-for-byte with the
# freshly packed local feed artifact, so a runner-wide cache, stale project
# assets, or a public package cannot satisfy the release-readiness gate.
#
# Usage:
#   scripts/verify-basileus-smoke.sh [feed-dir]
# -----------------------------------------------------------------------
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
FEED_DIR="${1:-$REPO_ROOT/local-feed}"
SMOKE_PROJECT="$REPO_ROOT/tests/basileus-smoke/Basileus.Smoke.Tests/Basileus.Smoke.Tests.csproj"

if [[ ! -d "$FEED_DIR" ]]; then
  echo "ERROR: local package feed not found at $FEED_DIR" >&2
  exit 1
fi
if [[ ! -f "$SMOKE_PROJECT" ]]; then
  echo "ERROR: Basileus smoke project not found at $SMOKE_PROJECT" >&2
  exit 1
fi

FEED_DIR_ABS="$(cd "$FEED_DIR" && pwd)"
SMOKE_WORK_DIR="$(mktemp -d -t bifrost-basileus-smoke.XXXXXX)"

cleanup() {
  if [[ -n "${SMOKE_WORK_DIR:-}" && -d "$SMOKE_WORK_DIR" ]]; then
    rm -rf -- "$SMOKE_WORK_DIR"
  fi
}
trap cleanup EXIT HUP INT TERM

SMOKE_NUGET_CONFIG="$SMOKE_WORK_DIR/NuGet.Config"

cat > "$SMOKE_NUGET_CONFIG" <<EOF
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <clear />
    <add key="bifrost-local" value="$FEED_DIR_ABS" />
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" protocolVersion="3" />
  </packageSources>
  <packageSourceMapping>
    <packageSource key="bifrost-local">
      <package pattern="LevelUp.Bifrost.Contracts" />
      <package pattern="LevelUp.Bifrost" />
      <package pattern="LevelUp.Bifrost.*" />
    </packageSource>
    <packageSource key="nuget.org">
      <package pattern="*" />
    </packageSource>
  </packageSourceMapping>
</configuration>
EOF

package_metadata_value() {
  local package_path="$1"
  local element_name="$2"

  unzip -p "$package_path" '*.nuspec' \
    | tr -d '\r' \
    | sed -n "s:.*<$element_name>\([^<]*\)</$element_name>.*:\1:p" \
    | head -1
}

find_exact_feed_package() {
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
    echo "FAIL: expected exactly one $expected_id nupkg in $FEED_DIR_ABS; found ${#candidates[@]}." >&2
    return 1
  fi

  printf '%s\n' "${candidates[0]}"
}

verify_restored_artifact() {
  local package_id="$1"
  local source_package="$2"
  local package_version
  local lowercase_id
  local lowercase_version
  local restored_dir
  local restored_package
  local metadata_file

  package_version="$(package_metadata_value "$source_package" version)"
  lowercase_id="$(printf '%s' "$package_id" | tr '[:upper:]' '[:lower:]')"
  lowercase_version="$(printf '%s' "$package_version" | tr '[:upper:]' '[:lower:]')"
  restored_dir="$SMOKE_GLOBAL_PACKAGES/$lowercase_id/$lowercase_version"
  restored_package="$restored_dir/$lowercase_id.$lowercase_version.nupkg"
  metadata_file="$restored_dir/.nupkg.metadata"

  if [[ -z "$package_version" || ! -f "$restored_package" ]]; then
    echo "FAIL: restored $package_id $package_version nupkg is missing from the isolated package directory." >&2
    exit 2
  fi
  if ! cmp -s "$source_package" "$restored_package"; then
    echo "FAIL: restored $package_id $package_version bytes do not match $source_package." >&2
    exit 2
  fi
  if [[ ! -f "$metadata_file" ]] || ! grep -Fq "$FEED_DIR_ABS" "$metadata_file"; then
    echo "FAIL: restored $package_id $package_version does not record $FEED_DIR_ABS as its source." >&2
    exit 2
  fi

  printf '  %s %s  %s\n' "$package_id" "$package_version" "$(sha256sum "$restored_package" | cut -d' ' -f1)"
}

packages=(LevelUp.Bifrost.Contracts LevelUp.Bifrost LevelUp.Bifrost.Agents)
declare -A FEED_PACKAGES
for package_id in "${packages[@]}"; do
  FEED_PACKAGES["$package_id"]="$(find_exact_feed_package "$package_id")"
done

agents_version="$(package_metadata_value "${FEED_PACKAGES[LevelUp.Bifrost.Agents]}" version)"
if [[ -z "$agents_version" ]]; then
  echo "FAIL: unable to read the Agents version from the local feed." >&2
  exit 2
fi

python3 - "$FEED_DIR_ABS" <<'PYTHON'
from pathlib import Path
import re
import sys
from zipfile import ZipFile

probe = re.compile(r"Experimental(?:Authoring|Generator)|ImperativeProbe|Bifrost[.]Probe[.]", re.I)
for archive in Path(sys.argv[1]).glob("*.nupkg"):
    with ZipFile(archive) as package:
        for name in package.namelist():
            if probe.search(name) or (name.endswith(".nuspec") and probe.search(package.read(name).decode("utf-8"))):
                sys.exit(f"FAIL: experimental asset or dependency in {archive.name}: {name}")
PYTHON

for target in net10.0 net11.0; do
  root="$SMOKE_WORK_DIR/$target"
  SMOKE_GLOBAL_PACKAGES="${BIFROST_PROBE_PACKAGES_DIR:+$BIFROST_PROBE_PACKAGES_DIR/basileus-$target}"
  SMOKE_GLOBAL_PACKAGES="${SMOKE_GLOBAL_PACKAGES:-$root/global-packages}"
  output="$root/bin/Release/$target"
  mkdir -p "$root" "$SMOKE_GLOBAL_PACKAGES"
  props=(
    "-p:BasileusSmokeTargetFramework=$target"
    "-p:BasileusSmokeAgentsVersion=$agents_version"
    "-p:RestorePackagesPath=$SMOKE_GLOBAL_PACKAGES"
    "-p:NuGetPackageRoot=$SMOKE_GLOBAL_PACKAGES"
    "-p:BaseIntermediateOutputPath=$root/obj/"
    "-p:BaseOutputPath=$root/bin/"
  )
  export NUGET_PACKAGES="$SMOKE_GLOBAL_PACKAGES"
  echo "Restoring $target in $root"
  dotnet restore "$SMOKE_PROJECT" --configfile "$SMOKE_NUGET_CONFIG" --force-evaluate --no-http-cache --nologo -v:m "${props[@]}"
  echo "Verified restored local artifacts (SHA-256):"
  for package_id in "${packages[@]}"; do
    verify_restored_artifact "$package_id" "${FEED_PACKAGES[$package_id]}"
  done

  dotnet build "$SMOKE_PROJECT" --configuration Release --no-restore "${props[@]}"
  python3 - "$target" "$output" "${FEED_PACKAGES[@]}" <<'PYTHON'
import json
from pathlib import Path
import sys
from zipfile import ZipFile

target, output, *archives = sys.argv[1:]
runtime = json.loads((Path(output) / "Basileus.Smoke.Tests.runtimeconfig.json").read_text())
if runtime["runtimeOptions"]["tfm"] != target:
    sys.exit(f"FAIL: consumer was built for a different target than {target}")
for archive in archives:
    with ZipFile(archive) as package:
        libraries = [name for name in package.namelist() if name.startswith(f"lib/{target}/") and name.endswith(".dll")]
        if not libraries:
            sys.exit(f"FAIL: no exact {target} assets in {archive}")
        for name in libraries:
            path = Path(output) / Path(name).name
            if not path.is_file() or path.read_bytes() != package.read(name):
                sys.exit(f"FAIL: consumer {path} differs from {archive}!{name}")
PYTHON

  dotnet "$output/Basileus.Smoke.Tests.dll" --results-directory "$root/results" --report-trx --report-trx-filename smoke.trx
done

python3 - "$SMOKE_WORK_DIR" <<'PYTHON'
from pathlib import Path
import sys
from xml.etree import ElementTree

required = {
    "BasileusConsumedSurface_AfterMeai105Adoption_StillCompiles",
    "BasileusConsumedSurface_OldSingleArityIAgentStepAndAgentStepBase_AreAbsent",
    "InvoiceReminderHandlesPaymentAndTimeout",
    "PaymentDecisionsKeepTheirRoutesAfterReplay",
    "GeneratedInvoiceHandlesReconnectBufferAndCancelAcrossScopes",
    "GeneratedInvoiceReplaysTheSameRunAfterCancellation",
}
for target in ("net10.0", "net11.0"):
    report = Path(sys.argv[1]) / target / "results" / "smoke.trx"
    if not report.is_file():
        sys.exit(f"FAIL: no test report for {target}")
    results = ElementTree.parse(report).findall(".//{*}UnitTestResult")
    passed = {case.attrib["testName"] for case in results if case.get("outcome") == "Passed"}
    missing = required - passed
    unsuccessful = [case.attrib["testName"] for case in results if case.get("outcome") != "Passed"]
    if missing or unsuccessful:
        sys.exit(f"FAIL: {target} missing passes for {sorted(missing)}, unsuccessful: {unsuccessful}")
    print(f"OK: {target} passed all {len(results)} package fixtures")
PYTHON

echo "OK: Basileus passed both isolated package targets."
