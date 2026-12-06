#!/usr/bin/env bash
# Build and execute the same external package consumer before and after migration.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
packages=$(realpath "${1:?Usage: verify-step-plan-consumer.sh packed-feed [external-package-source] [baseline-packed-feed]}")
external=${2:-https://api.nuget.org/v3/index.json}
baseline=$(realpath "${3:-$packages}")
probe=$(mktemp -d)
trap 'rm -rf "$probe"' EXIT

# Read the identity from the actual archive, and map product packages to this feed exclusively.
write_config() {
  python3 - "$1" "$2" "$external" <<'PY'
from pathlib import Path
import sys
import xml.etree.ElementTree as ET
from zipfile import ZipFile

feed, output, external = sys.argv[1:]
versions = []
for path in Path(feed).glob('*.nupkg'):
    with ZipFile(path) as package:
        manifest = next(name for name in package.namelist() if name.endswith('.nuspec'))
        root = ET.fromstring(package.read(manifest))
        if root.findtext('.//{*}id') == 'LevelUp.Bifrost':
            versions.append(root.findtext('.//{*}version'))
if len(versions) != 1:
    sys.exit(f'Expected one LevelUp.Bifrost package in {feed}, found {versions}')
config = ET.Element('configuration')
sources = ET.SubElement(config, 'packageSources')
ET.SubElement(sources, 'clear')
mapping = ET.SubElement(config, 'packageSourceMapping')
for key, source, pattern in [('product', feed, 'LevelUp.Bifrost*'), ('external', external, '*')]:
    ET.SubElement(sources, 'add', key=key, value=source)
    ET.SubElement(ET.SubElement(mapping, 'packageSource', key=key), 'package', pattern=pattern)
ET.ElementTree(config).write(output, encoding='utf-8', xml_declaration=True)
print(versions[0])
PY
}
cp "$repo/Directory.Packages.props" "$probe/"
for style in fluent property; do
  cp -R "$repo/tests/package-consumers/step-migration" "$probe/$style"
  project="$probe/$style/Consumer.csproj"
  feed=$packages
  options=()
  if [[ "$style" == fluent ]]; then
    feed=$baseline
    options+=(-p:DefineConstants=FLUENT)
  fi
  # Isolate restores even when both feeds use the same package version.
  export NUGET_PACKAGES="$probe/packages-$style"
  config="$probe/$style/NuGet.Config"
  version=$(write_config "$feed" "$config")
  options+=("-p:BifrostProbeVersion=$version")
  dotnet restore "$project" --configfile "$config" "${options[@]}"
  dotnet build "$project" --no-restore -warnaserror -c Release "${options[@]}"
  dotnet "$probe/$style/bin/Release/net10.0/Consumer.dll" > "$probe/$style/contract.json"
done

python3 - "$probe" "$baseline" "$packages" <<'PY'
import difflib
import json
from pathlib import Path
import re
import sys

probe = Path(sys.argv[1])
def contract(style):
    # Runtime occurrence IDs are generated on each build. Preserve aliases and graph incidence.
    ids = {}
    def replace(match):
        key = match.group()
        return ids.setdefault(key, f'@occurrence{len(ids)}')
    document = json.loads((probe/style/'contract.json').read_text())
    return re.sub(r'(?<=")[0-9a-f]{32}(?=")', replace, json.dumps(document, indent=2, sort_keys=True))

def artifacts(style):
    files = {p.name: p.read_bytes() for p in (probe/style/'obj/generated').rglob('*.cs')}
    if sys.argv[2] != sys.argv[3]:
        # Separate generator builds stamp their own informational version on each type.
        stamp = re.compile(rb'(?m)^(\s*\[global::System\.CodeDom\.Compiler\.GeneratedCode\("LevelUp\.Strategos", ")[^"\r\n]+("\)\])$')
        return {name: stamp.sub(rb'\g<1>@version\2', data) for name, data in files.items()}
    return files

def equal(name, before, after):
    if before != after:
        report = difflib.unified_diff(before.splitlines(), after.splitlines(), 'fluent', 'property')
        sys.exit(f'{name} changed:\n' + '\n'.join(report))

equal('Workflow IR', contract('fluent'), contract('property'))
before, after = artifacts('fluent'), artifacts('property')
bridge = {name for name in after if name.endswith('.StepPlan.g.cs')}
if len(bridge) != 2:
    sys.exit(f'Expected a generated property definition for both workflows, found {sorted(bridge)}')
for name in bridge:
    del after[name]
if not {'ClaimReviewSaga.g.cs', 'OrderRoutingSaga.g.cs'} <= before.keys():
    sys.exit(f'Missing generated sagas from baseline: {sorted(before)}')
equal('Generated artifact names', '\n'.join(sorted(before)), '\n'.join(sorted(after)))
for name in before:
    if before[name] != after[name]:
        sys.exit(f'Generated artifact {name} differs between the two package consumers.')
print(f'Passed both executable consumers and compared {len(before)} generated artifacts and both workflow IRs.')
PY
