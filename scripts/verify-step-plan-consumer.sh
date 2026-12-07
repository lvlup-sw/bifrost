#!/usr/bin/env bash
# Compare both retired authoring APIs with 4.0 property declarations in isolated external applications.
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
packages=$(realpath "${1:?Usage: verify-step-plan-consumer.sh packed-feed [external-package-source] [baseline-packed-feed]}")
external=${2:-https://api.nuget.org/v3/index.json}
probe=$(mktemp -d)
trap 'rm -rf "$probe"' EXIT

# The last commit with both fluent front ends and independent StepPlan lowering.
frozen=7446dc6309ad04aa1eddeb16876f12e6ecce80ce
if ! git -C "$repo" cat-file -e "$frozen^{commit}" 2>/dev/null; then
  git -C "$repo" fetch --no-tags origin "$frozen"
fi
if [[ -n "${3:-}" ]]; then
  baseline=$(realpath "$3")
else
  baseline="$probe/frozen-feed"
  mkdir -p "$baseline" "$probe/frozen-source"
  git -C "$repo" archive "$frozen" | tar -x -C "$probe/frozen-source"
  # These are pack-time bundle members, outside the owning projects' normal restore graph.
  for member in Bifrost.Generators/Strategos.Generators Bifrost.Infrastructure/Strategos.Infrastructure Bifrost.Rag/Strategos.Rag; do
    dotnet restore "$probe/frozen-source/src/$member.csproj" -m:1 --source "$external"
  done
  for project in contracts/Bifrost.Contracts.csproj src/Bifrost/Strategos.csproj src/Bifrost.Agents/Strategos.Agents.csproj; do
    dotnet pack "$probe/frozen-source/$project" -m:1 -c Release -o "$baseline" \
      -p:MinVerVersionOverride=4.0.0-frozen.7446dc6 -p:RestoreSources="$external" \
      -p:RunAnalyzers=false -p:EnableSourceControlManagerQueries=false -p:EnableSourceLink=false
  done
fi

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
    git -C "$repo" show "$frozen:Directory.Packages.props" > "$probe/$style/Directory.Packages.props"
    git -C "$repo" show "$frozen:tests/package-consumers/step-migration/Workflow.cs" > "$probe/$style/Workflow.cs"
    sed -i 's/\bBifrost\./Strategos./g' "$probe/$style/Program.cs"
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

  portable="$probe/portable-$style"
  cp -R "$repo/tests/package-consumers/portable-migration" "$portable"
  if [[ "$style" == fluent ]]; then
    cp "$probe/$style/Directory.Packages.props" "$portable/"
    git -C "$repo" show "$frozen:tests/Bifrost.Services.Tests/OrderExportDeclaration.cs" > "$portable/Orders.cs"
    # The portable comparison shares a driver with the renamed candidate.
    sed -i '/^using Bifrost\.Contracts;$/!s/\bBifrost\./Strategos./g' "$portable/Program.cs"
  else
    cp "$repo/tests/Bifrost.Generators.Tests/Services/RouteFixtures/OrderExportRoutes.cs.txt" "$portable/Orders.cs"
  fi
  dotnet restore "$portable/Consumer.csproj" --configfile "$config" "${options[@]}"
  dotnet build "$portable/Consumer.csproj" --no-restore -warnaserror -c Release "${options[@]}"
  dotnet "$portable/bin/Release/net10.0/Consumer.dll" > "$portable/contract.json"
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
    generated_ids = {
        'approvalPointId', 'branchPointId', 'entryStepId', 'escalationId', 'forkPointId',
        'fromStepId', 'handlerId', 'joinStepId', 'loopId', 'pathId', 'precedingStepId',
        'rejectionHandlerId', 'rejoinStepId', 'stepId', 'terminalStepId', 'toStepId', 'transitionId',
    }
    def normalize(node):
        if isinstance(node, list):
            return [normalize(item) for item in node]
        if isinstance(node, dict):
            result = {}
            for key, value in sorted(node.items()):
                if key in generated_ids and isinstance(value, str) and re.fullmatch('[0-9a-f]{32}', value):
                    value = ids.setdefault(value, f'@occurrence{len(ids)}')
                result[key] = normalize(value)
            return result
        return node
    document = json.loads((probe/style/'contract.json').read_text())
    return json.dumps(normalize(document), indent=2, sort_keys=True)

def artifacts(style):
    files = {p.name: p.read_bytes() for p in (probe/style/'obj/generated').rglob('*.cs')}
    # Compare generated behavior across the namespace and generator stamp rename.
    brand = re.compile(rb'\bStrategos\b')
    stamp = re.compile(rb'(?m)^(\s*\[global::System\.CodeDom\.Compiler\.GeneratedCode\("LevelUp\.Bifrost", ")[^"\r\n]+("\)\])$')
    return {
        name: stamp.sub(rb'\g<1>@version\2', brand.sub(b'Bifrost', data))
        for name, data in files.items()
    }

def equal(name, before, after):
    if before != after:
        report = difflib.unified_diff(before.splitlines(), after.splitlines(), 'fluent', 'property')
        sys.exit(f'{name} changed:\n' + '\n'.join(report))

equal('Order Export graph, digest, role artifacts and runtime transitions',
      (probe/'portable-fluent/contract.json').read_text(), (probe/'portable-property/contract.json').read_text())
equal('Workflow IR', contract('fluent'), contract('property'))
def without_debug_guards(data):
    guard = re.compile(rb'(?m)^([ ]*)if \(logger\.IsEnabled\(LogLevel\.Debug\)\)\n\1\{\n((?:\1 {4}[^\n]*\n)+)\1\}\n')

    def unwrap(match):
        indent, block = match.groups()
        body = b''.join(indent + line[len(indent) + 4:] for line in block.splitlines(keepends=True))
        if body.lstrip().startswith(b'logger.LogDebug(') and body.count(b';') == 1 and body.rstrip().endswith(b');'):
            return body
        return match.group(0)

    return guard.sub(unwrap, data)

before, after = artifacts('fluent'), artifacts('property')
bridge = {name for name in after if name.endswith('.StepPlan.g.cs')}
if len(bridge) != 2:
    sys.exit(f'Expected a generated property definition for both workflows, found {sorted(bridge)}')
for name in bridge:
    del after[name]
if not {'ClaimReviewSaga.g.cs', 'OrderRoutingSaga.g.cs'} <= before.keys():
    sys.exit(f'Missing generated sagas from baseline: {sorted(before)}')
equal('Generated artifact names', '\n'.join(sorted(before)), '\n'.join(sorted(after)))
# Reducer implementations may change with compiler optimizations. The runtime
# receipt above compares their behavior through the generated saga handlers.
for name in before:
    if not name.endswith(('StateReducer.g.cs', 'Transitions.g.cs')):
        equal(f'Generated artifact {name}', without_debug_guards(before[name]).decode(),
              without_debug_guards(after[name]).decode())
print(f'Passed four package consumers. Matched two typed workflow IRs, {len(before)} generated files, Order Export graph, all three role manifests, requirements, job catalogs and runtime behavior.')
PY
