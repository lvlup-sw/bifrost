#!/usr/bin/env bash
# Verifies byte-for-byte portable graph, role manifest, and runtime transition parity
# between canonical Workflow<TState> and Routes.WorkflowDefinition<TState> in isolated
# external PackageReference consumers against packed LevelUp.Bifrost artifacts.
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
packages=$(realpath "${1:?Usage: verify-step-plan-consumer.sh packed-feed [external-package-source]}")
external=${2:-https://api.nuget.org/v3/index.json}
probe=$(mktemp -d)
trap 'rm -rf "$probe"' EXIT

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

# Consumer 1: Routes.WorkflowDefinition<TState> with explicit join merge
mkdir -p "$probe/routes"
cp -R "$repo/tests/package-consumers/portable-migration/." "$probe/routes/"
python3 - "$repo/tests/Bifrost.Generators.Tests/Services/RouteFixtures/OrderExportRoutes.cs.txt" "$probe/routes/Orders.cs" <<'PY'
from pathlib import Path
import sys

src = Path(sys.argv[1]).read_text()
src = src.replace(
    "public Join MetadataReady { get; } = new();",
    "public Join<ExportState> MetadataReady { get; } = new() { Merge = ExportFlow.MergeMetadata };",
)
src = src.replace(
    "internal static class ExportFlow\n{",
    'internal static class ExportFlow\n{\n    [Binding("orders.export.merge-metadata")]\n'
    '    public static ExportState MergeMetadata(ExportState state, System.Collections.Immutable.ImmutableArray<Bifrost.Services.JoinedWorkflowArm<ExportState>> arms) => state;\n',
)
Path(sys.argv[2]).write_text(src)
PY

# Consumer 2: Canonical promoted Workflow<TState>
mkdir -p "$probe/canonical"
cp -R "$repo/tests/package-consumers/portable-migration/." "$probe/canonical/"
cp "$repo/tests/Bifrost.Generators.Tests/Services/RouteFixtures/OrderExportCanonical.cs.txt" "$probe/canonical/Orders.cs"

for style in routes canonical; do
  export NUGET_PACKAGES="$probe/packages-$style"
  config="$probe/$style/NuGet.Config"
  version=$(write_config "$packages" "$config")
  dotnet restore "$probe/$style/Consumer.csproj" --configfile "$config" "-p:BifrostProbeVersion=$version"
  # The fixtures keep their pinned digest, so their dispatches have no review reducer. BF113 stays a warning, as in the generator tests.
  dotnet build "$probe/$style/Consumer.csproj" --no-restore -warnaserror -warnNotAsError:BF113 -c Release "-p:BifrostProbeVersion=$version"
  dotnet "$probe/$style/bin/Release/net10.0/Consumer.dll" > "$probe/$style/contract.json"
done

python3 - "$probe" <<'PY'
import difflib
from pathlib import Path
import sys

probe = Path(sys.argv[1])
routes = (probe / 'routes' / 'contract.json').read_text()
canonical = (probe / 'canonical' / 'contract.json').read_text()
if routes != canonical:
    diff = difflib.unified_diff(routes.splitlines(), canonical.splitlines(), 'routes', 'canonical')
    sys.exit('Order Export graph, digest, role artifacts or runtime transitions differed:\n' + '\n'.join(diff))

print('Passed packed consumer parity check: canonical Workflow<TState> and Routes.WorkflowDefinition<TState> matched byte-for-byte across portable JSON, digest, role manifests, requirements, job catalogs, and runtime behavior.')
PY
