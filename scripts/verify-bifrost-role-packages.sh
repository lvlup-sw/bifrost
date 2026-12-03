#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo 'Usage: scripts/verify-bifrost-role-packages.sh ARCHIVE_DIRECTORY' >&2
  exit 2
fi

archives=$(realpath -- "$1")
runtime_probe=$(realpath -- "$(dirname "$0")/../tests/bifrost-native-smoke/Program.cs")
client_probe=$(realpath -- "$(dirname "$0")/../tests/bifrost-client-smoke/Program.cs")
dependency_versions=$(realpath -- "$(dirname "$0")/../Directory.Packages.props")
probe=$(mktemp -d)
trap 'rm -rf -- "$probe"' EXIT

python3 - "$archives" "$probe" "$runtime_probe" "$client_probe" "$dependency_versions" <<'PY'
import os
from pathlib import Path
import sys
import xml.etree.ElementTree as ET
from zipfile import ZipFile

archives, probe, runtime_probe, client_probe, dependency_versions = map(Path, sys.argv[1:])
container = 'Microsoft.Extensions.DependencyInjection'
container_version = ET.parse(dependency_versions).find(f".//PackageVersion[@Include='{container}']").attrib['Version']
packages = {}
for path in sorted(archives.glob('*.nupkg')):
    with ZipFile(path) as archive:
        manifest = ET.fromstring(archive.read(next(name for name in archive.namelist() if name.endswith('.nuspec'))))
        metadata = manifest.find('{*}metadata')
        package = metadata.findtext('{*}id')
        if package in packages:
            raise ValueError(f'Multiple archives for {package}')
        packages[package] = metadata.findtext('{*}version')

roles = {'Bifrost': runtime_probe.read_text(), 'Bifrost.Client': client_probe.read_text(),
         'Bifrost.Agents': '_ = typeof(Strategos.Agents.Workers.AgentAuthority);'}
for role, source in roles.items():
    folder = probe / role
    folder.mkdir()
    package = 'LevelUp.' + role
    version = packages[package]
    (folder / 'Program.cs').write_text(source)
    container_reference = f'\n    <PackageReference Include="{container}" Version="[{container_version}]" />' if role == 'Bifrost' else ''
    (folder / 'Consumer.csproj').write_text(f'''<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <TargetFramework>net10.0</TargetFramework>
    <OutputType>Exe</OutputType>
    <StrategosServiceRole>Worker</StrategosServiceRole>
    <TreatWarningsAsErrors>true</TreatWarningsAsErrors>
  </PropertyGroup>
  <ItemGroup>
    <PackageReference Include="{package}" Version="[{version}]" />{container_reference}
    <CompilerVisibleProperty Include="StrategosServiceRole" />
  </ItemGroup>
</Project>
''')

configuration = ET.Element('configuration')
sources = ET.SubElement(configuration, 'packageSources')
ET.SubElement(sources, 'clear')
ET.SubElement(sources, 'add', key='candidate', value=str(archives))
ET.SubElement(sources, 'add', key='dependency', value=os.getenv('STRATEGOS_ROLE_DEPENDENCY_SOURCE', 'https://api.nuget.org/v3/index.json'))
mapping = ET.SubElement(configuration, 'packageSourceMapping')
candidate = ET.SubElement(mapping, 'packageSource', key='candidate')
for package in packages:
    ET.SubElement(candidate, 'package', pattern=package)
dependency = ET.SubElement(mapping, 'packageSource', key='dependency')
ET.SubElement(dependency, 'package', pattern='*')
ET.ElementTree(configuration).write(probe / 'NuGet.Config', encoding='utf-8', xml_declaration=True)
PY

if [[ -n ${BIFROST_NATIVE_RID:-} ]]; then
  project="$probe/Bifrost/Consumer.csproj"
  dotnet restore "$project" --configfile "$probe/NuGet.Config" --packages "$probe/packages" \
    --runtime "$BIFROST_NATIVE_RID" -p:PublishAot=true
  dotnet publish "$project" -c Release --runtime "$BIFROST_NATIVE_RID" --no-restore \
    -p:PublishAot=true -o "$probe/native"
  "$probe/native/Consumer"
fi

for role in Bifrost Bifrost.Client Bifrost.Agents; do
  dotnet restore "$probe/$role/Consumer.csproj" --configfile "$probe/NuGet.Config" --packages "$probe/packages"
  dotnet run --project "$probe/$role/Consumer.csproj" -c Release --no-restore
done

python3 - "$archives" "$probe" <<'PY'
import hashlib
import json
from pathlib import Path
import sys

archives, probe = map(Path, sys.argv[1:])
for role in ('Bifrost', 'Bifrost.Client', 'Bifrost.Agents'):
    assets = json.loads((probe / role / 'obj/project.assets.json').read_text())
    closure = set()
    for identity, library in assets['libraries'].items():
        package, version = identity.split('/', 1)
        closure.add(package)
        source = archives / (package + '.' + version + '.nupkg')
        if source.is_file():
            restored = probe / 'packages' / library['path'] / source.name.lower()
            if hashlib.sha256(source.read_bytes()).digest() != hashlib.sha256(restored.read_bytes()).digest():
                raise ValueError(f'{role} restored different bytes for {identity}')
    if role == 'Bifrost.Client' and closure != {'LevelUp.Bifrost.Client', 'LevelUp.Bifrost.Contracts'}:
        raise ValueError(f'{role} has unexpected dependencies: {sorted(closure)}')
    forbidden = ('Npgsql', 'Marten', 'Wolverine', 'Quartz', 'LevelUp.Bifrost.Durable', 'LevelUp.Strategos.Ontology',
                 'LevelUp.Bifrost.Knowledge', 'LevelUp.Bifrost.Mcp', 'ModelContextProtocol')
    if any(package.startswith(forbidden) for package in closure):
        raise ValueError(f'{role} restores an unrelated role: {sorted(closure)}')
    print(f'{role}: {len(closure)} verified package identities')
PY
