#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 || ( $# -eq 2 && $2 != --pilots ) ]]; then
  echo 'Usage: scripts/verify-bifrost-role-packages.sh ARCHIVE_DIRECTORY [--pilots]' >&2
  exit 2
fi

archives=$(realpath -- "$1")
pilot_commit=
if [[ ${2:-} == --pilots ]]; then
  : "${BIFROST_PACKAGED_ORDER_EXPORT_CONN:?Set a disposable Order Export database}"
  : "${BIFROST_PACKAGED_PR_ASSURANCE_CONN:?Set a disposable PR Assurance database}"
  repository=$(git -C "$(dirname "$0")/.." rev-parse --show-toplevel)
  pilot_commit=$(git -C "$repository" rev-parse HEAD)
fi
runtime_probe=$(realpath -- "$(dirname "$0")/../tests/bifrost-native-smoke/Program.cs")
client_probe=$(realpath -- "$(dirname "$0")/../tests/bifrost-client-smoke/Program.cs")
admission_probe=$(realpath -- "$(dirname "$0")/../tests/bifrost-durable-admission-smoke/Program.cs")
dependency_versions=$(realpath -- "$(dirname "$0")/../Directory.Packages.props")
probe=$(mktemp -d)
trap 'rm -rf -- "$probe"' EXIT

if [[ -n $pilot_commit ]]; then
  git -C "$repository" archive "$pilot_commit" samples/OrderExport samples/Strategos.PrAssurance | tar -x -C "$probe"
fi

python3 - "$archives" "$probe" "$runtime_probe" "$client_probe" "$admission_probe" "$dependency_versions" "$pilot_commit" <<'PY'
import os
from pathlib import Path
import sys
import xml.etree.ElementTree as ET
from zipfile import ZipFile

archives, probe, runtime_probe, client_probe, admission_probe, dependency_versions = map(Path, sys.argv[1:7])
pilot_commit = sys.argv[7]
dependency_tree = ET.parse(dependency_versions)
container = 'Microsoft.Extensions.DependencyInjection'
container_version = dependency_tree.find(f".//PackageVersion[@Include='{container}']").attrib['Version']
packages = {}
commits = {}
for path in sorted(archives.glob('*.nupkg')):
    with ZipFile(path) as archive:
        manifest = ET.fromstring(archive.read(next(name for name in archive.namelist() if name.endswith('.nuspec'))))
        metadata = manifest.find('{*}metadata')
        package = metadata.findtext('{*}id')
        if package in packages:
            raise ValueError(f'Multiple archives for {package}')
        packages[package] = metadata.findtext('{*}version')
        repository = metadata.find('{*}repository')
        if repository is not None:
            commits[package] = repository.get('commit')

roles = {'Bifrost': runtime_probe.read_text(), 'Bifrost.Client': client_probe.read_text(), 'Bifrost.Durable': admission_probe.read_text(),
         'Bifrost.Agents': '_ = typeof(Strategos.Agents.Workers.AgentAuthority);'}
for role, source in roles.items():
    folder = probe / role
    folder.mkdir()
    package = 'LevelUp.' + role
    version = packages[package]
    (folder / 'Program.cs').write_text(source)
    container_reference = f'\n    <PackageReference Include="{container}" Version="[{container_version}]" />' if role in ('Bifrost', 'Bifrost.Durable') else ''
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

if pilot_commit:
    pilot_packages = ('LevelUp.Bifrost', 'LevelUp.Bifrost.Durable', 'LevelUp.Bifrost.Contracts', 'LevelUp.Strategos.Generators')
    for package in pilot_packages:
        if commits.get(package) != pilot_commit:
            raise ValueError(f'{package} does not declare the source commit of the installed pilots')

    hosting = 'Microsoft.Extensions.Hosting'
    hosting_version = dependency_tree.find(f".//PackageVersion[@Include='{hosting}']").attrib['Version']
    for pilot in ('OrderExport', 'Strategos.PrAssurance'):
        project_path = probe / 'samples' / pilot / f'{pilot}.csproj'
        project = ET.parse(project_path)
        properties = ET.SubElement(project.getroot(), 'PropertyGroup')
        for key, value in (('TargetFramework', 'net10.0'), ('ImplicitUsings', 'enable'), ('Nullable', 'enable'),
                           ('TreatWarningsAsErrors', 'true')):
            ET.SubElement(properties, key).text = value
        for items in project.findall('./ItemGroup'):
            for reference in items.findall('ProjectReference'):
                items.remove(reference)
            for reference in items.findall('PackageReference'):
                if reference.get('Include') == hosting:
                    reference.set('Version', f'[{hosting_version}]')
        references = ET.SubElement(project.getroot(), 'ItemGroup')
        for package in ('LevelUp.Bifrost', 'LevelUp.Bifrost.Durable'):
            ET.SubElement(references, 'PackageReference', Include=package, Version=f'[{packages[package]}]')
        project.write(project_path, encoding='utf-8', xml_declaration=True)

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

for role in Bifrost Bifrost.Client Bifrost.Durable Bifrost.Agents; do
  dotnet restore "$probe/$role/Consumer.csproj" --configfile "$probe/NuGet.Config" --packages "$probe/packages"
  dotnet run --project "$probe/$role/Consumer.csproj" -c Release --no-restore
done

if [[ -n $pilot_commit ]]; then
  for pilot in OrderExport Strategos.PrAssurance; do
    project="$probe/samples/$pilot/$pilot.csproj"
    dotnet restore "$project" --configfile "$probe/NuGet.Config" --packages "$probe/packages"
  done
fi

python3 - "$archives" "$probe" "$pilot_commit" <<'PY'
import hashlib
import json
from pathlib import Path
import sys

archives, probe = map(Path, sys.argv[1:3])
roles = {role: probe / role for role in ('Bifrost', 'Bifrost.Client', 'Bifrost.Durable', 'Bifrost.Agents')}
pilots = ('OrderExport', 'Strategos.PrAssurance') if sys.argv[3] else ()
roles.update((pilot, probe / 'samples' / pilot) for pilot in pilots)
for role, path in roles.items():
    assets = json.loads((path / 'obj/project.assets.json').read_text())
    closure = set()
    for identity, library in assets['libraries'].items():
        package, version = identity.split('/', 1)
        if library['type'] != 'package':
            raise ValueError(f'{role} depends on an unpackaged project: {identity}')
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
    if role in pilots:
        required = {'LevelUp.Bifrost', 'LevelUp.Bifrost.Durable', 'LevelUp.Bifrost.Contracts', 'LevelUp.Strategos.Generators'}
        if not required <= closure:
            raise ValueError(f'{role} omitted required packaged roles: {sorted(required - closure)}')
    elif role == 'Bifrost.Durable':
        if 'LevelUp.Bifrost.AspNetCore' in closure or any('Microsoft.AspNetCore.App' in target.get('frameworkReferences', [])
                for graph in assets['targets'].values() for target in graph.values()):
            raise ValueError('Worker-only durable admission requires the ASP.NET Core role or framework')
    elif any(package.startswith(forbidden) for package in closure):
        raise ValueError(f'{role} restores an unrelated role: {sorted(closure)}')
    print(f'{role}: {len(closure)} verified package identities')
PY

if [[ -n $pilot_commit ]]; then
  STRATEGOS_SAMPLE_POSTGRES="$BIFROST_PACKAGED_ORDER_EXPORT_CONN" \
    dotnet run --project "$probe/samples/OrderExport/OrderExport.csproj" -c Release --no-restore -- --verify
  STRATEGOS_ALLOCATION_TEST_CONN="$BIFROST_PACKAGED_PR_ASSURANCE_CONN" \
    dotnet run --project "$probe/samples/Strategos.PrAssurance/Strategos.PrAssurance.csproj" -c Release --no-restore -- --verify
fi
