#!/usr/bin/env bash
# Verify an already compiled program against a candidate core DLL without recompiling it.
set -euo pipefail
baseline=$(realpath "${1:?Supply the baseline LevelUp.Bifrost nupkg.}")
candidate=$(realpath "${2:?Supply the candidate LevelUp.Bifrost nupkg.}")
external=${3:-https://api.nuget.org/v3/index.json}
repo=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

version=$(python3 - "$baseline" "$candidate" <<'PY'
import sys
import xml.etree.ElementTree as ET
from zipfile import ZipFile

for index, path in enumerate(sys.argv[1:]):
    with ZipFile(path) as package:
        root = ET.fromstring(package.read(next(p for p in package.namelist() if p.endswith('.nuspec'))))
        if root.findtext('.//{*}id') != 'LevelUp.Bifrost':
            sys.exit(f'Expected LevelUp.Bifrost core package in {path}')
        if index == 0:
            print(root.findtext('.//{*}version'))
PY
)
cp "$repo/tests/package-consumers/fluent-binary/"* "$work/"
export NUGET_PACKAGES="$work/cache"
dotnet restore "$work/Consumer.csproj" -p:BaselineVersion="$version" --source "$(dirname "$baseline")" --source "$external"
dotnet build "$work/Consumer.csproj" --no-restore -p:BaselineVersion="$version" -c Release
out="$work/bin/Release/net10.0"
asset=lib/net10.0/Strategos.dll
unzip -p "$baseline" "$asset" | cmp - "$out/Strategos.dll"
dotnet "$out/Consumer.dll" > "$work/baseline.txt"
unzip -p "$candidate" "$asset" > "$out/Strategos.dll"
dotnet "$out/Consumer.dll" > "$work/candidate.txt"
diff -u "$work/baseline.txt" "$work/candidate.txt"
echo "Passed: unchanged consumer binary executed both fluent factories against both core assemblies."
