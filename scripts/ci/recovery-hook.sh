#!/usr/bin/env bash
set -euo pipefail
image=${1:?Pass the local PostgreSQL 16 glibc image}
engine=${CONTAINER_ENGINE:-docker}
run=$(mktemp -d)
trap 'rm -rf -- "$run"' EXIT
version="3.0.0-r3.g$(git rev-parse --short=12 HEAD)"
feed=${2:-"$run/feed"}
if [[ $# -lt 2 ]]; then
    for project in eng/Bifrost.Recovery src/Bifrost.Schema src/Bifrost.Schema.Tool; do
        dotnet pack "$project" -c Release -p:MinVerVersionOverride="$version" -o "$feed"
    done
fi
git rev-parse HEAD
for package in LevelUp.Bifrost.Recovery.Tool LevelUp.Bifrost.Schema LevelUp.Bifrost.Schema.Tool; do
    sha256sum "$feed/$package.$version.nupkg"
done
for tool in LevelUp.Bifrost.Recovery.Tool LevelUp.Bifrost.Schema.Tool; do
    NUGET_PACKAGES="$run/packages" dotnet tool install "$tool" --version "$version" --source "$feed" --tool-path "$run/tool"
done
dotnet build tests/Bifrost.Recovery.Rehearsal -c Release -o "$run/rehearsal"
dotnet build tests/Bifrost.Durable.Tests -m:1 -c Release
cp -a tests/Bifrost.Durable.Tests/bin/Release/net10.0 "$run/inventory"
# Copy just the .NET host/runtime. Avoid exposing a home directory or an SDK to the container.
runtime=$(dirname "$(readlink -f "$(command -v dotnet)")")
mkdir -p "$run/runtime/shared"
cp -a "$runtime/dotnet" "$runtime/host" "$run/runtime/"
mkdir -p "$run/runtime/shared/Microsoft.NETCore.App"
framework=$(dotnet --list-runtimes | awk '$1 == "Microsoft.NETCore.App" && $2 ~ /^10\./ {print $2}' | sort -V | tail -1)
cp -a "$runtime/shared/Microsoft.NETCore.App/$framework" "$run/runtime/shared/Microsoft.NETCore.App/"
aspnet=$(dotnet --list-runtimes | awk '$1 == "Microsoft.AspNetCore.App" && $2 ~ /^10\./ {print $2}' | sort -V | tail -1)
mkdir -p "$run/runtime/shared/Microsoft.AspNetCore.App"
cp -a "$runtime/shared/Microsoft.AspNetCore.App/$aspnet" "$run/runtime/shared/Microsoft.AspNetCore.App/"
chmod -R a+rX "$run/inventory" "$run/tool" "$run/rehearsal" "$run/runtime"
"$engine" run --pull=never --rm --network=none --user postgres \
  -v "$run/runtime:/opt/dotnet:ro,Z" -v "$run/tool:/opt/bifrost:ro,Z" \
  -v "$run/inventory:/opt/inventory:ro,Z" -v "$run/rehearsal:/opt/rehearsal:ro,Z" -e DOTNET_ROOT=/opt/dotnet \
  -e BIFROST_DISPOSABLE_FIXTURE=1 --entrypoint /opt/dotnet/dotnet "$image" /opt/rehearsal/Bifrost.Recovery.Rehearsal.dll
