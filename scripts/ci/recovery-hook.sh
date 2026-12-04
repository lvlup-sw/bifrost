#!/usr/bin/env bash
set -euo pipefail
image=${1:?Pass the local PostgreSQL 16 glibc image}
engine=${CONTAINER_ENGINE:-docker}
run=$(mktemp -d)
trap 'rm -rf -- "$run"' EXIT
version="3.0.0-r3.g$(git rev-parse --short=12 HEAD)"
dotnet pack eng/Bifrost.Recovery -c Release -p:MinVerVersionOverride="$version" -o "$run/feed"
NUGET_PACKAGES="$run/packages" dotnet tool install LevelUp.Bifrost.Recovery.Tool --version "$version" --source "$run/feed" --tool-path "$run/tool"
dotnet build tests/Bifrost.Recovery.Rehearsal -c Release -o "$run/rehearsal"
# Copy just the .NET host/runtime. Avoid exposing a home directory or an SDK to the container.
runtime=$(dirname "$(readlink -f "$(command -v dotnet)")")
mkdir -p "$run/runtime/shared"
cp -a "$runtime/dotnet" "$runtime/host" "$run/runtime/"
mkdir -p "$run/runtime/shared/Microsoft.NETCore.App"
framework=$(dotnet --list-runtimes | awk '$1 == "Microsoft.NETCore.App" && $2 ~ /^10\./ {print $2}' | sort -V | tail -1)
cp -a "$runtime/shared/Microsoft.NETCore.App/$framework" "$run/runtime/shared/Microsoft.NETCore.App/"
chmod -R a+rX "$run/tool" "$run/rehearsal" "$run/runtime"
"$engine" run --pull=never --rm --network=none --user postgres \
  -v "$run/runtime:/opt/dotnet:ro,Z" -v "$run/tool:/opt/bifrost:ro,Z" \
  -v "$run/rehearsal:/opt/rehearsal:ro,Z" -e DOTNET_ROOT=/opt/dotnet \
  --entrypoint /opt/dotnet/dotnet "$image" /opt/rehearsal/Bifrost.Recovery.Rehearsal.dll
