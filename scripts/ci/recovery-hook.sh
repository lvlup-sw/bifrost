#!/usr/bin/env bash
set -euo pipefail
image=${1:?Pass the local PostgreSQL 19 glibc image}
engine=${CONTAINER_ENGINE:-docker}
run=$(mktemp -d)
trap 'rm -rf -- "$run"' EXIT
version="3.0.0-r3.g$(git rev-parse --short=12 HEAD)"
feed=${2:-"$run/feed"}
feed=$(realpath -m -- "$feed")
if [[ $# -lt 2 ]]; then
    dotnet pack eng/release/pack.slnf -c Release -m:1 -p:MinVerVersionOverride="$version" -o "$feed"
fi
git rev-parse HEAD
for package in LevelUp.Bifrost.Recovery.Tool LevelUp.Bifrost.Schema LevelUp.Bifrost.Schema.Tool; do
    sha256sum "$feed/$package.$version.nupkg"
done
probe_packages="${BIFROST_PROBE_PACKAGES_DIR:-$run/packages}"
inventory_packages="${BIFROST_PROBE_PACKAGES_DIR:+$BIFROST_PROBE_PACKAGES_DIR/recovery-inventory}"
inventory_packages="${inventory_packages:-$run/inventory-packages}"
for tool in LevelUp.Bifrost.Recovery.Tool LevelUp.Bifrost.Schema.Tool; do
    NUGET_PACKAGES="$probe_packages" dotnet tool install "$tool" --framework net10.0 --version "$version" --source "$feed" --tool-path "$run/tool"
done
dotnet build tests/Bifrost.Recovery.Rehearsal -c Release -o "$run/rehearsal"
# The physical rehearsal runs one inventory fixture against the candidate packages.
mkdir "$run/probe"
cp Directory.Packages.props "$run/probe/"
dotnet msbuild eng/packaging/StagePostgresConsumer.targets -nologo -p:ConsumerDirectory="$run/probe"
cp tests/installed-schema/Archive.csproj.in "$run/probe/Recovery.InventoryProbe.csproj"
cp tests/installed-schema/NuGet.Config.in "$run/probe/NuGet.Config"
cp tests/Bifrost.Durable.Tests/RecoveryInventoryAssemblyTests.cs "$run/probe/"
export BIFROST_ARCHIVE_FEED="$feed"
export BIFROST_ARCHIVE_DEPENDENCIES="${BIFROST_ROLE_DEPENDENCY_SOURCE:-https://api.nuget.org/v3/index.json}"
dotnet restore "$run/probe/Recovery.InventoryProbe.csproj" --configfile "$run/probe/NuGet.Config" \
    --packages "$inventory_packages" -p:CandidateVersion="$version"
dotnet build "$run/probe/Recovery.InventoryProbe.csproj" -c Release --no-restore \
    -p:CandidateVersion="$version" -o "$run/inventory"
# Copy just the .NET host/runtime. Avoid exposing a home directory or an SDK to the container.
runtime=$(dirname "$(readlink -f "$(command -v dotnet)")")
mkdir -p "$run/runtime/shared"
cp -aL "$runtime/dotnet" "$runtime/host" "$run/runtime/"
mkdir -p "$run/runtime/shared/Microsoft.NETCore.App"
framework=$(dotnet --list-runtimes | awk '$1 == "Microsoft.NETCore.App" && $2 ~ /^10\./ {print $2}' | sort -V | tail -1)
cp -aL "$runtime/shared/Microsoft.NETCore.App/$framework" "$run/runtime/shared/Microsoft.NETCore.App/"
aspnet=$(dotnet --list-runtimes | awk '$1 == "Microsoft.AspNetCore.App" && $2 ~ /^10\./ {print $2}' | sort -V | tail -1)
mkdir -p "$run/runtime/shared/Microsoft.AspNetCore.App"
cp -aL "$runtime/shared/Microsoft.AspNetCore.App/$aspnet" "$run/runtime/shared/Microsoft.AspNetCore.App/"
chmod -R a+rX "$run/inventory" "$run/tool" "$run/rehearsal" "$run/runtime"
"$engine" run --pull=never --rm --network=none --user postgres \
  -v "$run/runtime:/opt/dotnet:ro,Z" -v "$run/tool:/opt/bifrost:ro,Z" \
  -v "$run/inventory:/opt/inventory:ro,Z" -v "$run/rehearsal:/opt/rehearsal:ro,Z" -e DOTNET_ROOT=/opt/dotnet \
  -e BIFROST_DISPOSABLE_FIXTURE=1 --entrypoint /opt/dotnet/dotnet "$image" /opt/rehearsal/Bifrost.Recovery.Rehearsal.dll
