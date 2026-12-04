#!/usr/bin/env bash
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
export BIFROST_PRIMITIVE_FEED
BIFROST_PRIMITIVE_FEED=$(realpath -- "${1:?Pass the candidate archive directory}")
export BIFROST_PRIMITIVE_DEPENDENCIES=${BIFROST_NUGET_SOURCE:-https://api.nuget.org/v3/index.json}
shopt -s nullglob
product=("$BIFROST_PRIMITIVE_FEED"/LevelUp.Bifrost.[0-9]*.nupkg)
if ((${#product[@]} != 1)); then
    echo 'Expected one root package.' >&2
    exit 1
fi

name=${product[0]##*/}
version=${name#LevelUp.Bifrost.}
version=${version%.nupkg}
hosting=$(sed -n 's/.*Include="Microsoft.Extensions.Hosting" Version="\([^"]*\)".*/\1/p' "$repo/Directory.Packages.props")
probe=$(mktemp -d)
trap 'rm -rf -- "$probe"' EXIT
cp "$repo/tests/bifrost-one-job-smoke/Program.cs" "$probe"
cp "$repo/tests/bifrost-one-job-smoke/Consumer.csproj.in" "$probe/Consumer.csproj"
cp "$repo/tests/bifrost-primitive-roles/NuGet.Config" "$probe"
cd "$probe"
props=(-p:BifrostPackageVersion="$version" -p:HostingPackageVersion="$hosting")
dotnet restore Consumer.csproj --configfile NuGet.Config --packages "$probe/packages" "${props[@]}"
for package in "$probe"/packages/levelup.*/*/*.nupkg; do
    archive=$(find "$BIFROST_PRIMITIVE_FEED" -maxdepth 1 -iname "${package##*/}" -print -quit)
    cmp -- "$archive" "$package"
done
dotnet build --no-restore -m:1 -c Release "${props[@]}"
dotnet bin/Release/net10.0/Consumer.dll
