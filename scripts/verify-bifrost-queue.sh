#!/usr/bin/env bash
set -euo pipefail

archives=$(realpath -- "${1:?Pass the candidate archive directory}")
shopt -s nullglob
packages=("$archives"/LevelUp.Bifrost.Contracts.*.nupkg)
if (( ${#packages[@]} != 1 )); then
  echo 'Expected exactly one Bifrost.Contracts archive.' >&2
  exit 1
fi

filename=${packages[0]##*/}
version=${filename#LevelUp.Bifrost.Contracts.}
version=${version%.nupkg}
probe=$(mktemp -d)
trap 'rm -rf -- "$probe"' EXIT
tests=$(realpath -- "$(dirname "$0")/../tests")
cp "$tests"/bifrost-queue-smoke/*.cs "$tests"/bifrost-queue-smoke/*.csproj "$probe/"
cp "$tests/bifrost-primitive-roles/NuGet.Config" "$probe/"
export BIFROST_PRIMITIVE_FEED="$archives"
export BIFROST_PRIMITIVE_DEPENDENCIES="${BIFROST_NUGET_SOURCE:-https://api.nuget.org/v3/index.json}"
cd "$probe"
rid=${BIFROST_NATIVE_RID:-linux-x64}
dotnet restore QueueConsumer.csproj --runtime "$rid" --packages "$probe/packages" \
  -p:ContractsPackageVersion="$version" --configfile NuGet.Config
cmp -- "${packages[0]}" "$probe/packages/levelup.bifrost.contracts/${version,,}/${filename,,}"
dotnet publish QueueConsumer.csproj --no-restore -c Release -r "$rid" \
  -p:ContractsPackageVersion="$version" -o "$probe/native"
"$probe/native/QueueConsumer"
