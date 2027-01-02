#!/usr/bin/env bash
set -euo pipefail

archives=$(realpath -- "${1:?Pass the assembled archive directory}")
: "${BIFROST_ALLOCATION_TEST_CONN:?Set a disposable workload connection}"
: "${BIFROST_RECOVERY_CONTROL_TEST_CONN:?Set an independent disposable control connection}"
root=$(realpath -- "$(dirname "$0")/..")
shopt -s nullglob
roles=("$archives"/LevelUp.Bifrost.Testing.*.nupkg)
if (( ${#roles[@]} != 1 )); then
  echo 'Expected exactly one Testing archive.' >&2
  exit 1
fi

file=${roles[0]##*/}
version=${file#LevelUp.Bifrost.Testing.}
version=${version%.nupkg}
probe=$(mktemp -d)
trap 'rm -rf -- "$probe"' EXIT
mkdir "$probe/consumer"
cp "$root"/tests/bifrost-primitive-roles/{Consumer.csproj,NuGet.Config} "$probe/consumer/"
export BIFROST_PRIMITIVE_FEED="$archives"
export BIFROST_PRIMITIVE_DEPENDENCIES="${BIFROST_NUGET_SOURCE:-https://api.nuget.org/v3/index.json}"
cp "$root/Directory.Packages.props" "$probe/consumer/"
cp "$root/tests/Bifrost.Services.Tests/LocalSchedulerHarnessTests.cs" "$root/tests/Shared/TestTiming.cs" "$probe/consumer/"
dotnet msbuild "$root/eng/packaging/StagePostgresConsumer.targets" -nologo \
  -p:ConsumerDirectory="$probe/consumer" -p:IsTestProject=true
cp "$root"/tests/Shared/{AsyncResourceStack,AsyncResourceStack.Postgres,DeterministicLatch}.cs "$root/eng/Bifrost.Analyzers/Markers/TestConventionMarkers.cs" "$probe/consumer/"
cp "$root"/tests/Bifrost.Quartz.Tests/*.cs "$probe/consumer/"
cp -r "$root/tests/Bifrost.Quartz.Tests/Fixtures" "$probe/consumer/"
cd "$probe/consumer"
probe_packages="${BIFROST_PROBE_PACKAGES_DIR:+$BIFROST_PROBE_PACKAGES_DIR/primitive-roles}"
probe_packages="${probe_packages:-$probe/packages}"
mkdir -p "$probe_packages"
dotnet restore --packages "$probe_packages" -p:PrimitiveVersion="$version" \
  --configfile NuGet.Config

# Fixed-version contracts can also reside in another package feed. Compare the
# restored bytes for each transitive product archive with the candidate feed.
for role in LevelUp.Bifrost.Testing LevelUp.Bifrost.Quartz LevelUp.Bifrost.Durable \
            LevelUp.Bifrost.Contracts LevelUp.Bifrost; do
  restored=("$probe_packages/${role,,}"/*/*.nupkg)
  if (( ${#restored[@]} != 1 )); then
    echo "Expected one installed package for $role." >&2
    exit 1
  fi
  restoredfile=${restored[0]##*/}
  cmp -- "${restored[0]}" "$archives/$role${restoredfile#"${role,,}"}"
done

dotnet build Consumer.csproj --no-restore -c Release -p:PrimitiveVersion="$version"
dotnet bin/Release/net10.0/Consumer.dll --maximum-parallel-tests 1
