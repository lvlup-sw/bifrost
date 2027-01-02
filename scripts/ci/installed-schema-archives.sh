#!/usr/bin/env bash
# Run the original archive and handover callers from fresh NuGet consumer projects.
set -euo pipefail
: "${BIFROST_ALLOCATION_TEST_CONN:?Set a disposable PostgreSQL test connection}"
feed=$(realpath -- "${1:?Pass the directory of the candidate archives}")
version=${2:?Pass the exact candidate package version}
root=$(git rev-parse --show-toplevel)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
cp "$root/Directory.Packages.props" "$scratch/"
for role in Quartz Durable; do
    name="Bifrost.$role.Tests"
    mkdir "$scratch/$name"
    cp "$root/tests/installed-schema/Archive.csproj.in" "$scratch/$name/$name.csproj"
    cp "$root"/tests/Shared/AsyncResourceStack{,.Postgres}.cs "$scratch/$name/"
done
quartz="$scratch/Bifrost.Quartz.Tests"
durable="$scratch/Bifrost.Durable.Tests"
dotnet msbuild "$root/eng/packaging/StagePostgresConsumer.targets" -nologo \
    -p:ConsumerDirectory="$quartz" -p:IsTestProject=true -p:BifrostUseCoreBuffers=true
cp "$root/tests/Shared/DeterministicLatch.cs" "$quartz/"
cp "$root"/tests/Bifrost.Quartz.Tests/*.cs "$quartz/"
cp -r "$root/tests/Bifrost.Quartz.Tests/Fixtures" "$quartz/"
cp "$root/tests/Shared/AsyncResourceStack.WebApp.cs" "$durable/"
cp "$root"/tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.Archive{,Support,Native}.cs "$durable/"
cp "$root/tests/Bifrost.Durable.Tests/Fixtures/ArchivedPortableJournal.sql" "$quartz/Fixtures/BifrostInboxRetention.sql" "$durable/"
# Use fixed source names in the config and pass source locations as environment substitutions.
export BIFROST_ARCHIVE_FEED="$feed"
export BIFROST_ARCHIVE_DEPENDENCIES="${BIFROST_ROLE_DEPENDENCY_SOURCE:-https://api.nuget.org/v3/index.json}"
cp "$root/tests/installed-schema/NuGet.Config.in" "$scratch/NuGet.Config"
probe_packages="${BIFROST_PROBE_PACKAGES_DIR:+$BIFROST_PROBE_PACKAGES_DIR/installed-schema-archives}"
probe_packages="${probe_packages:-$scratch/packages}"
mkdir -p "$probe_packages"
for project in "$quartz"/*.csproj "$durable"/*.csproj; do
    dotnet restore "$project" --configfile "$scratch/NuGet.Config" --packages "$probe_packages" -p:CandidateVersion="$version"
    dotnet build "$project" -c Release --no-restore -p:CandidateVersion="$version"
done
for test in 'PortableSnapshot*' 'PortableTransfer*' 'PortableScheduleDeliveryPages*' 'PortableHandover*'; do
    dotnet "$quartz/bin/Release/net10.0/Bifrost.Quartz.Tests.dll" --treenode-filter "/*/*/QuartzWakeTests/$test"
done
dotnet "$durable/bin/Release/net10.0/Bifrost.Durable.Tests.dll" --treenode-filter '/*/*/WorkflowCoordinatorTests/ArchivedJournalReadsOriginalRevisionsAndSeparatelyGrantedAudit'
