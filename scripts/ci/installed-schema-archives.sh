#!/usr/bin/env bash
# Run the original archive and handover callers from fresh NuGet consumer projects.
set -euo pipefail
: "${STRATEGOS_ALLOCATION_TEST_CONN:?Set a disposable PostgreSQL test connection}"
feed=$(realpath -- "${1:?Pass the directory of the candidate archives}")
version=${2:?Pass the exact candidate package version}
root=$(git rev-parse --show-toplevel)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
for role in Quartz Durable; do
    name="Strategos.$role.Tests"
    mkdir "$scratch/$name"
    cp "$root/tests/installed-schema/Archive.csproj.in" "$scratch/$name/$name.csproj"
done
quartz="$scratch/Strategos.Quartz.Tests"
durable="$scratch/Strategos.Durable.Tests"
cp "$root"/tests/Strategos.Quartz.Tests/*.cs "$quartz/"
cp -r "$root/tests/Strategos.Quartz.Tests/Fixtures" "$quartz/"
cp "$root"/tests/Strategos.Durable.Tests/WorkflowCoordinatorTests.Archive{,Support}.cs "$durable/"
cp "$root/tests/Strategos.Durable.Tests/Fixtures/ArchivedPortableJournal.sql" "$quartz/Fixtures/BifrostInboxRetention.sql" "$durable/"
# Use fixed source names in the config and pass source locations as environment substitutions.
export BIFROST_ARCHIVE_FEED="$feed"
export BIFROST_ARCHIVE_DEPENDENCIES="${STRATEGOS_ROLE_DEPENDENCY_SOURCE:-https://api.nuget.org/v3/index.json}"
cat >"$scratch/NuGet.Config" <<'XML'
<configuration>
  <packageSources>
    <clear />
    <add key="candidate" value="%BIFROST_ARCHIVE_FEED%" />
    <add key="external" value="%BIFROST_ARCHIVE_DEPENDENCIES%" />
  </packageSources>
  <packageSourceMapping>
    <packageSource key="candidate"><package pattern="LevelUp.*" /></packageSource>
    <packageSource key="external"><package pattern="*" /></packageSource>
  </packageSourceMapping>
</configuration>
XML
for project in "$quartz"/*.csproj "$durable"/*.csproj; do
    dotnet restore "$project" --configfile "$scratch/NuGet.Config" --packages "$scratch/packages" -p:CandidateVersion="$version"
    dotnet build "$project" -c Release --no-restore -p:CandidateVersion="$version"
done
for test in 'LegacyAdmissionInventory*' 'LegacyBridgeReports*' 'PortableScheduleDeliveryPages*' 'PortableHandover*'; do
    dotnet "$quartz/bin/Release/net10.0/Strategos.Quartz.Tests.dll" --treenode-filter "/*/*/QuartzWakeTests/$test"
done
dotnet "$durable/bin/Release/net10.0/Strategos.Durable.Tests.dll" --treenode-filter '/*/*/WorkflowCoordinatorTests/ArchivedJournalReadsOriginalRevisionsAndSeparatelyGrantedAudit'
