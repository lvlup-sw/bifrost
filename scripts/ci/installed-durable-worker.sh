#!/usr/bin/env bash
set -euo pipefail
: "${BIFROST_ALLOCATION_TEST_CONN:?Set a disposable PostgreSQL connection}"
feed=$(realpath -- "${1:?Pass the candidate local feed}")
version=${2:?Pass the candidate package version}
root=$(git rev-parse --show-toplevel)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
mkdir "$scratch/app"
cp "$root/tests/installed-durable-worker/Consumer.csproj.in" "$scratch/app/Consumer.csproj"
cp "$root"/tests/installed-durable-worker/*.cs "$scratch/app/"
cp "$root"/src/Shared/Postgres/{BifrostNpgsqlDataSourceDefaults,PgIdentifier,PgParamBuilder,PgRowReader,PooledUnnestBatch,PooledUnnestColumn,PostgresTransientRetry,WorkflowConnectionScope}.cs \
  "$root"/src/Shared/Buffers/PooledLeaseToken.cs \
  "$root"/src/Bifrost.Durable/Concurrency/PoolReentrancyDetector.cs \
  "$root"/eng/Bifrost.Analyzers/Markers/ConventionMarkers.cs "$scratch/app/"
cp "$root"/tests/bifrost-one-job-smoke/{Echo,EchoRequest}.cs "$scratch/app/"
export BIFROST_WORKER_FEED="$feed"
export BIFROST_WORKER_DEPENDENCIES="${BIFROST_ROLE_DEPENDENCY_SOURCE:-https://api.nuget.org/v3/index.json}"
cat >"$scratch/NuGet.Config" <<'XML'
<configuration>
  <packageSources>
    <clear/>
    <add key="candidate" value="%BIFROST_WORKER_FEED%"/>
    <add key="external" value="%BIFROST_WORKER_DEPENDENCIES%"/>
  </packageSources>
  <packageSourceMapping>
    <packageSource key="candidate"><package pattern="LevelUp.*"/></packageSource>
    <packageSource key="external"><package pattern="*"/></packageSource>
  </packageSourceMapping>
</configuration>
XML
dotnet restore "$scratch/app/Consumer.csproj" --configfile "$scratch/NuGet.Config" --packages "$scratch/packages" -p:CandidateVersion="$version"
dotnet run --project "$scratch/app/Consumer.csproj" -c Release --no-restore -p:CandidateVersion="$version"

mkdir "$scratch/calendar"
cp "$root/tests/installed-durable-worker/CalendarOperator.csproj.in" "$scratch/calendar/CalendarOperator.csproj"
cp "$root"/tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.{ArchiveSupport,ScheduleOperator,ScheduleDiscovery}.cs "$root/tests/Shared/TestTiming.cs" "$scratch/calendar/"
cp "$root"/tests/Shared/AsyncResourceStack{,.WebApp}.cs "$scratch/calendar/"
cp "$root"/src/Shared/Postgres/BifrostNpgsqlDataSourceDefaults.cs \
  "$root"/eng/Bifrost.Analyzers/Markers/ConventionMarkers.cs "$scratch/calendar/"
dotnet restore "$scratch/calendar/CalendarOperator.csproj" --configfile "$scratch/NuGet.Config" --packages "$scratch/packages" -p:CandidateVersion="$version"
dotnet run --project "$scratch/calendar/CalendarOperator.csproj" -c Release --no-restore -p:CandidateVersion="$version"
