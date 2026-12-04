#!/usr/bin/env bash
set -euo pipefail
: "${STRATEGOS_ALLOCATION_TEST_CONN:?Set a disposable PostgreSQL connection}"
feed=$(realpath -- "${1:?Pass the candidate local feed}")
version=${2:?Pass the candidate package version}
root=$(git rev-parse --show-toplevel)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
cp "$root/tests/installed-durable-worker/Consumer.csproj.in" "$scratch/Consumer.csproj"
cp "$root"/tests/installed-durable-worker/*.cs "$scratch/"
export BIFROST_WORKER_FEED="$feed"
export BIFROST_WORKER_DEPENDENCIES="${STRATEGOS_ROLE_DEPENDENCY_SOURCE:-https://api.nuget.org/v3/index.json}"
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
dotnet restore "$scratch/Consumer.csproj" --configfile "$scratch/NuGet.Config" --packages "$scratch/packages" -p:CandidateVersion="$version"
dotnet run --project "$scratch/Consumer.csproj" -c Release --no-restore -p:CandidateVersion="$version"
