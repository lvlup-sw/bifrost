#!/usr/bin/env bash
# Build every sample application and sample test project once, then execute the compiled binaries.
source "$(dirname "$0")/lib.sh"

shopt -s nullglob
test_projects=(samples/*.Tests/*.csproj)
(( ${#test_projects[@]} > 0 )) || die 'No sample test projects found'

runnable_samples=(
  samples/OrderExport/OrderExport.csproj
  samples/Bifrost.PrAssurance/Bifrost.PrAssurance.csproj
  samples/Bifrost.EntityFrameworkCore/Bifrost.EntityFrameworkCore.csproj
  samples/Bifrost.AgentFramework/Bifrost.AgentFramework.csproj
  samples/MultiModelRouter/MultiModelRouter.csproj
  samples/ContentPipeline/ContentPipeline.csproj
  samples/AgenticCoder/AgenticCoder.csproj
  samples/Bifrost.RelaxedDispatch/Bifrost.RelaxedDispatch.csproj
  samples/Bifrost.ManagedWork/Bifrost.ManagedWork.csproj
  samples/Bifrost.SleepAndSignals/Bifrost.SleepAndSignals.csproj
)
all_projects=(
  "${test_projects[@]}"
  tests/Bifrost.SampleCatalogs.Tests/Bifrost.SampleCatalogs.Tests.csproj
  "${runnable_samples[@]}"
)

mkdir -p "$OUT"
samples_slnx="$OUT/samples.slnx"
{
  echo '<Solution>'
  for project in "${all_projects[@]}"; do
    printf '  <Project Path="%s/%s" />\n' "$PWD" "$project"
  done
  echo '</Solution>'
} >"$samples_slnx"

echo "--- Building sample suite"
dotnet build "$samples_slnx" --configuration Release

sample_dll() {
  local project=$1 name
  name=$(basename "${project%.csproj}")
  printf '%s/bin/Release/net10.0/%s.dll' "${project%/*}" "$name"
}

for project in "${test_projects[@]}"; do
  echo "--- Testing $project"
  dotnet "$(sample_dll "$project")"
done

echo "--- Checking sample catalog graph and role parity"
dotnet "$(sample_dll tests/Bifrost.SampleCatalogs.Tests/Bifrost.SampleCatalogs.Tests.csproj)"

for project in samples/OrderExport/OrderExport.csproj samples/Bifrost.PrAssurance/Bifrost.PrAssurance.csproj; do
  echo "--- Checking service definitions in $project"
  dotnet "$(sample_dll "$project")" --check-definition
done

echo "--- Running the scoped EF Core sample"
dotnet "$(sample_dll samples/Bifrost.EntityFrameworkCore/Bifrost.EntityFrameworkCore.csproj)"

echo "--- Running the keyed Agent Framework sample"
dotnet "$(sample_dll samples/Bifrost.AgentFramework/Bifrost.AgentFramework.csproj)"

echo "--- Running the typed multi-model router sample"
dotnet "$(sample_dll samples/MultiModelRouter/MultiModelRouter.csproj)"

echo "--- Running approved and rejected typed content pipelines"
dotnet "$(sample_dll samples/ContentPipeline/ContentPipeline.csproj)"
dotnet "$(sample_dll samples/ContentPipeline/ContentPipeline.csproj)" --reject

echo "--- Running the typed AgenticCoder sample"
dotnet "$(sample_dll samples/AgenticCoder/AgenticCoder.csproj)"

echo "--- Running durable sleep, typed signals and step memoization"
dotnet "$(sample_dll samples/Bifrost.SleepAndSignals/Bifrost.SleepAndSignals.csproj)"

echo "--- Running automatic and explicit relaxed stripe sizing"
dotnet "$(sample_dll samples/Bifrost.RelaxedDispatch/Bifrost.RelaxedDispatch.csproj)"
dotnet "$(sample_dll samples/Bifrost.RelaxedDispatch/Bifrost.RelaxedDispatch.csproj)" 16

echo "--- Verifying local durable work replay through Wolverine"
dotnet "$(sample_dll samples/Bifrost.ManagedWork/Bifrost.ManagedWork.csproj)" verify-replay --runtime wolverine
