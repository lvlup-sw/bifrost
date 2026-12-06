#!/usr/bin/env bash
# Each sample test project builds its referenced application before running.
source "$(dirname "$0")/lib.sh"

shopt -s nullglob
projects=(samples/*.Tests/*.csproj)
(( ${#projects[@]} > 0 )) || die 'No sample test projects found'

for project in "${projects[@]}"; do
  echo "--- Building and testing $project"
  dotnet run --project "$project" --configuration Release
done

echo "--- Comparing the seven fixed catalogs with their pre-migration graph and role artifacts"
dotnet run --project tests/Bifrost.SampleCatalogs.Tests --configuration Release

for project in samples/OrderExport/OrderExport.csproj samples/Bifrost.PrAssurance/Strategos.PrAssurance.csproj; do
  echo "--- Checking service definitions in $project"
  dotnet run --project "$project" --configuration Release -- --check-definition
done

echo "--- Running the scoped EF Core sample"
dotnet run --project samples/Bifrost.EntityFrameworkCore --configuration Release

echo "--- Running the keyed Agent Framework sample"
dotnet run --project samples/Bifrost.AgentFramework --configuration Release

echo "--- Running the typed multi-model router sample"
dotnet run --project samples/MultiModelRouter --configuration Release

echo "--- Running approved and rejected typed content pipelines"
dotnet run --project samples/ContentPipeline --configuration Release
dotnet run --project samples/ContentPipeline --configuration Release -- --reject

echo "--- Running the typed AgenticCoder sample"
dotnet run --project samples/AgenticCoder --configuration Release

echo "--- Running automatic and explicit relaxed stripe sizing"
dotnet run --project samples/Bifrost.RelaxedDispatch --configuration Release
dotnet run --project samples/Bifrost.RelaxedDispatch --configuration Release -- 16

echo "--- Verifying local durable work replay through Wolverine"
dotnet build samples/Bifrost.ManagedWork --configuration Release
dotnet samples/Bifrost.ManagedWork/bin/Release/net10.0/Strategos.ManagedWork.dll verify-replay --runtime wolverine
