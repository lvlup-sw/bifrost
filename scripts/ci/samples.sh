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
