#!/usr/bin/env bash
set -euo pipefail
feed=$(realpath "${1:?Pass the local NuGet feed directory}")
out=$(mktemp -d)
cp "$(dirname "$0")/Program.cs" "$out/"
cd "$out"
archives=("$feed"/LevelUp.Bifrost.Client.*.nupkg)
[[ ${#archives[@]} == 1 && -f ${archives[0]} ]] || { echo 'Use a feed with one client version.' >&2; exit 1; }
file=$(basename "${archives[0]}" .nupkg)
version=${file#LevelUp.Bifrost.Client.}
cat > capacity.csproj <<XML
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <OutputType>Exe</OutputType>
    <TargetFramework>net10.0</TargetFramework>
    <ImplicitUsings>enable</ImplicitUsings>
  </PropertyGroup>
  <ItemGroup>
    <PackageReference Include="LevelUp.Bifrost.Client" Version="[$version]" />
  </ItemGroup>
</Project>
XML
dotnet restore --source "$feed" --source https://api.nuget.org/v3/index.json --packages "$out/packages" >&2
dotnet build -c Release --no-restore >&2
echo "$out/bin/Release/net10.0/capacity.dll"
