#!/usr/bin/env bash
# Run from the candidate checkout. Pass the baseline checkout, then redirect stdout to a CSV.
set -euo pipefail
base=$(realpath "${1:?Pass the baseline checkout}")
candidate=$(git rev-parse --show-toplevel)
probe="$candidate/scripts/benchmarks/WorkloadControls/Program.cs"
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
export DOTNET_PROCESSOR_COUNT=4
for variant in main candidate; do
    checkout=$candidate
    if [[ $variant == main ]]; then checkout=$base; fi
    dir="$scratch/$variant"
    mkdir "$dir"
    cp "$probe" "$dir/"
    cat >"$dir/Probe.csproj" <<'XML'
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <TargetFramework>net10.0</TargetFramework>
    <OutputType>Exe</OutputType>
    <ImplicitUsings>enable</ImplicitUsings>
    <Nullable>enable</Nullable>
  </PropertyGroup>
  <ItemGroup><ProjectReference Include="$(WorkloadCheckout)/src/Bifrost/Bifrost.csproj" /></ItemGroup>
</Project>
XML
    git -C "$checkout" rev-parse HEAD >&2
    dotnet build "$dir/Probe.csproj" -c Release -p:WorkloadCheckout="$checkout" >&2
done
printf 'variant,pass,seed,queue,items,ops_sec,p50_us,p95_us,p99_us,allocated_bytes_per_item\n'
for ((pass=1; pass<=${PASSES:-7}; pass++)); do
    if ((pass % 2)); then order=(main candidate); else order=(candidate main); fi
    for variant in "${order[@]}"; do
        taskset -c "${CPUS:-0-3}" dotnet "$scratch/$variant/bin/Release/net10.0/Probe.dll" "$variant" "$pass"
    done
done
