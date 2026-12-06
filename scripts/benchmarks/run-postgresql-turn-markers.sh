#!/usr/bin/env bash
# Run the v18 and prototype allocators against different fresh, disposable databases.
set -euo pipefail

: "${BIFROST_PG_V18_CONNECTION:?Supply the connection string for a fresh v18 database}"
: "${BIFROST_PG_V19_CONNECTION:?Supply the connection string for a separate fresh v19 database}"
[[ "$BIFROST_PG_V18_CONNECTION" != "$BIFROST_PG_V19_CONNECTION" ]] || { echo "Use separate databases." >&2; exit 2; }
output=${1:?Pass a new results directory}
mkdir "$output"
output=$(cd "$output" && pwd)
root=$(git rev-parse --show-toplevel)
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
dotnet=${DOTNET:-dotnet}
export DOTNET_PROCESSOR_COUNT=16
baseline=545e24ff520c93f2be26e117e692fa2d386b654b
candidate=c874871721bf1a79b19c43f6390357d6aee9f651
project=tests/Bifrost.Durable.Tests

for variant in control marker; do
    revision=$baseline
    [[ $variant != marker ]] || revision=$candidate
    git clone --quiet --no-checkout --shared "$root" "$scratch/$variant"
    git -C "$scratch/$variant" checkout --quiet --detach "$revision"
    if [[ $variant == control ]]; then
        for driver in KeyedDispatchBenchmark.cs KeyedDispatchBenchmark.PostgresTurns.cs; do
            git -C "$root" show "$candidate:$project/$driver" > "$scratch/control/$project/$driver"
        done
    fi
    "$dotnet" build "$scratch/$variant/$project/Strategos.Durable.Tests.csproj" -c Release
done

for round in 0 1 2 3; do
    client_counts=(4 16)
    if (( round % 2 )); then client_counts=(16 4); fi
    for clients in "${client_counts[@]}"; do
        order=(marker control)
        if (( (round + clients / 4) % 2 )); then order=(control marker); fi
        for variant in "${order[@]}"; do
            connection=$BIFROST_PG_V18_CONNECTION
            [[ $variant != marker ]] || connection=$BIFROST_PG_V19_CONNECTION
            file="$output/$round-$clients-$variant"
            env STRATEGOS_ALLOCATION_TEST_CONN="$connection" BIFROST_PG_CLIENTS="$clients" \
                BIFROST_PG_ROUND="$round" BIFROST_PG_TURNS_CSV="$file.csv" \
                "$dotnet" "$scratch/$variant/$project/bin/Release/net10.0/Strategos.Durable.Tests.dll" \
                --treenode-filter '/*/*/KeyedDispatchBenchmark/MeasurePostgresTurnMarkers' > "$file.log" 2>&1
            [[ $(wc -l < "$file.csv") -eq 5 ]] || { echo "Incomplete benchmark in $file.csv" >&2; exit 1; }
        done
    done
done
