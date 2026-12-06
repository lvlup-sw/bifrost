#!/usr/bin/env bash
# After the original profile, compare the two unchanged product assemblies and trace
# the replacement claim path using the same native worker clock and EventPipe reader.
set -euo pipefail
evidence=$(cd "$(dirname "$0")" && pwd)
repository=$(git -C "$evidence" rev-parse --show-toplevel)
sdk=$(realpath "${1:?supply the dotnet SDK executable}")
output=$(realpath "${2:?supply the output directory from run.sh}")
reference=545e24ff520c93f2be26e117e692fa2d386b654b
candidate=513b11ab03edbafbdba2f928454252a7d9579b9f
scratch=$(mktemp -d)
export DOTNET_PROCESSOR_COUNT=16 LD_LIBRARY_PATH="$output"
flags=(-m:1 -p:NuGetAudit=false -p:UseSharedCompilation=false)
if [[ -n "${PROFILE_RESTORE_SOURCE:-}" ]]; then flags+=("-p:RestoreSources=$PROFILE_RESTORE_SOURCE"); fi
for revision in "$reference" "$candidate"; do
    git clone --quiet --local "$repository" "$scratch/$revision"
    git -C "$scratch/$revision" checkout --quiet --detach "$revision"
    if [[ $revision == "$reference" ]]; then
        git -C "$repository" show "$candidate:scripts/benchmarks/CancellationDrain/Program.cs" \
            > "$scratch/$revision/scripts/benchmarks/CancellationDrain/Program.cs"
    fi
    "$sdk" build "$scratch/$revision/scripts/benchmarks/CancellationDrain" -c Release "${flags[@]}" -o "$output/public-$revision"
done
for block in 1 2 3 4 5; do
    order=("$candidate" "$reference")
    if ((block % 2 == 0)); then order=("$reference" "$candidate"); fi
    for revision in "${order[@]}"; do
        "$sdk" "$output/public-$revision/CancellationDrain.dll" "$block" 7 "${revision:0:8}" --profile-gc \
            > "$output/public-$revision-$block.csv"
    done
done
cd "$scratch/$candidate"
git apply --include='experiments/**' --include='src/Bifrost/Execution/DrainTrace.cs' "$evidence/probe.patch"
git apply "$evidence/integrated-worker-windows.patch"
"$sdk" build experiments/DrainProfile -c Release "${flags[@]}" -p:RunAnalyzers=false -p:DefineConstants=WORKERS -o "$output/integrated-workers"
trace="$output/integrated-census"
mkdir -p "$trace"
DOTNET_EnableEventPipe=1 DOTNET_EventPipeConfig='Microsoft-DotNETCore-SampleProfiler:0:5,Microsoft-Windows-DotNETRuntime:0x20019:4' \
    DOTNET_EventPipeOutputPath="$trace/drain.nettrace" "$sdk" "$output/integrated-workers/Strategos.Testing.dll" 17 trace 7 "$trace"
"$sdk" "$output/stacks/DrainStacks.dll" "$trace/drain.nettrace" "$trace/windows-trace-17.csv" \
    "$trace/stack-17.csv" "$trace/pauses-17.csv" "$trace/trace-17.csv" "$trace/allocations-17.csv"
