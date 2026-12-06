#!/usr/bin/env bash
# Reproduce in a disposable checkout of the measured PR revision, on a Linux host.
set -euo pipefail
evidence=$(cd "$(dirname "$0")" && pwd)
repository=$(git -C "$evidence" rev-parse --show-toplevel)
sdk=$(realpath "${1:?supply the dotnet SDK executable}")
output=$(realpath -m "${2:?supply an empty output directory}")
mkdir -p "$output"
scratch=$(mktemp -d)
git clone --quiet --local "$repository" "$scratch/repo"
cd "$scratch/repo"
git checkout --quiet --detach 545e24ff520c93f2be26e117e692fa2d386b654b
git apply "$evidence/probe.patch"
export DOTNET_PROCESSOR_COUNT=16 LD_LIBRARY_PATH="$output"
cc -O2 -Wall -Wextra -fPIC -shared experiments/DrainProfile/drainclock.c -o "$output/libdrainclock.so"
flags=(-m:1 -p:NuGetAudit=false -p:RunAnalyzers=false -p:UseSharedCompilation=false)
if [[ -n "${PROFILE_RESTORE_SOURCE:-}" ]]; then flags+=("-p:RestoreSources=$PROFILE_RESTORE_SOURCE"); fi
for mode in clean workers stages; do
    conditions=()
    if [[ $mode != clean ]]; then conditions+=("-p:DefineConstants=${mode^^}"); fi
    "$sdk" build experiments/DrainProfile -c Release "${flags[@]}" "${conditions[@]}" -o "$output/$mode"
done
for specification in 'allocs:STAGES%3BALLOCS' 'quiet:QUIET_HISTOGRAM'; do
    "$sdk" build experiments/DrainProfile -c Release "${flags[@]}" "-p:DefineConstants=${specification#*:}" -o "$output/${specification%%:*}"
done
"$sdk" build experiments/DrainStacks -c Release "${flags[@]}" -o "$output/stacks"
for block in 1 2 3 4 5; do
    modes=(clean workers nogc-clean stages)
    if ((block % 2 == 0)); then modes=(workers stages clean nogc-clean); fi
    for mode in "${modes[@]}"; do
        if [[ $mode == stages && $block -gt 3 ]]; then continue; fi
        "$sdk" "$output/${mode#nogc-}/Strategos.Testing.dll" "$block" "$mode" 7 "$output"
    done
done
for block in 1 2 3; do
    "$sdk" "$output/allocs/Strategos.Testing.dll" "$block" allocs 7 "$output"
done
for block in 1 2 3 4 5; do
    modes=(quiet control)
    if ((block % 2 == 0)); then modes=(control quiet); fi
    for mode in "${modes[@]}"; do
        build=$mode
        if [[ $mode == control ]]; then build=clean; fi
        "$sdk" "$output/$build/Strategos.Testing.dll" "$block" "$mode" 7 "$output"
    done
done
DOTNET_EnableEventPipe=1 DOTNET_EventPipeConfig='Microsoft-DotNETCore-SampleProfiler:0:5,Microsoft-Windows-DotNETRuntime:0x20019:4' \
    DOTNET_EventPipeOutputPath="$output/drain.nettrace" "$sdk" "$output/workers/Strategos.Testing.dll" 17 trace 7 "$output"
"$sdk" "$output/stacks/DrainStacks.dll" "$output/drain.nettrace" "$output/windows-trace-17.csv" "$output/stack-17.csv" "$output/pauses-17.csv" "$output/trace-17.csv" "$output/allocations-17.csv"
allocation_trace="$output/alloc-trace"
mkdir -p "$allocation_trace"
DOTNET_EnableEventPipe=1 DOTNET_EventPipeConfig='Microsoft-DotNETCore-SampleProfiler:0:5,Microsoft-Windows-DotNETRuntime:0x20019:5' \
    DOTNET_EventPipeOutputPath="$allocation_trace/drain.nettrace" "$sdk" "$output/workers/Strategos.Testing.dll" 17 trace 7 "$allocation_trace"
"$sdk" "$output/stacks/DrainStacks.dll" "$allocation_trace/drain.nettrace" "$allocation_trace/windows-trace-17.csv" \
    "$allocation_trace/stack-17.csv" "$allocation_trace/pauses-17.csv" "$allocation_trace/trace-17.csv" "$allocation_trace/allocations-17.csv"
python3 "$evidence/summarize.py" "$output"
