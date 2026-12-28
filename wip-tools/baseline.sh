#!/usr/bin/env bash
# Baseline: run test projects at the rebased layer-4 build (no rebuild) and record summaries.
S=/tmp/claude-0/s/249023665523/scratchpad
cd /home/user/bifrost
eval "$(cat $S/services.env)"
: > $S/baseline/summary.txt
for p in "$@"; do
  name=$(basename "$p" .csproj)
  start=$(date +%s)
  timeout 60m dotnet run --no-build --project "$p" > "$S/baseline/$name.log" 2>&1
  code=$?
  end=$(date +%s)
  line=$(grep -E 'total:|failed:|succeeded:|skipped:' "$S/baseline/$name.log" | tr -s ' \n' ' ' | tail -c 200)
  echo "$name exit=$code secs=$((end-start)) $line" >> $S/baseline/summary.txt
done
echo DONE >> $S/baseline/summary.txt
