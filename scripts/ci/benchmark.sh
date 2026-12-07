#!/usr/bin/env bash
# Run the benchmarks that cover the changed areas (or all of them when no
# changed path names a benchmarked area), then normalize results for Astro and Bencher.
source "$(dirname "$0")/lib.sh"

filters=()
if [[ -n "${BENCHMARK_FILTER:-}" ]]; then
  read -r -a filters <<<"$BENCHMARK_FILTER"
else
  full_history
  changed=$(changed_files)
  while IFS= read -r path; do
    IFS=/ read -r -a parts <<<"$path"
    for part in "${parts[@]}"; do
      case "$part" in
        Selection | ThompsonSampling) filters+=('*ThompsonSampling*' '*Selection*') ;;
        LoopDetection) filters+=('*LoopDetection*' '*Loop*') ;;
        Ledgers) filters+=('*Ledger*') ;;
        Budget) filters+=('*Budget*' '*Workflow*') ;;
        Rag | VectorSearch | RankFusion) filters+=('*VectorSearch*' '*Search*' '*DistributionBased*' '*Reciprocal*') ;;
        Scheduling) filters+=('*Schedule*') ;;
        StateReduction | State) filters+=('*StateReducer*' '*StateReplay*') ;;
        Ontology) filters+=('*Ontology*' '*ActionComposition*') ;;
        Durable) filters+=('*Durable*' '*Continuation*' '*ForkJoin*') ;;
        Concurrency) filters+=('*Concurrent*' '*ArrayPool*' '*ConcurrentDict*') ;;
        StepExecution | Caching) filters+=('*Cache*') ;;
      esac
    done
  done <<<"$changed"
  if [[ ${#filters[@]} -eq 0 ]]; then
    filters=('*')
  else
    mapfile -t filters < <(printf '%s\n' "${filters[@]}" | LC_ALL=C sort -u)
  fi
fi

mkdir -p "$OUT/benchmark-results"
dotnet run -c Release --project src/Bifrost.Benchmarks -- \
  --filter "${filters[@]}" --exporters json markdown --artifacts "$OUT/benchmark-results"

node scripts/normalize-benchmarks.mjs \
  --input "$OUT/benchmark-results" \
  --out-summary "$OUT/benchmark-results/run-summary.json" \
  --out-bmf "$OUT/benchmark-results/bencher-bmf.json" \
  --source buildkite
