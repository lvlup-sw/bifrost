#!/usr/bin/env bash
# Plan, verify, benchmark, publish to Bencher, and deploy the benchmarks site
# from a reviewed commit on main, mirroring lvlup-sw/.github remediation deploy hygiene.
set -euo pipefail
umask 077

mode=${1:-}
fail() { echo "benchmarks deploy: $*" >&2; exit 1; }

[[ "$mode" == plan || "$mode" == verify || "$mode" == benchmark || "$mode" == publish-bencher || "$mode" == deploy ]] \
  || fail 'usage: benchmarks-deploy.sh plan|verify|benchmark|publish-bencher|deploy'
[[ "${BUILDKITE_PULL_REQUEST:-false}" == false ]] || fail 'pull request builds cannot deploy'
case "${BUILDKITE_SOURCE:-}" in
  webhook | ui | api | schedule) ;;
  *) fail 'only a push to main, schedule, or maintainer build can run' ;;
esac
[[ "${BUILDKITE_BRANCH:-}" == main ]] || fail 'deploy only from main'
[[ "${BUILDKITE_COMMIT:-}" =~ ^[0-9a-f]{40}$ ]] || fail 'build commit must be a full SHA'
[[ "$(git rev-parse HEAD)" == "$BUILDKITE_COMMIT" ]] || fail 'checkout differs from the build commit'

root=$(cd "$(dirname "$0")/../.." && pwd -P)
cd "$root"

isolated() {
  env -u BUILDKITE_AGENT_ACCESS_TOKEN -u BUILDKITE_AGENT_JOB_API_SOCKET \
    -u BUILDKITE_AGENT_JOB_API_TOKEN "$@"
}

if [[ "$mode" == plan ]]; then
  if [[ "$BUILDKITE_SOURCE" == webhook ]]; then
    git rev-parse -q --verify 'HEAD^' >/dev/null || git fetch --quiet --no-tags --deepen=1 origin
    if git rev-parse -q --verify 'HEAD^' >/dev/null &&
      git diff --quiet 'HEAD^' HEAD -- benchmarks/site src/Bifrost.Benchmarks scripts/normalize-benchmarks.mjs \
        scripts/normalize-benchmarks.test.mjs scripts/ci/benchmarks-deploy.sh .buildkite/benchmarks-deploy.yml; then
      echo 'This commit does not change benchmarks or the dashboard; nothing to run.'
      exit 0
    fi
  fi
  buildkite-agent pipeline upload --no-interpolation "$root/.buildkite/benchmarks-deploy.yml"
  exit 0
fi

export DOTNET_CLI_TELEMETRY_OPTOUT=1
export DOTNET_NOLOGO=1
export DOTNET_SKIP_FIRST_TIME_EXPERIENCE=1
export ASTRO_TELEMETRY_DISABLED=1

if [[ "$mode" == verify ]]; then
  isolated node --test scripts/normalize-benchmarks.test.mjs
  cd "$root/benchmarks/site"
  [[ -f package-lock.json ]] || fail 'benchmarks/site/package-lock.json is required'
  isolated npm ci --no-audit --no-fund
  isolated npm run typecheck
  isolated npm run build
  isolated npm run cf:check
  exit 0
fi

if [[ "$mode" == benchmark ]]; then
  mkdir -p "$root/ci-out/benchmark-results"
  if [[ -n "${BENCHMARK_FILTER:-}" ]]; then
    read -r -a filters <<<"$BENCHMARK_FILTER"
  elif [[ "$BUILDKITE_SOURCE" == webhook ]]; then
    filters=('*AgentSelectionBenchmarks*' '*LedgerAllocationBenchmarks*' '*StateReducerBenchmarks*')
  else
    filters=('*')
  fi

  isolated dotnet run -c Release --project src/Bifrost.Benchmarks -- \
    --filter "${filters[@]}" --exporters json markdown --artifacts "$root/ci-out/benchmark-results"
  isolated dotnet run -c Release --no-build --project src/Bifrost.Benchmarks -- \
    --schedule-overhead > "$root/ci-out/benchmark-results/scheduling-overhead.json"

  isolated node scripts/normalize-benchmarks.mjs \
    --input "$root/ci-out/benchmark-results" \
    --schedule-overhead "$root/ci-out/benchmark-results/scheduling-overhead.json" \
    --out-summary "$root/ci-out/benchmark-results/run-summary.json" \
    --out-bmf "$root/ci-out/benchmark-results/bencher-bmf.json" \
    --source buildkite-main
  exit 0
fi

if [[ "$mode" == publish-bencher ]]; then
  command -v bencher >/dev/null 2>&1 || fail 'bencher CLI is not installed on the benchmarks-deploy image'
  mkdir -p "$root/ci-out/benchmark-results"
  buildkite-agent artifact download 'ci-out/benchmark-results/bencher-bmf.json' "$root"

  BENCHER_API_KEY=$(buildkite-agent secret get BIFROST_BENCHER_API_KEY)
  [[ -n "$BENCHER_API_KEY" ]] || fail 'BIFROST_BENCHER_API_KEY secret is unavailable'
  export BENCHER_API_KEY

  bencher run \
    --project "${BENCHER_PROJECT:-bifrost}" \
    --branch main \
    --testbed buildkite-linux-amd64 \
    --adapter json_v0 \
    --file "$root/ci-out/benchmark-results/bencher-bmf.json"
  exit 0
fi

[[ "${BUILDKITE_RETRY_COUNT:-0}" == 0 ]] || fail 'a deploy is never retried; start a new build'
mkdir -p "$root/ci-out/benchmark-results"
buildkite-agent artifact download 'ci-out/benchmark-results/run-summary.json' "$root"

isolated node scripts/normalize-benchmarks.mjs \
  --summary "$root/ci-out/benchmark-results/run-summary.json" \
  --merge-history "$root/benchmarks/site/src/data/runs.json" \
  --max-history 100

cd "$root/benchmarks/site"
[[ -f package-lock.json ]] || fail 'benchmarks/site/package-lock.json is required'
isolated npm ci --ignore-scripts --no-audit --no-fund
isolated npm run build

CLOUDFLARE_API_TOKEN=$(buildkite-agent secret get BENCHMARKS_CLOUDFLARE_API_TOKEN)
CLOUDFLARE_ACCOUNT_ID=$(buildkite-agent secret get BENCHMARKS_CLOUDFLARE_ACCOUNT_ID)
[[ -n "$CLOUDFLARE_API_TOKEN" && -n "$CLOUDFLARE_ACCOUNT_ID" ]] || fail 'Cloudflare credentials are unavailable'
export CLOUDFLARE_API_TOKEN CLOUDFLARE_ACCOUNT_ID
npm run deploy -- --tag "$BUILDKITE_COMMIT"
