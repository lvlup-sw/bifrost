#!/usr/bin/env bash
# The PR steps that need no container or database: repository conventions and quality gates, and the Python tests of the
# benchmark harness if the branch changes it.
# Run before every push. The pre-push hook, the Claude Code push gate and Remit call it, so a
# branch fails here in seconds instead of in the Buildkite build after /bk.
#
# The base is BASE_SHA when set, otherwise the merge base with origin/main.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

if [[ -n "${BASE_SHA:-}" ]]; then
  base=$(git rev-parse --verify "${BASE_SHA}^{commit}")
else
  git fetch --quiet origin main 2>/dev/null \
    || echo 'warning: could not fetch origin/main; comparing against the local copy' >&2
  base=$(git merge-base HEAD origin/main)
fi

echo "--- Repository conventions (base ${base:0:12})"
bash scripts/ci/conventions.sh "$base"
echo '--- Quality gates'
BIFROST_FAST_GATES=1 bash scripts/ci/quality.sh
if ! git diff --quiet "$base" HEAD -- benchmarks/engines/postgres-dispatch benchmarks/probes benchmarks/site/src; then
  echo '--- Benchmark harness, without a build or a server'
  bash scripts/ci/dispatch-benchmarks.sh python
fi
