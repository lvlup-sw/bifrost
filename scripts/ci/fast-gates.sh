#!/usr/bin/env bash
# The PR steps that need no container or database: repository conventions and quality gates.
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
bash scripts/ci/quality.sh
echo '--- Benchmark harness parity tests'
python3 -m unittest discover -s verification/benchmarks/postgres-dispatch -p 'test_*.py'
