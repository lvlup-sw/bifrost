#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

if [[ $# -gt 1 ]]; then
  echo 'Usage: scripts/ci/conventions.sh [base commit]' >&2
  exit 2
fi

base=$(git rev-parse --verify "${1:-HEAD^1}^{commit}")
subject=$(git rev-parse HEAD)
report=${LVLUP_POLICY_REPORT:-artifacts/conventions.json}

dotnet tool restore
python3 tools/conventions/typescript/tests/comment-placement-dotnet.py dotnet tool run lvlup-policy --
dotnet tool run lvlup-policy -- check \
  --root "$PWD" --mode pr --base "$base" --subject "$subject" \
  --policy verification/policy/repository.json \
  --baseline verification/policy/comment-baseline.json --report "$report"

npm --prefix contracts ci --ignore-scripts --no-audit --no-fund
mkdir -p artifacts
npm --prefix contracts run --silent conventions:comments:all \
  | tee artifacts/comment-placement-typescript.log
