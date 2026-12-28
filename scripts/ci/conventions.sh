#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"

if [[ $# -gt 1 ]]; then
  echo 'Usage: scripts/ci/conventions.sh [base commit]' >&2
  exit 2
fi

# Without an argument, compare with the base of the build. For a merge group or the top of a stack, that is trunk and not
# the entry or layer below, so an exemption cannot reach main through a layer that is dropped.
base=$(git rev-parse --verify "${1:-$(base_sha)}^{commit}")
subject=$(git rev-parse HEAD)
report=${LVLUP_POLICY_REPORT:-artifacts/conventions.json}

dotnet tool restore
python3 tools/conventions/typescript/tests/comment-placement-dotnet.py dotnet tool run lvlup-policy --
dotnet tool run lvlup-policy -- check \
  --root "$PWD" --mode pr --base "$base" --subject "$subject" \
  --policy verification/policy/repository.json \
  --baseline verification/policy/comment-baseline.json --report "$report"

mkdir -p artifacts
if git diff --name-only "$base" "$subject" | grep -Ei '(\.(ts|tsx|mts|cts|js|jsx|mjs|cjs)$|^contracts/(sdk/)?(package(-lock)?|tsconfig)\.json$|^tools/conventions/|^scripts/ci/conventions\.sh$)' >/dev/null; then
  npm --prefix contracts ci --ignore-scripts --no-audit --no-fund
  npm --prefix contracts/sdk ci --ignore-scripts --no-audit --no-fund
  npm --prefix contracts run --silent conventions:check \
    | tee artifacts/conventions-typescript-wire.log
  npm --prefix contracts/sdk run --silent conventions:check \
    | tee artifacts/conventions-typescript-sdk.log
  npm --prefix contracts run --silent conventions:scripts \
    | tee artifacts/conventions-typescript-scripts.log
  npm --prefix contracts run --silent conventions:comments:all \
    | tee artifacts/comment-placement-typescript.log
else
  echo 'Skipped TypeScript conventions: no JavaScript, TypeScript, or convention inputs changed.' \
    | tee artifacts/comment-placement-typescript.log
fi
