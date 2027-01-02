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
if ! git diff --quiet --no-renames "$base" "$subject" -- \
  .config/dotnet-tools.json tools/conventions/ verification/policy/ scripts/ci/conventions.sh; then
  python3 tools/conventions/typescript/tests/comment-placement-dotnet.py dotnet tool run lvlup-policy --
else
  dotnet tool run lvlup-policy -- prepare --root "$PWD" --policy verification/policy/repository.json
fi
dotnet tool run lvlup-policy -- check \
  --root "$PWD" --mode pr --base "$base" --subject "$subject" \
  --policy verification/policy/repository.json \
  --baseline verification/policy/comment-baseline.json --report "$report"

mkdir -p artifacts
# Match paths in Git so quoted names and both sides of a rename reach the same checks.
if ! git diff --quiet --no-renames "$base" "$subject" -- \
  ':(icase)*.[jt]s' ':(icase)*.[jt]sx' ':(icase)*.[cm][jt]s' \
  ':(icase)contracts/'{,sdk/}{package,package-lock,tsconfig}.json \
  ':(icase)tools/conventions/' ':(icase)scripts/ci/conventions.sh'; then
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
