#!/usr/bin/env bash
# Pack the solution, or use archives already verified by durable-validation.sh.
source "$(dirname "$0")/lib.sh"

full_history
if (( $# == 0 )); then
  packages=$(mktemp -d)
  dotnet pack bifrost.slnx -c Release -o "$packages"
else
  packages=$1
fi
python3 scripts/check-licenses.py all "$packages"
bash scripts/verify-generator-consumer-build.sh "$packages"
bash scripts/verify-step-plan-consumer.sh "$packages"
bash scripts/verify-basileus-smoke.sh "$packages"
bash scripts/verify-pr-delivery-template.sh "$packages"
if (( $# == 0 )); then
  bash scripts/verify-bifrost-role-packages.sh "$packages"
  dotnet run -c Release --project tests/Bifrost.Release.Verification
fi
