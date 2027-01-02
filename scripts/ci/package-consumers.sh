#!/usr/bin/env bash
# Pack the solution, or use archives already verified by durable-validation.sh.
source "$(dirname "$0")/lib.sh"

full_history
export BifrostAllowNet10OnlyPack=false
if (( $# == 0 )); then
  packages=$(mktemp -d)
  # One shared version: the template package does not inherit MinVer, and its check needs the product version.
  dotnet pack eng/release/pack.slnf -c Release -p:MinVerVersionOverride="3.0.0-r3.g$(git rev-parse --short=12 HEAD)" -o "$packages"
else
  packages=$1
fi
python3 scripts/check-licenses.py all "$packages"
bash scripts/verify-basileus-smoke.sh "$packages"
bash scripts/verify-generator-consumer-build.sh "$packages"
bash scripts/verify-step-plan-consumer.sh "$packages"
bash scripts/verify-pr-delivery-template.sh "$packages"
if (( $# == 0 )); then
  bash scripts/verify-bifrost-role-packages.sh "$packages"
  dotnet run -c Release --project tests/Bifrost.Release.Verification
fi
