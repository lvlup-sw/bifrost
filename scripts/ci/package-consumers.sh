#!/usr/bin/env bash
# Pack the solution and prove consumers build against the packages, not src/.
source "$(dirname "$0")/lib.sh"

full_history
packages=$(mktemp -d)
feed=$(mktemp -d)
echo '--- Building the full solution'
dotnet build bifrost.slnx -c Release
dotnet pack bifrost.slnx -c Release --no-build --no-restore -o "$packages"
bash scripts/verify-generator-consumer-build.sh "$packages"
bash scripts/pack-to-local-feed.sh "$feed"
bash scripts/verify-basileus-smoke.sh "$feed"
bash scripts/verify-bifrost-role-packages.sh "$packages"
dotnet run -c Release --project tests/Bifrost.Release.Verification
