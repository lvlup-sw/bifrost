#!/usr/bin/env bash
# Regenerate the TypeSpec outputs, reject any drift from the committed files,
# and run the Contracts tests with the Node toolchain they drive.
source "$(dirname "$0")/lib.sh"

full_history
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
use_dual_target_sdk "$work"
(cd src/Bifrost.Platform.Contracts && npm ci)
(cd contracts && npm ci)
bash scripts/contracts-codegen.sh
drift=$(git status --porcelain --untracked-files=all -- src/Bifrost.Platform.Contracts/Generated src/Bifrost.Platform.Contracts/schemas \
  src/Bifrost.Ontology/Contracts/Generated docs/diagnostics)
if [[ -n "$drift" ]]; then
  echo "$drift" >&2
  git --no-pager diff --stat >&2
  die 'committed TypeSpec generated outputs differ; run (cd contracts && npm ci)
bash scripts/contracts-codegen.sh and commit the result'
fi
dotnet run -c Release --project tests/Bifrost.Platform.Contracts.Tests/Bifrost.Platform.Contracts.Tests.csproj

(cd contracts && npm test)
dotnet run -c Release --project tests/Bifrost.Contracts.Tests/Bifrost.Contracts.Tests.csproj
