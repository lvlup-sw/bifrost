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

# The SDK (DR-13) runs on Node 22 and 24. The CI image has Node 24 as its default
# and Node 22 in /opt/node22; BIFROST_NODE22_BIN names another Node 22 directory.
sdk_test() {
  local want=$1 bin=$2 mode=$3 have
  have=$(PATH="$bin:$PATH" node --version)
  [[ "$have" == "v$want."* ]] || die "the SDK needs Node $want for this run, found $have in $bin"
  echo "--- SDK tests on Node $have ($mode)"
  if [[ "$mode" == full ]]; then
    (cd contracts/sdk && PATH="$bin:$PATH" npm test)
  else
    (cd contracts/sdk && PATH="$bin:$PATH" node --test test/*.test.mjs)
  fi
}
(cd contracts/sdk && npm ci)
sdk_test 24 "$(dirname "$(command -v node)")" full
sdk_test 22 "${BIFROST_NODE22_BIN:-/opt/node22/bin}" runtime-only
dotnet run -c Release --project tests/Bifrost.Contracts.Tests/Bifrost.Contracts.Tests.csproj
