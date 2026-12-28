#!/usr/bin/env bash
# A squash group has no single PR head against which a fix can be verified.
# Verify the checkout with the same queue checks as the other PR jobs.
source "$(dirname "$0")/lib.sh"

# The pipeline accepts exit code 1, which means findings. Each other failure ends with 2.
die() {
  echo "error: $*" >&2
  exit 2
}

[[ ${BUILDKITE_REFSPEC:-} == refs/heads/gh-readonly-queue/* && ${BUILDKITE_PULL_REQUEST:-false} == false ]] \
  || die 'Expected a merge group ref without a pull request'
unset BASE_SHA
base=$(base_sha)
echo "--- Checking merge group $BUILDKITE_BRANCH ($base..$BUILDKITE_COMMIT)"

# The pinned runner calls its commit-only mode "push". It checks every project
# in an isolated checkout of the tested commit without generating a PR patch.
exec python3 -I -B - "$BUILDKITE_COMMIT" <<'PY'
from pathlib import Path
import sys
import traceback

root = Path.cwd()
sys.path.insert(0, str(root / "tools/conventions/typescript"))
try:
    import ci

    code = ci.run(root, {"BUILDKITE_COMMIT": sys.argv[1]})
except Exception:
    traceback.print_exc()
    code = 2
sys.exit(code)
PY
