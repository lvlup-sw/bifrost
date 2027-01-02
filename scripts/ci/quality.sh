#!/usr/bin/env bash
# Repository quality gates and CI helper tests.
source "$(dirname "$0")/lib.sh"

bash scripts/check-agag-hygiene.sh
bash scripts/check-catch-discipline.sh
python3 -I scripts/ci/workflow-vocabulary.py
if [[ "${BIFROST_FAST_GATES:-0}" != 1 ]]; then
  if changed=$(changed_files 2>/dev/null); then
    if printf '%s\n' "$changed" | grep -qE '^(eng/api/workflow-vocabulary\.yml|scripts/ci/workflow-vocabulary\.py)$' \
      && ! printf '%s\n' "$changed" | grep -qE '^(src|tests)/'; then
      python3 -I scripts/ci/workflow-vocabulary.py --check-symbols
    fi
  fi
fi
bash scripts/check-prose.sh
python3 scripts/check-licenses.py npm
python3 -I scripts/ci/test_local_pipeline.py
python3 -I scripts/ci/test_queue_base.py
python3 -I scripts/ci/test_coverage_roster.py
python3 -I scripts/ci/test_check_candidate.py
