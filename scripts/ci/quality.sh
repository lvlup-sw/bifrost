#!/usr/bin/env bash
# Repository quality gates and CI helper tests.
source "$(dirname "$0")/lib.sh"

bash scripts/check-agag-hygiene.sh
bash scripts/check-catch-discipline.sh
python3 -I scripts/ci/workflow-vocabulary.py --check-symbols
bash scripts/check-prose.sh
python3 scripts/check-licenses.py npm
python3 -I scripts/ci/test_local_pipeline.py
python3 -I scripts/ci/test_queue_base.py
