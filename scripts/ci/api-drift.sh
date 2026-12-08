#!/usr/bin/env bash
# Retired. The public API drift report is gone, and this branch removes its
# step from .buildkite/pipeline.yml. lvlup-sw/.github reads that file from main,
# not from the PR, so until this change merges, PR builds still run main's
# "Public API drift" step. This no-op lets that step pass. After the merge
# nothing calls it: delete this file in the next change.
echo 'Public API drift report is retired; nothing to do.'
