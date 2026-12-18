#!/usr/bin/env bash
# Check tracked production code, including SQL resources, for schema changes.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
pattern='(create[[:space:]]+(or[[:space:]]+replace[[:space:]]+|unique[[:space:]]+)?(schema|table|index|trigger|function)|alter[[:space:]]+(table|index|schema)|drop[[:space:]]+(table|index|trigger|function|schema))[[:space:]]'
sources=(':(glob)src/**/*.cs' ':(glob)src/**/*.sql' ':(glob)contracts/**/*.cs' ':(glob)contracts/**/*.sql' ':!src/Bifrost.Schema/**')

# Deployment-specific objects include ontology tables, cursor and operations schemas,
# writer fences and the producer and receiver adapters on application databases.
# The reviewed statements are fixed; adding DDL to these files also needs review.
actual=$(mktemp)
trap 'rm -f "$actual"' EXIT
if git grep -iHE "$pattern" -- "${sources[@]}" > "$actual"; then
    LC_ALL=C sort -o "$actual" "$actual"
else
    status=$?
    [[ $status == 1 ]] || exit "$status"
fi
if ! diff -u scripts/ci/schema-ownership.expected "$actual"; then
    echo 'Review schema DDL outside the Bifrost EF migration owner.' >&2
    exit 1
fi
