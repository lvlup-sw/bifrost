#!/usr/bin/env bash
set -euo pipefail
database=${1:?Pass the disposable schema matrix database}
root=$(cd "$(dirname "$0")" && pwd)
pg=("${SCHEMA_TEST_ENGINE:-docker}" exec -i "$SCHEMA_TEST_CONTAINER" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d "$database")
export BIFROST_SCHEMA_CONNECTION="$SCHEMA_TEST_CONNECTION;Database=$database"
reject() {
    if "$@"; then
        echo "Expected the drain check to reject incomplete or inconsistent evidence" >&2
        exit 1
    fi
}
if [[ $("${pg[@]}" -c "SELECT to_regnamespace('workflow_documents') IS NULL AND to_regnamespace('bifrost_durable') IS NULL") != t ]]; then
    echo "Use a disposable database with no historical workflow document or inbox schemas." >&2
    exit 1
fi
for route in legacy portable; do
    closed="$root/fixtures/$route-drained.json"
    run=$(jq -er '.runs[0].Id' "$closed")
    cursor=$(jq -er '.approvals[0].Id' "$closed")
    graph=$(jq -er '.runs[0].Run.GraphDigest' "$closed")
    check=("$SCHEMA_TEST_TOOL" verify-approval-drain workflow_documents "$run" "$cursor" "$graph")
    for stage in open admitted drained; do
        snapshot=$(jq -c . "$root/fixtures/$route-$stage.json")
        "${pg[@]}" --single-transaction -v "capture=$snapshot" -f - < "$root/restore.sql"
        if [[ $stage == drained ]]; then
            receipt=$("${check[@]}")
            jq -en --argjson actual "$receipt" --slurpfile source "$closed" '
                $source[0] as $s | $actual.WorkId==$s.intents[0].work_id and
                $actual.WorkRevision==$s.outcomes[0].revision and $actual.RunRevision==$s.runs[0].Revision and
                $actual.SourceSchema==($s.intents[0].allocation_namespace // "bifrost_durable") and $actual.Decision=="rejected"' >/dev/null
        else
            reject "${check[@]}"
        fi
    done
    reject "$SCHEMA_TEST_TOOL" verify-approval-drain workflow_documents "$run" "$run" "$graph"
    "${pg[@]}" -c 'UPDATE bifrost_durable.workflow_outcome SET revision=revision+1'
    reject "${check[@]}"
    echo "Verified original $route open approval, pending admission and settled work receipt."
done
