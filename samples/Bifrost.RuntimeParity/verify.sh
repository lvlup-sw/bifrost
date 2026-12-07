#!/usr/bin/env bash
set -euo pipefail

case "${1:-}" in
  memory|postgres) provider=$1 ;;
  *) echo "Usage: bash verify.sh memory|postgres [--no-build]" >&2; exit 2 ;;
esac

if [[ $provider == postgres ]]; then
    : "${STRATEGOS_PARITY_POSTGRES:?Set a disposable PostgreSQL connection string}"
fi

sample=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
case "${2:-}" in
    "") dotnet build "$sample/Strategos.RuntimeParity.csproj" -c Release -m:1 ;;
    --no-build) ;;
    *) echo "Usage: bash verify.sh memory|postgres [--no-build]" >&2; exit 2 ;;
esac
dll="$sample/bin/Release/net10.0/Strategos.RuntimeParity.dll"
export STRATEGOS_PARITY_REQUEST_ID="${STRATEGOS_PARITY_REQUEST_ID:-verify-${RANDOM}-${RANDOM}-$$}"
first=$(dotnet "$dll" "$provider")
second=$(dotnet "$dll" "$provider")
full=$(dotnet "$dll" "$provider" full)
printf '%s\n\n%s\n\n%s\n' "$first" "$second" "$full"

for output in "$first" "$second"; do
    grep -q '^occurrence_state=Delivered$' <<< "$output"
    grep -q '^work_state=Succeeded$' <<< "$output"
    grep -q '^policy=PriorityRelaxed$' <<< "$output"
    if [[ $provider == postgres ]]; then
        grep -q '^stripes=4$' <<< "$output"
    elif [[ ${DOTNET_PROCESSOR_COUNT:-} == 2 ]]; then
        grep -q '^stripes=8$' <<< "$output"
    fi
    test "$(grep -c '^occurrence_id=.' <<< "$output")" -eq 1
    test "$(grep -c '^work_id=.' <<< "$output")" -eq 1
done
grep -q '^occurrence_state=Rejected$' <<< "$full"
grep -q '^occurrence_reason=Full$' <<< "$full"
if grep -q '^work_id=' <<< "$full"; then exit 1; fi

identities() {
    awk -F= '$1 == "occurrence_id" || $1 == "work_id"'
}
if [[ $provider == postgres ]]; then
    diff -u <(identities <<< "$first") <(identities <<< "$second")
    grep -q '^trigger=Duplicate$' <<< "$second"
    echo "PostgreSQL retained the original occurrence and work IDs across processes."
else
    test "$(sed -n 's/^work_id=//p' <<< "$first")" != "$(sed -n 's/^work_id=//p' <<< "$second")"
    echo "Memory allocated a new work ID in a fresh process."
fi
