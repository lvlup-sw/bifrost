#!/usr/bin/env bash
# Private compile check for one project in a shared checkout.
#   pbuild.sh <slot> <path/to/project.csproj> [extra msbuild args]
# <slot> is any short id unique to the caller (its outputs go to a private directory, so several
# callers can compile the same project at once without touching the shared obj/ and bin/).
# Referenced projects are NOT rebuilt: their existing outputs in the checkout are used.
# Prints compiler errors only (deduplicated); exit code 0 means the project compiles clean.
set -u
slot=$1; proj=$2; shift 2
name=$(basename "$proj" .csproj)
priv=/tmp/claude-0/s/249023665523/scratchpad/priv/$slot/$name
mkdir -p "$priv"
out=$(dotnet build "$proj" --no-dependencies --no-restore -v q -nologo -clp:"ErrorsOnly;NoSummary" \
  -p:IntermediateOutputPath="$priv/obj/" -p:OutDir="$priv/bin/" \
  "-p:_GlobalPropertiesToRemoveFromProjectReferences=IntermediateOutputPath%3BOutDir" "$@" 2>&1)
code=$?
echo "$out" | grep -E ': (error|warning) ' | sed -E 's/ \[[^]]+\]$//' | sort -u | head -${PBUILD_MAX:-80}
echo "pbuild exit=$code errors=$(echo "$out" | grep -cE ': error ' )"
exit $code
