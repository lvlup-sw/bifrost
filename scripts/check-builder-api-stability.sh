#!/usr/bin/env bash
# -----------------------------------------------------------------------
# check-builder-api-stability.sh
#
# #51 builder API-stability gate (PR-B), task T11 — fail-closed CI step.
#
# Builds src/Bifrost with Microsoft.CodeAnalysis.PublicApiAnalyzers. The
# historical 7 Bifrost.Builders entrypoints remain the downstream mirror's
# named subset. The local allowlist also covers the 3 continuation interfaces
# changed by #167, WorkflowActionReference, its StepDefinition carrier,
# CompensationConfiguration, and StepContext's rollback-identity seam. Any
# change to that public surface without a matching PublicAPI.Unshipped.txt
# entry raises RS0016/RS0017 and the build fails.
#
# On such a failure this script prints the cross-product remediation protocol
# VERBATIM (the remit bifrost-api-mirror.test.ts consumer depends on this
# message being stable). Exit non-zero so CI fails closed.
#
# Usage: check-builder-api-stability.sh [project.csproj ...]
#   With no arguments the gate builds src/Bifrost/Bifrost.csproj only (the
#   historical default). Pass several projects to gate each baseline in turn;
#   the first failing project ends the run with its exit status. CI passes
#   both src/Bifrost and src/Bifrost.Ontology, because the Ontology
#   package publishes its own PublicAPI.*.txt baseline that the remit
#   mirror also consumes.
# -----------------------------------------------------------------------
set -uo pipefail

if [ $# -eq 0 ]; then
  set -- src/Bifrost/Bifrost.csproj
fi

# The verbatim remediation protocol. Keep this string byte-for-byte stable:
# it is the named protocol referenced by CONTRIBUTING.md, the
# IWorkflowBuilder<TState> doc-comment, and the CHANGELOG "Cross-product
# breaking changes" section.
REMEDIATION='Update PublicAPI.Unshipped.txt and add a CHANGELOG entry under Cross-product breaking changes.'

emit_drift_notice() {
  local subject="$1"
  echo ""
  echo "::error title=Builder public API drift::${REMEDIATION}"
  echo "------------------------------------------------------------------"
  echo "Builder public API drift detected (RS0016/RS0017) in ${subject}."
  echo "${REMEDIATION}"
  echo "------------------------------------------------------------------"
  echo "The allowlisted Bifrost API is a cross-product contract. Its"
  echo "historical 7-entrypoint subset is mirrored by remit's"
  echo "bifrost-api-mirror.test.ts. A breaking change must be declared"
  echo "in the baseline and the CHANGELOG so consumers can re-baseline"
  echo "deliberately."
}

check_project() {
  local project="$1"
  echo "==> Building ${project} with PublicApiAnalyzers (builder API-stability gate)"
  local build_log
  build_log="$(mktemp)"
  local build_args=(--configuration Release /warnaserror -m:1)
  if [ -f "${project%/*}/obj/project.assets.json" ]; then
    build_args+=(--no-restore)
  fi
  if [ -n "${BIFROST_BUILDER_API_TARGET_FRAMEWORK:-}" ]; then
    build_args+=(--framework "${BIFROST_BUILDER_API_TARGET_FRAMEWORK}")
  fi
  if [ -n "${BIFROST_BUILDER_API_OUTPUT_DIR:-}" ]; then
    build_args+=("-p:OutDir=${BIFROST_BUILDER_API_OUTPUT_DIR}/bin/")
  fi
  # MSBuild's parallel restore graph intermittently exits 1 without diagnostics in this
  # repository. Keep the fail-closed gate deterministic so an actual PublicApiAnalyzer
  # diagnostic, rather than restore scheduling, controls the result.
  dotnet build "${project}" "${build_args[@]}" 2>&1 | tee "${build_log}"
  local status="${PIPESTATUS[0]}"

  if [ "${status}" -ne 0 ]; then
    if grep -qE 'RS001[67]|RS0036|RS0037|RS0041' "${build_log}"; then
      emit_drift_notice "${project}"
    fi
    rm -f "${build_log}"
    return "${status}"
  fi

  rm -f "${build_log}"
  echo "==> Builder public API stable against baseline (${project})."
  return 0
}

xml_escape() (
  shopt -u patsub_replacement 2>/dev/null || true
  value="$1"
  value="${value//&/&amp;}"
  value="${value//</&lt;}"
  value="${value//>/&gt;}"
  value="${value//\"/&quot;}"
  value="${value//\'/&apos;}"
  printf '%s' "${value}"
)

check_batch() {
  local workdir slnx build_log project resolved escaped need_restore=0
  workdir="$(mktemp -d)"
  slnx="${workdir}/builder-api.slnx"
  build_log="${workdir}/build.log"
  trap 'rm -rf -- "${workdir}"' RETURN

  {
    echo '<Solution>'
    for project in "$@"; do
      if [ ! -f "${project%/*}/obj/project.assets.json" ]; then
        need_restore=1
      fi
      if ! resolved="$(realpath -- "${project}" 2>/dev/null)"; then
        case "${project}" in
          /*) resolved="${project}" ;;
          *) resolved="${PWD}/${project}" ;;
        esac
      fi
      escaped="$(xml_escape "${resolved}")"
      printf '  <Project Path="%s" />\n' "${escaped}"
    done
    echo '</Solution>'
  } >"${slnx}"

  if [ "${need_restore}" -ne 0 ]; then
    echo "==> Restoring $# projects once for PublicApiAnalyzers gate"
    dotnet restore "${slnx}" --disable-parallel || return $?
  fi

  echo "==> Building $# projects in one pass with PublicApiAnalyzers (builder API-stability gate)"
  local build_args=(--configuration Release /warnaserror --no-restore)
  if [ -n "${BIFROST_BUILDER_API_TARGET_FRAMEWORK:-}" ]; then
    build_args+=(--framework "${BIFROST_BUILDER_API_TARGET_FRAMEWORK}")
  fi
  if [ -n "${BIFROST_BUILDER_API_OUTPUT_DIR:-}" ]; then
    build_args+=("-p:OutDir=${BIFROST_BUILDER_API_OUTPUT_DIR}/bin/")
  fi

  dotnet build "${slnx}" "${build_args[@]}" 2>&1 | tee "${build_log}"
  local status="${PIPESTATUS[0]}"
  if [ "${status}" -ne 0 ]; then
    if grep -qE 'RS001[67]|RS0036|RS0037|RS0041' "${build_log}"; then
      emit_drift_notice "builder API batch ($# projects)"
    fi
    return "${status}"
  fi

  echo "==> Builder public API stable against baseline ($# projects)."
  return 0
}

if [ $# -gt 1 ]; then
  check_batch "$@" || exit $?
else
  check_project "$1" || exit $?
fi

echo "==> Builder public API stable against baseline."
