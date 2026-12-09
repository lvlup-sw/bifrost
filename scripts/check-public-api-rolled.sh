#!/usr/bin/env bash
# -----------------------------------------------------------------------
# check-public-api-rolled.sh
#
# A product tag (v*) must point at a commit whose every
# src/*/PublicAPI/<tfm>/PublicAPI.Unshipped.txt holds no entry. The placement
# gate (check-unshipped-against-tag.sh) compares each later commit with the
# newest v* tag. When the tag itself still lists members as unshipped, every
# PR after it fails that gate for a change it did not make (PR #500 repaired
# v4.1.0-rc.7; rc.5 and rc.6 shipped the same way).
#
# Two callers hold the rule at the two places a tag can come from:
#
#   check-public-api-rolled.sh
#       Fails if any Unshipped baseline holds an entry. eng/release/pack.sh
#       runs this for the product profile, so the release cannot pack, and so
#       cannot create, a tag on an unrolled commit.
#
#   check-public-api-rolled.sh --declared-since BASE
#       Applies the same rule only when this change declares a new product tag:
#       the "tag" in eng/release/candidate.json starts with v and differs from
#       BASE's. scripts/ci/builder-api.sh runs this on every PR, so the release
#       PR fails before it merges instead of after.
#
# eng/release/release.sh rolls the baselines in the release PR with
# `python3 scripts/ship-public-api.py --all`, so the normal path passes both.
#
# Exit 0 = rolled, or no new product tag declared; 1 = an Unshipped entry
# remains; 2 = usage error or unreadable candidate.
# -----------------------------------------------------------------------
set -euo pipefail

candidate_path='eng/release/candidate.json'

usage() {
  echo 'Usage: scripts/check-public-api-rolled.sh [--declared-since BASE]' >&2
  exit 2
}

# Print the "tag" value of a candidate.json document read from stdin.
candidate_tag() {
  sed -n 's/^[[:space:]]*"tag"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1
}

base=""
case "$#" in
  0) ;;
  2) [[ "$1" == --declared-since ]] || usage; base=$2 ;;
  *) usage ;;
esac

cd "$(git rev-parse --show-toplevel)"

if [[ -n "${base}" ]]; then
  git rev-parse --verify --quiet "${base}^{commit}" >/dev/null || {
    echo "::error::check-public-api-rolled: ${base} is not a commit." >&2
    exit 2
  }
  [[ -f "${candidate_path}" ]] || {
    echo "::error::check-public-api-rolled: ${candidate_path} is missing." >&2
    exit 2
  }
  declared=$(candidate_tag <"${candidate_path}")
  [[ -n "${declared}" ]] || {
    echo "::error::check-public-api-rolled: ${candidate_path} names no tag." >&2
    exit 2
  }
  previous=$(git show "${base}:${candidate_path}" 2>/dev/null | candidate_tag || true)
  if [[ "${declared}" != v* || "${declared}" == "${previous}" ]]; then
    echo "==> ${candidate_path} declares no new product tag; the release check does not apply."
    exit 0
  fi
  subject="the release PR for ${declared}"
else
  subject="a product release commit"
fi

shopt -s nullglob
baselines=(src/*/PublicAPI/*/PublicAPI.Unshipped.txt)
if [[ ${#baselines[@]} -eq 0 ]]; then
  echo "::error::check-public-api-rolled: no src/*/PublicAPI/*/PublicAPI.Unshipped.txt found." >&2
  exit 1
fi

status=0
for unshipped in "${baselines[@]}"; do
  count=$(grep -cvE '^[[:space:]]*(#.*)?$' "${unshipped}" || true)
  if [[ "${count}" -gt 0 ]]; then
    echo "::error file=${unshipped}::${count} unshipped entr$([[ ${count} -eq 1 ]] && echo y || echo ies) in ${subject}."
    status=1
  fi
done

if [[ "${status}" -ne 0 ]]; then
  echo "------------------------------------------------------------------"
  echo "A product tag must list its whole public API in PublicAPI.Shipped.txt."
  echo "Roll every baseline in this commit, then commit the result:"
  echo "  python3 scripts/ship-public-api.py --all"
  echo "------------------------------------------------------------------"
  exit 1
fi

echo "==> Every PublicAPI.Unshipped.txt is empty; ${subject} lists its whole surface as shipped."
