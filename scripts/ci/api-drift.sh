#!/usr/bin/env bash
# Record public API lines added or removed against the base in
# ci-out/api-drift.txt. This step reports drift; it never fails on it.
source "$(dirname "$0")/lib.sh"

base=$(base_sha)
mkdir -p "$OUT"
kinds=(Shipped Unshipped)
if [[ ${1:-} == --shipped-only ]]; then kinds=(Shipped); fi

# Compare each logical baseline across the source-directory and per-TFM layout moves.
raw=$(mktemp)
trap 'rm -f -- "$raw"' EXIT
for kind in "${kinds[@]}"; do
  for tfm in net10.0 net11.0; do
    for current in "src/Bifrost/PublicAPI/$tfm/PublicAPI.$kind.txt" "src/Bifrost.Ontology/PublicAPI/$tfm/PublicAPI.$kind.txt"; do
      old="$current"
      if ! git cat-file -e "$base:$old" 2>/dev/null; then
        if [[ "$current" == src/Bifrost.Ontology/* ]]; then
          old="src/Bifrost.Ontology/PublicAPI.$kind.txt"
        else
          old="src/Bifrost/PublicAPI/PublicAPI.$kind.txt"
        fi
      fi
      if git cat-file -e "$base:$old" 2>/dev/null && git cat-file -e "HEAD:$current" 2>/dev/null; then
        git diff --no-color "$base:$old" "HEAD:$current" >> "$raw"
      else
        git diff --no-color "$base" HEAD -- "$old" "$current" >> "$raw"
      fi
    done
  done
done
if [[ ${1:-} == --shipped-only ]]; then
  cp "$raw" "$OUT/api-drift.txt"
  exit 0
fi
drift=$(grep -E '^[-+]([[:alpha:]]+ )*(Bifrost|Bifrost)\.' "$raw" || true)
if [[ -n "$drift" ]]; then
  printf '%s\n' "${drift:0:48000}" >"$OUT/api-drift.txt"
  echo "Public API drift written to ci-out/api-drift.txt ($(wc -l <<<"$drift") lines)"
else
  : > "$OUT/api-drift.txt"
  echo 'No public API drift'
fi
