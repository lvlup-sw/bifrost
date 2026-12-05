#!/usr/bin/env bash
set -euo pipefail

registry=https://registry.npmjs.org
package_url="$registry/@lvlup-sw%2fbifrost-contracts/0.1.0"
archive="$PWD/certified/lvlup-sw-bifrost-contracts-0.1.0.tgz"
args=("$archive" --access public --registry "$registry" --ignore-scripts --provenance --loglevel=error)

published() {
  local status
  status=$(curl -sS -o /dev/null -w '%{http_code}' "$package_url?readback=$(date +%s)") || exit 1
  case "$status" in
    200) return 0 ;;
    404) return 1 ;;
    *) echo "Registry lookup returned HTTP $status" >&2; exit 1 ;;
  esac
}

if published; then exit 0; fi
if ! npm publish "${args[@]}"; then
  if published; then exit 0; fi
  npm stage publish "${args[@]}"
fi

for ((attempt = 0; attempt < 60; attempt++)); do
  if published; then exit 0; fi
  sleep 15
done
echo 'The certified npm version did not become public within 15 minutes.' >&2
exit 1
