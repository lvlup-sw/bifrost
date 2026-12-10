#!/bin/sh
set -eu
request="$(cat "${BIFROST_REQUEST}")"
case "$request" in
  *'"conformance":"fail"'*) exit 3 ;;
  *'"conformance":"wait"'*) exec sleep 3600 ;;
esac
nonce="$(printf '%s' "$request" | sed -n 's/.*"nonce":"\([0-9a-f]*\)".*/\1/p')"
printf '{"echo":"%s"}' "$nonce" > "${BIFROST_RESULT}"
