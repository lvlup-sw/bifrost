#!/bin/sh
set -eu
request="$(cat "${BIFROST_REQUEST}")"
case "$request" in
  *'"conformance":"fail"'*) exit 3 ;;
  *'"conformance":"wait"'*) exec sleep 3600 ;;
  *'"conformance":"defer"'*)
    printf '{"kind":"deferred","retryAt":"2099-01-01T00:00:00Z","reason":"conformance-defer"}' > "${BIFROST_OUTCOME}"
    exit 75 ;;
  *'"conformance":"finalfailure"'*)
    printf '{"kind":"finalFailure","reason":"conformance-final"}' > "${BIFROST_OUTCOME}"
    exit 2 ;;
esac
nonce="$(printf '%s' "$request" | sed -n 's/.*"nonce":"\([0-9a-f]*\)".*/\1/p')"
printf '{"echo":"%s"}' "$nonce" > "${BIFROST_RESULT}"
