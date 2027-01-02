#!/usr/bin/env bash
# Gate the published builder API surface and the Unshipped baseline placement,
# which diffs against the last v* tag. A PR that declares a new product tag must
# also roll every baseline, so the tag it creates lists its whole API as shipped.
source "$(dirname "$0")/lib.sh"

export DOTNET_CLI_DO_NOT_BUILD=1
full_history
bash scripts/check-public-api-rolled.sh --declared-since "$(base_sha)"
bash scripts/check-unshipped-against-tag.sh
