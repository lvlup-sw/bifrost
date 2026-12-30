#!/usr/bin/env bash
# Use the CI image's default Node 24, matching the Pages build.
source "$(dirname "$0")/lib.sh"

cd docs
npm ci
npm run build
