#!/usr/bin/env bash
# Use the CI image's default Node 24, matching the Pages build.
source "$(dirname "$0")/lib.sh"

cd docs
npm ci
npm run build
[[ -s dist/404.html && ! -e dist/404/index.html ]] || die "GitHub Pages needs a single 404.html at the site root"
