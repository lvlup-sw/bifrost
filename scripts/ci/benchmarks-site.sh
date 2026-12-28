#!/usr/bin/env bash
# Validate the benchmark normalizer unit tests and build the static Astro + ECharts site.
source "$(dirname "$0")/lib.sh"

export ASTRO_TELEMETRY_DISABLED=1

node --test scripts/normalize-benchmarks.test.mjs

cd benchmarks/site
npm ci --no-audit --no-fund
npm run typecheck
npm run build
npm run cf:check
