# Benchmark Dashboard and CI Operations

Bifrost tracks microbenchmarks, scheduling probes, and concurrency soak campaigns across two surfaces:

1. **Interactive web explorer** (`benchmarks/`), built with Astro 7 and Apache ECharts and deployed to Cloudflare Workers Static Assets via `cf`.
2. **Automated regression tracking** using `scripts/normalize-benchmarks.mjs` and Bencher (`bencher run --adapter json_v0`: the normalizer writes BMF version 0), wired into Buildkite and the manual GitHub Actions full benchmark workflow.

## Two-Tier Buildkite Architecture

`lvlup-sw/.github` separates untrusted pull request execution from credentialed `main` deployment:

| Pipeline / Step | Cluster / Queue | Secrets | Responsibility |
| --- | --- | --- | --- |
| `.buildkite/pipeline.yml` (`benchmarks-site`, `benchmarks`) | `ci-pr-bifrost` (`pr-small`, `pr-large`) | None (secretless) | Runs `scripts/ci/benchmarks-site.sh` (unit tests, `astro check`, `astro build`) and soft-fail `scripts/ci/benchmark.sh` smoke + normalization. |
| `.buildkite/benchmarks-deploy.yml` | Dedicated `benchmarks-deploy` queue | `BIFROST_BENCHER_API_KEY`, `BENCHMARKS_CLOUDFLARE_API_TOKEN`, `BENCHMARKS_CLOUDFLARE_ACCOUNT_ID` | Runs on reviewed `main` commits and nightly schedule via `scripts/ci/benchmarks-deploy.sh` to run benchmarks, publish BMF metrics to Bencher, merge history, and run `cf deploy`. |

`.buildkite/benchmarks-deploy.yml` and `scripts/ci/benchmarks-deploy.sh` mirror the security model used by `lvlup-sw/.github`'s `remediation-worker-deploy` pipeline:

- Fail-closed checks require `BUILDKITE_PULL_REQUEST == false`, `BUILDKITE_BRANCH == main`, a valid `BUILDKITE_COMMIT` matching `HEAD`, and an allowed `BUILDKITE_SOURCE` (`webhook`, `ui`, `api`, or `schedule`).
- `isolated()` strips Buildkite agent tokens before executing `npm ci`, `dotnet run`, or `node` normalizers.
- The deploy step runs `npm ci --ignore-scripts` before fetching Cloudflare credentials from `buildkite-agent secret get`.

## Provisioning in `lvlup-sw/.github`

`lvlup-sw/.github` owns everything Buildkite holds for the deploy pipeline. `ci/workloads/benchmarks_deploy_ops.py` provisions it, and `infra/buildkite/bifrost/BENCHMARKS-DEPLOY.md` is the runbook. One command, `python3 -m ci.workloads.benchmarks_deploy_ops activate --apply`, does the whole activation. It checks each credential against its provider before it stores it, registers the Bencher measures, and follows the first deploy. In summary:

- **Cluster and queue.** The `benchmarks-control` cluster holds one hosted queue, `benchmarks-deploy`. It holds no PR pipeline and no PR queue.
- **Pipeline.** `bifrost-benchmarks-deploy` builds pushes to `main`, a nightly schedule (`17 6 * * *` UTC, `main` at `HEAD`) and maintainer builds. Its settings bootstrap verifies that the commit is on `main`, then runs `bash scripts/ci/benchmarks-deploy.sh plan`.
- **Job image.** `.buildkite/benchmarks-deploy.yml` runs on `ghcr.io/lvlup-sw/ci-worker-benchmarks-deploy:stable`. That image is `ci-worker-validation` plus a pinned `bencher` CLI.
- **Secrets.** Each one is a cluster secret whose policy names only this pipeline, its queue and branch `main`:
  - `BENCHMARKS_CLOUDFLARE_API_TOKEN`: a Cloudflare API token on the `lvlup-prod` account with **Account > Workers Scripts > Edit**. It also needs **Zone > Workers Routes > Edit** and **Zone > DNS > Edit** on the `lvlup.software` zone, because the Worker serves the `bifrost.lvlup.software` custom domain. Without the zone permissions, `cf deploy` uploads the script but cannot attach the domain.
  - `BENCHMARKS_CLOUDFLARE_ACCOUNT_ID`: `6047912f8ca09cc1893f689240b21edb`, the `lvlup-prod` account, which owns the `lvlup.software` zone. Give it explicitly. A login that can see more than one account cannot pick one by itself.
  - `BIFROST_BENCHER_API_KEY`: a Bencher API key for project `bifrost`.

In `lvlup-sw/.github`, `python3 -m ci.workloads.pipeline_policy --check-enrolled` checks only the PR pipeline (`.buildkite/pipeline.yml`), not this one.

### Bencher measures and thresholds

`activate` creates any of these measures that are missing.

- Built-in measure: `latency` (nanoseconds, submitted with `lower_value` and `upper_value` error bounds).
- Custom measures to register in the Bencher project: `p95-latency` (nanoseconds) and `allocated-bytes` (bytes).
- Calibrate baseline variance over at least five `main` runs before enabling `--err` / `--error-on-alert`.

### Manual deploy

If the pipeline is unavailable, deploy from a clean checkout of `origin/main` with the `cf` CLI. Name the account explicitly:

```bash
cd benchmarks
npm ci
npm run build
npm run cf:check
CLOUDFLARE_ACCOUNT_ID=6047912f8ca09cc1893f689240b21edb npm run deploy
```

## Local Developer Commands

Run normalizer unit tests:

```bash
node --test scripts/normalize-benchmarks.test.mjs
```

Normalize local BenchmarkDotNet artifacts and `--schedule-overhead` output:

```bash
dotnet run -c Release --project src/Bifrost.Benchmarks -- --filter '*AgentSelectionBenchmarks*' --exporters json markdown --artifacts artifacts/bdn-verify
dotnet run -c Release --no-build --project src/Bifrost.Benchmarks -- --schedule-overhead > artifacts/bdn-verify/scheduling-overhead.json
node scripts/normalize-benchmarks.mjs \
  --input artifacts/bdn-verify \
  --schedule-overhead artifacts/bdn-verify/scheduling-overhead.json \
  --out-summary artifacts/bdn-verify/run-summary.json \
  --out-bmf artifacts/bdn-verify/bencher-bmf.json
```

Preview and verify the Astro + ECharts site and Cloudflare Workers bundle:

```bash
cd benchmarks
npm ci
npm run typecheck
npm run build
npm run cf:check
```
