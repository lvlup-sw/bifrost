# Benchmark Dashboard and CI Operations

Bifrost tracks microbenchmarks, scheduling probes, and concurrency soak campaigns across two surfaces:

1. **Interactive web explorer** (`benchmarks/`), built with Astro 7 and Apache ECharts and deployed to Cloudflare Workers Static Assets via `cf`.
2. **Automated regression tracking** using `scripts/normalize-benchmarks.mjs` and Bencher (`bencher run --adapter json`), wired into Buildkite and the manual GitHub Actions full benchmark workflow.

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

## Follow-Up Setup in `lvlup-sw/.github`

To enable live publishing from `main`:

1. **Validate the updated PR pipeline policy:**
   ```bash
   python3 -m ci.workloads.pipeline_policy --check-enrolled
   ```
2. **Provision the trusted `benchmarks-deploy` queue and `bifrost-benchmarks-deploy` pipeline:**
   - Do not mount PR build queues on this cluster; allow only `main` push webhooks, nightly schedules, and maintainer builds.
   - Configure the bootstrap step to execute `bash scripts/ci/benchmarks-deploy.sh plan`.
   - Install a pinned `bencher` CLI binary on the `benchmarks-deploy` worker image.
3. **Store scoped Buildkite secrets (accessible only to `bifrost-benchmarks-deploy`):**
   - `BENCHMARKS_CLOUDFLARE_API_TOKEN` — scoped to Account > Workers Scripts > Edit.
   - `BENCHMARKS_CLOUDFLARE_ACCOUNT_ID` — target Cloudflare account ID.
   - `BIFROST_BENCHER_API_KEY` — Bencher API key for project `bifrost`.
4. **Configure Bencher measures and thresholds:**
   - Built-in measure: `latency` (nanoseconds, submitted with `lower_value` and `upper_value` error bounds).
   - Custom measures to register in the Bencher project: `p95-latency` (nanoseconds) and `allocated-bytes` (bytes).
   - Calibrate baseline variance over at least five `main` runs before enabling `--err` / `--error-on-alert`.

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
