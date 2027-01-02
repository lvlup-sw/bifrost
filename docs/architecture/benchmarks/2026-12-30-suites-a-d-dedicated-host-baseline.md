# Suites A to D of 2026-12-30: Dedicated-Host Qualified Baseline

Date of the sessions: 2026-12-29 to 2026-12-30. Tracking: [#526](https://github.com/lvlup-sw/bifrost/issues/526), [#657](https://github.com/lvlup-sw/bifrost/issues/657), [#616](https://github.com/lvlup-sw/bifrost/issues/616).

This report publishes the first fully qualified five-round dedicated-host run of Suites A, B, C, and D under the rewritten benchmark contract ([CONTRACT.md](../../../benchmarks/engines/postgres-dispatch/CONTRACT.md), [matrix.json](../../../benchmarks/engines/postgres-dispatch/matrix.json), [profile.json](../../../benchmarks/engines/postgres-dispatch/profile.json)). It supersedes the four withdrawn one-round baselines of 2026-12-24. All 249 summary cells passed `work_verified=true`, `census_verified=true`, `barrier_verified=true`, and fail-closed qualification via `qualify.py --suites`, and are published to [`benchmarks/site/src/data/suites.json`](../../../benchmarks/site/src/data/suites.json).

## 1. Provenance, Hardware, and Qualification

Every cell in all four sessions measured the same clean commit on the same isolated Azure VM.

| Field | Value |
| --- | --- |
| Measured commit SHA | `49f284dfac7e823f1fa710ff15c5166fb1cf2f40` (one harness-only commit over `main` `90c4929187b2a37307194cb5406907f773053c38`: monotonic `hrtime` sleep loop in `InngestBench/workloads.mjs`; zero product code changes) |
| Host SKU and CPU | Azure `Standard_FX8mds_v2`, `Intel(R) Xeon(R) Platinum 8573C`, 8 vCPUs (4 physical cores), 165 GiB RAM, local NVMe (`ext4`) |
| CPU pinning (`lscpu -e=CPU,SOCKET,CORE`) | Store CPUs `0,2` (physical cores 0 and 1); Worker CPUs `4,6` (physical cores 2 and 3); zero shared physical cores; `--block-cooldown-seconds 10` |
| Durability and store limits | PostgreSQL 16 (`fsync=on`, 8 GiB container memory limit); Restate 1.8.1 (8 GiB shared server + RocksDB + page cache limit, default 24 partitions, 2 GiB RocksDB memory) |
| `pg_test_fsync` calibration (single 8 KiB write, `cgroup-cpuset`) | `open_datasync`: `44 us` (`22,497–22,592 ops/s`); `fdatasync`: `44–45 us` (`22,217–22,533 ops/s`); `fsync`: `45–47 us` (`21,430–22,269 ops/s`); `open_sync`: `45–46 us` (`21,586–22,004 ops/s`) |
| Runtime and container digests | `.NET 10.0.116`, `go1.26.0`, `Node v22.24.0`, `postgres:16@sha256:8c56a5f8982c`, `restate:1.8.1@sha256:31b1842591e1`, `inngest@sha256:f4d2774e65fc` (SDK `4.28.0`), `redis@sha256:e4ee3e03ce8f`, `rabbitmq:4-alpine@sha256:8080b109cf21` |
| Preflight gates | Gate 1 (`--profile smoke --repeats 1`, Suites A–D): exit 0, all 8 driver barrier probes verified. Gate 2 (full-size risk subset): exit 0 after `49f284df` timer fix. |

### Session Accounting and Chance-Verdict Disclosure

Each paired comparison uses a five-round exact sign interval at 93.75% per-verdict coverage and requires at least a 5% median effect (`min_effect = 0.05`) to report `better` or `worse`; all other paired cells report `no difference shown`.

| Session | UTC Window | Qualified Rounds | Resumes / Superseded Rounds | Summary Cells | Paired Verdicts | Expected Wrong by Chance (93.75%) |
| --- | --- | ---: | --- | ---: | ---: | ---: |
| `suite-b` | `2026-12-29 20:46` – `2026-12-30 00:34` | 5/5 | None | 42 | 15 | 0.9375 |
| `suite-c` | `2026-12-30 00:35` – `2026-12-30 10:04` | 5/5 | Resumed once from round 2; superseded initial rounds 2 and 4 (`payload-io-matrix.bifrost.workflow` duplicate handler census failure; see P0 finding below) | 67 | 21 | 1.3125 |
| `suite-d` | `2026-12-30 10:05` – `2026-12-30 12:25` | 5/5 | None | 52 | 6 | 0.3750 |
| `suite-a` | `2026-12-30 12:26` – `2026-12-30 19:52` | 5/5 | Resumed once from round 2; superseded initial round 2 (`fsync` sample `26.8 us` differed by >1.5x from the other four rounds at `42.3–43.3 us`) | 88 | 30 | 1.8750 |
| **Total** | — | **20/20** | **2 resumes / 3 superseded rounds** | **249** | **72** | **4.5000** |

## 2. Deliverable (a): Competitor Evaluation by Topology Bucket

Per invariant `U-20` and [#526](https://github.com/lvlup-sw/bifrost/issues/526), ranked comparisons stay strictly inside symmetric transport buckets:

- `embedded-in-process`: `LevelUp.Bifrost.Durable` (`bifrost`) against in-process Go `DBOS` (`dbos`).
- `http2-server`: `LevelUp.Bifrost.Server` (`bifrost-server`, running on the store CPUs with production HMAC request/callback signing) against HTTP/2 `Restate Go` (`restate`).
- `event-driven-broker`: self-hosted `Inngest` (`inngest`) stands alone in its bucket (`no comparison in this bucket` on 31 cells, `no ratio` on `noisy-neighbor` where it failed to sustain the load).
- `multi-cell-distributed`: Bifrost Revision 14 two-cell workloads stand alone as product-surface measurements.

### Verdict Scorecard Across Suites A–D

| Topology Bucket | Comparison | `better` | `no difference shown` | `worse` | Standalone / No Ratio |
| --- | --- | ---: | ---: | ---: | ---: |
| `embedded-in-process` | Bifrost vs DBOS | **7** | **2** | **29** | 0 |
| `http2-server` | Bifrost.Server vs Restate Go | **3** | **0** | **31** | 4 (3 where Restate excluded; 1 where Bifrost.Server is diagnostic) |
| `event-driven-broker` | Inngest (standalone) | — | — | — | 32 (31 standalone, 1 unsustainable load) |

**Headline reading:** On straight 3-step workflows with small payloads (`saga-0` at depth 128, `payload-io-matrix` at 64 B / 0–10 ms) and embedded agent memoization (`memo-write` 1–20 turns), Bifrost beats both DBOS (up to **4.38x** lower memo-write overhead, **2.27x** higher throughput at 64 B) and Restate Go (**1.17x–1.18x** higher throughput over HTTP/2 despite production signing and PostgreSQL 8 KiB pages). Bifrost also covers architectural capabilities competitors lack or fail: caller-transaction atomic admission (`tx-admit-emit`, where Restate and Inngest are structurally excluded), near-zero-overhead pgvector search (`0.3%–1.8%` vs raw Npgsql), `62.6 ms` HTTP/2 crash takeover (8.2x faster than Restate Go's `512.1 ms` diagnostic arm), and Revision 14 two-cell forwarding and live cutover.

Conversely, this full-suite run exposes clear competitor leads on non-linear fan-out (`fork4`, `fork8`), high-depth scaling (`128 -> 1,024`), zero-delay retries (`saga-retry`), durable timer wake lag (`sleep-timers`), late/early signals and approvals (`B2`), noisy-neighbor quiet-tenant tail latency (`C1`), and large escaped JSON payloads (`32 KiB` in `C2`).

---

### 2.1 Suite B: Timers, Signals, Approvals, and Transactional Outbox

All 15 ranked comparisons in Suite B returned `worse` for Bifrost. Structural exclusions remain a primary product differentiator:

- **Exclusions (`suite-exclusions.csv`):** `restate` and `inngest` are excluded from `tx-admit-emit` and `tx-admit-emit-paced` because neither can join a caller's PostgreSQL transaction (order write and workflow start are two commits). `inngest` is also excluded from `signal-early` because its server drops signals that arrive before a wait.

| Code / Entry | Variant / Depth | Bucket | Bifrost Median | Competitor Median | Paired Ratio [93.75% CI] | Verdict | Store CPU / WAL (Bifrost vs Competitor) |
| --- | --- | --- | ---: | ---: | --- | --- | --- |
| `B1 sleep-timers` | `d=2048`, `200/s` | Embedded | `57.59 ms` | DBOS `1.22 ms` | `0.021x` `[0.019, 0.021]` | worse | `5.39` vs `1.01 ms`; `7,657` vs `3,216 B` |
| `B1 sleep-timers` | `d=2048`, `2000/s` | Embedded | `75.51 ms` | DBOS `19.84 ms` | `0.263x` `[0.245, 0.385]` | worse | `3.43` vs `1.09 ms`; `7,533` vs `3,203 B` |
| `B1 sleep-timers` | `d=10000`, `500/s` | Embedded | `98.00 ms` | DBOS `1.21 ms` | `0.012x` `[0.012, 0.014]` | worse | `5.27` vs `0.86 ms`; `7,649` vs `3,278 B` |
| `B1 sleep-timers` | `d=2048`, `200/s` | HTTP/2 | `106.57 ms` | Restate `3.72 ms` | `0.035x` `[0.031, 0.036]` | worse | `7.64` vs `1.90 ms`; `7,398` vs `4,543 B` |
| `B1 sleep-timers` | `d=2048`, `2000/s` | HTTP/2 | `162.00 ms` | Restate `7.67 ms` | `0.052x` `[0.039, 0.057]` | worse | `6.04` vs `1.60 ms`; `7,685` vs `4,476 B` |
| `B1 sleep-timers` | `d=10000`, `500/s` | HTTP/2 | `111.20 ms` | Restate `3.71 ms` | `0.032x` `[0.032, 0.035]` | worse | `4.87` vs `1.93 ms`; `7,698` vs `4,416 B` |
| `B2 signal-late` | `d=2048` (`p99_ms`) | Embedded | `20.57 ms` | DBOS `2.39 ms` | `0.106x` `[0.084, 0.186]` | worse | `6.99` vs `1.57 ms`; `7,938` vs `4,182 B` |
| `B2 signal-late` | `d=2048` (`p99_ms`) | HTTP/2 | `9.22 ms` | Restate `4.18 ms` | `0.482x` `[0.358, 0.503]` | worse | `8.53` vs `2.20 ms`; `7,941` vs `4,560 B` |
| `B2 approval` | `d=2048` (`p99_ms`) | Embedded | `20.52 ms` | DBOS `2.57 ms` | `0.128x` `[0.089, 0.150]` | worse | `6.63` vs `1.56 ms`; `7,870` vs `4,317 B` |
| `B2 approval` | `d=2048` (`p99_ms`) | HTTP/2 | `8.02 ms` | Restate `4.27 ms` | `0.560x` `[0.422, 0.596]` | worse | `8.96` vs `2.17 ms`; `7,788` vs `4,525 B` |
| `B2 signal-early` | `d=128` (`runs/s`) | Embedded | `340.6/s` | DBOS `1,309.6/s` | `0.260x` `[0.258, 0.265]` | worse | `4.95` vs `1.52 ms`; `8,459` vs `4,233 B` |
| `B2 signal-early` | `d=128` (`runs/s`) | HTTP/2 | `311.9/s` | Restate `1,581.2/s` | `0.194x` `[0.182, 0.202]` | worse | `6.04` vs `1.26 ms`; `8,700` vs `6,800 B` |
| `B3 tx-admit-emit` | `d=128` (`runs/s`) | Embedded | `874.0/s` | DBOS `2,898.3/s` | `0.303x` `[0.300, 0.321]` | worse | `1.96` vs `0.61 ms`; `10,908` vs `3,130 B` |
| `B3 tx-admit-emit` | `d=1024` (`runs/s`) | Embedded | `661.3/s` | DBOS `3,167.1/s` | `0.213x` `[0.203, 0.219]` | worse | `2.52` vs `0.59 ms`; `10,964` vs `3,156 B` |
| `B3 tx-admit-emit-paced` | `d=25` (`p99_ms`) | Embedded | `18.01 ms` | DBOS `13.60 ms` | `0.757x` `[0.725, 0.785]` | worse | `9.41` vs `1.62 ms`; `9,356` vs `2,974 B` |

**Standalone, diagnostic, and matrix context for Suite B:**

- **Zero-slot parking verified:** All engines proved `parked_peak = 2,048` / `10,000` with `parked_slots = 0` on `sleep-timers`, `signal-late`, and `approval`.
- **Timer mechanics (`matrix.json`):** DBOS runs its sleep timer in worker memory after one durable checkpoint, explaining its `1.2 ms` lag at 200/s and 500/s. Bifrost persists timers in PostgreSQL and wakes them by database sweep; `Bifrost.Server` adds the commit of the pre-sleep step because portable expressions have no clock. Inngest rounds delays to seconds and degraded to `998 ms` (`200/s`), `6,090 ms` (`2000/s`), and `15,444 ms` (`10k @ 500/s`) with `93–97 KiB` WAL/run.
- **Approval semantics:** DBOS has no approval primitive and sends an unchecked decision message, whereas Bifrost enforces and stores actor, decision identity, and status. Notably, **`Bifrost.Server` (`8.02 ms` approval, `9.22 ms` signal-late) beat Embedded Bifrost (`20.52 / 20.57 ms`) by 2.2x–2.6x** at p99.
- **Transactional outbox (`B3`):** In `http2-server`, `Bifrost.Server` runs standalone (`635.0/s` at d=128, `564.0/s` at d=1024, `9.09 ms` paced p99 — faster than Embedded's `18.01 ms` and DBOS's `13.60 ms` in another bucket) because Restate is excluded. Embedded Bifrost (`874 / 661 runs/s`) outperformed its own legacy integration diagnostics by **8.3x–10.9x** over `bifrost-wolverine-tx-admit-emit` (`80 / 80 runs/s`, `14.6 KiB` WAL) and **1.8x–4.5x** over `bifrost-rabbitmq-tx-admit-emit` (`474 / 148 runs/s`, `13.1 KiB` WAL). DBOS leads embedded throughput because its outbox row commits inside the step checkpoint (`3.13 KiB` WAL), whereas Embedded Bifrost commits the message with terminal state and relays the application outbox row in a later commit (`10.9 KiB` WAL, `16.4` statements/run), and Server holds a pool-row lock until the caller transaction commits.

---

### 2.2 Suite C: Multi-Tenant Fairness, Payload/IO Matrix, Search, Schedules, and Crash Takeover

#### C1: Noisy Neighbor (`d=5,000`, `quiet_p99_ms`)

| Arm | Bucket | Role | `quiet_p50_ms` | `quiet_p99_ms` | `noisy_per_s` | Jain | Store CPU / WAL |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| `bifrost-c1-tenant-cap-noisy-neighbor` | Embedded | ranked | `149.8 ms` | `2,359.4 ms` `[720, 7,496]` | `364.6/s` | `0.999999` | `2.69 ms` / `6,777 B` |
| `bifrost-c1-fifo-noisy-neighbor` | Embedded | control | `344,612 ms` | `566,611 ms` | `80.0/s` | — | `16.87 ms` / `7,311 B` |
| `bifrost-c1-relaxed-noisy-neighbor` | Embedded | diagnostic | `129,665 ms` | `246,820 ms` | `4.05/s` | `0.9746` | `18.24 ms` / `7,428 B` |
| `bifrost-c1-keyed-relaxed-noisy-neighbor` | Embedded | diagnostic | `143,065 ms` | `260,846 ms` | `3.35/s` | `0.8313` | `20.65 ms` / `7,915 B` |
| `dbos-c1-global-partition-noisy-neighbor` | Embedded | ranked | `60.3 ms` | `211.4 ms` `[205, 220]` | `579.4/s` | `1.0000` | `1.14 ms` / `3,432 B` |
| `dbos-c1-worker-partition-noisy-neighbor` | Embedded | diagnostic | `49.6 ms` | `199.6 ms` | `664.8/s` | `1.0000` | `1.03 ms` / `3,550 B` |
| `bifrost-server-c1-tenant-cap-noisy-neighbor` | HTTP/2 | diagnostic | `297.4 ms` | `1,702.1 ms` `[1,604, 2,027]` | `412.0/s` | `0.999999` | `2.88 ms` / `6,736 B` |
| `restate-go-c1-tenant-scope-noisy-neighbor` | HTTP/2 | ranked | `23.5 ms` | `28.6 ms` `[28.1, 29.8]` | `1,361.0/s` | `0.999998` | `0.79 ms` / `2,673 B` |
| `inngest-c1-tenant-key-noisy-neighbor` | Broker | ranked | `29,323 ms` | `32,494.7 ms` (unsustained) | `187.8/s` | — | `8.61 ms` / `56,269 B` |

- Bifrost's tenant cap cuts quiet-tenant p99 by **240x** over unisolated FIFO (`566.6 s -> 2.36 s`) with `Jain = 0.999999`, and Inngest failed to sustain the load (`no ratio`).
- However, in `embedded-in-process`, Bifrost (`2,359.4 ms`, with wide `720–7,496 ms` round spread) lost to DBOS global-partition (`211.4 ms`, paired ratio `0.093x` `[0.028, 0.305]`, verdict `worse`). In `http2-server`, Restate Go (`28.6 ms`, `1,361 noisy/s`) ran unranked because `Bifrost.Server` lacks a public server-pool tenant-cap option (the diagnostic arm sets it through internals and also pays mTLS + signing).

#### C2: Payload and Handler-I/O Matrix (`d=128`, `runs_per_s`)

| Variant (`kind`, `bytes`, `delay`) | Embedded: Bifrost vs DBOS | Embedded Ratio [CI] / Verdict | HTTP/2: Server vs Restate Go | HTTP/2 Ratio [CI] / Verdict | Inngest (Standalone) |
| --- | --- | --- | --- | --- | ---: |
| `json`, `64 B`, `0 ms` | **`5,094.8`** vs `2,241.1` | **`2.27x`** `[2.27, 2.47]` **better** | **`3,176.8`** vs `2,717.8` | **`1.17x`** `[1.16, 1.18]` **better** | `192.4/s` |
| `json`, `64 B`, `10 ms` | **`2,660.1`** vs `2,262.3` | **`1.17x`** `[1.16, 1.20]` **better** | **`2,237.2`** vs `2,054.4` | **`1.08x`** `[1.08, 1.12]` **better** | `191.9/s` |
| `json`, `64 B`, `50 ms` | `785.8` vs `821.6` | `0.96x` `[0.95, 0.97]` no diff | `776.2` vs `818.2` | `0.95x` `[0.94, 0.96]` worse | `191.3/s` |
| `json`, `4 KiB`, `0 ms` | **`1,891.5`** vs `1,762.5` | **`1.08x`** `[1.00, 1.10]` **better** | `1,041.2` vs `2,165.6` | `0.48x` `[0.47, 0.49]` worse | `155.4/s` |
| `json`, `4 KiB`, `10 ms` | `1,600.3` vs `1,736.7` | `0.93x` `[0.91, 0.94]` worse | `984.8` vs `1,769.4` | `0.56x` `[0.54, 0.59]` worse | `156.5/s` |
| `json`, `4 KiB`, `50 ms` | `706.7` vs `799.1` | `0.89x` `[0.88, 0.90]` worse | `636.7` vs `806.0` | `0.79x` `[0.78, 0.81]` worse | `156.8/s` |
| `json`, `32 KiB`, `0 ms` | `244.3` vs `717.0` | `0.34x` `[0.33, 0.36]` worse | `168.0` vs `966.2` | `0.17x` `[0.17, 0.18]` worse | `76.4/s` |
| `json`, `32 KiB`, `10 ms` | `322.6` vs `709.4` | `0.45x` `[0.44, 0.46]` worse | `166.9` vs `926.2` | `0.18x` `[0.18, 0.18]` worse | `76.8/s` |
| `json`, `32 KiB`, `50 ms` | `282.1` vs `534.0` | `0.54x` `[0.49, 0.54]` worse | `164.4` vs `697.1` | `0.24x` `[0.23, 0.24]` worse | `76.8/s` |
| `random`, `32 KiB`, `0 ms` | `452.9` vs `579.6` | `0.77x` `[0.76, 0.83]` worse | `189.6` vs `830.1` | `0.23x` `[0.22, 0.23]` worse | `77.9/s` |

The `json` vs `random` contrast at 32 KiB is a direct diagnostic signal: Embedded Bifrost runs **1.85x faster** on incompressible `random` (`452.9/s`, `144.7 KiB` WAL, `wcpu = 0.86 ms`) than on compressible `json` (`244.3/s`, `49.7 KiB` WAL, **`wcpu = 5.24 ms`** — **6.07x higher worker CPU**!). Section 3 traces this directly to JSON quote escaping and `CanonicalJsonDigest`.

#### C3: Run Search, Schedules, and Crash Takeover (Product Surfaces & Unranked Diagnostics)

- **`run-search` (Bifrost embedded, active write load):** `25.64 ms` p95 (`18.35 ms` p50, `30.53 ms` p99) at 250,000 history runs; `117.86 ms` p95 (`91.86 ms` p50) at 1,000,000 history runs (`0.47–0.51 ms` store CPU/unit).
- **`schedules` (Bifrost embedded, Quartz 1s wake + missed-occurrence replay):** `22.47 ms` p99 (`3.86 ms` p50, `13.40 ms` p95), `14.0` commits/unit, `19.3 KiB` WAL/unit.
- **`crash-takeover` (`d=64`, unranked — different detection paths):**
  - **`bifrost-server-c3-crash-takeover` (HTTP/2): `62.61 ms`** (`[45.2, 66.0 ms]`) — detects closed worker connection immediately without waiting for lease expiry (**8.2x faster than `restate-go` at `512.12 ms`**, **16.3x faster than `inngest` at `1,022.59 ms`**).
  - `bifrost-c3-crash-takeover` (Embedded): `4,857.89 ms` (waits for 5 s lease expiry across independent embedded processes) vs `dbos-c3-supervised-restart-crash-takeover` at `182.19 ms` (supervised restart recovery).

---

### 2.3 Suite D: Agent Memoization, Vector Search, and Revision 14 Multi-Cell

#### D1: Memo Write (Ranked), Memo Replay (Diagnostic), and Agent Stream

| Turns | Embedded `memo-write` (Bifrost vs DBOS) | Paired Ratio [CI] / Verdict | HTTP/2 `memo-write` (Server vs Restate Go) | Paired Ratio [CI] / Verdict | Inngest (Standalone) |
| ---: | --- | --- | --- | --- | ---: |
| `1` | **`4.95 ms`** vs `21.08 ms` | **`4.25x`** `[3.69, 4.59]` **better** | `14.19 ms` vs `11.24 ms` | `0.82x` `[0.68, 0.83]` worse | `0.34 ms` (`8.43 ms` scpu) |
| `5` | **`3.25 ms`** vs `14.24 ms` | **`4.38x`** `[4.22, 4.45]` **better** | `17.11 ms` vs `8.53 ms` | `0.51x` `[0.48, 0.71]` worse | `10.94 ms` (`10.9 ms` scpu) |
| `20` | **`4.45 ms`** vs `12.74 ms` | **`2.87x`** `[2.44, 3.26]` **better** | `15.25 ms` vs `7.50 ms` | `0.49x` `[0.47, 0.50]` worse | `23.70 ms` (`19.6 ms` scpu) |

- **`memo-replay` (`d=64`, diagnostic — different transfer models):** When the server pushes stored memos with the invocation, **`Bifrost.Server` beats Restate Go at 1 and 5 turns** (`0.0178` vs `0.0383 ms` at 1 turn; `0.0654` vs `0.0729 ms` at 5 turns) and reaches `0.299 ms` vs `0.182 ms` at 20 turns (Inngest: `0.084 / 0.219 / 5.084 ms`). On database-read replay, Embedded Bifrost (`4.59 / 15.19 / 45.70 ms`) is **1.9x–7.8x faster than DBOS** (`35.98 / 50.29 / 88.36 ms`, cold restart).
- **`agent-stream` (Bifrost embedded surface, `d=128`):** **`689.75 runs/s`** (`[688.4, 694.0]`), `0.174` commits/run, `3,357 B` WAL/run, `0.35 ms` store CPU, `0.51 ms` worker CPU.

#### D2: pgvector Search vs Plain Npgsql Control (`100,000` vectors)

| Query Mode | `ef_search` | Bifrost `p95_ms` (Recall) | Raw Npgsql Control `p95_ms` (Recall) | Overhead Delta |
| --- | ---: | ---: | ---: | ---: |
| Unfiltered | `40` | `0.815 ms` (`0.9377`) | `0.801 ms` (`0.9357`) | `+14.8 us` (`+1.8%`) |
| Unfiltered | `100` | `1.340 ms` (`0.9817`) | `1.326 ms` (`0.9814`) | `+14.0 us` (`+1.1%`) |
| Unfiltered | `200` | `2.194 ms` (`0.9949`) | `2.188 ms` (`0.9948`) | `+6.4 us` (`+0.3%`) |
| Filtered | `40` | `2.116 ms` (`0.8885`) | `2.118 ms` (`0.8881`) | `-1.8 us` (`-0.1%`) |
| Filtered | `100` | `2.302 ms` (`0.9381`) | `2.310 ms` (`0.9374`) | `-7.6 us` (`-0.3%`) |
| Filtered | `200` | `2.282 ms` (`0.9746`) | `2.274 ms` (`0.9747`) | `+7.7 us` (`+0.3%`) |

Bifrost's vector store adds effectively zero measurable latency (`-8` to `+15 us`) over the exact same SQL run directly through `Npgsql`, with identical recall and store CPU (`0.58–1.67 ms`).

#### D3: Revision 14 Two-Cell Distributed Workloads (`Bifrost.Server`)

| Workload | Depth | Metric | Median [Min, Max] | `p50` / `p95` | Commits / WAL / Store CPU |
| --- | ---: | --- | ---: | --- | --- |
| `forward-reply` | `25` | `p99_ms` | `13.15 ms` `[12.59, 14.99]` | `7.08` / `9.90 ms` (`delivery_lag_p99 = 3.24 ms`) | `20.9` cmt / `9,431 B` / `12.87 ms` |
| `escrow-transfer` | `128` | `p99_ms` | `946.15 ms` `[891.6, 957.7]` | `732.4` / `882.5 ms` | `3.19` cmt / `55,155 B` / `4.30 ms` (`db_ms = 35.5 ms`) |
| `drained-cutover` | `20` | `max_ms` | `67.35 ms` `[58.91, 75.17]` | `27.62` / `42.76 ms` (mTLS + signing) | `9.44` cmt / `4,920 B` / `11.67 ms` |
| `cell-crash` | `64` | `takeover_ms` | `5,125.5 ms` `[5,051, 5,141]` | `5,125.5` / `5,248.6 ms` (includes cold cell start) | `132.7` cmt / `9,414 B` / `68.08 ms` |

---

### 2.4 Suite A: Non-Linear Workflows (Fork/Join, Branch/Loop, Sagas)

Exclusion: `inngest` is excluded from `saga-retry` (enforces a minimum 1 s retry delay where the profile asks for 0 ms).

| Code / Entry | Depth | Metric | Embedded: Bifrost vs DBOS (Ratio [CI], Verdict) | HTTP/2: Server vs Restate Go (Ratio [CI], Verdict) | Inngest (Standalone) |
| --- | ---: | --- | --- | --- | ---: |
| `A1 fork4` | `128` | `runs/s` | `357.5` vs `501.8` (`0.71x` `[0.65, 0.73]`, worse) | `261.4` vs `751.8` (`0.35x` `[0.33, 0.37]`, worse) | `55.2/s` |
| `A1 fork4` | `1024` | `runs/s` | `346.8` vs `503.3` (`0.69x` `[0.61, 0.75]`, worse) | `252.2` vs `876.3` (`0.29x` `[0.28, 0.35]`, worse) | `54.6/s` |
| `A1 fork8` | `128` | `runs/s` | `194.8` vs `276.3` (`0.71x` `[0.52, 0.72]`, worse) | `123.2` vs `475.6` (`0.26x` `[0.22, 0.26]`, worse) | `34.3/s` |
| `A1 fork8` | `1024` | `runs/s` | `76.3` vs `266.2` (`0.29x` `[0.29, 0.30]`, worse) | `80.6` vs `497.9` (`0.16x` `[0.15, 0.17]`, worse) | `32.9/s` |
| `A2 branch-loop` | `128` | `runs/s` | `1,492.3` vs `1,586.3` (`0.95x` `[0.93, 1.00]`, worse) | `879.7` vs `1,857.8` (`0.47x` `[0.46, 0.58]`, worse) | `130.9/s` |
| `A2 branch-loop` | `1024` | `runs/s` | `1,497.5` vs `1,580.8` (`0.95x` `[0.88, 0.97]`, worse) | `1,039.3` vs `2,435.0` (`0.43x` `[0.41, 0.44]`, worse) | `130.3/s` |
| `A3 saga-0` | `128` | `runs/s` | **`4,047.8`** vs `2,245.5` (**`1.79x`** `[1.77, 1.85]`, **better**) | **`3,185.7`** vs `2,693.7` (**`1.18x`** `[1.16, 1.20]`, **better**) | `194.4/s` |
| `A3 saga-0` | `1024` | `runs/s` | `2,011.2` vs `2,242.6` (`0.91x` `[0.82, 1.12]`, no diff) | `2,124.3` vs `3,294.5` (`0.65x` `[0.62, 0.66]`, worse) | `194.2/s` |
| `A3 saga-retry` | `128` | `runs/s` | `1,445.3` vs `2,253.4` (`0.64x` `[0.62, 0.65]`, worse) | `1,655.5` vs `2,521.8` (`0.65x` `[0.65, 0.67]`, worse) | excluded |
| `A3 saga-retry` | `1024` | `runs/s` | `1,099.3` vs `2,235.3` (`0.49x` `[0.45, 0.54]`, worse) | `1,456.1` vs `3,154.8` (`0.46x` `[0.44, 0.48]`, worse) | excluded |
| `A3 saga-compensate` | `128` | `runs/s` | `1,899.0` vs `2,245.8` (`0.85x` `[0.83, 0.85]`, worse) | `1,421.4` vs `2,709.3` (`0.53x` `[0.50, 0.55]`, worse) | `185.5/s` |
| `A3 saga-compensate` | `1024` | `runs/s` | `1,621.9` vs `2,248.9` (`0.73x` `[0.65, 0.80]`, worse) | `1,403.3` vs `3,310.0` (`0.42x` `[0.41, 0.45]`, worse) | `185.7/s` |
| `A1 fork4-paced` | `25/s` | `p99_ms` | `31.03` vs `5.97 ms` (`0.20x` `[0.19, 0.22]`, worse) | `45.82` vs `11.14 ms` (`0.24x` `[0.23, 0.25]`, worse) | `396.0 ms` |
| `A2 branch-loop-paced` | `25/s` | `p99_ms` | `33.43` vs `4.68 ms` (`0.14x` `[0.13, 0.16]`, worse) | `46.13` vs `10.80 ms` (`0.23x` `[0.21, 0.25]`, worse) | `781.2 ms` |
| `A3 saga-0-paced` | `25/s` | `p99_ms` | `13.15` vs `2.57 ms` (`0.20x` `[0.16, 0.24]`, worse) | `7.48` vs `5.91 ms` (`0.80x` `[0.61, 0.81]`, worse) | `294.0 ms` |

**Important diagnostic-arm findings in Suite A:**

- **Signing is not the `fork4` bottleneck:** `bifrost-server-wf-fork4-unsigned` (`260.4 / 254.8 runs/s`, `scpu 5.55 / 6.58 ms`, `wcpu 0.154 / 0.168 ms`) is within 1% of signed production `bifrost-server-wf-fork4` (`261.4 / 252.2 runs/s`, `scpu 5.61 / 6.77 ms`, `wcpu 0.208 / 0.221 ms`). Production signing + disabling duplex sessions costs ~`0.054 ms/run` of worker CPU (~25% of worker CPU), while the cell is 96% store-CPU bound (`5.6–6.8 ms/run` across ~9 commits and `23.6 KiB` WAL).
- **DBOS direct vs queued dispatch:** DBOS's ranked arm launches children directly in-process via `RunWorkflow` (no queue, no cross-worker handoff). When DBOS routes through queues (`dbos-wf-fork4-queued`), throughput drops to `410.4` (d=128) and `312.1 runs/s` (d=1024 — **behind Embedded Bifrost's `346.8 runs/s`**), and `dbos-wf-fork4-paced-queued` jumps to **`37.52 ms` p99** (**behind Embedded Bifrost's `31.03 ms`**). Under stock SDK queue defaults (`dbos-stock-wf-saga-0`, 1 s poll), DBOS drops to `128.0 / 938.7 runs/s` (vs Embedded Bifrost `4,047.8 / 2,011.2 runs/s`). Conversely, `dbos-wf-fork4-steps` (`1,290.6/s`) and `dbos-wf-fork8-steps` (`840.0/s`) show how much cheaper in-run parallel steps are than spawning full child workflows.
- **Restate partition count:** `restate-go-wf-fork4-partitions4` (`887.9 / 866.8 runs/s`) is 18% faster than vendor-default 24 partitions (`751.8 / 876.3`) at d=128 on 2 store vCPUs.
- **Inngest stock vs tuned:** `inngest-stock-wf-saga-0` (`78.1 / 77.1 runs/s`) is 2.5x slower than tuned `inngest-wf-saga-0` (`194.4 / 194.2 runs/s`).

## 3. Deliverable (b): Ranked Optimization & Reliability Backlog

The table below ranks concrete targets backed by raw session telemetry and cross-references open items in [#616](https://github.com/lvlup-sw/bifrost/issues/616) to separate net-new work from existing workstreams.

| Rank | Priority | Target & Primary Evidence | Telemetry Signal | Status vs `#616` |
| --- | --- | --- | --- | --- |
| 1 | **P0 (Reliability)** | **Duplicate fused-step execution in embedded `payload-io-matrix`** (`suite-c` failed rounds 2 & 4) | 2/7 attempts executed `carry-2`/`carry-3` (28 consecutive runs `32868..32895` at 4 KiB/0 ms) or `carry-1`/`carry-2` (30 consecutive runs `7413..7442` at 64 B/50 ms) twice under `lease_s=30`, with exact terminal state | **Net-new** (correctness prerequisite) |
| 2 | **P1 (High ROI)** | **Escaped-JSON CPU explosion & Server WAL amplification on large payloads** (`C2 payload-io-matrix`) | Embedded 32 KiB `json` vs `random`: `wcpu 5.24 vs 0.86 ms` (**6.07x**), `244 vs 453 runs/s` despite 3x smaller WAL (`49.7 vs 144.7 KiB`). Server 32 KiB `json`: `scpu 12.28 ms`, `wcpu 3.65 ms`, `168 runs/s`; Server 32 KiB `random` writes `358 KiB` WAL vs Embedded `144.7 KiB` (**2.47x**) | **Extends `#616` WS-5** (`CanonicalJsonDigest` / `WireJson`); net-new `JavaScriptEncoder` + Server WAL finding |
| 3 | **P1 (High ROI)** | **Depth-scaling SQL CPU cliff (`d=128 -> d=1024`)** (`A1 fork8`, `A3 saga-0`, `A1 fork4`) | Embedded `fork8`: `194.8 -> 76.3/s` (**-61%**), `scpu 6.81 -> 17.06 ms` (**2.50x**); Embedded `saga-0`: `4,047.8 -> 2,011.2/s` (**-50%**), `scpu 0.300 -> 0.599 ms` (**2.00x**); Server `fork8`: `scpu 10.73 -> 21.71 ms` (**2.02x**) with **flat `cmt` and `walB`** | **Net-new** (not covered in `#616` WS-2/WS-4) |
| 4 | **P1 (High ROI)** | **Zero-delay retry fast-path fallout (`A3 saga-retry`)** | 10% retry rate cuts Embedded throughput **-64%** (`4,047.8 -> 1,445.3/s`) and raises `scpu` **3.68x** (`0.300 -> 1.105 ms`), `walS` **3.10x** (`0.060 -> 0.187`), slower even than `saga-compensate` (`1,899/s`). Server drops `-48%` (`3,186 -> 1,656/s`) | **Net-new** |
| 5 | **P1 (High ROI)** | **Timer wake lag and store sweep cost (`B1 sleep-timers`)** | Embedded `wake_lag_p99 = 57.6–98.0 ms` (`scpu 3.43–5.39 ms`); Server `106.6–162.0 ms` (`scpu 4.87–7.64 ms`) vs DBOS `1.2–19.8 ms` and Restate `3.7–7.7 ms` | **Net-new** |
| 6 | **P1 (High ROI)** | **~10 ms embedded paced-latency floor & unbatched signals (`A1–A3 paced`, `B2`)** | Embedded p99 is **1.8x–2.6x slower than Server** on `saga-0-paced` (`13.15 vs 7.48 ms`), `signal-late` (`20.57 vs 9.22 ms`), `approval` (`20.52 vs 8.02 ms`), `tx-admit-emit-paced` (`18.01 vs 9.09 ms`). `signal-early` runs `7.43` (Embedded) / `12.97` (Server) commits/run (`341 / 312 runs/s` vs DBOS `1,310`, Restate `1,581`) | **Extends `#616` WS-4** (`PostgresWakeNotifier` / `#676`); net-new signal batching |
| 7 | **P2 (Med-High)** | **Noisy-neighbor quiet-tenant tail latency & public Server tenant cap (`C1`)** | Embedded tenant-cap `quiet_p99 = 2,359 ms` (wide `720–7,496 ms` range, `scpu 2.69 ms`), Server `1,702 ms` (diagnostic only — no public server-pool tenant-cap API) vs DBOS `211 ms` (`1.14 ms` scpu) and Restate `28.6 ms` | **Overlaps `#616` WS-1 / WS-4 / `#728`**; net-new Server public API |
| 8 | **P2 (Med-High)** | **Caller-tx outbox commit count, WAL volume, and Server pool-row lock (`B3 tx-admit-emit`)** | Embedded `874 / 661 runs/s` (`16.4` stmts, `10.9 KiB` WAL vs DBOS `2,898 / 3,167/s`, `3.13 KiB` WAL); Server `635 / 564 runs/s` holds pool row lock until caller tx commits and refuses `End.Emit` | **Net-new** |
| 9 | **P2 (Med-High)** | **Child-fork commit & WAL amplification (`A1 fork4`, `A1 fork8`)** | Embedded `23.9–24.2 KiB` WAL (fork4) / `39.4 KiB` (fork8); Server `8.98` / `14.1` commits/run (`scpu 5.6–21.7 ms`) vs DBOS `16.3 / 29.9 KiB` and Restate `14.3 / 25.4 KiB` | **Extends `#616` WS-2** (fork/child lane batching) |
| 10 | **P2 (Medium)** | **`Bifrost.Server` `memo-write` store CPU (`D1`), R14 `escrow-transfer` (`D3`), and 1M `run-search` (`C3`)** | Server `memo-write` `14.2–17.1 ms` (`scpu 5.51 ms` at 20 turns vs Embedded `2.18 ms`); `escrow-transfer` `946.2 ms` p99 (`55.2 KiB` WAL, `35.5 ms` db_ms); `run-search` `117.9 ms` p95 at 1M runs | **Net-new** |

### Root-Cause Notes on Top Net-New Findings

1. **P0 — Embedded Fused-Batch Duplicate Execution (`suite-c` failed rounds 2 & 4):** In `payload-io-matrix.bifrost.workflow`, 28 consecutive runs (`32868..32895`, `4 KiB / 0 ms`) executed `carry-2` and `carry-3` twice, and 30 consecutive runs (`7413..7442`, `64 B / 50 ms`) executed `carry-1` and `carry-2` twice, while every run reached the exact terminal state and `lease_s` was 30 s (longer than the entire 22 s cell). The signature — ~28–30 consecutive runs duplicating two adjacent steps — points to a race between in-memory direct handoff (`DirectStepExecutionService.Handoff.cs` / `WorkflowKernel.Handoffs.cs`) and PostgreSQL `PoolPump` claim/reclaim (`DirectStepExecutionService.Pump.cs`) causing a batch of handed-off visits to be dispatched twice. Reproduce under stress with `payload-io-matrix` and add an invariant test before optimizing the fused path.
2. **P1 — Escaped JSON CPU Explosion (`CanonicalJsonDigest.cs` & `JavaScriptEncoder`):** In `SuitePayload.cs`, `payload_kind=json` repeats `"\"status\":\"open\","` for 75% of the string (~4,096 embedded `"` characters at 32 KiB), while `random` uses `[A-Za-z0-9-_]`. Three compounding costs hit `json` and skip `random`:
   - Default `JsonSerializerOptions` (`JavaScriptEncoder.Default`) escapes `"` to `\u0022` (6x expansion, turning 32 KiB into ~55+ KiB of JSON across every hop). Switching internal/wire serializers to `JavaScriptEncoder.UnsafeRelaxedJsonEscaping` (already used by `PooledJsonWriterScope.CanonicalRelaxedOptions`) avoids the 6x expansion.
   - [`CanonicalJsonDigest.JsonbPreservesValue`](../../../src/Bifrost.Durable/Workflow/Execution/CanonicalJsonDigest.cs#L103-L109) checks `rawString.IndexOf((byte)'\\') < 0` and falls back to allocating a full UTF-16 `element.GetString()` whenever any backslash exists, just to search for `\0`. Scanning raw UTF-8 for `\u0000` (case-insensitive) eliminates the 64 KiB string allocation completely.
   - [`CanonicalJsonDigest.MatchesHex`](../../../src/Bifrost.Durable/Workflow/Execution/CanonicalJsonDigest.cs#L127-L139) skips its zero-copy `SHA256.HashData(rawUtf8)` fast path whenever `rawUtf8.Contains((byte)'\\')` is true, forcing full `CanonicalJson.WriteTo` re-serialization on every escaped payload.
   - In addition, `Bifrost.Server` writes **2.47x more WAL** than Embedded on 32 KiB `random` (`358.1 KiB` vs `144.7 KiB`) because Server persists the payload across un-elided request/result/state transitions.
3. **P1 — Depth-Scaling SQL CPU Cliff (`128 -> 1,024`):** Between `d=128` and `d=1024`, `commits_per_unit` and `wal_b_per_unit` stay flat on `fork8` (`3.11 -> 3.21` cmt, `39,425 -> 39,368 B`), yet `store_cpu_ms_per_unit` jumps **2.50x** (`6.81 -> 17.06 ms` embedded; `10.73 -> 21.71 ms` server). On `saga-0`, `store_cpu_ms_per_unit` doubles (`0.300 -> 0.599 ms`). Capture `pg_stat_statements` and `EXPLAIN (ANALYZE, BUFFERS)` at `d=1024` on `workflow_run` / `workflow_queue` / `workflow_checkpoint` (checking sequential scans, index bloat on non-HOT updates, and join/sweep filters over 8,192 live child runs).
4. **P1 — Zero-Delay Retry Path (`saga-retry`):** Adding 10% zero-delay retries cuts Embedded throughput by 64% (`4,048 -> 1,445/s`) while DBOS loses 0% and Restate loses 6%. Keep immediate (`delay == 0`) retries inside the fused/batched continuation lane instead of routing them through deadline/queue re-admission and separate commits.
5. **P1 — Timer Sweeps (`sleep-timers`) and Embedded Paced Floor (`B2`, `A1–A3 paced`):** Profile `WorkflowPendingDeadlineSweeper` (`LIMIT 64` paging + poll interval) and `DirectStepExecutionService.PoolPump` (`AvailableSlotsAsync` / `PollInterval` / `WaitForWakeAsync`) under low arrival rates (`25/s`) and 10k parked timers. Eliminating the ~10 ms embedded wake floor should bring Embedded `saga-0-paced`, `signal-late`, `approval`, and `tx-admit-emit-paced` down to or below `Bifrost.Server`'s `7.5–9.2 ms` p99. Adding a clock-aware sleep deadline expression in Server portable programs removes the pre-sleep step commit from `Bifrost.Server` wake lag.
6. **P2 — `tx-admit-emit` & `noisy-neighbor`:** For `tx-admit-emit`, fuse or co-commit the terminal outbox write (cutting Embedded's `16.4` statements / `10.9 KiB` WAL toward DBOS's `3.13 KiB`) and remove the Server caller-transaction pool-row lock + support `End.Emit` on Server. For `noisy-neighbor`, eliminate pool-row contention during tenant-capped rotation (stabilizing the `720–7,496 ms` round variance toward sub-200 ms quiet p99) and expose a public server-pool tenant-cap API so `Bifrost.Server` can compete as a ranked arm.

### Low-ROI / Already-Optimal Areas (Do Not Churn)

- **`D2 vector-search`:** Within `0.3%–1.8%` (`<= 15 us`) of raw `Npgsql` across all six cells. No wrapper optimization needed.
- **`Bifrost.Server` `memo-replay`:** `0.018–0.065 ms` at 1–5 turns (ahead of Restate Go).
- **`Bifrost.Server` `crash-takeover`:** `62.6 ms` (8.2x ahead of Restate Go).
- **`fork4` HMAC signing alone:** Diagnostic arm `bifrost-server-wf-fork4-unsigned` proves signing + duplex disablement costs <1% throughput (`261.4` vs `260.4 runs/s`) because `fork4` is 96% store-CPU bound. Prioritize SQL commit/WAL reduction over signing micro-optimizations.

## 4. Reproduction and Verification Commands

```bash
# Publish qualified sessions to benchmarks/site/src/data/suites.json
for s in suite-a suite-b suite-c suite-d; do
  python3 benchmarks/probes/suite-site-data.py "$HOME/bifrost-sessions/$s" 49f284dfac7e823f1fa710ff15c5166fb1cf2f40
done

# Verify harness, schema, and site data integrity
bash scripts/ci/dispatch-benchmarks.sh python
bash scripts/ci/fast-gates.sh
```
