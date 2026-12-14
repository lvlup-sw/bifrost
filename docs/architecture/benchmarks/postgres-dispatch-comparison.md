# Durable Dispatch Comparison: Bifrost (PostgreSQL 16) vs. Restate, DBOS, Warp, TickerQ, and Hangfire

## v4.2.0 Verified Gate Sessions: Phase 1 Embedded & Gate G3 HTTP/2 Server (2026-12-10)

Every 4.2.0 claim in `README.md` and `docs/src/content/docs/learn/comparison.md` comes from two five-round interleaved benchmark sessions recorded on **2026-12-10** directly against clean 40-character commit SHA **`e9d5dd90f9150188a48677b206b167391c530c72`** (`v4.1.0-rc.7-27-ge9d5dd90`, zero uncommitted changes, zero failed blocks across all five rounds), compared against the calibrated Phase 0 `E1` baseline on **`v4.1.0-rc.7`** (**`0617cf5e44ddee2bfa64f4076528824f9d00b6f6`**) below:

- **Gate G3 symmetric HTTP/2 server session (`e9d5dd90f9150188a48677b206b167391c530c72`):** [summary](postgres-dispatch-2026-12-10-g3-summary.csv) · [every run](postgres-dispatch-2026-12-10-g3-unified.csv) · [latency summary](postgres-dispatch-2026-12-10-g3-latency-summary.csv) · [latency](postgres-dispatch-2026-12-10-g3-latency.csv) · [host & `pg_test_fsync`](postgres-dispatch-2026-12-10-g3-host.json) (`fdatasync`: **1,857.7 ops/s**, **538.0 µs/op**; `fsync`: **2,169.7 ops/s**, **461.0 µs/op**).
- **Phase 1 embedded `.NET` session (`e9d5dd90f9150188a48677b206b167391c530c72`):** [summary](postgres-dispatch-2026-12-10-phase1-summary.csv) · [every run](postgres-dispatch-2026-12-10-phase1-unified.csv) · [latency summary](postgres-dispatch-2026-12-10-phase1-latency-summary.csv) · [latency](postgres-dispatch-2026-12-10-phase1-latency.csv) · [host & `pg_test_fsync`](postgres-dispatch-2026-12-10-phase1-host.json) (`fdatasync`: **2,237.8 ops/s**, **447.0 µs/op**; `fsync`: **1,825.4 ops/s**, **548.0 µs/op**).
- **First-principles roof-line & amortization derivations:** [Theoretical Performance Bounds of Bifrost over PostgreSQL 16+](theoretical-performance-bounds.md).

**Host & transport contract.** 13th Gen Intel Core i9-13900K (Linux 7.3.8, Podman 6.2.1, .NET 11.0.100, Go 1.27.4). The store container (`postgres:16` with `fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, `shared_buffers=1GB`, `max_wal_size=4GB`, or `restate-server` 1.8.1 with loglet WAL fsync on) is pinned to CPUs `0,1` (`4 GiB` RAM); all servers, workers, drivers and SDK endpoints are pinned to CPUs `2,3` (`DOTNET_PROCESSOR_COUNT=2`, `GOMAXPROCS=2`), with `--block-cooldown-seconds 30` between blocks so consumer NVMe volatile-cache flush budgets start identically rested for every engine. Every row below states its **exact transport arm**.

### Gate G3: Symmetric HTTP/2 Server Drain & Three-Step Workflows (`e9d5dd90f9150188a48677b206b167391c530c72`)

| Workload | Engine & arm | Transport arm | 64 (/s) | 2,048 (/s) | 20,000 (/s) | Steps/s at 2,048 | WAL syncs | Commits | WAL bytes | Store + worker CPU ms |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Job drain | **`LevelUp.Bifrost.Server`** (`bifrost-server`) | HTTP/2 loopback | 4,076.4 | **11,702.9** | **14,347.2** | — | **0.0069 / job** | **0.0066 / job** | 1,525.4 / job | **0.0464 + 0.0394** |
| Job drain | Restate 1.8.1 (`restate-default`) | HTTP/2 loopback | **4,475.5** | 10,524.2 | 6,224.7 | — | 0.0563 / job | — | **800.9 / job** | 0.1420 + 0.0928 |
| Job drain | DBOS 1.10.0 (`dbos-default`) | In-process Go | 101.8 | 2,134.4 | 4,458.7 | — | 0.0242 / job | 1.0173 / job | 1,656.7 / job | 0.3353 + 0.0459 |
| Keyed drain (8 keys) | Restate 1.8.1 (`restate-keyed-rules`) | HTTP/2 loopback | 2,870.0 | 11,340.0 | 1,934.7 | — | 0.1450 / job | — | 833.9 / job | 0.2495 + 0.0946 |
| 3-step workflow | Restate 1.8.1 (`restate-workflow`) | HTTP/2 loopback | **3,137.3** | **5,682.6** | **5,249.5** | **17,047.7** | **0.0444 / run** | — | **2,813.4 / run** | **0.2832 + 0.0679** |
| 3-step workflow | **`LevelUp.Bifrost.Server`** (`bifrost-server-workflow`) | HTTP/2 loopback | 816.3 | **1,590.2** | — | **4,770.6** | 0.3945 / run | 0.5425 / run | 12,992.6 / run | 0.8357 + 0.7029 |
| 3-step workflow | DBOS 1.10.0 (`dbos-workflow`) | In-process Go | 92.3 | 1,231.0 | 2,240.3 | 3,693.0 | 0.1279 / run | 4.5815 / run | 3,251.4 / run | 0.7898 + 0.2015 |

### Gate G3: Open-Loop Paced Latency (`e9d5dd90f9150188a48677b206b167391c530c72`)

| Engine & arm | Transport arm | Offered (/s) | Achieved (/s) | Saturated runs | p50 ms | p90 ms | p99 ms | p99.9 ms | max ms | Handler p50 / p99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **`LevelUp.Bifrost.Server`** (`bifrost-server`) | HTTP/2 loopback | 100 | 100.0 | **0/5** | **5.68** | **7.93** | **9.51** | **16.99** | **23.02** | 5.33 / 8.87 |
| Restate 1.8.1 (`restate-latency`) | HTTP/2 loopback | 100 | 100.0 | 0/5 | 8.84 | 34.14 | 43.14 | 52.14 | 54.14 | — |
| DBOS 1.10.0 (`dbos-latency`) | In-process Go | 100 | 103.7 | 0/5 | 529.80 | 930.27 | 1,040.27 | 1,072.40 | 1,080.41 | — |
| Restate 1.8.1 (`restate-latency`) | HTTP/2 loopback | 1,000 | 998.7 | 0/5 | **8.05** | 37.05 | 56.05 | 66.59 | 74.59 | — |
| **`LevelUp.Bifrost.Server`** (`bifrost-server`) | HTTP/2 loopback | 1,000 | 1,000.2 | **0/5** | 11.56 | **17.14** | **23.81** | **31.62** | **41.72** | 11.13 / 23.02 |
| DBOS 1.10.0 (`dbos-latency`) | In-process Go | 1,000 | 1,014.6 | 0/5 | 649.69 | 1,000.01 | 1,104.01 | 1,137.01 | 1,148.01 | — |
| **`LevelUp.Bifrost.Server`** (`bifrost-server`) | HTTP/2 loopback | 4,000 | 3,999.7 | **0/5** | **15.15** | **19.39** | **24.06** | **35.07** | **46.82** | 14.54 / 23.05 |
| Restate 1.8.1 (`restate-latency`) | HTTP/2 loopback | 4,000 | 3,994.4 | 0/5 | 44.08 | 60.58 | 83.69 | 113.21 | 136.46 | — |
| DBOS 1.10.0 (`dbos-latency`) | In-process Go | 4,000 | 2,720.1 | 3/5 | 1,288.01 | 7,581.33 | 10,600.08 | 10,669.83 | 10,677.58 | — |

### Phase 1 Embedded `.NET` Verification Ledger (`e9d5dd90f9150188a48677b206b167391c530c72` vs `E1` `0617cf5e44ddee2bfa64f4076528824f9d00b6f6`)

All Phase 1 cells below run embedded in-process `.NET` (`LevelUp.Bifrost.Durable` over PostgreSQL 16 `fsync=on`):

| Gate / Item | Cell | Target bar | `E1` (`0617cf5e`) | Verified (`e9d5dd90`) | Status |
| --- | --- | --- | ---: | ---: | :---: |
| **Gate G1** (`W2`–`W6`) | `bifrost-workflow`, 2,048 3-step runs | `≥ 2,500 steps/s` (`≥ 833 runs/s`) | 58.0 steps/s (19.3 runs/s) | **3,011.9 steps/s** (`1,004.0 runs/s`, `0.111` commits/step) | PASS |
| **W4** | `Bifrost Fifo` `100/s` open-loop `p50` | `≤ 5.7 ms`, `0/5` sat. | 8.8 ms (2026-12-09) | **5.28 ms** (`p99 8.00 ms`, `0/5` sat.) | PASS |
| **D1** | `Bifrost Fifo` `4,000/s` open-loop `p99` | `0/5` sat., `p99 < 60 ms` | `5/5` saturated | **p50 5.87 ms · p99 10.33 ms** (`4,000.3/s`, `0/5` sat.) | PASS |
| **D2** | `Bifrost Relaxed` & `Fifo` `hosted` 20k | Non-bimodal, `≤ 0.035` commits/job | `0.0639` (`Relaxed`) · `0.0321` (`Fifo`) commits/job | **20,267.5/s** (`Relaxed`, `spread 1.37x`, non-bimodal, `0.0322` commits/job: `PASS`) · **24,064.5/s** (`Fifo`, `9,944.3–24,348.7/s`, `spread 2.45x` bimodal, `0.0162` commits/job) | PARTIAL (bimodal on `Fifo`) |
| **D3** | `Bifrost Fifo` `strict4` 20k | `≥ 1,500 jobs/s` | 1,180.8 jobs/s | **1,715.3 jobs/s** (`Relaxed strict4`: `3,299.5/s`) | PASS |
| **D4** | `Bifrost KeyedRelaxed` `hosted` 20k (8 keys) | `≥ 10,500/s` & `≤ 0.155 ms` store CPU | 7,890.5/s, `0.2222 ms` | **17,208.7 jobs/s**, **0.0954 ms** store CPU/job (`spread 1.18`) | PASS |
| **D5** | `Bifrost Relaxed` 20k WAL bytes/job | `≤ 1,700 B/job` | 2,638.5 B/job | **1,690.3 B/job** (`default`) · **1,287.7 B/job** (`hosted`) · **969.3 B/job** (`Fifo hosted`) | PASS |
| **D6** | `Bifrost Relaxed` `cold` 64 `first_handler_s` | `≤ 8 ms` | ~38 ms | **5.9 ms** (`cold`) · **7.6 ms** (`default`) | PASS |
| **Gate G3** (`S4`, `B1`–`B7`) | `BifrostServer` HTTP/2 loopback vs Restate & DBOS | `≥ 8,500/s` drain, `≥ 2,500 steps/s` wf, `100/s p50 ≤ 5.7 ms`, `4,000/s 0/5 sat. & p99 < 75 ms` | — | **14,347.2/s** drain · **4,770.6 steps/s** wf · **5.68 ms** `100/s p50` · **24.06 ms** `4,000/s p99` (`0/5` sat.) | PASS |

---

## Six-Engine Breadth Session (2026-12-09, pre-4.2.0 commit `6abf46f528e460a4192a2e6e23365b9c3af27c6b`)

Every number in the sections from here up to [Previous session](#previous-session-2026-12-08) comes from one session on 2026-12-09, run against `main` after the allocator stack in #437 merged (PR #459 merge commit `6abf46f528e460a4192a2e6e23365b9c3af27c6b`, recorded on the pre-rebase branch tip `ac3c5f2`): five interleaved rounds of every cell, each engine block on a fresh PostgreSQL container, the engine order shuffled per round. A table cell is the median of five runs, with the slowest and fastest in brackets. ‡ marks a cell whose five runs split into two clusters. For the v4.2.0 Phase 0 baseline calibrated against `v4.1.0-rc.7` (`0617cf5e44ddee2bfa64f4076528824f9d00b6f6`) with `pg_test_fsync` and the #435 supervised-output delta, see [Phase 0 E1 calibration](#phase-0-e1-calibration-and-the-435-supervised-output-delta-2026-12-09).

**Host.** Intel Xeon @ 2.10 GHz, 4 vCPUs (KVM), 16 GiB, Linux 6.18, Docker 29.9, .NET 10.0.405, Go 1.26.0. The store (PostgreSQL 16 or `restate-server`) is pinned to CPUs 0–1 with 4 GiB; every worker, driver and SDK endpoint is pinned to CPUs 2–3 with `DOTNET_PROCESSOR_COUNT=2` / `GOMAXPROCS=2`. The full host record, with each round's engine order and seed, is [postgres-dispatch-2026-12-09-host.json](postgres-dispatch-2026-12-09-host.json).

**Contract.** The drain workload is unchanged from 2026-12-08 (below). Each engine is warm, in the same process, and has drained a 200-job warm-up. For TickerQ, Hangfire, DBOS and the Bifrost `hosted` arm, the backlog is written in a state the engine cannot run and made eligible by one committed transaction, and the clock starts just before that commit. The other Bifrost arms preload the backlog and start the clock at `DrainAsync()`, and Restate starts it when the hold rule is released. Every clock stops when the last completion is durable. PostgreSQL runs with `fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, and a `CHECKPOINT` before every cell. Restate runs the replicated loglet with log-server WAL fsync on. This session adds three measurements, all described in the [suite README](../../../verification/benchmarks/postgres-dispatch/README.md):

- **CPU per job.** The store's CPU comes from its container's cgroup counter, read through SQL, and the worker's from the process's own CPU time. It replaces `db_ms` (statement time, which counts lock waits and misses background work) as the store-cost figure.
- **Durable three-step workflows.** Each run is a workflow of three sequential durable steps, each recorded before the next starts. Restate and DBOS start from a parked backlog. Bifrost's supervisor runs from host start, so its runs are started live through `IWorkflowClient` from 16 producers inside the clock; acceptance takes under 3% of the cell.
- **Paced latency.** Each engine's headline arm runs under open-loop arrivals at 100, 1,000 and 4,000 jobs/s: a 3 s ramp, then 20 s measured. Latency counts from each job's due time to its durable completion, so a slow enqueue or a growing queue counts against the engine. A cell is saturated when completions fall behind arrivals or the median latency doubles across the window. A saturated cell's percentiles describe a queue, so it is not ranked.

**Compare ratios, not absolute rates, across sessions.** The host class is the same as on 2026-12-08, but every engine ran faster this time: Restate `default` +27%, Warp with prefetch +69%, DBOS `default` +62%, Bifrost `Relaxed` +62%. So a change between the two sessions' absolute numbers says nothing about Bifrost alone. Within each session the engines share one host and one order seed.

These numbers are not comparable with the earlier sessions further down this page, which ran on an Intel Core i9-13900K with unpinned workers, one run per cell for most engines, and different clock starts per engine.

## Headline figures (2026-12-09)

- **Throughput.** At 20,000 jobs, **Bifrost `Relaxed` drains 12,576 jobs/s**. That is 2.63× Restate `default` (4,785/s), 1.35× Warp with prefetch (9,290/s), 3.06× DBOS `default` (4,112/s), 4.23× TickerQ `live` (2,972/s) and 45.6× Hangfire's best arm (`w128`, 276/s). With eight keys capped, **Bifrost `KeyedRelaxed` drains 7,362 jobs/s**: 3.21× Restate `keyed-rules` (2,297/s) and 2.58× DBOS `keyed-poll10` (2,849/s).
- **Cost per job.** Bifrost `Relaxed` spends **0.152 ms of CPU per job**, store and worker together. That is less than half of Restate `default` (0.316 ms), 0.27× DBOS `default` (0.557 ms) and 0.18× TickerQ `live` (0.841 ms). Its store alone (0.140 ms) is cheaper than Warp's (0.152 ms). It syncs the WAL 0.032 times per job, against 0.072 for Warp and 0.091 for Restate.
- **Latency under load.** At 4,000 offered jobs/s, **Bifrost `Relaxed` is the only engine that keeps up in all five rounds**, at p50 21.8 ms and p99 66.5 ms. Restate's p50 is 191 ms and its p99 409 ms, and 2 of its 5 runs fell behind. DBOS, TickerQ and Hangfire saturate. At 1,000/s Bifrost's p99 (24.3 ms) is 0.62× Restate's (39.1 ms). At 100/s Restate leads on p50, 5.7 ms against 8.8 ms for Bifrost `Fifo`.
- **Durable workflows are the gap.** On the paved trusted-host path, a three-step Bifrost workflow runs at **23 runs/s (68 steps/s)**, against 3,750 runs/s for Restate and 825 runs/s for DBOS at 2,048 runs. Bifrost spends 676 statements, 108 commits and 48 ms of store CPU per run; DBOS spends 28 statements and 1.6 ms. This is the first item in [Where Bifrost has headroom](#where-bifrost-has-headroom-2026-12-09).

## Persisted completions per second (2026-12-09)

`jobs / drain_seconds`. Keyed arms (`Bifrost KeyedRelaxed`, `restate-keyed-rules`, `dbos-keyed-*`) spread the backlog over eight keys with per-key caps; every other arm runs without key limits. Workflow arms are in the next section.

| Engine | Arm | In flight | 64 jobs (/s) | 2,048 jobs (/s) | 20,000 jobs (/s) |
|---|---|---|---:|---:|---:|
| **Bifrost `Relaxed`** | `default` | 128 | 3,184 (3,048–3,902) | 11,690 (9,098–13,247) | 12,576 (11,125–12,834) |
| **Bifrost `Relaxed`** | `hosted` | 128 | 3,122 (2,667–3,516) | 11,597 (9,010–13,103) | 12,427 (6,047–12,732) ‡ |
| **Bifrost `Relaxed`** | `cold` | 128 | 1,228 (924–1,425) ‡ | 9,066 (8,566–10,888) | 12,269 (9,705–13,110) |
| Warp | `warp-dispatcher-prefetch-w10` | 10 workers + prefetch | 410 (380–426) | 5,291 (3,786–5,535) | 9,290 (8,592–10,227) |
| Warp | `warp-dispatcher-prefetch-default` | 20 workers (default) | 399 (372–417) | 5,687 (5,476–5,694) | 9,114 (8,852–10,216) |
| **Bifrost `Relaxed`** | `window32` | 32 | 2,783 (2,319–3,316) | 9,330 (7,755–9,597) | 8,614 (8,380–9,288) |
| **Bifrost `KeyedRelaxed`** | `cold` | 128 | 888 (776–945) | 7,477 (7,317–8,281) | 7,493 (6,737–7,941) |
| **Bifrost `KeyedRelaxed`** | `default` | 128 | 2,379 (1,969–2,689) | 9,683 (7,362–10,144) | 7,362 (7,195–7,980) |
| **Bifrost `Fifo`** | `cold` | 128 | 1,744 (1,416–1,829) | 6,656 (6,180–7,176) | 7,333 (7,133–7,792) |
| **Bifrost `Fifo`** | `default` | 128 | 4,571 (3,249–5,079) ‡ | 6,786 (6,372–7,469) | 7,301 (6,844–7,500) |
| **Bifrost `Fifo`** | `hosted` | 128 | 3,299 (2,550–4,672) ‡ | 7,273 (5,702–7,975) | 7,287 (6,977–7,834) |
| Warp | `warp-dispatcher-w10` | 10 | 414 (380–426) | 4,284 (3,424–4,430) | 6,052 (4,906–6,134) |
| Warp | `warp-dispatcher-default` | 20 workers (default) | 421 (350–438) | 3,589 (3,409–4,412) | 5,887 (5,235–6,387) |
| Restate | `restate-go-default-p4` | unbounded | 1,671 (1,296–2,844) ‡ | 4,237 (3,360–6,238) ‡ | 5,442 (4,993–5,531) |
| Warp | `warp-dispatcher-prefetch-w4` | 4 workers + prefetch | 391 (352–427) | 3,465 (2,866–3,682) | 5,441 (4,951–5,711) |
| **Bifrost `Fifo`** | `window32` | 32 | 4,238 (3,575–4,354) | 5,272 (4,663–5,591) | 5,308 (4,789–5,504) |
| **Bifrost `KeyedRelaxed`** | `window32` | 32 | 2,771 (2,058–2,949) | 7,688 (5,583–8,085) | 5,185 (4,801–5,318) |
| Restate | `restate-go-default` | unbounded | 2,540 (2,000–3,184) ‡ | 4,152 (1,976–5,710) ‡ | 5,160 (4,056–5,463) |
| Restate | `restate-default-p4` | unbounded | 3,721 (1,492–3,879) ‡ | 6,461 (5,659–7,291) | 4,811 (2,683–5,084) ‡ |
| Restate | `restate-default` | unbounded | 1,888 (1,121–3,033) ‡ | 6,829 (5,928–7,923) | 4,785 (4,478–6,239) |
| **Bifrost `KeyedRelaxed`** | `hosted` | 128 | 2,667 (2,452–3,536) | 10,354 (7,153–11,011) ‡ | 4,697 (3,971–7,966) ‡ |
| DBOS | `dbos-default` | unbounded | 262 (184–669) ‡ | 1,336 (1,307–3,687) ‡ | 4,112 (3,750–4,248) |
| Warp | `warp-dispatcher-w4` | 4 | 395 (347–405) | 2,103 (1,849–2,342) | 3,099 (2,493–3,189) |
| TickerQ | `tickerq-live` | processor count | 709 (576–991) ‡ | 2,140 (2,072–2,392) | 2,972 (2,741–3,128) |
| DBOS | `dbos-keyed-poll10` | 128 | 832 (774–936) | 2,489 (1,838–3,034) ‡ | 2,849 (2,277–3,460) ‡ |
| DBOS | `dbos-keyed-local` | 128 | 951 (765–1,077) | 2,405 (2,142–2,783) | 2,755 (2,433–3,380) |
| Restate | `restate-keyed-rules` | 128 | 2,870 (1,233–3,107) ‡ | 6,797 (5,668–7,856) | 2,297 (2,191–2,630) |
| **Bifrost `Relaxed`** | `strict4` | 4 | 1,698 (1,036–1,839) ‡ | 2,157 (1,955–2,550) | 2,226 (1,890–2,357) |
| DBOS | `dbos-local-w32` | 32 | 1,236 (958–1,569) ‡ | 2,041 (1,984–2,109) | 2,214 (2,167–2,241) |
| Restate | `restate-w128` | 128 | 1,894 (1,488–2,771) ‡ | 6,695 (5,375–7,216) | 2,198 (1,971–2,500) |
| TickerQ | `tickerq-w32` | 32 | 47 (46–51) | 491 (436–590) | 1,001 (796–1,080) |
| TickerQ | `tickerq-strict4` | 4 | 47 (45–50) | 528 (463–592) | 948 (919–978) |
| TickerQ | `tickerq-w128` | 128 | 48 (45–50) | 474 (433–621) | 926 (805–983) |
| TickerQ | `tickerq-default` | processor count | 45 (44–50) | 468 (437–640) | 917 (874–979) |
| Restate | `restate-w32` | 32 | 2,723 (2,591–3,153) | 5,166 (4,420–6,398) | 727 (700–925) |
| **Bifrost `Fifo`** | `strict4` | 4 | 1,304 (856–1,445) ‡ | 805 (648–957) | 667 (626–737) |
| **Bifrost `KeyedRelaxed`** | `strict4` | 4 | 1,262 (1,219–1,342) | 1,289 (1,106–1,524) | 590 (517–618) |
| Restate | `restate-strict4` | 4 | 1,022 (965–1,342) | 1,728 (1,493–1,790) | 464 (458–470) |
| DBOS | `dbos-local-w4` | 4 | 296 (276–300) | 303 (291–311) | 304 (295–307) |
| Hangfire | `hangfire-w128` | 128 | 292 (241–357) | 427 (342–437) | 276 (267–283) |
| Hangfire | `hangfire-w32` | 32 | 390 (362–514) | 436 (382–474) | 255 (249–278) |
| Hangfire | `hangfire-default` | min(5 x processors, 20) | 334 (275–422) ‡ | 375 (367–395) | 238 (217–251) |
| Hangfire | `hangfire-strict4` | 4 | 273 (266–290) | 306 (239–380) ‡ | 208 (200–214) |

The vendor-tuned arms read as they did on 2026-12-08. Restate with 4 partitions (`-p4`) is no faster than `default` at 20,000 jobs. The official Go SDK and the community .NET SDK land within 8% of each other. TickerQ's preloaded arms sit near 950/s whatever `MaxConcurrency` is, because the scheduler sleeps between batches. Hangfire does not scale with `WorkerCount`.

## Durable three-step workflows (2026-12-09)

Runs per second, and steps per second at 2,048 runs (three steps per run). Each figure after it is a median per run at 2,048 runs. The Bifrost arm runs 64 and 2,048 runs only: at 23 runs/s a 20,000-run cell would take about 15 minutes per round.

| Engine | Arm | 64 runs (runs/s) | 2,048 runs (runs/s) | 20,000 runs (runs/s) | Steps/s at 2,048 | Store CPU ms / run | Worker CPU ms / run | Commits / run | Statements / run |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Restate | `restate-workflow` | 1,612 (1,391–2,058) | 3,750 (3,446–4,450) | 3,607 (3,267–3,656) | 11,249 | 0.430 | 0.097 | — | 9.1 |
| Restate | `restate-go-workflow` | 1,689 (922–1,905) ‡ | 1,638 (1,461–2,069) | 1,509 (1,504–1,591) | 4,914 | 0.640 | 1.068 | — | 9.1 |
| DBOS | `dbos-workflow` | 67 (56–420) ‡ | 825 (712–868) | 1,267 (1,196–1,556) | 2,474 | 1.601 | 0.627 | 4.63 | 28.0 |
| **Bifrost** | `workflow` | 21 (19–26) | 23 (21–27) | — | 68 | 47.926 | 33.873 | 108.15 | 676.4 |

Restate runs this workload as an extension of its dispatch path: 3,750 runs/s is 11,249 durable steps/s, 1.6× its single-job drain rate at the same depth (6,829/s), because a run's three steps are entries in one invocation's journal rather than three invocations. DBOS writes one `operation_outputs` row per step and reaches 2,474 steps/s. Bifrost's workflow path costs about 225 statements, 36 commits and 16 ms of store CPU *per step*, against 0.032 statements and 0.14 ms for a dispatched job. Its throughput stays near 23 runs/s from 64 to 2,048 runs, and setting the supervisor poll to 50 ms instead of 10 ms leaves it unchanged (26.3 runs/s at 512 runs), so a fixed per-step cost limits the rate, not the polling tick.

## Paced latency (2026-12-09)

Milliseconds from each job's due time to its durable completion, median over five runs per cell. `Saturated runs` counts the runs in which the engine fell behind arrivals; their percentiles measure queueing. For Bifrost, `Handler` is the time to handler entry, which separates dispatch delay from completion.

| Engine | Arm | Offered (/s) | Achieved (/s) | Saturated runs | p50 ms | p90 ms | p99 ms | p99.9 ms | max ms | Handler p50 / p99 ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Restate | `restate-latency` | 100 | 100 | 0/5 | 5.7 | 9.5 | 11.5 | 29.7 | 46.1 | — |
| **Bifrost `Fifo`** | `hosted` | 100 | 100 | 0/5 | 8.8 | 12.4 | 16.6 | 24.6 | 30.5 | 7.5 / 14.8 |
| **Bifrost `Relaxed`** | `hosted` | 100 | 100 | 0/5 | 10.6 | 14.5 | 19.1 | 27.2 | 30.5 | 8.3 / 15.9 |
| TickerQ | `tickerq-latency` | 100 | 100 | 0/5 | 10.8 | 17.3 | 25.2 | 31.2 | 48.1 | — |
| Hangfire | `hangfire-latency` | 100 | 100 | 0/5 | 12.8 | 17.1 | 25.5 | 42.2 | 53.2 | — |
| DBOS | `dbos-latency` | 100 | 99 | 0/5 | 515.0 | 923.1 | 1,033.0 | 1,061.0 | 1,067.7 | — |
| Restate | `restate-latency` | 1,000 | 1,000 | 0/5 | 10.2 | 17.1 | 39.1 | 71.2 | 102.2 | — |
| **Bifrost `Relaxed`** | `hosted` | 1,000 | 1,000 | 0/5 | 12.6 | 18.3 | 24.3 | 38.1 | 46.8 | 10.2 / 20.7 |
| **Bifrost `Fifo`** | `hosted` | 1,000 | 1,000 | 0/5 | 12.8 | 19.5 | 28.6 | 36.9 | 41.9 | 10.3 / 22.0 |
| TickerQ | `tickerq-latency` | 1,000 | 1,001 | 0/5 | 16.8 | 26.1 | 67.9 | 93.7 | 108.3 | — |
| DBOS | `dbos-latency` | 1,000 | 1,005 | 0/5 | 684.8 | 1,033.2 | 1,155.8 | 1,222.8 | 1,264.4 | — |
| Hangfire | `hangfire-latency` | 1,000 | 408 | 5/5 | 25,552.0 | 35,009.9 | 37,195.7 | 37,440.8 | 37,466.1 | — |
| **Bifrost `Relaxed`** | `hosted` | 4,000 | 4,000 | 0/5 | 21.8 | 36.2 | 66.5 | 106.9 | 203.1 | 19.5 / 65.5 |
| Restate | `restate-latency` | 4,000 | 3,975 | 2/5 | 191.0 | 341.1 | 408.8 | 456.5 | 502.0 | — |
| TickerQ | `tickerq-latency` | 4,000 | 3,781 | 3/5 | 3,629.7 | 4,792.7 | 5,341.2 | 5,633.6 | 5,836.2 | — |
| DBOS | `dbos-latency` | 4,000 | 3,406 | 5/5 | 4,043.6 | 5,400.6 | 5,989.6 | 6,377.1 | 6,511.6 | — |
| **Bifrost `Fifo`** | `hosted` | 4,000 | 1,822 | 5/5 | 27,180.4 | 29,848.8 | 30,524.2 | 30,538.2 | 30,547.1 | 27,178.4 / 30,517.8 |
| Hangfire | `hangfire-latency` | 4,000 | 409 | 5/5 | 140,859.8 | 204,528.3 | 218,546.2 | 220,062.2 | 220,214.7 | — |

DBOS's latency floor comes from its queue runner, which polls once a second by default. Its 100/s and 1,000/s medians (515 ms and 685 ms) are that interval, not its engine cost. Hangfire saturates at 1,000/s. Bifrost `Fifo` keeps up at 1,000/s but falls to 1,822 completions/s at 4,000 offered, although the same arm drains a parked backlog at 7,287/s (item 2 below).

## CPU and durable cost per job at 20,000 jobs (2026-12-09)

`Store CPU` is the PostgreSQL container's cgroup CPU, or `restate-server`'s, per job. `Worker CPU` is the worker process's CPU per job; Warp's in-process harness reports store CPU only. For Restate, `WAL syncs / job` and `WAL bytes / job` are RocksDB's, and `Commits / job` does not apply.

| Engine | Arm | Drain (/s) | Store CPU ms / job | Worker CPU ms / job | Total CPU ms / job | WAL syncs / job | Commits / job | Statements / job | WAL bytes / job |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Bifrost `Relaxed`** | `default` | 12,576 | 0.140 | 0.012 | 0.152 | 0.0319 | 0.0319 | 0.032 | 2,646 |
| **Bifrost `Relaxed`** | `hosted` | 12,427 | 0.141 | 0.011 | 0.152 | 0.0526 | 0.0608 | 0.043 | 2,239 |
| **Bifrost `Relaxed`** | `cold` | 12,269 | 0.143 | 0.011 | 0.155 | 0.0326 | 0.0333 | 0.032 | 2,651 |
| Warp | `warp-dispatcher-prefetch-w10` | 9,290 | 0.152 | — | — | 0.0718 | 0.0703 | 0.124 | 2,012 |
| Warp | `warp-dispatcher-prefetch-default` | 9,114 | 0.163 | — | — | 0.0718 | 0.0697 | 0.123 | 2,002 |
| **Bifrost `Relaxed`** | `window32` | 8,614 | 0.192 | 0.017 | 0.209 | 0.0633 | 0.0631 | 0.063 | 2,654 |
| **Bifrost `KeyedRelaxed`** | `cold` | 7,493 | 0.244 | 0.011 | 0.255 | 0.0329 | 0.0334 | 0.032 | 2,777 |
| **Bifrost `KeyedRelaxed`** | `default` | 7,362 | 0.250 | 0.010 | 0.260 | 0.0326 | 0.0324 | 0.032 | 2,778 |
| **Bifrost `Fifo`** | `cold` | 7,333 | 0.128 | 0.010 | 0.138 | 0.0169 | 0.0167 | 0.016 | 2,664 |
| **Bifrost `Fifo`** | `default` | 7,301 | 0.128 | 0.015 | 0.144 | 0.0167 | 0.0162 | 0.016 | 2,665 |
| **Bifrost `Fifo`** | `hosted` | 7,287 | 0.129 | 0.009 | 0.138 | 0.0220 | 0.0302 | 0.016 | 2,259 |
| Warp | `warp-dispatcher-w10` | 6,052 | 0.192 | — | — | 0.1255 | 0.1235 | 0.228 | 1,989 |
| Warp | `warp-dispatcher-default` | 5,887 | 0.197 | — | — | 0.1259 | 0.1244 | 0.230 | 1,990 |
| Restate | `restate-go-default-p4` | 5,442 | 0.278 | 0.177 | 0.454 | 0.0556 | — | 3.050 | 781 |
| Warp | `warp-dispatcher-prefetch-w4` | 5,441 | 0.206 | — | — | 0.1530 | 0.1509 | 0.282 | 1,992 |
| **Bifrost `Fifo`** | `window32` | 5,308 | 0.174 | 0.010 | 0.184 | 0.0328 | 0.0323 | 0.032 | 2,623 |
| **Bifrost `KeyedRelaxed`** | `window32` | 5,185 | 0.356 | 0.019 | 0.375 | 0.0638 | 0.0633 | 0.063 | 2,813 |
| Restate | `restate-go-default` | 5,160 | 0.285 | 0.183 | 0.468 | 0.0530 | — | 3.050 | 781 |
| Restate | `restate-default-p4` | 4,811 | 0.235 | 0.089 | 0.325 | 0.0960 | — | 3.114 | 805 |
| Restate | `restate-default` | 4,785 | 0.226 | 0.090 | 0.316 | 0.0906 | — | 3.114 | 805 |
| **Bifrost `KeyedRelaxed`** | `hosted` | 4,697 | 0.237 | 0.011 | 0.249 | 0.0472 | 0.0559 | 0.038 | 2,381 |
| DBOS | `dbos-default` | 4,112 | 0.440 | 0.129 | 0.569 | 0.1261 | 1.0269 | 4.001 | 1,660 |
| Warp | `warp-dispatcher-w4` | 3,099 | 0.277 | — | — | 0.3013 | 0.2998 | 0.579 | 1,989 |
| TickerQ | `tickerq-live` | 2,972 | 0.281 | 0.560 | 0.841 | 0.2203 | 1.7920 | 3.014 | 1,425 |
| DBOS | `dbos-keyed-poll10` | 2,849 | 0.464 | 0.168 | 0.632 | 0.2109 | 1.1147 | 4.370 | 1,728 |
| DBOS | `dbos-keyed-local` | 2,755 | 0.462 | 0.167 | 0.629 | 0.2351 | 1.1242 | 4.220 | 1,726 |
| Restate | `restate-keyed-rules` | 2,297 | 0.306 | 0.136 | 0.442 | 0.1595 | — | 3.197 | 827 |
| **Bifrost `Relaxed`** | `strict4` | 2,226 | 0.715 | 0.136 | 0.851 | 0.5432 | 0.5515 | 0.540 | 2,753 |
| DBOS | `dbos-local-w32` | 2,214 | 0.346 | 0.169 | 0.515 | 0.3009 | 1.0858 | 4.196 | 1,546 |
| Restate | `restate-w128` | 2,198 | 0.302 | 0.138 | 0.440 | 0.1651 | — | 3.212 | 811 |
| TickerQ | `tickerq-w32` | 1,001 | 0.500 | 0.953 | 1.453 | 1.0266 | 3.1229 | 4.001 | 1,416 |
| TickerQ | `tickerq-strict4` | 948 | 0.536 | 0.978 | 1.515 | 1.0335 | 3.6058 | 4.001 | 1,420 |
| TickerQ | `tickerq-w128` | 926 | 0.518 | 0.972 | 1.490 | 1.0292 | 3.2630 | 4.001 | 1,419 |
| TickerQ | `tickerq-default` | 917 | 0.548 | 1.006 | 1.554 | 1.0384 | 3.6298 | 4.001 | 1,429 |
| Restate | `restate-w32` | 727 | 0.547 | 0.217 | 0.764 | 0.2928 | — | 3.360 | 828 |
| **Bifrost `Fifo`** | `strict4` | 667 | 1.353 | 0.095 | 1.448 | 0.3654 | 0.3720 | 0.358 | 2,577 |
| **Bifrost `KeyedRelaxed`** | `strict4` | 590 | 1.561 | 0.087 | 1.648 | 0.3041 | 0.3090 | 0.297 | 2,972 |
| Restate | `restate-strict4` | 464 | 0.847 | 0.385 | 1.232 | 0.6524 | — | 3.683 | 861 |
| DBOS | `dbos-local-w4` | 304 | 0.725 | 0.602 | 1.327 | 1.0165 | 1.5384 | 5.527 | 1,590 |
| Hangfire | `hangfire-w128` | 276 | 7.109 | 2.382 | 9.490 | 0.8522 | 21.0244 | 40.255 | 4,837 |
| Hangfire | `hangfire-w32` | 255 | 7.491 | 2.509 | 10.000 | 2.3165 | 20.7857 | 40.032 | 4,715 |
| Hangfire | `hangfire-default` | 238 | 7.643 | 2.890 | 10.534 | 5.3003 | 20.7590 | 40.013 | 4,673 |
| Hangfire | `hangfire-strict4` | 208 | 7.485 | 3.521 | 11.006 | 7.4234 | 20.8091 | 40.009 | 4,648 |

Measured directly, Bifrost `Relaxed`'s store CPU per job (0.140 ms) is *below* Warp's (0.152 ms with prefetch). On 2026-12-08 `db_ms`, the statement time, put Bifrost at 3.2× Warp. That figure counted the time PL/pgSQL statements spent waiting on locks and the WAL as if it were work, so the "server CPU" lead from that session is closed. Bifrost still writes more WAL per job than any engine but Hangfire (2,646 bytes against Warp's 2,012 and Restate's 805), and the keyed policy costs 0.250 ms of store CPU per job against 0.140 ms for `Relaxed`.

## Where Bifrost has headroom (2026-12-09)

Ranked by the size of the gap to the best competitor in the same cell, or to Bifrost's own best arm where Bifrost already leads.

| # | Dimension | Cell | Bifrost | Best competitor | Gap | Evidence and suspected bottleneck |
|---:|---|---|---:|---:|---:|---|
| 1 | Durable workflow steps | 3-step workflow, 2,048 runs | 23 runs/s (68 steps/s) | Restate 3,750 runs/s; DBOS 825 runs/s | 163× / 36× | Per run: 676 statements, 108 commits, 48 ms store CPU and 34 ms worker CPU. Sampling `pg_stat_activity` during a cell shows most backends `idle in transaction` or waiting on advisory locks. Each run takes seven transaction-scoped advisory locks (start delivery, workflow history, and `SupervisorStore.LockBudgetAsync` on the pool's one shared budget for each launch and settlement). Each lock is held across a multi-statement transaction until commit. In a 512-run cell those locks took 11 s of statement time out of 19 s. Suspected: the budget lock serialises every step of every run in the pool. About 50 pool checkouts per run each send Npgsql's seven-statement session reset, roughly 360 of the 676 statements. Start with the budget lock (shard it, or take it only when a limit is near), then the per-step round trips. |
| 2 | Ordered policy under live arrivals | paced latency, 4,000/s | `Fifo` 1,822/s achieved, p50 27 s (saturated 5/5) | `Relaxed` keeps up: p99 66.5 ms; Restate 3,975/s | −54% of offered | The same `Fifo` arm drains a parked backlog at 7,287/s. Suspected: with a commit and `pg_notify` every 5 ms, each wake claims only the few jobs that have arrived, and the single ordered head serialises those small claims. Profile the hosted `Fifo` loop at 4,000/s before choosing between batching claims across wakes and coalescing notifications. |
| 3 | Strict in-flight limit, ordered | `strict4`, 20k | `Fifo` 667/s, `KeyedRelaxed` 590/s | TickerQ `strict4` 948/s | −30% / −38% | Unchanged from 2026-12-08: with 4 in flight and no prefetch, every job pays its own grant and completion (1.35–1.56 ms store CPU per job). `Relaxed strict4` (2,226/s) already leads, so the ordered head and the key-turn locks are the difference. |
| 4 | Latency at low rate | paced latency, 100/s | p50 8.8 ms (`Fifo`), 10.6 ms (`Relaxed`) | Restate p50 5.7 ms | +54% / +86% | 7.5–8.3 ms of that is handler entry, so the time goes to the wake path (`pg_notify`, listener, claim) and not to completion. Measure the listener-to-claim hop before tuning it. |
| 5 | Continuous loop stability | `hosted`, 20k | `Relaxed` 6,047–12,732/s ‡, `KeyedRelaxed` 3,971–7,966/s ‡ | — (own `default` 11,125–12,834/s) | up to −52% in slow runs | Still bimodal after #437. `RunUntilCompletedAsync` spends about twice the commits per job of `DrainAsync` (0.061 against 0.032). |
| 6 | Keyed fairness tax | default, 20k | `KeyedRelaxed` 7,362/s | Warp with prefetch (no key limits) 9,290/s | −21% (−41% against own `Relaxed`) | 0.250 ms of store CPU per job against 0.140 ms for `Relaxed`: key-turn advisory locks and their ordering. |
| 7 | Write volume | default, 20k | `Relaxed` 2,646 B/job | Restate 805 B/job; Warp 2,012 B/job | 3.3× / 1.3× | `intent`, `outcome` and `attempt_event` rows and their indexes per job, plus B-tree full-page images after each checkpoint. |
| 8 | Start-up | `cold` vs `default`, 64 | `Relaxed` 1,228/s cold vs 3,184/s warm; first handler 38 ms vs 6 ms | Restate `default` 1,888/s (warm) | −61% cold | Opening connections, setting up shards and preparing statements inside the clock. |

Closed since 2026-12-08: server CPU per job (measured directly, Bifrost's store is cheaper than Warp's), and the two unmeasured dimensions, per-job latency and the durable workflow path, which items 1, 2 and 4 now rank.

## Phase 0 E1 calibration and the #435 supervised-output delta (2026-12-09)

Every 4.2.0 performance gate compares against a calibrated baseline session recorded on `v4.1.0-rc.7` (`0617cf5e44ddee2bfa64f4076528824f9d00b6f6`, identical runtime code to `bifrost-contracts-v0.23.0` at `40f1fa11b1432931e78f4361defaef38e2f2019d`), which includes both #435 (`aef357deb84126562b618dfc57c3f21f0f3a1dbd`) and #491 (`db4d36b7cee95d78d4b9c947dc9e0ab5085bcc55`, W1 supervisor budget & observation coalescing).

**Host & WAL sync calibration.** 13th Gen Intel Core i9-13900K (Linux 7.3.8, Podman 6.2.1, .NET 11.0.100, Go 1.27.4) with the store container pinned to CPUs `0,1` (`4 GiB`) and all workers, drivers and SDK endpoints pinned to CPUs `2,3` (`DOTNET_PROCESSOR_COUNT=2`, `GOMAXPROCS=2`), three interleaved rounds per cell. `pg_test_fsync` on `/var/lib/postgresql/data` (`single_8kb_write` in [postgres-dispatch-2026-12-09-e1-host.json](postgres-dispatch-2026-12-09-e1-host.json)) measured:

- `fdatasync`: **1,788.7 ops/s** (**559 µs/op**)
- `fsync`: **1,793.3 ops/s** (**558 µs/op**)
- `open_datasync`: **1,277.3 ops/s** (**783 µs/op**)
- `open_sync`: **1,062.6 ops/s** (**941 µs/op**)

**Baseline medians on `v4.1.0-rc.7` (`0617cf5e44ddee2bfa64f4076528824f9d00b6f6`).** Full session tables: [summary](postgres-dispatch-2026-12-09-e1-summary.csv) · [every run](postgres-dispatch-2026-12-09-e1-unified.csv) · [latency summary](postgres-dispatch-2026-12-09-e1-latency-summary.csv) · [latency](postgres-dispatch-2026-12-09-e1-latency.csv) · [host](postgres-dispatch-2026-12-09-e1-host.json).

| Workload | Engine & arm | Depth / rate | Median throughput | Store CPU ms | Commits | Statements | WAL bytes |
|---|---|---:|---:|---:|---:|---:|---:|
| Drain | **Bifrost `Relaxed`** (`default`) | 20,000 jobs | 12,990.4 jobs/s | 0.1252 / job | 0.0331 / job | 0.032 / job | 2,638.5 / job |
| Drain | **Bifrost `Relaxed`** (`hosted`) | 20,000 jobs | 14,050.9 jobs/s | 0.1227 / job | 0.0639 / job | 0.042 / job | 2,236.7 / job |
| Drain | **Bifrost `KeyedRelaxed`** (`default`) | 20,000 jobs | 7,890.5 jobs/s | 0.2222 / job | 0.0331 / job | 0.032 / job | 2,785.8 / job |
| Drain | **Bifrost `Fifo`** (`default`) | 20,000 jobs | 11,039.4 jobs/s | 0.0793 / job | 0.0167 / job | 0.016 / job | 2,664.7 / job |
| Drain | **Bifrost `Fifo`** (`strict4`) | 20,000 jobs | 1,180.8 jobs/s | 0.6962 / job | 0.3351 / job | 0.320 / job | 2,569.8 / job |
| Drain | **Bifrost `Relaxed`** (`cold` vs `default`) | 64 jobs | 1,675.4 vs 4,076.4 jobs/s | 0.7965 vs 0.4088 / job | 0.6406 vs 0.5781 / job | 0.203 vs 0.219 / job | 3,682.8 vs 3,561.0 / job |
| Drain | Restate (`restate-default`) | 20,000 jobs | 5,970.3 jobs/s | 0.1515 / job | — | 3.108 / job | 802.7 / job |
| Drain | DBOS (`dbos-default`) | 20,000 jobs | 4,180.8 jobs/s | 0.3459 / job | 1.0271 / job | 4.002 / job | 1,655.8 / job |
| 3-step workflow | Restate (`restate-workflow`) | 2,048 runs | 5,606.4 runs/s (16,819.1 steps/s) | 0.2881 / run | — | 9.062 / run | 2,813.4 / run |
| 3-step workflow | DBOS (`dbos-workflow`) | 2,048 runs | 1,075.3 runs/s (3,226.0 steps/s) | 0.8193 / run | 4.5654 / run | 28.013 / run | 3,241.1 / run |
| 3-step workflow | **Bifrost** (`workflow`, supervised) | 2,048 runs | 19.3 runs/s (58.0 steps/s) | 30.9245 / run | 77.8389 / run | 495.976 / run | 84,327.4 / run |

**How #435's `InProcessLaunchOutputDocument` write changed the supervised workflow workload.** In the #459 run (`6abf46f528e460a4192a2e6e23365b9c3af27c6b`), `InProcessWorkerLauncher` buffered completed step outputs in process memory (`ConcurrentDictionary<string, LaunchedWork>`). PR #435 (`aef357deb84126562b618dfc57c3f21f0f3a1dbd`) replaced that transient dictionary with durable `InProcessLaunchOutputDocument` records in Marten so supervised launch observation survives a process restart. On the supervised `AttemptSupervisor` path, each step now writes and retires one `mt_doc_inprocesslaunchoutputdocument` row (~1 extra Marten commit, ~6 SQL statements and ~2.8 KiB of WAL per step, or ~8.4 KiB per three-step run). Combined with #491 (`db4d36b7cee95d78d4b9c947dc9e0ab5085bcc55`, W1), which removed the serialized pool-budget advisory lock and coalesced supervisor launch/budget writes from 108.15 down to 77.84 commits/run (676.4 down to 496.0 statements/run and 47.9 ms down to 30.9 ms store CPU/run), supervised three-step workflows land at **25.95 commits, 165.3 statements and 28.1 KiB WAL per step** before Phase 1a (`W2`–`W6`).

## Previous session (2026-12-08)

The 2026-12-08 session ran the drain workload alone and reported `db_ms` (statement time) as the server cost. Its engine ratios are superseded by the session above; its absolute rates are not comparable with it (see the note on host speed above).

### Persisted completions per second (2026-12-08)

`jobs / drain_seconds`. Keyed arms (`Bifrost KeyedRelaxed`, `restate-keyed-rules`, `dbos-keyed-*`) spread the backlog over eight keys with per-key caps; every other arm runs without key limits.

| Engine | Arm | In flight | 64 jobs (/s) | 2,048 jobs (/s) | 20,000 jobs (/s) |
|---|---|---|---:|---:|---:|
| **Bifrost `Relaxed`** | `hosted` | 128 | 2,246 (1,988–2,550) | 7,711 (3,961–9,196) ‡ | 8,221 (4,116–8,775) ‡ |
| **Bifrost `Relaxed`** | `default` | 128 | 2,319 (2,071–2,723) | 7,372 (6,964–9,026) | 7,763 (7,244–8,867) |
| **Bifrost `Relaxed`** | `cold` | 128 | 870 (750–958) | 6,294 (5,432–6,728) | 7,696 (6,799–8,557) |
| **Bifrost `Relaxed`** | `window32` | 32 | 2,302 (1,928–2,462) | 6,288 (5,703–6,579) | 5,742 (5,350–6,107) |
| Warp | `warp-dispatcher-prefetch-default` | 20 workers (default) | 324 (277–343) | 4,090 (3,287–4,145) | 5,506 (5,347–5,968) |
| Warp | `warp-dispatcher-prefetch-w10` | 10 workers + prefetch | 320 (301–338) | 3,928 (3,251–4,039) | 5,492 (5,090–5,947) |
| **Bifrost `Fifo`** | `default` | 128 | 2,645 (2,520–2,819) | 4,415 (3,884–5,643) | 4,806 (4,457–5,108) |
| **Bifrost `KeyedRelaxed`** | `default` | 128 | 1,871 (1,616–2,199) | 6,056 (5,438–7,510) | 4,732 (4,442–5,010) |
| **Bifrost `Fifo`** | `cold` | 128 | 1,262 (1,060–1,382) | 4,781 (4,498–4,992) | 4,695 (4,420–5,072) |
| **Bifrost `Fifo`** | `hosted` | 128 | 2,530 (755–2,949) ‡ | 4,776 (4,075–5,342) | 4,620 (4,278–5,057) |
| **Bifrost `KeyedRelaxed`** | `cold` | 128 | 648 (565–717) | 5,368 (4,561–5,774) | 4,473 (4,410–5,084) |
| Restate | `restate-default` | unbounded | 1,725 (1,098–2,051) ‡ | 4,788 (4,758–5,622) | 3,778 (3,713–4,370) |
| Warp | `warp-dispatcher-w10` | 10 | 335 (274–352) | 2,506 (2,466–2,880) | 3,740 (3,342–3,907) |
| Warp | `warp-dispatcher-default` | 20 workers (default) | 331 (300–365) | 2,514 (2,449–2,911) | 3,730 (3,548–3,892) |
| Restate | `restate-default-p4` | unbounded | 1,620 (1,194–1,739) | 5,007 (3,538–5,813) ‡ | 3,380 (2,445–3,897) ‡ |
| Restate | `restate-go-default-p4` | unbounded | 1,376 (1,042–2,126) ‡ | 2,802 (2,467–3,194) | 3,335 (2,994–3,958) |
| **Bifrost `Fifo`** | `window32` | 32 | 2,896 (2,336–3,107) | 3,125 (2,688–3,283) | 3,208 (3,154–3,382) |
| Restate | `restate-go-default` | unbounded | 1,492 (1,190–2,207) ‡ | 2,786 (2,609–3,154) | 3,200 (2,932–3,704) |
| Warp | `warp-dispatcher-prefetch-w4` | 4 workers + prefetch | 326 (312–348) | 2,498 (2,213–2,536) | 3,100 (3,044–3,324) |
| **Bifrost `KeyedRelaxed`** | `hosted` | 128 | 1,957 (1,468–2,098) | 5,888 (3,786–7,043) ‡ | 2,959 (2,261–4,885) ‡ |
| **Bifrost `KeyedRelaxed`** | `window32` | 32 | 1,557 (1,379–2,000) | 4,379 (4,028–4,806) | 2,929 (2,844–3,215) |
| DBOS | `dbos-default` | unbounded | 70 (60–565) ‡ | 1,411 (1,258–1,442) | 2,545 (2,421–2,970) |
| Restate | `restate-keyed-rules` | 128 | 1,542 (1,145–2,207) ‡ | 4,578 (3,165–4,697) | 2,263 (1,782–2,393) |
| Restate | `restate-w128` | 128 | 1,671 (1,285–1,877) | 4,491 (3,970–5,090) | 2,172 (1,713–2,225) |
| TickerQ | `tickerq-live` | processor count | 625 (587–652) | 1,489 (1,198–2,008) ‡ | 1,820 (1,788–1,972) |
| Warp | `warp-dispatcher-w4` | 4 | 346 (330–352) | 1,414 (1,315–1,430) | 1,798 (1,666–1,863) |
| DBOS | `dbos-keyed-local` | 128 | 604 (520–737) | 1,531 (1,320–1,556) | 1,708 (1,643–1,781) |
| DBOS | `dbos-local-w32` | 32 | 739 (632–1,063) ‡ | 1,574 (1,508–1,681) | 1,692 (1,574–1,744) |
| DBOS | `dbos-keyed-poll10` | 128 | 548 (521–591) | 1,444 (1,361–1,564) | 1,641 (1,400–1,799) |
| **Bifrost `Relaxed`** | `strict4` | 4 | 878 (586–1,046) ‡ | 1,438 (1,176–1,575) | 1,337 (1,114–1,475) |
| Restate | `restate-w32` | 32 | 1,675 (1,546–1,808) | 3,485 (2,904–4,183) | 776 (574–839) |
| TickerQ | `tickerq-w128` | 128 | 43 (42–47) | 309 (266–362) | 524 (492–570) |
| TickerQ | `tickerq-w32` | 32 | 42 (42–43) | 324 (277–378) | 522 (506–547) |
| TickerQ | `tickerq-default` | processor count | 43 (42–47) | 307 (284–404) | 518 (510–528) |
| TickerQ | `tickerq-strict4` | 4 | 41 (40–42) | 336 (325–377) | 511 (503–523) |
| Restate | `restate-strict4` | 4 | 760 (728–976) | 1,058 (1,025–1,185) | 460 (450–462) |
| **Bifrost `Fifo`** | `strict4` | 4 | 749 (695–924) | 447 (373–534) | 397 (366–420) |
| **Bifrost `KeyedRelaxed`** | `strict4` | 4 | 765 (599–826) | 807 (692–925) | 318 (298–335) |
| DBOS | `dbos-local-w4` | 4 | 254 (248–257) | 256 (250–262) | 253 (250–258) |
| Hangfire | `hangfire-w32` | 32 | 267 (159–272) ‡ | 284 (199–304) ‡ | 223 (177–228) |
| Hangfire | `hangfire-default` | min(5 x processors, 20) | 195 (188–242) | 238 (225–244) | 201 (176–222) |
| Hangfire | `hangfire-w128` | 128 | 133 (122–165) | 235 (229–261) | 174 (161–318) ‡ |
| Hangfire | `hangfire-strict4` | 4 | 164 (157–188) | 185 (181–195) | 154 (145–155) |

At 20,000 jobs, **Bifrost `Relaxed` (`7,763/s`) drains 2.05× Restate `default` (`3,778/s`)**, 1.41× Warp with prefetch (`5,506/s`), 3.05× DBOS `default` (`2,545/s`), 4.26× TickerQ `live` (`1,820/s`) and 34.8× Hangfire's best arm (`w32`, `223/s`). With eight keys capped, **Bifrost `KeyedRelaxed` (`4,732/s`) drains 2.09× Restate `keyed-rules` (`2,263/s`)** and 2.88× DBOS `keyed-poll10` (`1,641/s`), the two other engines that enforce key caps in the durable store. (DBOS `keyed-local`, `1,708/s`, caps each worker process rather than the queue.) Warp with prefetch, which has no key limits, drains 1.16× faster than capped Bifrost.

What the vendor-tuned arms show:

- **Restate `-p4`** (4 partitions instead of 24, sized to the 2-CPU store) is *slower* at 20,000 jobs (`3,380/s` against `3,778/s`), so the default arm is the one to compare against.
- **Restate's official Go SDK** (`restate-go-default`, `3,200/s`) is slower than the community .NET SDK (`3,778/s`) on this host. The SDK is not what limits Restate here.
- **TickerQ `live`** enqueues through `AddBatchAsync` inside the clock and drains at `1,820/s`. The preloaded arms sit near `520/s` whatever `MaxConcurrency` is, because TickerQ's scheduler sleeps `MinPollingInterval` (1 s by default) between batches.
- **Hangfire** does not scale with `WorkerCount`: `w128` (`174/s`) is slower than `w32` (`223/s`) and spends `332 ms` of PostgreSQL time per job on lock waits.

### Per-job cost at 20,000 jobs (2026-12-08)

`WAL syncs / job` is `pg_stat_wal.wal_sync` for the PostgreSQL engines and `restate_rocksdb_wal_synced_total` for Restate, so it compares durable flushes on both stacks. For Restate, `WAL bytes / job` is RocksDB WAL bytes and `Server ms / job` is `restate-server` CPU time; `Commits / job` and `Statements / job` do not apply.

| Engine | Arm | Drain (/s) | WAL syncs / job | Commits / job | Statements / job | WAL bytes / job | Server ms / job |
|---|---|---:|---:|---:|---:|---:|---:|
| **Bifrost `Relaxed`** | `hosted` | 8,221 | 0.0529 | 0.0611 | 0.043 | 2,235 | 0.233 |
| **Bifrost `Relaxed`** | `default` | 7,763 | 0.0321 | 0.0319 | 0.032 | 2,644 | 0.218 |
| **Bifrost `Relaxed`** | `cold` | 7,696 | 0.0328 | 0.0333 | 0.032 | 2,641 | 0.209 |
| **Bifrost `Relaxed`** | `window32` | 5,742 | 0.0634 | 0.0631 | 0.063 | 2,656 | 0.270 |
| Warp | `warp-dispatcher-prefetch-default` | 5,506 | 0.0724 | 0.0709 | 0.125 | 2,001 | 0.068 |
| Warp | `warp-dispatcher-prefetch-w10` | 5,492 | 0.0722 | 0.0709 | 0.125 | 2,012 | 0.068 |
| **Bifrost `Fifo`** | `default` | 4,806 | 0.0167 | 0.0159 | 0.016 | 2,663 | 0.185 |
| **Bifrost `KeyedRelaxed`** | `default` | 4,732 | 0.0326 | 0.0320 | 0.032 | 2,778 | 0.377 |
| **Bifrost `Fifo`** | `cold` | 4,695 | 0.0169 | 0.0165 | 0.016 | 2,665 | 0.189 |
| **Bifrost `Fifo`** | `hosted` | 4,620 | 0.0228 | 0.0305 | 0.016 | 2,260 | 0.257 |
| **Bifrost `KeyedRelaxed`** | `cold` | 4,473 | 0.0332 | 0.0333 | 0.032 | 2,777 | 0.398 |
| Restate | `restate-default` | 3,778 | 0.0733 | — | 3.108 | 803 | 0.359 |
| Warp | `warp-dispatcher-w10` | 3,740 | 0.1269 | 0.1268 | 0.233 | 1,999 | 0.080 |
| Warp | `warp-dispatcher-default` | 3,730 | 0.1268 | 0.1262 | 0.233 | 1,991 | 0.079 |
| Restate | `restate-default-p4` | 3,380 | 0.0747 | — | 3.110 | 804 | 0.353 |
| Restate | `restate-go-default-p4` | 3,335 | 0.0584 | — | 3.049 | 781 | 0.465 |
| **Bifrost `Fifo`** | `window32` | 3,208 | 0.0326 | 0.0316 | 0.032 | 2,624 | 0.260 |
| Restate | `restate-go-default` | 3,200 | 0.0544 | — | 3.051 | 781 | 0.468 |
| Warp | `warp-dispatcher-prefetch-w4` | 3,100 | 0.1528 | 0.1525 | 0.284 | 1,999 | 0.083 |
| **Bifrost `KeyedRelaxed`** | `hosted` | 2,959 | 0.0512 | 0.0585 | 0.040 | 2,385 | 0.500 |
| **Bifrost `KeyedRelaxed`** | `window32` | 2,929 | 0.0645 | 0.0641 | 0.063 | 2,804 | 0.593 |
| DBOS | `dbos-default` | 2,545 | 0.0934 | 1.0360 | 4.002 | 1,673 | 17.205 |
| Restate | `restate-keyed-rules` | 2,263 | 0.1209 | — | 3.179 | 826 | 0.469 |
| Restate | `restate-w128` | 2,172 | 0.1326 | — | 3.193 | 811 | 0.532 |
| TickerQ | `tickerq-live` | 1,820 | 0.2295 | 1.9123 | 3.014 | 1,432 | 2.960 |
| Warp | `warp-dispatcher-w4` | 1,798 | 0.3007 | 0.3013 | 0.582 | 2,002 | 0.112 |
| DBOS | `dbos-keyed-local` | 1,708 | 0.2195 | 1.1317 | 4.233 | 1,716 | 3.997 |
| DBOS | `dbos-local-w32` | 1,692 | 0.2947 | 1.1095 | 4.215 | 1,546 | 0.913 |
| DBOS | `dbos-keyed-poll10` | 1,641 | 0.1820 | 1.1038 | 4.374 | 1,726 | 5.020 |
| **Bifrost `Relaxed`** | `strict4` | 1,337 | 0.5715 | 0.5795 | 0.568 | 2,764 | 0.966 |
| Restate | `restate-w32` | 776 | 0.2412 | — | 3.314 | 823 | 0.817 |
| TickerQ | `tickerq-w128` | 524 | 1.1457 | 3.8964 | 4.227 | 1,460 | 1.213 |
| TickerQ | `tickerq-w32` | 522 | 1.1281 | 3.9485 | 4.197 | 1,451 | 1.711 |
| TickerQ | `tickerq-default` | 518 | 1.1381 | 4.0598 | 4.204 | 1,456 | 2.245 |
| TickerQ | `tickerq-strict4` | 511 | 1.0998 | 3.8115 | 4.124 | 1,445 | 1.949 |
| Restate | `restate-strict4` | 460 | 0.6529 | — | 3.713 | 865 | 1.389 |
| **Bifrost `Fifo`** | `strict4` | 397 | 0.3909 | 0.3967 | 0.385 | 2,580 | 1.918 |
| **Bifrost `KeyedRelaxed`** | `strict4` | 318 | 0.3101 | 0.3128 | 0.301 | 2,975 | 2.654 |
| DBOS | `dbos-local-w4` | 253 | 0.9217 | 1.5319 | 5.533 | 1,588 | 0.376 |
| Hangfire | `hangfire-w32` | 223 | 1.8891 | 20.8678 | 40.047 | 4,735 | 47.065 |
| Hangfire | `hangfire-default` | 201 | 4.9116 | 20.8545 | 40.016 | 4,712 | 15.746 |
| Hangfire | `hangfire-w128` | 174 | 0.6917 | 21.2615 | 40.597 | 4,850 | 332.007 |
| Hangfire | `hangfire-strict4` | 154 | 7.3385 | 20.9110 | 40.012 | 4,668 | 7.691 |


Bifrost `Relaxed` syncs the WAL `0.032` times per job, 2.3× fewer than Restate (`0.073`) and Warp (`0.072`), and 59× fewer than Hangfire `w32` (`1.89`). It writes more WAL per job than any engine except Hangfire: `2,644` bytes against Restate's `803` and Warp's `2,001`. It also spends 3.2× Warp's PostgreSQL time per job (`0.218 ms` against `0.068 ms`). Bifrost wins on fewer, larger commits; the per-row write and server cost is where it has headroom (see [Where Bifrost has headroom](#where-bifrost-has-headroom-2026-12-08)).

### Where Bifrost has headroom (2026-12-08)

Ranked by the size of the gap to the best competitor in the same cell, or to Bifrost's own best arm where Bifrost already leads.

| # | Dimension | Cell | Bifrost | Best competitor | Gap | Suspected bottleneck |
|---:|---|---|---:|---:|---:|---|
| 1 | Strict in-flight limit, ordered | `strict4`, 20k | `Fifo` 397/s, `KeyedRelaxed` 318/s | TickerQ `strict4` 511/s; Restate `strict4` 460/s | −22% / −38% | With 4 in flight and no prefetch every job pays its own grant and completion round trip: `0.39` WAL syncs and `1.9 ms` (`Fifo`) / `2.7 ms` (`KeyedRelaxed`) of server time per job. The ordered head and key-turn locks serialise what little batching remains. |
| 2 | Continuous loop stability | `hosted`, 20k and 2,048 | `Relaxed` 4,116–8,775/s ‡, `KeyedRelaxed` 2,261–4,885/s ‡ | — (own `default`: 7,244–8,867/s) | up to −50% in slow runs | `RunUntilCompletedAsync` runs bimodal while `DrainAsync` does not. At 64 jobs the hosted loop spends 4.6–5.8 commits per job against 0.27–0.58 for `DrainAsync`, so the idle poll and wake path does work the drain path skips. |
| 3 | Keyed fairness tax | default, 20k | `KeyedRelaxed` 4,732/s | Warp prefetch (no key limits) 5,506/s | −14% (−39% against own `Relaxed`) | `0.377 ms` server time per job against `0.218` for `Relaxed`: key-turn advisory locks, and, in this session, the key-turn lock-order deadlock that [migration 25](#allocator-migration-25-ordered-key-turn-locks-2026-12-08) has since removed; re-measure before starting on this item. |
| 4 | Ordered throughput | default, 20k | `Fifo` 4,806/s | Warp prefetch 5,506/s | −13% | A single ordered head per pool; `Fifo` cannot use the striped relaxed shards. |
| 5 | Server CPU per job | default, 20k | `Relaxed` 0.218 ms | Warp prefetch 0.068 ms | 3.2× | The PL/pgSQL handoff functions (`handoff_relaxed_shard_batch` and the foreign-key and trigger work they fire) per job. |
| 6 | Write volume | default, 20k | `Relaxed` 2,644 B/job | Restate 803 B/job; Warp 2,001 B/job | 3.3× / 1.3× | `intent`, `outcome` and `attempt_event` rows and their indexes per job, plus B-tree full-page images after each checkpoint. |
| 7 | Start-up | `cold` vs `default`, 64 | `Relaxed` 870/s cold vs 2,319/s warm; first handler 48–61 ms cold vs 9–13 ms warm | Restate `default` 1,725/s (warm) | −50% cold | Opening connections, setting up shards and preparing statements inside the clock. |
| 8 | Shallow backlog | default, 64 | `Fifo` 2,645/s, `Relaxed` 2,319/s | Restate `default` 1,725/s | Bifrost leads | No gap; listed because 64-job cells are dominated by fixed per-drain cost and are the noisiest cells in the suite. |
| 9 | Per-job latency (p50/p99) | not measured | — | — | — | The suite times whole drains. It records time to first handler but no per-job latency distribution; a latency arm is needed before this dimension can be ranked. |
| 10 | Durable workflow path | not measured | — | — | — | Every arm runs an empty job. Restate and DBOS are workflow engines, and no cell runs a multi-step Bifrost workflow (the generated Wolverine saga) against a multi-step Restate or DBOS workflow. |

## Earlier sessions (Intel Core i9-13900K, before the fairness audit)

The sections below are kept for the allocator history they record. They ran with unpinned workers, a different clock start per engine (Bifrost from a preloaded drain, TickerQ and Hangfire through their overdue-job fallbacks, Restate after deployment registration), and one run per cell for most engines, so their cross-engine ratios are superseded by the 2026-12-08 session above. Their raw data: [Bifrost](postgres-dispatch-bifrost.csv) · [Restate, Warp, TickerQ, Hangfire](postgres-dispatch-external.csv) · [DBOS and reruns](postgres-dispatch-dbos.csv) · [2026-12-07 runs](postgres-dispatch-2026-12-07-runs.csv).

### DBOS Transact vs. Bifrost: same-session runs (2026-12-07)

The tables above mix runs from two sessions. For a direct comparison, Bifrost `default` and DBOS ran back to back in the same fresh container, four times on the same host (`full1` suite plus `rep1`–`rep3`). DBOS also ran once alone in a fresh container (`dbos-only`). Medians and ranges:

| Engine / Arm | Runs | 2,048 jobs (/s), median (min–max) | 20,000 jobs (/s), median (min–max) | Commits / Job | SQL Stmts / Job | WAL KB / Job | Server ms / Job |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Bifrost `Relaxed`** (`default`) | 4 | 11,687.7 (7,696.6–13,664.6) | 8,379.2 (3,277.0–14,339.2) | 0.0166 | 4.24 | 5.65 | 0.853 |
| **Bifrost `KeyedRelaxed`** (8 keys, 128/32) | 4 | 9,626.9 (8,166.1–11,908.9) | 9,333.9 (3,555.6–12,268.5) | 0.0166 | 4.22 | 5.86 | 0.343 |
| **Bifrost `Exact`** (`default`) | 4 | 8,371.6 (7,622.5–9,442.9) | 9,051.4 (8,035.9–9,975.3) | 0.0083 | 4.16 | 7.94 | 0.267 |
| **Bifrost `Fifo`** (`default`) | 4 | 7,167.9 (6,092.5–9,098.2) | 8,527.9 (7,371.1–9,474.1) | 0.0083 | 4.16 | 8.36 | 0.285 |
| **Bifrost `KeyedExact`** (8 keys, 128/32) | 4 | 7,528.4 (6,256.9–8,932.3) | 7,613.7 (6,409.7–8,564.3) | 0.0082 | 5.18 | 8.22 | 0.340 |
| **Bifrost `Keyed`** (8 keys, 128/32) | 4 | 7,446.7 (5,781.7–8,716.0) | 7,259.4 (6,553.4–7,915.8) | 0.0082 | 5.18 | 8.18 | 0.344 |
| **DBOS `keyed-local`** (8 keys, 128/32 per process, 10 ms poll) | 5 | 4,000.5 (2,491.7–4,141.5) | 4,912.7 (2,600.3–5,265.3) | 1.0693 | 4.19 | 1.67 | 0.193 |
| **DBOS `keyed-poll10`** (8 keys, 128/32 global, 10 ms poll) | 5 | 4,468.2 (1,045.6–4,501.8) | 4,734.6 (2,473.2–4,985.9) | 1.0654 | 4.36 | 1.66 | 0.191 |
| **DBOS `default`** (no queue options) | 5 | 3,883.5 (2,319.6–7,912.7) | 2,594.6 (2,409.1–6,392.0) | 1.0369 | 4.00 | 1.56 | 0.431 |
| **DBOS `keyed`** (8 keys, 128/32 global, 1 s poll) | 5 | 119.5 (116.4–124.2) | 120.0 (118.6–123.3) | 1.1940 | 4.42 | 1.62 | 0.245 |

Cost columns are 20,000-job medians.

**Where DBOS beats Bifrost:**

- **WAL per job, every arm, every depth.** DBOS writes `1.56–1.67 KB/job` at 20,000 jobs. Bifrost writes `5.65 KB` (`Relaxed`) to `8.36 KB` (`Fifo`).
- **SQL statements per job.** DBOS `default` (`4.00`) issues fewer statements per job than every Bifrost policy (`4.16–5.18`). DBOS keyed arms (`4.19–4.42`) issue fewer than Bifrost `Keyed` / `KeyedExact` (`5.18`).
- **PostgreSQL server time per job at 20,000 jobs.** DBOS `keyed-poll10` (`0.191 ms`), `keyed-local` (`0.193 ms`), and `keyed` (`0.245 ms`) use less `pg_stat_statements` execution + planning time per job than any Bifrost policy's median (`0.267–0.853 ms`). At 2,048 jobs, DBOS `default` (`0.185 ms`) is also lower than every Bifrost policy (`0.270–0.335 ms`).
- **Individual throughput cells.** In every run except `rep1` and `rep2`, a DBOS arm drained faster than a Bifrost policy in the same container. In `full1`, DBOS `keyed-local` (`5,265/s`) and `keyed-poll10` (`4,751/s`) beat Bifrost `KeyedRelaxed` (`3,556/s`) at 20,000 jobs; in `rep3`, DBOS `default` (`6,377/s`), `keyed-poll10` (`4,986/s`), and `keyed-local` (`4,864/s`) beat Bifrost `Relaxed` (`3,898/s`). In `full2`, DBOS `keyed-local` (`4,444/s`) and `keyed-poll10` (`4,190/s`) beat Bifrost `Relaxed` (`3,318/s`) at 20,000 jobs, and `keyed-local` (`1,090/s`) beat `Relaxed` (`1,062/s`) at 64. In `full3`, DBOS `default` (`4,503/s`) beat Bifrost `Relaxed` (`3,258/s`) and `KeyedRelaxed` (`3,293/s`) at 20,000 jobs, and `keyed-local` (`925/s`) beat `Keyed` (`884/s`) and `KeyedRelaxed` (`887/s`) at 64. Every 20,000-job Bifrost cell that lost was in its plan-cache slow mode (see below).

**Where Bifrost leads:** median throughput in every pairing at 2,048 and 20,000 jobs, commits per job (`60–145×` fewer), and the 64-job cells (single run: Bifrost `1,590–2,572/s`, DBOS `701–1,127/s`). With matched durable fairness caps at 20,000 jobs, Bifrost `KeyedRelaxed` (`9,333.9/s`) leads DBOS `keyed-poll10` (`4,734.6/s`) by `1.97×`, and Bifrost `Keyed` (`7,259.4/s`) leads by `1.53×`.

#### Run-to-run variance (2026-12-07)

Single cells are noisy on this host, and several arms of both engines are bimodal. Every 2026-12-07 run used the harness at `c137654d`, where Bifrost's clock still starts with a cold connection pool (the current `cold` mode).

Bifrost `Relaxed` at 20,000 jobs measured `14,339`, `3,277`, `12,861`, `3,898`, `3,318`, and `3,258/s` across six runs (`full1`, `rep1`–`rep3`, `full2`, `full3`), so the slow mode came up in four of six. Bifrost `KeyedRelaxed` measured `3,556`, `8,926`, `9,742`, `12,268`, `11,617`, and `3,293/s`, slow in two of six. Slow cells show PostgreSQL server time near `1.5 ms/job`, against `~0.26–0.34 ms/job` in fast cells, with the same statement count and WAL per job.

**Cause: the PostgreSQL plan cache, not the host.** Six back-to-back `Relaxed` drains at 20,000 jobs, each in a fresh database in one fresh container, with only `plan_cache_mode` changed:

| Server setting | Drain (/s), six runs |
|---|---|
| default (`plan_cache_mode = auto`) | 10,921 · 3,205 · 11,143 · 11,540 · 3,335 · 3,379 |
| `plan_cache_mode = force_custom_plan` | 8,404 · 7,914 · 8,843 · 8,466 · 8,150 · 7,352 |

Npgsql auto-prepares the dispatcher's statements (`Max Auto Prepare=64`). With `auto`, PostgreSQL can switch a prepared statement to a generic plan after five executions, and some drains get a plan about 3× slower. Forcing custom plans removes the slow mode but plans every call, so it settles near `8,300/s` instead of the `~11,000–14,000/s` fast mode. The plan that flips is the `attempt_event_outcome` foreign-key check that each completion runs inside `handoff_relaxed_shard_batch`. PostgreSQL caches that plan whether or not the client prepares, and [allocator migration 23](#allocator-migration-23-stable-relaxed-plans-2026-12-07) fixes it. DBOS `default` at 20,000 jobs measured `2,434`, `2,409`, `2,595`, `6,377`, `6,392`, `2,421`, and `4,503/s`. That arm commits once per job, so it is the most exposed to fsync latency. `pg_test_fsync` on the PostgreSQL data volume measured `~0.73 ms` per sync early in the session and `2–5 ms` by its end; `full3` ran during that slowdown. Read the medians, not single cells.

The full six-engine rerun on 2026-12-07 also moved several original-session numbers well beyond noise at 20,000 jobs: Restate `default` `10,706.3/s` (published `6,693.4/s`), Warp `default` 4w `2,372.2/s` (`687.0/s`), Warp `default` 10w `6,151.8/s` (`2,554.7/s`), and TickerQ `strict4` `276.1/s` (`591.9/s`). Restate `keyed-rules` (`2,529.1/s`), Warp `prefetch` 10w (`10,980.4/s`), TickerQ `unpaced64` (`4,864.0/s`), and Hangfire `w32` (`414.4/s`) stayed within 10%. All rerun cells, including `full2` and `full3`, are in the [DBOS and same-session reruns raw CSV](postgres-dispatch-dbos.csv) (`run` column). The original-session tables above have not been re-baselined against these reruns.

### Allocator Migration 22 WAL & throughput impact (20,000 jobs)

Migration 22 (`20261204000022_CompactDispatchWal`) implemented three targeted WAL optimizations while preserving full lease fencing, `attempt_event` provenance, `outcome` receipts, and `GetWorkHistoryAsync` fidelity:

1. **Time-ordered `UUIDv7` `work_id` (`work_uuid_v7` + `Guid.CreateVersion7()`):** Clusters batch inserts onto hot right-edge B-tree leaf pages instead of scattering random `UUIDv4` keys across cold 8 KB pages (`full_page_writes=on`).
2. **Zero-write `fast_claim` `work_history` (`read_work_history` + `materialize_fast_claim_history`):** Eliminates three `jsonb` `work_history` rows + three PK index writes per single-attempt `fast_claim` job on the happy path while synthesizing identical history rows on read and materializing automatically on lease expiry, supervisor transitions, or operator decisions.
3. **Partial unique indexes & `intent` `fillfactor = 70`:** Adds `WHERE decision_id IS NOT NULL`, `WHERE lease_id IS NOT NULL`, and `WHERE outcome_revision IS NOT NULL` to nullable unique indexes and reserves heap page headroom on `intent`.

| Bifrost Policy (`default`, 20k) | Mig 21 WAL KB/Job | Mig 22 WAL KB/Job | WAL Delta | Mig 21 Stmts/Job | Mig 22 Stmts/Job | Mig 21 Drain (/s) | Mig 22 Drain (/s) | Throughput Delta |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **`Relaxed`** | 9.65 | **5.68** | **-41.2%** | 7.23 | **4.24** | 14,057.1 | **14,086.5** | +0.2% |
| **`KeyedRelaxed`** | 9.88 | **5.95** | **-39.8%** | 7.22 | **4.21** | 11,398.5 | **13,038.2** | **+14.4%** |
| **`Exact`** | 13.69 | **7.93** | **-42.0%** | 7.15 | **4.15** | 7,678.3 | **9,113.2** | **+18.7%** |
| **`KeyedExact`** | 13.94 | **8.22** | **-41.0%** | 8.17 | **5.17** | 6,167.8 | **8,839.6** | **+43.3%** |
| **`Fifo`** | 14.16 | **8.37** | **-40.9%** | 7.15 | **4.15** | 7,780.2 | **7,736.9** | -0.6% |
| **`Keyed`** | 13.82 | **8.19** | **-40.8%** | 8.17 | **5.17** | 6,706.9 | **7,567.3** | **+12.8%** |


### Allocator Migration 24: stable relaxed plans (2026-12-07)

Before migration 24, a 20,000-job `Relaxed` or `KeyedRelaxed` drain on a fresh database ran in one of two modes: about `0.25 ms` of PostgreSQL server time per job, or about `1.5 ms`. The slow mode came from one cached plan.

**Cause.** Each completion inserts an `attempt_event` row, and the `attempt_event_outcome` foreign key runs `SELECT 1 FROM ONLY outcome x WHERE tenant = $1 AND work_id = $2 AND revision = $3 FOR KEY SHARE` for it. PostgreSQL keeps that check's plan per backend. After the harness's `VACUUM ANALYZE`, the first check in each backend plans again against the current size of `outcome`. At 200 rows (the warm-up drain) the generic plan is a sequential scan (cost `6.50` against `8.29` for `outcome_pkey`), and at 328 rows it is an index scan. Whether the first completing handoff has already pushed `outcome` past about 250 rows decides the mode. The plan then stays fixed while the drain grows `outcome` to 20,200 rows, so each check scans on average about 10,000 rows. In slow drains this check took `4,173 ms` per drain against `28 ms` in fast drains. The key-turn advisory lock waited `3,940 ms` against `214 ms`, because each handoff now held it longer. A production pool can enter the same state when autovacuum analyzes a small `outcome` table and a burst follows before the next analyze.

**Fix.** Migration 24 (`20261204000024_IndexPinnedRelaxedPlans`) sets `enable_seqscan = off` on the four relaxed shard functions (`grant_relaxed_shard_core`, `grant_relaxed_shard_batch`, `complete_relaxed_shard_batch`, `handoff_relaxed_shard_batch`). The setting applies only while one of these functions runs, including the triggers and foreign-key checks it fires. Every statement on this path is a keyed lookup, so its plans stay index plans at every table size. They stay cached and generic: `plan_cache_mode = force_custom_plan` also removed the slow mode, but it re-planned every statement on every call and drained at `7,352–8,843/s`. `PostgresAllocatorTests.RelaxedShardFunctionsNeverPlanSequentialScansOfKeyedTables` makes a sequential scan the cheapest plan on a new backend. It then asserts that the functions read `outcome`, `intent` and `attempt_event` only by index. Without the migration it counts 16 sequential scans of `outcome`, one for each completion.

**Repeated drains** (20,000 jobs, `default` mode, fresh database per drain, same container settings as above):

| Build | Run | Policy | Drains | Slow-mode drains | Range (/s) | Median (/s) |
|---|---|---|---:|---:|---:|---:|
| Migration 22 | sequential, #407 | `Relaxed` | 6 | 3 | 3,205–11,540 | 7,150 |
| Migration 22 | sequential | `Relaxed` | 10 | 4 | 3,487–13,425 | 12,388 |
| Migration 22 | sequential | `KeyedRelaxed` | 12 | 0 | 7,441–13,189 | 12,265 |
| Migration 24 | sequential | `Relaxed` | 12 | 0 | 11,056–13,271 | 12,577 |
| Migration 24 | sequential | `KeyedRelaxed` | 12 | 0 | 6,832–12,423 | 10,605 |
| Migration 22 | interleaved | `Relaxed` | 14 | 0 | 15,836–17,174 | 16,506 |
| Migration 24 | interleaved | `Relaxed` | 14 | 0 | 15,067–16,996 | 16,013 |
| Migration 22 | interleaved | `KeyedRelaxed` | 14 | 1 | 3,209–13,330 | 12,067 |
| Migration 24 | interleaved | `KeyedRelaxed` | 14 | 0 | 7,477–13,281 | 12,461 |

Each sequential row is a separate run at a different time, and host load changed between them, so compare their slow-mode counts, not their throughput. The interleaved rows alternate the two builds drain by drain, so host drift affects both builds equally; use them to compare throughput. The `outcome` check took `27–34 ms` per drain in all 24 traced migration 24 drains, against `4,173–4,207 ms` in the four slow migration 22 drains.

**Cost.** Index scans replace one-page sequential scans of `pool`, `pool_shard`, `generation` and `workflow_key_turn`. This costs `Relaxed` about 3% in the fast mode (interleaved median `16,013` against `16,506/s`). `KeyedRelaxed` shows no loss.

**Remaining variance.** `KeyedRelaxed` drains of about `7,500/s` (four of 26 with migration 24 and four of 26 without it) were a separate defect, a key-turn lock deadlock between handoffs. Migration 23's 25 ms `lock_timeout` on the handoff's steal breaks that cycle; [allocator migration 25](#allocator-migration-25-ordered-key-turn-locks-2026-12-08) makes the cycle impossible on every path.

### Allocator Migration 25: ordered key-turn locks (2026-12-08)

**Cause.** Admission and retirement of a key turn (`workflow_key_turn`) hold the key's transaction-scoped advisory lock until commit. Each statement took its keys' locks in sorted order, but a transaction can retire keys in more than one statement: a relaxed handoff in its own grant and again in its steal, and a direct grant in its own stripes and again in the stripes it steals. Two such transactions could take two keys' locks in opposite orders, and PostgreSQL aborted one after `deadlock_timeout` (1 s). On 2026-12-07 the server log recorded 12 `deadlock detected` errors between `handoff_relaxed_shard_batch` calls in about 60 `KeyedRelaxed` drains. Migration 23 bounded the handoff's steal with a 25 ms `lock_timeout` that rolls the steal back; the other paths kept the full wait.

**Fix.** Migration 25 (`20261204000025_OrderedKeyTurnLocks`) takes every turn lock through `claim_turn_locks`. A transaction waits for a turn lock only when its id is higher than every turn lock it already holds. It tries a lower id instead: admission still waits for it, because a key with pending rows must keep its turn, and retirement skips the busy key and leaves its turn. A wait cycle would need a transaction to wait for a lower id than one it holds, so turn locks cannot deadlock. A turn left without pending rows costs one index probe per grant until a later retirement or the empty-pool sweep removes it. The migration also fixes that sweep, which deleted idle turns without a lock. It could delete the turn of a key that an uncommitted admission was adding work to, which left that work without a turn. The sweep now only tries each lock.

**Tests.** `PostgresAllocatorTests` replays each interleaving with two open transactions. On `main` before this migration, `CrossOrderedPendingRetirementsBothCommit` fails with `40P01: deadlock detected`, and `EmptyPoolSweepKeepsTheTurnOfAKeyBeingAdmitted` loses the turn. Two more tests pin what must not change: a retirement never removes the turn of a key being admitted, and two concurrent retirements of one key still remove its turn.

**Repeated drains** (20,000 jobs, `default` mode, the two builds interleaved drain by drain, 2026-12-08):

| Policy | Build | Drains | Median (/s) | Range (/s) | Deadlocks logged |
|---|---|---:|---:|---:|---:|
| `KeyedRelaxed` | Migration 24 | 12 | 14,548 | 10,343–15,093 | 0 |
| `KeyedRelaxed` | Migration 25 | 12 | 14,363 | 10,512–15,191 | 0 |
| `Relaxed` | Migration 24 | 12 | 19,268 | 12,309–20,977 | 0 |
| `Relaxed` | Migration 25 | 12 | 19,738 | 12,944–20,599 | 0 |

The deadlock did not occur in this session with either build, so these rows show that migration 25 costs no throughput, not that it removes the stall. The tests show that.

## Reproduce

On a Linux host with at least 4 CPUs, Docker or Podman, .NET 10, Go 1.26+, Python 3 and Git:

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/postgres-dispatch-results \
  --engine docker --repeats 5 --store-cpus 0,1 --worker-cpus 2,3
```

The 2026-12-09 session's files: [summary](postgres-dispatch-2026-12-09-summary.csv) · [every run](postgres-dispatch-2026-12-09-unified.csv) · [latency summary](postgres-dispatch-2026-12-09-latency-summary.csv) · [latency, every cell and round](postgres-dispatch-2026-12-09-latency.csv) · [host](postgres-dispatch-2026-12-09-host.json). Its first run stopped in round 3, when a Restate 4,000/s latency cell timed out. The harness now records such a cell as saturated instead of aborting. Rounds 3–5 were rerun with `--resume-from-round 3` in the order the recorded seed gives, and `host.json` marks rounds 1–2 as kept.

The 2026-12-08 session's files: [summary](postgres-dispatch-2026-12-08-summary.csv) · [every run](postgres-dispatch-2026-12-08-unified.csv) · [Bifrost](postgres-dispatch-2026-12-08-bifrost.csv) · [TickerQ and Hangfire](postgres-dispatch-2026-12-08-external.csv) · [Restate](postgres-dispatch-2026-12-08-restate.csv) · [DBOS](postgres-dispatch-2026-12-08-dbos.csv) · [host](postgres-dispatch-2026-12-08-host.json).

[Benchmark harness source](../../../verification/benchmarks/postgres-dispatch/)
