# Suite A Baseline: Non-Linear Workflows, Branching, Retries & Sagas (PG 16 & PG 19)

Date: 2026-12-24
Tracking: Epic #657 (PR 1 — `bench/suite-a-nonlinear`, stacked on #656)
Spec: [`docs/designs/2026-12-24-sophisticated-benchmark-suite.md`](../../designs/2026-12-24-sophisticated-benchmark-suite.md)
Raw summary CSV: [`2026-12-24-suite-a-nonlinear-baseline.csv`](./2026-12-24-suite-a-nonlinear-baseline.csv)

## Method & Parity Verification

All 20 arms ran live via `compare.py --suites suite-a --suite-depths 64 --repeats 1` on both PostgreSQL 16 and PostgreSQL 19 (40 verified cells total) with:

- Disjoint CPU pinning (`--store-cpus 0,1 --worker-cpus 2,3`), `BENCH_HTTP2_MAX_STREAMS=1024`, steady-state worker logging suppressed, `pg_stat_statements.track=none` on harness/monitor sessions, and PG 18+ `pg_stat_io` WAL sync counters.
- Fail-closed Suite A durability barrier probes (`barrier_verified=true` on all 40 cells):
  - `A1` (`fork4`): verified all 4 fork arms durably joined (`workflow_join_barrier.joined = true`, `remaining_arms = 0` on Bifrost; 4 durable child `SUCCESS` rows on DBOS; 4 durable arm journal entries on Restate) before `Finalize` executed.
  - `A2` (`branch-loop`): verified deterministic 70% standard / 30% escalated routing (`std=46`, `esc=18` at depth 64) and child step 1 durability before child step 2.
  - `A3` (`saga-0`, `saga-retry`, `saga-compensate`): verified attempt-1 transient failure reused the same `EffectId` on retry and verified the `reserve` compensation ledger row was durably committed before `release-reserve` ran (`compensated=7` at depth 64).
- Deterministic census (`census_verified=true` on all 40 cells) and `qualify.check_suite_summary` passed with zero errors.

## Bucket 1: Embedded In-Process (`embedded-in-process`)

| Workload | Arm | PG 16 runs/s | PG 16 commits/run | PG 16 WAL B/run | PG 19 runs/s | PG 19 commits/run | PG 19 WAL B/run |
|---|---|---:|---:|---:|---:|---:|---:|
| `A1` `fork4` | `bifrost-wf-fork4` | **47.0** | 11.25 | 30,831 | **62.4** | 11.22 | 32,630 |
| `A1` `fork4` | `dbos-wf-fork4` | 18.4 | 45.81 | 21,009 | 20.9 | 46.36 | 22,282 |
| `A2` `branch-loop` | `bifrost-wf-branch-loop` | **138.1** | 8.02 | 7,476 | **133.1** | 8.09 | 9,982 |
| `A2` `branch-loop` | `dbos-wf-branch-loop` | 39.1 | 14.41 | 4,978 | 53.0 | 15.13 | 5,906 |
| `A3` `saga-0` | `bifrost-wf-saga-0` | **89.2** | 7.42 | 8,880 | **65.2** | 9.09 | 10,542 |
| `A3` `saga-0` | `dbos-wf-saga-0` | 47.8 | 12.31 | 4,102 | 49.7 | 13.05 | 5,006 |
| `A3` `saga-retry` | `bifrost-wf-saga-retry` | **67.0** | 9.58 | 9,160 | 50.9 | 10.06 | 11,109 |
| `A3` `saga-retry` | `dbos-wf-saga-retry` | 42.1 | 13.41 | 4,108 | **54.2** | 13.39 | 5,014 |
| `A3` `saga-compensate` | `bifrost-wf-saga-compensate` | **67.2** | 10.05 | 9,216 | **59.5** | 10.84 | 10,903 |
| `A3` `saga-compensate` | `dbos-wf-saga-compensate` | 42.9 | 12.52 | 4,133 | 48.4 | 12.47 | 5,036 |

## Bucket 2: HTTP/2 Server (`http2-server`)

| Workload | Arm | PG 16 runs/s | PG 16 WAL/Log B/run | PG 19 runs/s | PG 19 WAL/Log B/run |
|---|---|---:|---:|---:|---:|
| `A1` `fork4` | `bifrost-server-wf-fork4` | 100.7 | 15,835 | 98.3 | 18,356 |
| `A1` `fork4` | `restate-go-wf-fork4` | **126.3** | 16,591 | **111.9** | 16,569 |
| `A2` `branch-loop` | `bifrost-server-wf-branch-loop` | **234.8** | 5,682 | **212.0** | 7,627 |
| `A2` `branch-loop` | `restate-go-wf-branch-loop` | 159.1 | 4,677 | 148.7 | 4,678 |
| `A3` `saga-0` | `bifrost-server-wf-saga-0` | **515.5** | 5,165 | **534.2** | 6,597 |
| `A3` `saga-0` | `restate-go-wf-saga-0` | 278.4 | 3,960 | 269.9 | 3,957 |
| `A3` `saga-retry` | `bifrost-server-wf-saga-retry` | **471.0** | 5,285 | **453.7** | 6,980 |
| `A3` `saga-retry` | `restate-go-wf-saga-retry` | 260.5 | 3,994 | 236.2 | 3,992 |
| `A3` `saga-compensate` | `bifrost-server-wf-saga-compensate` | 199.0 | 5,757 | 222.6 | 7,512 |
| `A3` `saga-compensate` | `restate-go-wf-saga-compensate` | **260.5** | 3,971 | **282.1** | 3,964 |

## Observations

1. **Embedded `WorkflowKernel` runs all non-linear primitives on pure SQL:** Zero fallback coordinator documents and zero held slots were recorded across `fork4`, `branch-loop`, and `saga-*`. Compared to DBOS Go on the same PostgreSQL store, Bifrost commits 4x fewer transactions on `fork4` (11.2 vs 45.8 commits/run) and reaches 2.6x–3.0x higher throughput.
2. **HTTP/2 server bucket shows sharp workload specialization:** `Bifrost.Server` leads `branch-loop`, `saga-0`, and `saga-retry` by 1.4x–2.0x over Restate Go, while Restate Go holds an edge on `fork4` and `saga-compensate` (where `Bifrost.Server`'s compensation round-trip uses an extra binding evaluation pass).
3. **Smoke-depth note:** Depth 64 with 1 repeat verifies end-to-end correctness, barriers, and census across PG 16 and PG 19; formal publication numbers should run 5 interleaved rounds at depths `64,256,1024`.
