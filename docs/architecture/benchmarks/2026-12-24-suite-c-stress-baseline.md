# Suite C: Fairness, Payload & I/O Stress, Bloat, and Crash Recovery (PG 16 & PG 19 Baseline)

This report records the live verification baseline for Suite C (`C1` multi-tenant noisy-neighbor fairness, `C2` payload & handler I/O matrix, and `C3` historical bloat + concurrent `WorkSearch` + recurring schedules + `SIGKILL` lease-takeover recovery) from Epic #657.

- **Data source:** [`2026-12-24-suite-c-stress-baseline.csv`](2026-12-24-suite-c-stress-baseline.csv) (110 validated cells: 55 arms on PostgreSQL 16 and 55 arms on PostgreSQL 19).
- **Hardware pinning:** `--store-cpus 0,1 --worker-cpus 2,3`, `BENCH_HTTP2_MAX_STREAMS=1024`, `--suite-depths 32 --repeats 1`, stock durable PostgreSQL (`fsync=on`, `synchronous_commit=on`, `full_page_writes=on`).
- **Fail-closed verification:** All 110 cells passed `qualify.check_suite_summary` with `barrier_verified=true` and `census_verified=true`.
- **Invariants `U-1` & `U-20`:** Core benchmarks stay free of Wolverine and Marten dependencies, every `C2` cell verifies exact SHA-256 checksums across `64 B`, `4 KiB`, and `32 KiB` state envelopes, `C3` bloat verifies zero sequential scans on `250k+` seeded rows, and `C3` crash recovery kills a real OS child worker process with `SIGKILL` (`0` lost runs, `0` duplicate effects).

## C1: Multi-Tenant Noisy-Neighbor Fairness (64 B / 2 ms)

### Bucket 1: Embedded In-Process (`embedded-in-process`)

| Arm | PG 16 runs/s | PG 16 quiet p99 ms | PG 16 WAL B/unit | PG 19 runs/s | PG 19 quiet p99 ms | PG 19 WAL B/unit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `bifrost-c1-fifo-noisy-neighbor` | 131.0 | 611.5 | 2,196.4 | 144.3 | 701.3 | 2,212.8 |
| `bifrost-c1-relaxed-noisy-neighbor` | 110.1 | 702.6 | 2,603.6 | 52.1 | 960.3 | 4,537.1 |
| `bifrost-c1-keyed-relaxed-noisy-neighbor` | 50.6 | 813.1 | 4,825.1 | 110.9 | 806.5 | 2,896.9 |
| `bifrost-c1-per-tenant-noisy-neighbor` | 74.8 | 724.2 | 3,602.1 | 75.8 | 716.7 | 3,867.4 |
| `dbos-c1-partitioned-noisy-neighbor` | 176.3 | 1,065.9 | 3,589.5 | 164.7 | 1,255.2 | 3,703.9 |

### Bucket 2: HTTP/2 Server (`http2-server`)

| Arm | PG 16 runs/s | PG 16 quiet p99 ms | PG 16 WAL B/unit | PG 19 runs/s | PG 19 quiet p99 ms | PG 19 WAL B/unit |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `bifrost-server-c1-keyed-noisy-neighbor` | 161.4 | 169.3 | 6,279.8 | 161.3 | 150.2 | 6,516.0 |
| `restate-go-c1-keyed-noisy-neighbor` | 88.6 | 143.9 | 3,865.4 | 96.2 | 115.1 | 3,561.1 |

## C2: Payload & Handler I/O Matrix (`64 B` / `4 KiB` / `32 KiB` × `0` / `10` / `50 ms`)

### Bucket 1: Embedded In-Process (`embedded-in-process`)

| Arm | Cell (Payload / I/O) | PG 16 runs/s | PG 16 WAL B/run | PG 19 runs/s | PG 19 WAL B/run |
| --- | --- | ---: | ---: | ---: | ---: |
| `bifrost-wf-payload-io-matrix` | `64 B` / `0 ms` | 343.5 | 5,625.0 | 324.0 | 7,693.6 |
| `bifrost-wf-payload-io-matrix` | `4 KiB` / `10 ms` | 232.9 | 5,510.9 | 241.2 | 8,315.9 |
| `bifrost-wf-payload-io-matrix` | `32 KiB` / `50 ms` | 110.8 | 7,565.2 | 117.5 | 7,826.7 |
| `dbos-wf-payload-io-matrix` | `64 B` / `0 ms` | 152.3 | 4,076.5 | 106.7 | 7,408.9 |
| `dbos-wf-payload-io-matrix` | `4 KiB` / `10 ms` | 152.9 | 4,058.9 | 163.7 | 6,590.2 |
| `dbos-wf-payload-io-matrix` | `32 KiB` / `50 ms` | 70.5 | 4,601.2 | 90.2 | 7,538.5 |

### Bucket 2: HTTP/2 Server (`http2-server`)

| Arm | Cell (Payload / I/O) | PG 16 runs/s | PG 16 WAL B/run | PG 19 runs/s | PG 19 WAL B/run |
| --- | --- | ---: | ---: | ---: | ---: |
| `bifrost-server-wf-payload-io-matrix` | `64 B` / `0 ms` | 336.5 | 6,046.8 | 370.0 | 8,776.6 |
| `bifrost-server-wf-payload-io-matrix` | `4 KiB` / `10 ms` | 217.7 | 6,468.3 | 224.2 | 8,328.3 |
| `bifrost-server-wf-payload-io-matrix` | `32 KiB` / `50 ms` | 85.3 | 9,590.8 | 107.9 | 8,670.0 |
| `restate-go-wf-payload-io-matrix` | `64 B` / `0 ms` | 165.6 | 4,073.9 | 158.7 | 4,079.1 |
| `restate-go-wf-payload-io-matrix` | `4 KiB` / `10 ms` | 161.3 | 8,115.8 | 148.7 | 8,117.6 |
| `restate-go-wf-payload-io-matrix` | `32 KiB` / `50 ms` | 97.2 | 36,796.5 | 91.3 | 36,799.5 |

### Bucket 3: Event-Driven Broker (`event-driven-broker`)

| Arm | Cell (Payload / I/O) | PG 16 runs/s | PG 19 runs/s |
| --- | --- | ---: | ---: |
| `inngest-wf-payload-io-matrix` | `64 B` / `0 ms` | 18.0 | 18.0 |
| `inngest-wf-payload-io-matrix` | `4 KiB` / `10 ms` | 17.7 | 18.0 |
| `inngest-wf-payload-io-matrix` | `32 KiB` / `50 ms` | 14.4 | 15.7 |

## C3: Historical Bloat, Recurring Schedules, and `SIGKILL` Crash Recovery (`embedded-in-process`)

| Arm | PG 16 runs/s | PG 16 Key Metric | PG 19 runs/s | PG 19 Key Metric |
| --- | ---: | --- | ---: | --- |
| `bifrost-c3-bloat-search-mixed-ops-crash` | 636.6 | `search p95 = 3.55 ms` (0 seq-scans on 250k rows) | 569.2 | `search p95 = 5.58 ms` (0 seq-scans on 250k rows) |
| `bifrost-c3-schedules-mixed-ops-crash` | 69.5 | 32 live + 16 recurring occurrences | 71.6 | 32 live + 16 recurring occurrences |
| `bifrost-c3-sigkill-recovery-mixed-ops-crash` | 2.4 | `recovery_takeover = 5,531.5 ms` (`lost=0`, `dup=0`) | 2.6 | `recovery_takeover = 5,521.1 ms` (`lost=0`, `dup=0`) |

## Key Takeaways

1. **Tenant isolation under noisy-neighbor contention (`C1`):** `Bifrost.Server` with `TenantRotation` keying holds quiet-tenant `p99` at `169.3 ms` (PG 16) / `150.2 ms` (PG 19) while sustaining `161.4` / `161.3 runs/s` — nearly `1.7–1.8×` Restate Go's aggregate throughput (`88.6` / `96.2 runs/s`) at comparable tail latency (`143.9` / `115.1 ms`). In the embedded bucket, Bifrost allocator modes keep quiet-tenant `p99` between `611` and `960 ms` versus DBOS Go partitioned queues at `1,066–1,255 ms`.
2. **Payload & I/O scaling (`C2`):** Embedded Bifrost leads DBOS Go across the full 9-cell matrix (`343.5` vs. `152.3 runs/s` at `64 B / 0 ms`, and `110.8` vs. `70.5 runs/s` at `32 KiB / 50 ms` on PG 16). In the HTTP/2 server bucket, `Bifrost.Server` keeps WAL compact at `32 KiB` (`8.7–9.6 KiB/run` via PostgreSQL TOAST compression) compared to Restate's uncompressed journal append (`36.8 KiB/run`).
3. **Operational resilience (`C3`):** With `250k+` historical rows pre-seeded, concurrent `WorkSearch` stays index-only (`0` sequential scans) at `3.55–5.58 ms` `p95` while live runs sustain `569–637 runs/s`. Under a real OS `SIGKILL` of an active worker, the standby peer takes over expired leases in `~5.5 s` with zero lost runs and zero duplicate effects.
