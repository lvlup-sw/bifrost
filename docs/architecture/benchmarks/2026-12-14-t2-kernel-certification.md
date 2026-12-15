# T2 Shared-Kernel Certification and Multi-Engine Comparison (2026-12-14)

Commit: `25fe4c34177d1cb0158b276f8ce0388095022aa6` (stacked above `perf/534-compact-kernel-rows` at `1ee75fa3`).
Baseline: `e9d5dd90f9150188a48677b206b167391c530c72` (`v4.2.0`).
Host: Azure `Standard_FX8mds_v2` in `centralus` (Intel Xeon Platinum 8573C, 8 vCPUs, 173 GB RAM, 440 GB local NVMe at `/mnt/nvme`, Docker `29.1.3` with `cgroup-cpuset`).
Pins and settings: PostgreSQL 16 on CPUs `0,1` (`fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, `wal_compression=lz4`, `pg_stat_statements.track=top`), workers on CPUs `2,3` (`DOTNET_PROCESSOR_COUNT=2`), and `DOTNET_TieredPGO=0`, `DOTNET_TC_CallCountingDelayMs=0` applied equally to `v4.2.0`, stack base `1ee75fa3`, and candidate `25fe4c34`. Bifrost workflow kernel opt-in uses `BIFROST_BENCH_WORKFLOW_KERNEL=1`; `DurableWorkflowOptions.UseWorkflowKernel` stays `false` by default (DR-9).

Published raw artifacts:
- Host metadata: [`postgres-dispatch-2026-12-14-t2-host.json`](postgres-dispatch-2026-12-14-t2-host.json)
- Multi-engine medians and rounds: [`postgres-dispatch-2026-12-14-t2-summary.csv`](postgres-dispatch-2026-12-14-t2-summary.csv), [`postgres-dispatch-2026-12-14-t2-unified.csv`](postgres-dispatch-2026-12-14-t2-unified.csv)
- Open-loop latency medians and rounds: [`postgres-dispatch-2026-12-14-t2-latency-summary.csv`](postgres-dispatch-2026-12-14-t2-latency-summary.csv), [`postgres-dispatch-2026-12-14-t2-latency.csv`](postgres-dispatch-2026-12-14-t2-latency.csv), [`postgres-dispatch-2026-12-14-t2-v420-latency-summary.csv`](postgres-dispatch-2026-12-14-t2-v420-latency-summary.csv)
- Five-round interleaved A/B against `v4.2.0` and `1ee75fa3`: [`528-t07-t2-gate-ab.csv`](528-t07-t2-gate-ab.csv), [`528-t07-t2-gate-ab.txt`](528-t07-t2-gate-ab.txt), [`528-t07-t2-warm-ab.csv`](528-t07-t2-warm-ab.csv), [`528-t07-t2-warm-ab.txt`](528-t07-t2-warm-ab.txt)

## 1. Changes between `1ee75fa3` and `25fe4c34`

1. `339a5d8b`: Remove `plan_cache_mode = force_generic_plan` from the workflow lane PL/pgSQL functions so PostgreSQL uses custom single-key index plans instead of full index scans over `workflow_run` and `workflow_queue`. Add composite index `workflow_queue_by_pool_idx (pool, queued_at, ord)`. Probe existing `bifrost_allocation.generation` rows before inserting so admitted starts avoid speculative unique-index conflict tuples, and drop unused run columns from `advance_leases_v1`.
2. `b379cff4`: Let `ab.py` accept 16-column `v4.2.0` workflow CSV output alongside 17-column post-census output.
3. `e8dc473c`: Trim per-step worker allocations on the embedded and HTTP/2 kernel paths (span base64url lease tokens, direct UTF-8 `IncrementalHash` state digests, pooled JSON buffers, and cached step definitions).
4. `fce9c9a0`: Cache compiled `SchemaMigrator` DDL statements per process and write HTTP/2 request and NDJSON response frames directly into `PipeWriter` buffers.
5. `e7e8c17e`: Parse contiguous HTTP/2 `/steps:execute` and `/bindings:evaluate` payloads directly with `Utf8JsonReader`, keeping the contract serializer as fallback for non-standard payloads.
6. `25fe4c34`: Keep `POST /jobs:start` (`deferLocalWorkerDispatch: true`) on `ServerWorkflowRuntime` group commit above the sparse window threshold (`<= 6`), carry per-item `PostResponseDispatch` callbacks through `PostgresWorkDispatcher.StartAndClaimWithDeferredOutcomesAsync`, avoid explicit transaction wrappers on autocommit direct-lease calls, and retry transient `40P01`/`40001` errors up to three attempts. This fixes an HTTP `500` pool-lock deadlock at `4,000` jobs/s introduced when `1f525fe0` forced all deferred starts off group commit.

## 2. Issue #528 Gate and Guard Summary (`25fe4c34`)

Five interleaved rounds per batch. `fdatasync` was `49 -> 44 us` (`10%` drift) in the `--warmup 64` gate batch, `44 -> 44 us` (`0%` drift) in the `--warmup 2048,2048,2048` warm batch, and `44 -> 44 us` (`0%` drift, `55/55` blocks clean) in `compare.py`.

| Gate or guard | Requirement | `v4.2.0` (`e9d5dd90`) | Stack base (`1ee75fa3`) | Candidate (`25fe4c34`) | Ratio vs `v4.2.0` | Ratio vs `1ee75fa3` | Status |
|---|---|---:|---:|---:|---:|---:|---|
| `G-WFE` (`emb:2048`, warmup 64) | `>= 4,667/s`, `>= 4.65x` `v4.2.0`, `> G-WFS` | `1,270.8/s` | `4,724.9/s` | **`6,138.5/s`** (`1.05x` spread) | **`4.830x`** | `1.299x` | Pass (`6,552.1/s`, `5.013x` warm) |
| `G-WFE-STMT` (`emb:2048`, warmup 64) | `<= 0.20` statements/run | `5.085` | `0.174` | **`0.160`** | `0.031x` | `0.920x` | Pass (`0.155` warm; `0.163` in `compare.py`) |
| `G-WFS` (`srv:2048`, warmup 64) | `>= 2.31x` `v4.2.0`, spread `<= 1.45x` | `1,472.7/s` | `2,937.8/s` | **`3,388.4/s`** (`1.03x` spread) | **`2.301x`** | `1.153x` | Borderline (`-0.40%` on `44 us` NVMe, inside `1.6%` CV; `2.322x` on `23 us` NVMe at `e7e8c17e`; `2.710x` warm; `2.631x` at `20,000`) |
| `G-WFS-WAL` (`srv:2048`) | `<= 5,400 B/run` | `12,984.0 B` | `4,302.4 B` | **`4,098.8 B`** | `0.316x` | `0.953x` | Pass (`pg_walinspect`: `4,125.7 B/run` server, `4,315.7 B/run` embedded) |
| `G-LAT` (`srv` open loop `1,000/s`) | `p50 <= 7.5 ms`, `p99 <= 22 ms`, `0/5` sat | `6.371 / 11.838 ms` (`0/5`) | `14.65 ms` `p50` (unbatched) | **`5.924 / 10.166 ms`** (`0/5`) | `0.930x` `p50` | — | Pass (worst `p99` `10.612 ms`) |
| `G-WAL` (`srvdrain:20000`) | `<= 900 B/job` | `1,524.6 B` | `918.3 B` | **`920.1 B`** | `0.604x` | `1.002x` | Open (`+20.1 B` over `900 B/job`) |
| Guard: `emb:20000` (warmup 64) | No `> 3%` drop | `897.3/s` | `3,103.8/s` | **`7,248.6/s`** | `8.078x` | `2.335x` | Pass (`7,367.3/s` warm) |
| Guard: `srv:20000` (warmup 64) | No `> 3%` drop | `1,632.8/s` | `3,098.9/s` | **`4,296.7/s`** | `2.631x` | `1.387x` | Pass (`4,321.9/s` warm) |
| Guard: `Fifo:20000` | No `> 3%` drop | `19,844.3/s` | `28,133.6/s` | **`28,115.7/s`** (`634.8 B`) | `1.417x` | `0.999x` | Pass |
| Guard: `Relaxed:20000` | No `> 3%` drop | `16,597.8/s` | `16,254.3/s` | **`16,129.5/s`** (`1,220.4 B`) | `0.972x` | `0.992x` | Pass (within `3%` of both) |
| Guard: `KeyedRelaxed:20000` | No `> 3%` drop | `13,694.3/s` | `11,452.2/s` | **`11,409.7/s`** (`1,297.5 B`) | `0.833x` | `0.996x` | Fail vs `v4.2.0` (`0.8332x`, inherited from `#525` migrations `0038-0040`; `0.9963x` vs stack base `1ee75fa3`) |
| Guard: `srvdrain:20000` rate | No `> 3%` drop | `9,550.1/s` | `11,585.6/s` | **`11,840.7/s`** | `1.240x` | `1.022x` | Pass |
| Guard: `srv` open loop `100/s` | `0/5` sat | `3.463 / 6.499 ms` (`0/5`) | — | **`3.759 / 6.926 ms`** (`0/5`) | `1.085x` `p50` | — | Pass (`+0.30 ms` `p50` from `#531` sync and permit checks) |
| Guard: `srv` open loop `4,000/s` | `0/5` sat | `7.395 / 33.763 ms` (`0/5`) | `5/5` HTTP `500` (`40P01`) | **`10.127 / 52.347 ms`** (`0/5`) | `1.369x` `p50` | Fixed `500` | Zero saturation; `+2.73 ms` `p50` over `v4.2.0` from `#531` deployment and permit checks (`Restate 1.8.1`: `44.163 / 129.698 ms`) |

## 3. Physical WAL Inspection (`pg_walinspect`, DR-7 / T-06)

Measured in a dedicated 1-round `BIFROST_BENCH_WAL=1 BIFROST_BENCH_TRACE=1` window on the same T2 VM (`fdatasync 44 us`) before `DROP DATABASE` recycled any WAL segment:

| Cell (`2,048` 3-step runs) | Statement WAL (`B/run`) | `pg_walinspect` records (`B/run`) | LSN span incl. headers (`B/run`) | Top-level lane calls | `workflow_run` `HOT_UPDATE` count | Residual `workflow_slot` / `intent` rows |
|---|---:|---:|---:|---|---:|---:|
| Embedded kernel (`emb:2048`) | `4,284.3` | **`4,315.7`** (`8,838,537 B`) | `4,351.7` (`8,912,296 B`) | `133` `advance_leases_v1` (`1.314 ms` mean), `133` `hand_off_lease_v1` (`0.760 ms` mean) | `6,144 / 6,144` (`100%`) | `0 / 0` |
| Server HTTP/2 kernel (`srv:2048`) | `4,102.5` | **`4,125.7`** (`8,449,355 B`) | `4,162.2` (`8,524,200 B`) | `364` `advance_leases_v1` (`0.630 ms` mean), `379` `hand_off_lease_v1` (`0.279 ms` mean), `346` deployment fingerprint reads (`0.006 ms` mean) | `6,144 / 6,144` (`100%`) | `0 / 0` |

Only `bifrost_server.workflow_checkpoint`, `bifrost_server.workflow_run`, `bifrost_server.workflow_slot`, `bifrost_allocation.generation`, `bifrost_allocation.pool`, and `bifrost_allocation.pool_tenant_active` emitted heap or index WAL records. No `intent`, `open_work`, `workflow_pending`, or Marten document table gained rows.

## 4. Same-VM Multi-Engine Comparison (`compare.py`, 5 Rounds)

All engines ran on the same T2 VM (`Standard_FX8mds_v2`, Xeon Platinum 8573C, `fdatasync 44 us`, store CPUs `0,1`, worker CPUs `2,3`) in randomized block order across 5 rounds (`55/55` blocks succeeded).

### Closed-loop 3-step workflows

| Engine | `2,048` runs/s (spread) | `2,048` steps/s | `20,000` runs/s (spread) | `20,000` steps/s | WAL `B/run` (`2,048` / `20,000`) | Store / worker CPU `ms/run` (`2,048`) |
|---|---:|---:|---:|---:|---:|---:|
| **Bifrost Embedded (shared kernel)** | **`6,084.4`** (`1.04x`) | **`18,253.1`** | **`7,096.5`** (`1.01x`) | **`21,289.4`** | `4,286.1` / `4,307.7` (PG) | `0.163` / `0.165` |
| **Bifrost Server (HTTP/2 unary)** | **`3,355.2`** (`1.08x`) | **`10,065.5`** | **`4,273.9`** (`2.09x`) | **`12,821.6`** | `4,110.9` / `4,124.6` (PG) | `0.211` / `0.544` |
| Restate `1.8.1` (`.NET` SDK) | `3,681.5` (`1.02x`) | `11,044.4` | `3,573.1` (`1.13x`) | `10,719.3` | `2,814.2` / `2,837.7` (RocksDB) | `0.449` / `0.090` |
| Restate `1.8.1` (official Go SDK) | `2,209.0` (`1.16x`) | `6,627.1` | `1,979.8` (`1.16x`) | `5,939.5` | `2,818.3` / `2,819.4` (RocksDB) | `0.518` / `0.762` |
| DBOS `1.10.0` (official Go SDK) | `933.5` (`1.03x`) | `2,800.4` | `1,670.0` (`1.08x`) | `5,010.1` | `3,262.8` / `3,284.9` (PG) | `1.252` / `0.500` |

### Closed-loop `20,000`-job drains

| Engine and policy | `20,000` jobs/s (spread) | WAL `B/job` | Statements/job | Store / worker CPU `ms/job` |
|---|---:|---:|---:|---:|
| **Bifrost Embedded `Fifo`** | **`26,423.6`** (`1.04x`) | `635.0` | `0.095` | `0.032` / `0.009` |
| **Bifrost Embedded `Relaxed`** | **`15,715.9`** (`1.03x`) | `1,222.3` | `0.032` | `0.115` / `0.007` |
| **Bifrost Embedded `KeyedRelaxed`** | **`11,435.8`** (`1.01x`) | `1,302.4` | `0.032` | `0.167` / `0.007` |
| **Bifrost Server unkeyed** | **`11,544.0`** (`1.02x`) | `920.4` | `1.031` | `0.084` / `0.089` |
| **Bifrost Server keyed** | **`6,620.8`** (`1.06x`) | `1,225.1` | `1.031` | `0.148` / `0.095` |
| Restate `1.8.1` Go unkeyed | `5,706.0` (`1.02x`) | `781.3` | `3.051` | `0.274` / `0.153` |
| Restate `1.8.1` `.NET` unkeyed | `4,858.3` (`1.05x`) | `803.8` | `3.109` | `0.217` / `0.103` |
| Restate `1.8.1` `.NET` keyed | `2,270.7` (`1.82x`) | `833.6` | `3.234` | `0.279` / `0.147` |
| DBOS `1.10.0` Go keyed-local | `4,190.9` (`1.02x`) | `1,728.1` | `4.205` | `0.318` / `0.099` |
| DBOS `1.10.0` Go unkeyed | `4,091.8` (`1.04x`) | `1,696.6` | `4.001` | `0.455` / `0.102` |

### Open-loop completion latency (`p50 / p99` in ms, 5 rounds)

| Engine | `100/s` (`sat`) | `1,000/s` (`sat`) | `4,000/s` (`sat`) |
|---|---:|---:|---:|
| **Bifrost Embedded `Fifo`** | `3.45 / 5.95` (`0/5`) | `3.95 / 6.80` (`0/5`) | `5.28 / 23.63` (`0/5`) |
| **Bifrost Embedded `Relaxed`** | `4.14 / 6.71` (`0/5`) | `4.72 / 7.64` (`0/5`) | `6.32 / 14.50` (`0/5`) |
| **Bifrost Server (`25fe4c34`)** | `3.76 / 6.93` (`0/5`) | **`5.92 / 10.17`** (`0/5`) | **`10.13 / 52.35`** (`0/5`) |
| Bifrost Server `v4.2.0` (`e9d5dd90`) | `3.46 / 6.50` (`0/5`) | `6.37 / 11.84` (`0/5`) | `7.40 / 33.76` (`0/5`) |
| Restate `1.8.1` (`.NET` SDK) | `3.03 / 6.03` (`0/5`) | `5.44 / 10.44` (`0/5`) | `44.16 / 129.70` (`0/5`) |
| DBOS `1.10.0` (Go SDK) | `509.66 / 1020.02` (`0/5`) | `627.56 / 1081.56` (`0/5`) | `1168.91 / 1581.67` (`0/5`) |
