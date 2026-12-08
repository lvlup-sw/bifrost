# Durable Dispatch Comparison: Bifrost (PostgreSQL 16) vs. Restate, Warp, TickerQ, and Hangfire

Allocator migrations 20–22 make set-based batch handoff, stripe-sharded relaxed-priority pools, time-ordered `UUIDv7` `work_id` allocation, lazy `work_history` projection, and partial `outcome` / `attempt_event` indexes the production defaults in `PostgresWorkDispatcher` (`options: null`).

Every benchmark cell measured durable terminal completions under matched container and worker constraints (`--cpus=2 --memory=4g` storage/engine container, `DOTNET_PROCESSOR_COUNT=4` .NET 10 worker host) on an Intel Core i9-13900K (Linux x64):

- **PostgreSQL 16.16 engines** (**Bifrost**, **Warp** `128ac1bb`, **TickerQ 10.3.0**, **Hangfire 1.8.25** + `Hangfire.PostgreSql 1.21.1`): `fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, `max_connections=300`, fresh database per cell, 200-job warmup outside the measurement window, `VACUUM ANALYZE` after preload, `pg_stat_statements_reset()`, and `pg_stat_force_next_flush()` before reading `pg_stat_database.xact_commit`.
- **Restate 1.8.1** (`docker.io/restatedev/restate:1.8.1` + `Restate.Sdk 0.5.0`): fresh 2-vCPU, 4 GiB `restate-server` container per cell with synchronous Bifrost Raft log and RocksDB WAL (`rocksdb-disable-wal=false`, `rocksdb-disable-wal-fsync=false`), 200-job HTTP/2 warmup, native Prometheus WAL syncs/bytes (`restate_rocksdb_wal_synced_total`, `restate_rocksdb_wal_bytes_total`), Bifrost Raft record counts (`restate_bifrost_sequencer_committed_records_total`), and container CPU time (`/proc/1/stat`).

## Persisted completions per second (wall-clock drain)

Rates below measure `jobs / drain_seconds` from worker unpark/start until every job is durably recorded in a terminal state. Keyed arms (`Bifrost Keyed*`, `Restate keyed-rules`, `Restate virtual-object`) distribute load across eight competing keys (`k0..k7`).

| Engine / Policy | Mode | 64 jobs (/s) | 2,048 jobs (/s) | 20,000 jobs (/s) | vs. Restate default (20k) | vs. TickerQ 4w (20k) |
|---|---|---:|---:|---:|---:|---:|
| **Bifrost `Relaxed`** | `default` (`options: null`, 4w, 2 shards) | 2,287.5 | 11,490.3 | **14,086.5** | **2.10×** | **23.8×** |
| **Bifrost `KeyedRelaxed`** | `default` (8 keys + per-key cap, 2 shards) | 1,337.9 | 13,149.9 | **13,038.2** | **1.95×** | **22.0×** |
| **Warp `prefetch`** | `10 workers` (`PrefetchCount = 10`) | — | — | 11,972.3 | 1.79× | 20.2× |
| **Bifrost `Exact`** | `default` (`options: null`, 4w) | 1,154.8 | 10,216.9 | **9,113.2** | **1.36×** | **15.4×** |
| **Bifrost `KeyedExact`** | `default` (8 keys + per-key cap) | 2,545.0 | 8,291.5 | **8,839.6** | **1.32×** | **14.9×** |
| **Bifrost `Fifo`** | `default` (`options: null`, 4w) | 2,155.5 | 7,392.9 | **7,736.9** | **1.16×** | **13.1×** |
| **Bifrost `Keyed`** | `default` (8 keys + per-key cap) | 2,473.1 | 7,204.8 | **7,567.3** | **1.13×** | **12.8×** |
| **Restate 1.8.1** | `default` (preloaded service drain, unlimited) | 2,673.6 | **13,415.6** | 6,693.4 | 1.00× | 11.3× |
| **Warp `prefetch`** | `4 workers` (`PrefetchCount = 4`) | 407.6 | 3,787.2 | 5,060.3 | 0.76× | 8.5× |
| **TickerQ 10.3.0** | `unpaced64` (live `AddBatchAsync(500)`) | 251.5 | 2,200.8 | 4,973.1 | 0.74× | 8.4× |
| **Restate 1.8.1** | `live-send` (HTTP/2 `/restate/send` + drain) | 773.7 | 3,873.3 | 3,358.9 | 0.50× | 5.7× |
| **Restate 1.8.1** | `w128` (scoped concurrency = 128) | 5,709.4 | 11,473.2 | 2,744.9 | 0.41× | 4.6× |
| **Warp `default`** | `10 workers` (no prefetch) | — | — | 2,554.7 | 0.38× | 4.3× |
| **Restate 1.8.1** | `keyed-rules` (8 keys, `128` scope / `32` per-key) | **6,208.1** | 12,446.6 | 2,452.7 | 0.37× | 4.1× |
| **Warp `default`** | `4 workers` (0 prefetch) | 245.8 | 508.7 | 687.0 | 0.10× | 1.2× |
| **Restate 1.8.1** | `virtual-object` (8 single-writer actor keys) | 1,721.2 | 1,290.6 | 668.0 | 0.10× | 1.1× |
| **Bifrost `Fifo`** | `strict4` (4w, 0 prefetch) | 834.5 | 951.3 | 666.1 | 0.10× | 1.1× |
| **TickerQ 10.3.0** | `strict4` (preload drain, 4w) | 187.6 | 542.8 | 591.9 | 0.09× | 1.0× |
| **Restate 1.8.1** | `strict4` (scoped concurrency = 4) | 1,118.1 | 1,749.8 | 528.9 | 0.08× | 0.9× |
| **Bifrost `Exact`** | `strict4` (4w, 0 prefetch) | 1,187.4 | 671.3 | 523.8 | 0.08× | 0.9× |
| **Bifrost `Relaxed`** | `strict4` (4w, 0 prefetch) | 403.2 | 524.6 | 514.3 | 0.08× | 0.9× |
| **Hangfire 1.8.25** | `w32` (preload drain, 32w) | 222.1 | 343.4 | 423.6 | 0.06× | 0.7× |
| **TickerQ 10.3.0** | `default` (out-of-the-box, 32w) | 217.6 | 494.6 | 312.9 | 0.05× | 0.5× |
| **TickerQ 10.3.0** | `tuned64` (preload drain, 64w) | 231.6 | 507.6 | 240.8 | 0.04× | 0.4× |
| **Hangfire 1.8.25** | `strict4` (preload drain, 4w) | 74.4 | 253.0 | 68.0 | 0.01× | 0.1× |

At 20,000 jobs under `default` (`options: null`), **Bifrost `Relaxed` (`14,086.5/s`) leads Restate `default` (`6,693.4/s`) by `2.10×`, Warp `prefetch` 4w (`5,060.3/s`) by `2.78×`, TickerQ 4w (`591.9/s`) by `23.8×`, and Hangfire 32w (`423.6/s`) by `33.3×`**. Under 8-key fairness caps (`128` pool / `32` per-key), **Bifrost `KeyedRelaxed` (`13,038.2/s`) leads Restate `keyed-rules` (`2,452.7/s`) by `5.32×`**.

The 64- and 2,048-job cells above start Bifrost's clock with a cold connection pool. [Warm start and drain tail](postgres-dispatch-startup.md) reruns those depths with both engines starting warm, 5 runs per cell.

[Bifrost raw CSV](postgres-dispatch-bifrost.csv) · [Restate, Warp, TickerQ, and Hangfire raw CSV](postgres-dispatch-external.csv) · [Prior grant-next and refill baselines](postgres-refill.md)

## Per-job cost dimensions at 20,000 jobs

For Restate 1.8.1, `Commits / Job` reports RocksDB WAL `fsync`s per job (`restate_rocksdb_wal_synced_total`), `Ops / Job` reports committed Bifrost Raft log records per job (`restate_bifrost_sequencer_committed_records_total`), `WAL KB / Job` reports RocksDB WAL bytes (`restate_rocksdb_wal_bytes_total`), and `Server ms / Job` reports `restate-server` CPU time (`/proc/1/stat`).

| Engine / Policy | Mode | Drain (/s) | Event / Handler (/s) | Commits (Syncs) / Job | SQL Stmts (Log Ops) / Job | WAL KB / Job | Server ms / Job |
|---|---|---:|---:|---:|---:|---:|---:|
| **Bifrost `Relaxed`** | `default` (4w, 2 shards) | **14,086.5** | **14,365.0** | **0.0168** | 4.24 | 5.68 | 0.259 |
| **Bifrost `KeyedRelaxed`** | `default` (8 keys, 2 shards) | **13,038.2** | **13,268.7** | **0.0167** | 4.21 | 5.95 | 0.292 |
| **Bifrost `Exact`** | `default` (4w) | 9,113.2 | 9,230.1 | **0.0082** | 4.15 | 7.93 | 0.293 |
| **Bifrost `KeyedExact`** | `default` (8 keys) | 8,839.6 | 8,935.9 | **0.0082** | 5.17 | 8.22 | 0.306 |
| **Bifrost `Fifo`** | `default` (4w) | 7,736.9 | 7,842.5 | **0.0083** | 4.15 | 8.37 | 0.337 |
| **Restate 1.8.1** | `default` (preloaded drain) | 6,693.4 | 6,723.2 | 0.0641 | 3.12 | **0.79** | 0.129 |
| **Warp `prefetch`** | `4 workers` | 5,060.3 | 5,272.2 | 0.2009 | **0.56** | 1.95 | **0.058** |
| **TickerQ 10.3.0** | `unpaced64` (live) | 4,973.1 | 5,003.1 | 2.1665 | 3.16 | 1.41 | 0.341 |
| **Restate 1.8.1** | `live-send` (full lifecycle) | 3,358.9 | 3,376.6 | 0.0673 | 4.97 | 1.84 | 0.545 |
| **Restate 1.8.1** | `w128` (scoped cap = 128) | 2,744.9 | 2,751.3 | 0.1489 | 3.25 | 0.79 | 0.206 |
| **Restate 1.8.1** | `keyed-rules` (8 keys, 128/32) | 2,452.7 | 2,458.1 | 0.1524 | 3.25 | 0.81 | 0.237 |
| **Warp `default`** | `4 workers` | 687.0 | 690.1 | 0.4155 | 1.18 | 1.95 | 0.143 |
| **Restate 1.8.1** | `virtual-object` (8 actor keys) | 668.0 | 668.6 | 1.1260 | 4.00 | 0.88 | 0.940 |
| **TickerQ 10.3.0** | `strict4` (preload 4w) | 591.9 | 663.7 | 6.2799 | 6.00 | 1.40 | 2.937 |
| **Restate 1.8.1** | `strict4` (scoped cap = 4) | 528.9 | 529.1 | 0.6609 | 3.75 | 0.85 | 0.880 |
| **Hangfire 1.8.25** | `w32` (preload 32w) | 423.6 | 423.8 | 21.0988 | 42.02 | 4.57 | 3.069 |
| **TickerQ 10.3.0** | `default` (preload 32w) | 312.9 | 333.5 | 6.5321 | 6.00 | 1.41 | 3.110 |
| **Hangfire 1.8.25** | `strict4` (preload 4w) | 68.0 | 68.0 | 23.2617 | 42.03 | 4.57 | 2.166 |

## Architectural analysis across engines

1. **Bifrost vs. Restate 1.8.1: Moderate queue burst vs. deep backlog & flow control.**
   - **Where Restate leads (`<= 2,048` depth & raw WAL compactness):** Restate's custom Rust storage stack (Bifrost Raft log + RocksDB LSM-tree without 8 KB SQL B-tree full-page images) writes just **`0.79 KB/job`** on drain (`1.84 KB/job` full admission+drain lifecycle) and reaches **`13,415.6/s` drain (`21,274.4/s` handler window)** at `2,048` preloaded jobs (`6,208.1/s` at `64` jobs).
   - **Where Bifrost leads (`20,000` backlog depth & concurrency/fairness enforcement):** Every Restate invocation executes over its own per-invocation HTTP/2 stream and Raft partition state machine. At `20,000` preloaded invocations, RocksDB L0 flushes and 24-partition queue scheduling settle Restate's unthrottled drain to **`6,693.4/s`**, while enabling Restate 1.8's scoped flow-control rules (`restate-w128` or `restate-keyed-rules`) doubles WAL `fsync`s/job (`0.064 -> 0.152`) and drops throughput to **`2,452.7–2,744.9/s`**. Bifrost's set-based PostgreSQL `handoff_relaxed_shard_batch` claims and completes up to **128 jobs per SQL statement**, keeping `fsync` commits at **`0.0167/job`** (`9×` fewer syncs/job than `restate-keyed-rules`) and sustaining **`14,086.5/s` (`Relaxed`)** and **`13,038.2/s` (`KeyedRelaxed`)** directly on general-purpose PostgreSQL 16.
2. **Single-CTE batch handoff (`0.008–0.017` commits/job vs `6.3` in TickerQ and `21.1` in Hangfire).** Under `fsync=on` and `synchronous_commit=on`, `XLogFlush` stalls govern wall-clock throughput. Hangfire commits ~21–23 transactions and ~42 SQL statements per job; TickerQ's preloaded backlog path executes three separate per-job status `UPDATE`s (`Idle -> Queued/LockHolder -> InProgress -> DueDone`, ~6.3 commits/job) and degrades at higher worker counts on 2 PostgreSQL vCPUs (`591.9/s` at 4w -> `312.9/s` at 32w -> `240.8/s` at 64w). Note that starting in TickerQ `10.4.0`, `TickerQLicenseHostedService` disables execution without a signed `tickerq.tqlicense` file; `10.3.0` is the final MIT-licensed .NET 10 release.

## Allocator Migration 22 WAL & throughput impact (20,000 jobs)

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

## Reproduce

Run the systematized 5-engine benchmark suite on a Linux host with .NET 10, Python 3, Git, and Podman (or `--engine docker`):

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/postgres-dispatch-results
```

[Benchmark harness source](../../../verification/benchmarks/postgres-dispatch/)
