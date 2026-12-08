# Durable Dispatch Comparison: Bifrost (PostgreSQL 16) vs. Restate, DBOS, Warp, TickerQ, and Hangfire

Allocator migrations 20–22 make set-based batch handoff, stripe-sharded relaxed-priority pools, time-ordered `UUIDv7` `work_id` allocation, lazy `work_history` projection, and partial `outcome` / `attempt_event` indexes the production defaults in `PostgresWorkDispatcher` (`options: null`).

Every benchmark cell measured durable terminal completions under matched container and worker constraints (`--cpus=2 --memory=4g` storage/engine container, `DOTNET_PROCESSOR_COUNT=4` .NET 10 worker host) on an Intel Core i9-13900K (Linux x64):

- **PostgreSQL 16.16 engines** (**Bifrost**, **Warp** `128ac1bb`, **TickerQ 10.3.0**, **Hangfire 1.8.25** + `Hangfire.PostgreSql 1.21.1`): `fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, `max_connections=300`, fresh database per cell, 200-job warmup outside the measurement window, `VACUUM ANALYZE` after preload, `pg_stat_statements_reset()`, and `pg_stat_force_next_flush()` before reading `pg_stat_database.xact_commit`.
- **Restate 1.8.1** (`docker.io/restatedev/restate:1.8.1` + `Restate.Sdk 0.5.0`): fresh 2-vCPU, 4 GiB `restate-server` container per cell with synchronous Bifrost Raft log and RocksDB WAL (`rocksdb-disable-wal=false`, `rocksdb-disable-wal-fsync=false`), 200-job HTTP/2 warmup, native Prometheus WAL syncs/bytes (`restate_rocksdb_wal_synced_total`, `restate_rocksdb_wal_bytes_total`), Bifrost Raft record counts (`restate_bifrost_sequencer_committed_records_total`), and container CPU time (`/proc/1/stat`).
- **DBOS Transact 1.10.0** (official Go SDK `dbos-transact-golang` v1.10.0, added 2026-12-07): same PostgreSQL 16.16 container, durability flags, fresh database per cell, 200-workflow warmup, `VACUUM ANALYZE`, and counters as the other PostgreSQL engines. DBOS ships no official .NET SDK (the `Dbos.Transact` NuGet package is a third-party alpha port of the Java SDK), so the worker is a Go process with `GOMAXPROCS=4` instead of a .NET 10 host. Go is the official SDK whose runtime is closest to .NET (compiled, multi-core, garbage-collected); Python and TypeScript run on an interpreter or a single event loop. The transport matches the Bifrost arm: the worker calls PostgreSQL directly over the wire protocol (pgx, DBOS's default 20-connection pool), with no extra hop. The difference is the language runtime and client library. Each job is a DBOS workflow with no steps, preloaded `ENQUEUED` through the official DBOS client. The clock starts before `dbos.Launch` and stops when every workflow row is durably `SUCCESS` in `dbos.workflow_status`. The harness polls `dbos.workflow_status` (every 5 ms) only after every workflow body has run, so its own read-only transactions add little to `xact_commit`; the TickerQ and Hangfire harnesses poll for the whole drain. `xact_commit` does include DBOS's own background transactions (queue polls, queue reconcile, delayed-workflow transitions). DBOS rows in the tables below are the **median of five runs** at 2,048 and 20,000 jobs (one run at 64), all from 2026-12-07. The other engines' rows are single runs from the original session; see [Run-to-run variance](#run-to-run-variance-2026-12-07).

## Persisted completions per second (wall-clock drain)

Rates below measure `jobs / drain_seconds` from worker unpark/start until every job is durably recorded in a terminal state. Keyed arms (`Bifrost Keyed*`, `Restate keyed-rules`, `Restate virtual-object`, `DBOS keyed*`) distribute load across eight competing keys (`k0..k7`).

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
| **DBOS 1.10.0** † | `keyed-local` (8 keys, per-process `128` / `32` per-key, 10 ms poll) | 1,127.3 | 4,000.5 | 4,912.7 | 0.73× | 8.3× |
| **DBOS 1.10.0** † | `keyed-poll10` (8 keys, global `128` / `32` per-key, 10 ms poll) | 701.3 | 4,468.2 | 4,734.6 | 0.71× | 8.0× |
| **Restate 1.8.1** | `live-send` (HTTP/2 `/restate/send` + drain) | 773.7 | 3,873.3 | 3,358.9 | 0.50× | 5.7× |
| **Restate 1.8.1** | `w128` (scoped concurrency = 128) | 5,709.4 | 11,473.2 | 2,744.9 | 0.41× | 4.6× |
| **DBOS 1.10.0** † | `default` (queue with no options) | 1,057.1 | 3,883.5 | 2,594.6 | 0.39× | 4.4× |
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
| **DBOS 1.10.0** † | `keyed` (8 keys, global `128` / `32` per-key, default 1 s poll) | 761.1 | 119.5 | 120.0 | 0.02× | 0.2× |
| **Hangfire 1.8.25** | `strict4` (preload drain, 4w) | 74.4 | 253.0 | 68.0 | 0.01× | 0.1× |

At 20,000 jobs under `default` (`options: null`), **Bifrost `Relaxed` (`14,086.5/s`) leads Restate `default` (`6,693.4/s`) by `2.10×`, Warp `prefetch` 4w (`5,060.3/s`) by `2.78×`, TickerQ 4w (`591.9/s`) by `23.8×`, and Hangfire 32w (`423.6/s`) by `33.3×`**. Under 8-key fairness caps (`128` pool / `32` per-key), **Bifrost `KeyedRelaxed` (`13,038.2/s`) leads Restate `keyed-rules` (`2,452.7/s`) by `5.32×`**.

The 64- and 2,048-job cells above start Bifrost's clock with a cold connection pool. [Warm start and drain tail](postgres-dispatch-startup.md) reruns those depths with both engines starting warm, 5 runs per cell. [Smaller writes per job](postgres-dispatch-write-volume.md) follows it with allocator migration 23.

† DBOS rows: median of five runs at 2,048 and 20,000 jobs, one run at 64 (2026-12-07). The ratio columns divide by the original-session Restate and TickerQ rows.

At 20,000 jobs, DBOS's fastest arm (`keyed-local`, `4,912.7/s`) trails Bifrost `Relaxed` (`14,086.5/s`) by `2.87×`. With the same durable fairness guarantee (global `128` / `32` per-key caps enforced in PostgreSQL), **Bifrost `KeyedRelaxed` (`13,038.2/s`) leads DBOS `keyed-poll10` (`4,734.6/s`) by `2.75×`**. With DBOS's default 1 s polling interval, the same caps drain at `~120/s`: each poll claims at most 128 workflows and the queue then sleeps until the next poll. Against same-session Bifrost medians (below), these leads shrink to `1.7×` and `2.0×`.

[Bifrost raw CSV](postgres-dispatch-bifrost.csv) · [Restate, Warp, TickerQ, and Hangfire raw CSV](postgres-dispatch-external.csv) · [DBOS and same-session reruns raw CSV](postgres-dispatch-dbos.csv) · [Prior grant-next and refill baselines](postgres-refill.md)

## Per-job cost dimensions at 20,000 jobs

DBOS rows are medians of five runs. For DBOS, `Event / Handler (/s)` is the rate at which workflow bodies ran: `default` runs every body within ~0.4 s, then waits on the durable `SUCCESS` writes. For Restate 1.8.1, `Commits / Job` reports RocksDB WAL `fsync`s per job (`restate_rocksdb_wal_synced_total`), `Ops / Job` reports committed Bifrost Raft log records per job (`restate_bifrost_sequencer_committed_records_total`), `WAL KB / Job` reports RocksDB WAL bytes (`restate_rocksdb_wal_bytes_total`), and `Server ms / Job` reports `restate-server` CPU time (`/proc/1/stat`).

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
| **DBOS 1.10.0** † | `keyed-local` (8 keys, per-process caps) | 4,912.7 | 4,931.6 | 1.0693 | 4.19 | 1.67 | 0.193 |
| **DBOS 1.10.0** † | `keyed-poll10` (8 keys, global caps) | 4,734.6 | 4,751.8 | 1.0654 | 4.36 | 1.66 | **0.191** |
| **Restate 1.8.1** | `live-send` (full lifecycle) | 3,358.9 | 3,376.6 | 0.0673 | 4.97 | 1.84 | 0.545 |
| **Restate 1.8.1** | `w128` (scoped cap = 128) | 2,744.9 | 2,751.3 | 0.1489 | 3.25 | 0.79 | 0.206 |
| **DBOS 1.10.0** † | `default` (no queue options) | 2,594.6 | 49,860.8 | 1.0369 | 4.00 | 1.56 | 0.431 |
| **Restate 1.8.1** | `keyed-rules` (8 keys, 128/32) | 2,452.7 | 2,458.1 | 0.1524 | 3.25 | 0.81 | 0.237 |
| **Warp `default`** | `4 workers` | 687.0 | 690.1 | 0.4155 | 1.18 | 1.95 | 0.143 |
| **Restate 1.8.1** | `virtual-object` (8 actor keys) | 668.0 | 668.6 | 1.1260 | 4.00 | 0.88 | 0.940 |
| **TickerQ 10.3.0** | `strict4` (preload 4w) | 591.9 | 663.7 | 6.2799 | 6.00 | 1.40 | 2.937 |
| **Restate 1.8.1** | `strict4` (scoped cap = 4) | 528.9 | 529.1 | 0.6609 | 3.75 | 0.85 | 0.880 |
| **Hangfire 1.8.25** | `w32` (preload 32w) | 423.6 | 423.8 | 21.0988 | 42.02 | 4.57 | 3.069 |
| **TickerQ 10.3.0** | `default` (preload 32w) | 312.9 | 333.5 | 6.5321 | 6.00 | 1.41 | 3.110 |
| **DBOS 1.10.0** † | `keyed` (8 keys, global caps, 1 s poll) | 120.0 | 120.0 | 1.1940 | 4.41 | 1.62 | 0.245 |
| **Hangfire 1.8.25** | `strict4` (preload 4w) | 68.0 | 68.0 | 23.2617 | 42.03 | 4.57 | 2.166 |

## Architectural analysis across engines

1. **Bifrost vs. Restate 1.8.1: Moderate queue burst vs. deep backlog & flow control.**
   - **Where Restate leads (`<= 2,048` depth & raw WAL compactness):** Restate's custom Rust storage stack (Bifrost Raft log + RocksDB LSM-tree without 8 KB SQL B-tree full-page images) writes just **`0.79 KB/job`** on drain (`1.84 KB/job` full admission+drain lifecycle) and reaches **`13,415.6/s` drain (`21,274.4/s` handler window)** at `2,048` preloaded jobs (`6,208.1/s` at `64` jobs).
   - **Where Bifrost leads (`20,000` backlog depth & concurrency/fairness enforcement):** Every Restate invocation executes over its own per-invocation HTTP/2 stream and Raft partition state machine. At `20,000` preloaded invocations, RocksDB L0 flushes and 24-partition queue scheduling settle Restate's unthrottled drain to **`6,693.4/s`**, while enabling Restate 1.8's scoped flow-control rules (`restate-w128` or `restate-keyed-rules`) doubles WAL `fsync`s/job (`0.064 -> 0.152`) and drops throughput to **`2,452.7–2,744.9/s`**. Bifrost's set-based PostgreSQL `handoff_relaxed_shard_batch` claims and completes up to **128 jobs per SQL statement**, keeping `fsync` commits at **`0.0167/job`** (`9×` fewer syncs/job than `restate-keyed-rules`) and sustaining **`14,086.5/s` (`Relaxed`)** and **`13,038.2/s` (`KeyedRelaxed`)** directly on general-purpose PostgreSQL 16.
2. **Single-CTE batch handoff (`0.008–0.017` commits/job vs `6.3` in TickerQ and `21.1` in Hangfire).** Under `fsync=on` and `synchronous_commit=on`, `XLogFlush` stalls govern wall-clock throughput. Hangfire commits ~21–23 transactions and ~42 SQL statements per job; TickerQ's preloaded backlog path executes three separate per-job status `UPDATE`s (`Idle -> Queued/LockHolder -> InProgress -> DueDone`, ~6.3 commits/job) and degrades at higher worker counts on 2 PostgreSQL vCPUs (`591.9/s` at 4w -> `312.9/s` at 32w -> `240.8/s` at 64w). Note that starting in TickerQ `10.4.0`, `TickerQLicenseHostedService` disables execution without a signed `tickerq.tqlicense` file; `10.3.0` is the final MIT-licensed .NET 10 release.

3. **Bifrost vs. DBOS 1.10.0: Batched handoff vs. one commit per workflow.** Both engines keep their queue in PostgreSQL. A DBOS queue claims work with one `SELECT ... FOR UPDATE SKIP LOCKED` (or `NOWAIT` when global or partition caps need a consistent count) plus a status update. With no options, one poll claims the entire backlog and starts a goroutine for every workflow. Every workflow then records its terminal `SUCCESS` in its own transaction, so DBOS commits **`1.04–1.19` times per job** against Bifrost's **`0.008–0.017`**. With `fsync=on`, commit latency bounds DBOS's drain: at 20,000 jobs the workflow bodies finish in `~0.4 s`, but the durable completions take `~3–8 s`. In exchange, DBOS's per-job writes are small (a stepless workflow records no step outputs), so DBOS writes **`1.56–1.67 KB` of WAL per job, 3.4–5.4× less than Bifrost** (`5.65–8.36 KB`). It also issues fewer SQL statements per job (`4.00–4.42`) than Bifrost's keyed policies (`5.18`). DBOS's queue-wide and per-partition caps are enforced by polling. The default 1 s base interval limits a capped queue to roughly one cap's worth of workflows per second (`128` → `~120/s`) whatever the backlog. Bifrost's caps are enforced inside the claim statement, with no poll interval.

## DBOS Transact vs. Bifrost: same-session runs (2026-12-07)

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

### Run-to-run variance (2026-12-07)

Single cells are noisy on this host, and several arms of both engines are bimodal. Every 2026-12-07 run used the harness at `c137654d`, where Bifrost's clock still starts with a cold connection pool (the current `cold` mode).

Bifrost `Relaxed` at 20,000 jobs measured `14,339`, `3,277`, `12,861`, `3,898`, `3,318`, and `3,258/s` across six runs (`full1`, `rep1`–`rep3`, `full2`, `full3`), so the slow mode came up in four of six. Bifrost `KeyedRelaxed` measured `3,556`, `8,926`, `9,742`, `12,268`, `11,617`, and `3,293/s`, slow in two of six. Slow cells show PostgreSQL server time near `1.5 ms/job`, against `~0.26–0.34 ms/job` in fast cells, with the same statement count and WAL per job.

**Cause: the PostgreSQL plan cache, not the host.** Six back-to-back `Relaxed` drains at 20,000 jobs, each in a fresh database in one fresh container, with only `plan_cache_mode` changed:

| Server setting | Drain (/s), six runs |
|---|---|
| default (`plan_cache_mode = auto`) | 10,921 · 3,205 · 11,143 · 11,540 · 3,335 · 3,379 |
| `plan_cache_mode = force_custom_plan` | 8,404 · 7,914 · 8,843 · 8,466 · 8,150 · 7,352 |

Npgsql auto-prepares the dispatcher's statements (`Max Auto Prepare=64`). With `auto`, PostgreSQL can switch a prepared statement to a generic plan after five executions, and some drains get a plan about 3× slower. Forcing custom plans removes the slow mode but plans every call, so it settles near `8,300/s` instead of the `~11,000–14,000/s` fast mode. The plan that flips is the `attempt_event_outcome` foreign-key check that each completion runs inside `handoff_relaxed_shard_batch`. PostgreSQL caches that plan whether or not the client prepares, and [allocator migration 23](#allocator-migration-23-stable-relaxed-plans-2026-12-07) fixes it. DBOS `default` at 20,000 jobs measured `2,434`, `2,409`, `2,595`, `6,377`, `6,392`, `2,421`, and `4,503/s`. That arm commits once per job, so it is the most exposed to fsync latency. `pg_test_fsync` on the PostgreSQL data volume measured `~0.73 ms` per sync early in the session and `2–5 ms` by its end; `full3` ran during that slowdown. Read the medians, not single cells.

The full six-engine rerun on 2026-12-07 also moved several original-session numbers well beyond noise at 20,000 jobs: Restate `default` `10,706.3/s` (published `6,693.4/s`), Warp `default` 4w `2,372.2/s` (`687.0/s`), Warp `default` 10w `6,151.8/s` (`2,554.7/s`), and TickerQ `strict4` `276.1/s` (`591.9/s`). Restate `keyed-rules` (`2,529.1/s`), Warp `prefetch` 10w (`10,980.4/s`), TickerQ `unpaced64` (`4,864.0/s`), and Hangfire `w32` (`414.4/s`) stayed within 10%. All rerun cells, including `full2` and `full3`, are in the [DBOS and same-session reruns raw CSV](postgres-dispatch-dbos.csv) (`run` column). The original-session tables above have not been re-baselined against these reruns.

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


## Allocator Migration 24: stable relaxed plans (2026-12-07)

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

## Allocator Migration 25: ordered key-turn locks (2026-12-08)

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

Run the systematized 6-engine benchmark suite on a Linux host with .NET 10, Go 1.26+ (for the DBOS arm; `--dbos-modes none` skips it), Python 3, Git, and Podman (or `--engine docker`):

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/postgres-dispatch-results
```

[Benchmark harness source](../../../verification/benchmarks/postgres-dispatch/)
