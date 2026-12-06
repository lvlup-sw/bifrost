# PostgreSQL set-based & stripe-sharded dispatch vs. Warp, TickerQ, and Hangfire

Allocator migrations 20 and 21 make set-based batch handoff and stripe-sharded relaxed-priority pools the production defaults in `PostgresWorkDispatcher` (`options: null`). Every run below measured durable terminal completions against the same PostgreSQL 16.16 container (`--cpus=2 --memory=4g`, `fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, `max_connections=300`, `DOTNET_PROCESSOR_COUNT=4`) on an Intel Core i9-13900K (Linux x64, .NET 10.0.15) at commit `286be5bf`.

Each cell used a fresh database, a 200-job warmup outside the measurement window, `VACUUM ANALYZE` after backlog preload, `pg_stat_statements_reset()`, and `pg_stat_force_next_flush()` before reading `pg_stat_database.xact_commit`. Harness queries carried the `comparison-harness` tag and were excluded from statement, WAL, and server-time counters.

## Persisted completions per second (wall-clock drain)

Rates below measure `jobs / drain_seconds` from worker start until every job is durably recorded in a terminal state in PostgreSQL. Keyed Strategos policies used eight competing fairness keys with per-key active concurrency caps (`32` under `default`, `1` under `strict4`).

| Engine / Policy | Mode | 64 jobs (/s) | 2,048 jobs (/s) | 20,000 jobs (/s) | vs. TickerQ 4w (20k) | vs. Hangfire 32w (20k) |
|---|---|---:|---:|---:|---:|---:|
| **Strategos `Relaxed`** | `default` (`options: null`, 4w, 2 shards) | 2,121.4 | **12,898.9** | **14,057.1** | **23.7×** | **33.2×** |
| **Strategos `KeyedRelaxed`** | `default` (8 keys + per-key cap, 2 shards) | 1,488.8 | **10,686.2** | **11,398.5** | **19.3×** | **26.9×** |
| **Strategos `Fifo`** | `default` (`options: null`, 4w) | 2,175.8 | 5,493.1 | 7,780.2 | 13.1× | 18.4× |
| **Strategos `Exact`** | `default` (`options: null`, 4w) | **2,401.3** | 8,193.5 | 7,678.3 | 13.0× | 18.1× |
| **Strategos `Keyed`** | `default` (8 keys + per-key cap) | 2,177.5 | 7,059.2 | 6,706.9 | 11.3× | 15.8× |
| **Strategos `KeyedExact`** | `default` (8 keys + per-key cap) | 1,894.5 | 8,184.9 | 6,167.8 | 10.4× | 14.6× |
| **Warp `prefetch`** | `10 workers` (`PrefetchCount = 10`) | — | — | 11,972.3 | 20.2× | 28.3× |
| **Warp `prefetch`** | `4 workers` (`PrefetchCount = 4`) | 407.6 | 3,787.2 | 5,060.3 | 8.5× | 11.9× |
| **TickerQ 10.3.0** | `unpaced64` (live `AddBatchAsync(500)`) | 251.5 | 2,200.8 | 4,973.1 | 8.4× | 11.7× |
| **Warp `default`** | `10 workers` (no prefetch) | — | — | 2,554.7 | 4.3× | 6.0× |
| **Strategos `Fifo`** | `strict4` (4w, 0 prefetch) | 916.0 | 740.2 | 778.4 | 1.3× | 1.8× |
| **Warp `default`** | `4 workers` (0 prefetch) | 245.8 | 508.7 | 687.0 | 1.2× | 1.6× |
| **TickerQ 10.3.0** | `strict4` (preload drain, 4w) | 187.6 | 542.8 | 591.9 | 1.0× | 1.4× |
| **Strategos `Exact`** | `strict4` (4w, 0 prefetch) | 1,170.4 | 930.0 | 590.6 | 1.0× | 1.4× |
| **Strategos `Relaxed`** | `strict4` (4w, 0 prefetch) | 847.7 | 461.1 | 538.5 | 0.9× | 1.3× |
| **Hangfire 1.8.25** | `w32` (preload drain, 32w) | 222.1 | 343.4 | 423.6 | 0.7× | 1.0× |
| **TickerQ 10.3.0** | `default` (out-of-the-box, 32w) | 217.6 | 494.6 | 312.9 | 0.5× | 0.7× |
| **TickerQ 10.3.0** | `tuned64` (preload drain, 64w) | 231.6 | 507.6 | 240.8 | 0.4× | 0.6× |
| **Hangfire 1.8.25** | `strict4` (preload drain, 4w) | 74.4 | 253.0 | 68.0 | 0.1× | 0.2× |

At 20,000 jobs under `default` (`options: null`), **`Relaxed` outperforms `Exact` by `1.83×`** (`14,057.1/s` vs `7,678.3/s`; `14,306.2/s` vs `7,799.8/s` first-to-last outcome window) and **`KeyedRelaxed` outperforms `KeyedExact` by `1.85×`** (`11,398.5/s` vs `6,167.8/s`; `11,890.1/s` vs `6,235.8/s` outcome window).

[Strategos raw CSV](postgres-dispatch-strategos.csv) · [Warp, TickerQ, and Hangfire raw CSV](postgres-dispatch-external.csv) · [Prior grant-next and refill baselines](postgres-refill.md)

## Per-job PostgreSQL cost dimensions at 20,000 jobs

| Engine / Policy | Mode | Drain (/s) | Event / Handler (/s) | Commits / Job | SQL Stmts / Job | WAL KB / Job | Server DB ms / Job |
|---|---|---:|---:|---:|---:|---:|---:|
| **Strategos `Relaxed`** | `default` (4w, 2 shards) | 14,057.1 | 14,306.2 | **0.0117** | 7.23 | 9.65 | 0.288 |
| **Strategos `KeyedRelaxed`** | `default` (8 keys, 2 shards) | 11,398.5 | 11,890.1 | **0.0092** | 7.22 | 9.88 | 0.345 |
| **Strategos `Fifo`** | `default` (4w) | 7,780.2 | 7,945.5 | **0.0074** | 7.15 | 14.16 | 0.369 |
| **Strategos `Exact`** | `default` (4w) | 7,678.3 | 7,799.8 | **0.0065** | 7.15 | 13.69 | 0.381 |
| **Strategos `KeyedExact`** | `default` (8 keys) | 6,167.8 | 6,235.8 | **0.0076** | 8.17 | 13.94 | 0.467 |
| **Warp `prefetch`** | `4 workers` | 5,060.3 | 5,272.2 | 0.2009 | **0.56** | 1.95 | **0.058** |
| **TickerQ 10.3.0** | `unpaced64` (live) | 4,973.1 | 5,003.1 | 2.1665 | 3.16 | 1.41 | 0.341 |
| **Warp `default`** | `4 workers` | 687.0 | 690.1 | 0.4155 | 1.18 | 1.95 | 0.143 |
| **TickerQ 10.3.0** | `strict4` (preload 4w) | 591.9 | 663.7 | 6.2799 | 6.00 | **1.40** | 2.937 |
| **Hangfire 1.8.25** | `w32` (preload 32w) | 423.6 | 423.8 | 21.0988 | 42.02 | 4.57 | 3.069 |
| **TickerQ 10.3.0** | `default` (preload 32w) | 312.9 | 333.5 | 6.5321 | 6.00 | 1.41 | 3.110 |
| **Hangfire 1.8.25** | `strict4` (preload 4w) | 68.0 | 68.0 | 23.2617 | 42.03 | 4.57 | 2.166 |

## Why throughput diverges by 2.8×–200×

1. **Single-CTE batch handoff (`0.007–0.012` commits/job vs `6.3` and `21.1`).** Under `fsync=on` and `synchronous_commit=on`, `XLogFlush` stalls govern wall-clock throughput. `handoff_workflow_batch` and `handoff_relaxed_shard_batch` fuse up to 128 completions and 128 replacement grants into a single server-side CTE and one PostgreSQL commit. Hangfire commits ~21–23 transactions and ~42 SQL statements per job; TickerQ's preloaded backlog path executes three separate per-job status `UPDATE`s (`Idle -> Queued/LockHolder -> InProgress -> DueDone`, ~6.3 commits/job).
2. **Stripe-sharded `SKIP LOCKED` and `ctid` `TidScan`s.** `Relaxed` and `KeyedRelaxed` partition capacity across `pool_shard` and `pool_shard_key` (`fillfactor = 50` for HOT updates) and pop disjoint `dispatch_stripe` sub-ranges across two concurrent prepared Npgsql sessions (`MaxShardSessions = Clamp(ProcessorCount / 2, 2, 8)`), using `FOR UPDATE OF i, p SKIP LOCKED` and direct `i.ctid` / `q.ctid` `TidScan`s instead of repeated B-tree index descents or pool-wide serialization.
3. **TickerQ's preload vs. live-unpaced split (and licensing note).** When draining an existing PostgreSQL backlog, increasing TickerQ's worker count on a 2-vCPU PostgreSQL server degrades throughput (`591.9/s` at 4w -> `312.9/s` at 32w -> `240.8/s` at 64w) due to optimistic `UPDATE` contention, and exhausts PostgreSQL's default `max_connections=100` unless raised. When enqueued live in-process via `AddBatchAsync(500)` (`tickerq-unpaced64`), TickerQ bypasses database polling and feeds its in-memory scheduler directly (`2.17` commits/job, `4,973.1/s`)—still `2.83×` slower than Strategos's durable database-polled `Relaxed` drain. Note also that starting in TickerQ `10.4.0` (`10.6.0` latest), `TickerQLicenseHostedService` disables execution without a signed `tickerq.tqlicense` file; `10.3.0` is the final MIT-licensed .NET 10 release.

## WAL footprint anatomy (`~9.7–14.2 KB/job`) and optimization targets

Strategos writes `9.65–14.16 KB/job` of WAL compared to `1.40 KB/job` in TickerQ, `1.95 KB/job` in Warp, and `4.57 KB/job` in Hangfire. On local NVMe storage, batch commit amortization hides this volume (`20,000 × 9.65 KB ≈ 193 MB` sequential WAL over `1.42s` = `136 MB/s`), so `Relaxed` still leads every engine. On cloud network-attached storage with metered IOPS or synchronous standby replication, however, WAL bytes per job become a direct cost and throughput ceiling.

Tracing the schema writes per job separates **load-bearing durability** from **avoidable WAL amplification**:

- **Load-bearing (~2.5–3.5 KB/job — keep):** Unlike Warp, TickerQ, and Hangfire (which overwrite one mutable job row), Strategos records immutable `intent` admission/lease fencing, `attempt_event` (`lease-granted` + `outcome-recorded`), and fenced `outcome` receipts so workflow replay, generation epochs, and audit trails remain tamper-evident.
- **Optimization targets (~6–10 KB/job — candidate reductions):**
  1. **Switch `work_id` from random `UUIDv4` (`gen_random_uuid()`) to time-ordered `UUIDv7`:** Random UUIDv4 keys scatter inserts uniformly across leaf pages of seven `(tenant, work_id, ...)` B-trees (`intent_tenant_work_id_key`, `attempt_event_pkey`, `attempt_event_outcome_once`, `outcome_pkey`, `outcome_tenant_work_id_decision_id_key`, `outcome_tenant_work_id_lease_id_key`, `work_history_pkey`). With `full_page_writes=on`, the first touch to each 8 KB B-tree page after checkpoint writes an 8 KB Full Page Image (FPI) to WAL. Time-ordered UUIDv7 keys cluster batch inserts onto hot right-edge leaf pages, cutting FPI amplification by ~30–45% with no semantic change.
  2. **Project `work_history` lazily on read for `fast_claim` single-attempt jobs:** Even with `fast_claim = true`, `log_admitted_work()` and `log_work_outcome()` currently materialize three `jsonb` rows per job (`admitted`, `lease-granted`, `outcome`) into `strategos_allocation.work_history` plus three PK index entries (~3–4 KB/job), duplicating state already stored in `intent`, `attempt_event`, and `outcome`. Reconstructing `fast_claim` revisions in a read view/function eliminates all `work_history` writes on the happy path while preserving `GetWorkHistoryAsync` row-for-row.
  3. **Make `outcome` secondary indexes partial and lower `intent` `fillfactor`:** `outcome_tenant_work_id_decision_id_key` currently indexes `(tenant, work_id, NULL)` on every normal worker completion; adding `WHERE decision_id IS NOT NULL` skips that B-tree entirely on worker completions. Setting `fillfactor = 70` on `intent` allows the terminal `UPDATE` on `intent` (which modifies no permanent index keys) to remain on the same heap page as a HOT update rather than rewriting five B-tree indexes.

## Reproduce

Run the systematized benchmark suite on a Linux host with .NET 10, Python 3, Git, and Podman (or `--engine docker`):

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/postgres-dispatch-results
```

[Benchmark harness source](../../../verification/benchmarks/postgres-dispatch/)
