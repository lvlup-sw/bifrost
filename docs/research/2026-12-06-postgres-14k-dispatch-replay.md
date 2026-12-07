# From 4.55 to 14,086 Durable Jobs/sec on 2-vCPU PostgreSQL: A Six-Act Migration Replay

*How we debugged 24.99 million row updates, three 4.95-second wake stalls, an inverted SQL query plan, and 8 KB B-tree write amplification, then benchmarked PostgreSQL 16 head-to-head against Restate 1.8, Warp, TickerQ 10.3, and Hangfire 1.8.*

- **Date:** 2026-12-06
- **Interactive Replay:** `benchmarks/` (`<MigrationReplayChart />`)
- **Raw Datasets:** [`postgres-dispatch-comparison.md`](../architecture/benchmarks/postgres-dispatch-comparison.md) · [`postgres-refill.md`](../architecture/benchmarks/postgres-refill.md) · [`postgres-warp.md`](../architecture/benchmarks/postgres-warp.md) · [`dispatch-policies.md`](../architecture/benchmarks/dispatch-policies.md)

---

Every team building a durable workflow engine eventually hears the same advice: *"PostgreSQL is fine until a few hundred jobs a second. After that, put a dedicated queue or a custom Raft log in front of it."*

For a few uncomfortable days this winter, our own benchmarks agreed with that folk wisdom. Worse, we were not even hitting a few hundred jobs per second. When we pointed our hosted workflow harness at a 64-job backlog on PostgreSQL 16 with `fsync=on`, `synchronous_commit=on`, and `full_page_writes=on`, Bifrost persisted **4.55 completions per second**. Stretch the backlog to 20,000 jobs across eight competing tenant keys, and the raw allocator crawled at **18.65/s** while the full workflow host took **21 minutes and 54 seconds** (`15.22/s`) to finish.

Adding a second stateful cluster (Redis, Kafka, or a dedicated Rust log) would force every team running Bifrost to back up, monitor, upgrade, and reconcile recovery across two persistence engines instead of one. Before accepting that operational tax, we wanted to know whether our ceiling belonged to PostgreSQL 16 or to the way we were talking to it.

It belonged to us. Across four production allocator migrations (`Migrations 19–22`), on the exact same **2-vCPU / 4 GiB PostgreSQL 16.16 container** with every durability flag turned on, durable drain throughput rose from **4.55/s to 14,086.5/s** (`Relaxed`) and **13,038.2/s** (`KeyedRelaxed` across eight fairness-capped keys): a **3,096×** gain over the hosted baseline and **755×** over the 20,000-job allocator.

Here is the chronological replay: the failures we shipped first, the disk physics that govern durable queues on NVMe, the SQL migrations that changed our order of growth, and a symmetric five-engine shootout against **Restate 1.8.1**, **Warp**, **TickerQ 10.3.0**, and **Hangfire 1.8.25**.

---

## Ground Rules: Matched Hardware, Zero Durability Cheats

Queue benchmarks rot fast when one engine runs with `synchronous_commit=off` on 16 host cores while another pays for `fsync` inside a throttled container. Every number here comes from one reproducible harness (`verification/benchmarks/postgres-dispatch/compare.py`) on an Intel Core i9-13900K (Linux x64, .NET 10):

- **Symmetric server budget:** Every storage or coordination server runs inside a fresh `--cpus=2 --memory=4g` container per cell, paired with a `DOTNET_PROCESSOR_COUNT=4` .NET 10 worker host.
- **Uncompromised durability:** PostgreSQL 16.16 runs with `fsync=on`, `synchronous_commit=on`, and `full_page_writes=on`. Restate 1.8.1 (`Restate.Sdk 0.5.0`) runs with its synchronous Bifrost Raft log and RocksDB WAL enabled (`rocksdb-disable-wal=false`, `rocksdb-disable-wal-fsync=false`).
- **Wall-clock drain:** Each cell creates a fresh database, runs a 200-job warmup outside the clock, preloads `64`, `2,048`, or `20,000` jobs, runs `VACUUM ANALYZE` and `pg_stat_statements_reset()`, unparks the workers, and stops timing only when every job reaches a durable terminal row (`pg_stat_force_next_flush()`).
- **Full production invariants:** Every Bifrost job enforces tenant isolation, generation fencing, SHA-256 lease fingerprinting, `attempt_event` provenance, typed `outcome` receipts, and queryable `work_history`.

---

## Act 0: The Crime Scene (`4.55/s` Hosted, `8.87/s` Poll, `18.65/s` Allocator)

At commit `1a2f2061` (Migration 18), three distinct bugs masqueraded as "PostgreSQL is slow." We pulled them apart with `pg_stat_statements`, 5 ms backend wait sampling, and Wolverine outbox traces before changing any schema.

### 1. Three `4.95s` Wake Stalls (`4.55/s`)

Our 64-job hosted workflow drain took `14.47 s` (`4.55/s`), even though median admission-to-outcome latency for a running job was just `12.31 ms`. Instrumenting timestamps between each slot-freeing outcome commit and its successor's lease exposed three multi-second blackouts (`1,343.1 ms`, `4,947.4 ms`, and `4,954.3 ms`) that consumed **13.26 seconds of a 14.06-second active window**.

When a job finished, the release path selected a pending invocation *before* checking its capacity retry token. Under concurrency, two releases could target the same token; one won, leaving the second wake stale on arrival. Once that directed wake fizzled, free slots sat idle until Wolverine's durability listener hit its **5-second fallback poll**.

### 2. `95.1%` Generation-Lock Contention (`8.87/s`)

Below the workflow host, our durable policy benchmark tested eight competing keys under relaxed priority (`KeyedRelaxed`). In-memory, Bifrost drained it at `274,443/s` (4 clients). On PostgreSQL, it managed **`8.54/s` at 4 clients and `8.87/s` at 16 clients**.

Each client polled for a *named* request. Whenever another key owned the fair turn, the poll locked the shared `bifrost_allocation.generation` fence row, learned it lost the turn, committed a `Full` rejection, and retried. Across four profiled drains, `4,129` admission transactions produced only `256` grants (`17.75` attempts per grant at 16 clients). Sampling `pg_stat_activity` every 5 ms showed **`95.1%` of active backends stalled on the generation lock** (`2,155.57 backend-ms/job`), while commit I/O took `2.7%`.

### 3. `24,990,000` Pending-Row Updates (`18.65/s`)

Even after removing named polling and driving single grants serially across 20,000 preloaded jobs and eight keys, the unindexed Migration 18 allocator took **1,072.8 seconds (`18.65/s`)** and degraded with depth (`59.16/s` at 64 -> `49.38/s` at 2,048 -> `18.65/s` at 20,000).

Migration 18 stored key-rotation order directly on `workflow_pending.key_turn`. Every time one of the eight keys took a turn, the allocator stamped all surviving pending rows of that key to rotate it behind its peers. Across 20,000 jobs, PostgreSQL executed **24,990,000 `workflow_pending` row updates** (`24,992,400` with warmup) and scanned **34,278,680 candidate rows**. We had built an $O(N^2)$ queue out of MVCC tuples.

---

## Act 1: Grant-Next, $O(1)$ Turn Markers, and a `73.7×` Plan Flip (`94.12/s`)

Fixing an $O(N^2)$ data structure comes before tuning I/O. In commits `b5bff770` and `509d03e5`, we made three algorithmic changes:

1. **Pool-level `grant-next`.** Instead of 16 clients asking *"Can invocation X run?"* and losing `16.7` of `17.7` lock races, a worker asks *"Grant this pool its next eligible job."* Paired 64-job drains jumped **13.34×** (`9.77/s -> 130.40/s` at 4 clients), cutting pool-lock hold time per job from `78.20 ms` to `15.30 ms`.
2. **$O(1)$ turn markers (`workflow_key_turn`).** Moving rotation state into one compact row per live `(pool, tenant, key)` eliminated row-turn churn completely: across 20,000 jobs, pending-row updates fell from **24,990,000 to zero**, replaced by **19,992 turn-marker updates**. Single-transaction 20k drain climbed `3.35×` (`18.65/s -> 62.40/s`), and grouping four grants plus four completions per client transaction reached **`94.12/s`** (`30,000` total transactions instead of `60,000`).
3. **Inverting the candidate selection plan.** Profiling caught PostgreSQL touching **11,903 shared buffers (`29.249 ms`)** to pick four priority-stripe heads because our query joined `intent` and `generation` validity checks *before* taking the `LIMIT 1` stripe front. Because expired heads are rare on the happy path, we inverted the query: read each indexed stripe head first, validate that single row, and run the filtered scan only if stale. Buffer hits dropped from **11,903 to 138**, and selection latency dropped from **`29.249 ms` to `0.397 ms` (`73.7×` faster)**.

---

## Act 2: Migration 19, Same-Commit Refill, and the `XLogFlush` Wall (`469.0/s`)

We shipped `workflow_key_turn` and SplitMix64 stripe assignment in **Migration 19 (`20261204000019_IndexedKeyTurns`)** alongside outbox release wakes (`40fedd27`). Completing a job now stages a pool release wake inside the outcome transaction whenever backlog exists, and idle Wolverine listeners cap their fallback poll at `100 ms`. On the 64-job hosted trace, gaps $\ge 250\text{ ms}$ fell from **3 (`4,954 ms` max) to 0 (`74.9 ms` max)**, and hosted 2,048-job drain jumped `5.18×` (`33.10/s -> 171.58/s`).

Fusing four completions and four replacement admissions into the same PostgreSQL commit pushed the 20,000-job allocator to **`469.0/s`** (`42.66 s` drain; `619.2/s` isolated).

Then we integrated free-slot time across the entire 42.66-second run: **aggregate durable slot idle time was `36.4 milliseconds` (`0.02%`)**. All four slots were busy `99.98%` of the run. Workers were no longer waiting on wakes or locks; they were waiting on **`0.25` synchronous commits per job** (`5,001` `XLogFlush` calls).

### Two Disk Laws Under Full PostgreSQL Durability

With `fsync=on`, `synchronous_commit=on`, and `full_page_writes=on`, two physical constraints govern queue throughput:

1. **The `XLogFlush` Sync Latency Wall:** Every `COMMIT` flushes WAL records to non-volatile NVMe media before acknowledging the client. At low connection concurrency, sequential `fdatasync` latency caps PostgreSQL around `1,500–2,500 commits/s`. Any design that commits every 1–4 jobs tops out around `400–600/s`. That is why Act 2 (`469.0/s`), **Hangfire 1.8.25** (`423.6/s` at 32w), and **TickerQ 10.3.0** (`591.9/s` at 4w) all hit the exact same ceiling.
2. **The `full_page_writes=on` 8 KB Scatter Wall:** To guard against torn 4 KB OS blocks on power loss, PostgreSQL writes a full 8 KB page image to WAL the first time a heap or B-tree leaf page is dirtied after a checkpoint. Scattering updates or random UUIDs across cold B-tree leaves turns tiny logical edits into multi-kilobyte WAL bursts.

Breaking past `500/s` meant amortizing `XLogFlush` by two orders of magnitude without weakening per-job lease fences.

---

## Act 3: Migration 20 and the Single-CTE 128-Job Batch Handoff (`7,780.2/s`)

In **Migration 20 (`20261204000020_SetBasedWorkflowDispatch`, `286be5bf`)**, we replaced per-ticket round-trips with a single set-based SQL handoff: `bifrost_allocation.handoff_workflow_batch`.

`PostgresWorkDispatcher` packs up to **128 completed leases** into parallel typed arrays and issues one SQL call. Inside `complete_workflow_batch`, PostgreSQL unpacks the batch via `UNNEST(...) WITH ORDINALITY`, acquires ordered `FOR SHARE` locks on active `generation` rows (allowing concurrent batches in the same generation to proceed in parallel), checks lease expiry and `sha256(uuid_send(lease_id))` attempt fingerprints, writes `outcome` and `attempt_event`, and feeds the accepted count straight into `grant_workflow_batch` in the same transaction:

```sql
WITH inputs AS MATERIALIZED (
    SELECT DISTINCT ON (a.tn, a.wid)
        a.tn AS tenant, a.wid AS work_id, a.lid AS lease_id, a.kd AS kind,
        NULLIF(a.res, '') AS result_ref, NULLIF(a.rsn, '') AS reason
    FROM unnest(p_tenants, p_work_ids, p_lease_ids, p_kinds, p_results, p_reasons)
        WITH ORDINALITY AS a(tn, wid, lid, kd, res, rsn, ord)
    WHERE a.lid <> '00000000-0000-0000-0000-000000000000'::uuid
      AND a.kd IN (1, 2, 4)
    ORDER BY a.tn, a.wid, a.ord
), scopes AS MATERIALIZED (
    SELECT DISTINCT i.tenant, i.scope, i.generation
    FROM inputs AS a
    JOIN bifrost_allocation.intent AS i ON i.tenant = a.tenant AND i.work_id = a.work_id
), fences AS MATERIALIZED (
    SELECT g.tenant, g.scope, g.generation
    FROM bifrost_allocation.generation AS g
    JOIN scopes AS s ON g.tenant = s.tenant AND g.scope = s.scope AND g.generation = s.generation
    ORDER BY g.tenant, g.scope
    FOR SHARE OF g
)
-- Updates unexpired leased intents, records outcomes + SHA-256 attempt_events,
-- and claims up to 128 replacement jobs inside handoff_workflow_batch.
```

If one lease in a 128-element batch expired mid-flight, the `WHERE` predicate rejects only that element, settles its 127 valid neighbors, and caps replacements to match. Commits plunged to **`0.0082` per job** (one `XLogFlush` per ~122 jobs, compared to `6.28` in TickerQ `strict4` and `21.10` in Hangfire `w32`). At 20,000 jobs, throughput jumped **16.6×**: **`7,780.2/s` (`Fifo`)**, **`7,678.3/s` (`Exact`)**, **`6,706.9/s` (`Keyed`)**, and **`6,167.8/s` (`KeyedExact`)**.

---

## Act 4: Migration 21 and MultiQueue Stripe-Sharded Pools (`14,057.1/s`)

With `XLogFlush` amortized, single-head serialization became the bottleneck: every batch still serialized on one `pool` row lock and one queue head. Strict `Fifo` and `Exact` require a global head, whereas `Relaxed` and `KeyedRelaxed` permit bounded rank relaxation with starvation guarantees.

**Migration 21 (`20261204000021_StripeShardedRelaxedDispatch`)** brought MultiQueue sharding into SQL:

- Relaxed priority stripes partition across disjoint **`pool_shard`** and **`pool_shard_key`** rows configured with `fillfactor = 50` so high-frequency `active_count`, `rng_state`, and `last_turn` updates execute as in-page PostgreSQL HOT updates.
- In `handoff_relaxed_shard_batch`, each worker locks only its assigned `pool_shard`, draws two random stripes via SplitMix64 (power-of-two choices), and claims from the higher-ranked head, falling back to cross-shard work stealing only when its local shard empties.

Across two shards on our 2-vCPU PostgreSQL container, **`Relaxed` reached `14,057.1/s`** and **`KeyedRelaxed` (8 competing keys) reached `11,398.5/s`**.

---

## Act 5: Migration 22 WAL Compaction (`-41%` WAL, `+43.3%` `KeyedExact`)

At `14,057/s`, our 2-vCPU server hit Disk Law #2: **write amplification** (`9.65–14.16 KB WAL/job`, or `~135 MB/s` of synchronous WAL). **Migration 22 (`20261204000022_CompactDispatchWal`, `b4cfae7b`)** targeted three sources of WAL bloat without relaxing any durability invariant:

1. **Time-ordered `UUIDv7` (`work_uuid_v7` + `Guid.CreateVersion7()`):** Random `UUIDv4` keys scattered 128-row batch inserts across cold 8 KB B-tree leaf pages in `intent`, `outcome`, and `attempt_event`, triggering `full_page_writes` images. Monotonic `UUIDv7` keys cluster batch inserts onto hot right-edge leaves already resident in shared buffers.
2. **Zero-write `fast_claim` lazy `work_history`:** Instead of firing triggers to write three `jsonb` `work_history` rows and three PK index entries on every happy-path job, single-attempt `fast_claim` jobs elide physical history writes. Calling `read_work_history` synthesizes the identical three revision rows on read, while `materialize_fast_claim_history` persists them automatically on lease expiry, retry, or operator action.
3. **Partial nullable unique indexes & `intent` `fillfactor = 70`:** Adding `WHERE ... IS NOT NULL` filters to `(decision_id, lease_id, outcome_revision)` unique indexes skipped null-entry B-tree maintenance and kept `intent` completion updates on-page.

| Policy (20k) | Mig 21 WAL | Mig 22 WAL | WAL Delta | Mig 21 (/s) | Mig 22 (/s) | Gain |
|---|---:|---:|---:|---:|---:|---:|
| **`Relaxed`** | `9.65 KB` | **`5.68 KB`** | **`-41.2%`** | `14,057.1` | **`14,086.5`** | `+0.2%` |
| **`KeyedRelaxed`** | `9.88 KB` | **`5.95 KB`** | **`-39.8%`** | `11,398.5` | **`13,038.2`** | **`+14.4%`** |
| **`Exact`** | `13.69 KB` | **`7.93 KB`** | **`-42.0%`** | `7,678.3` | **`9,113.2`** | **`+18.7%`** |
| **`KeyedExact`** | `13.94 KB` | **`8.22 KB`** | **`-41.0%`** | `6,167.8` | **`8,839.6`** | **`+43.3%`** |
| **`Fifo`** | `14.16 KB` | **`8.37 KB`** | **`-40.9%`** | `7,780.2` | **`7,736.9`** | `-0.6%` |
| **`Keyed`** | `13.82 KB` | **`8.19 KB`** | **`-40.8%`** | `6,706.9` | **`7,567.3`** | **`+12.8%`** |

---

## The 5-Engine Shootout: Bifrost vs. Restate 1.8, Warp, TickerQ 10.3, and Hangfire 1.8

With Migrations 20–22 as zero-config defaults (`options: null`), we ran the symmetric 2-vCPU / 4 GiB comparison across **Bifrost**, **Restate 1.8.1** (Rust Bifrost Raft + RocksDB), **Warp** (`128ac1bb`), **TickerQ 10.3.0** (the final MIT-licensed release before `10.4.0`'s `TickerQLicenseHostedService` license gate), and **Hangfire 1.8.25**:

| Engine / Policy | Mode | 64 (/s) | 2,048 (/s) | 20,000 (/s) | Syncs/Job (20k) | WAL KB/Job (20k) |
|---|---|---:|---:|---:|---:|---:|
| **Bifrost `Relaxed`** | `default` (4w, 2 shards) | `2,287.5` | `11,490.3` | **`14,086.5`** | **`0.0168`** | `5.68` |
| **Bifrost `KeyedRelaxed`** | `default` (8 keys, 2 shards) | `1,337.9` | `13,149.9` | **`13,038.2`** | **`0.0167`** | `5.95` |
| **Bifrost `Exact`** | `default` (4w) | `1,154.8` | `10,216.9` | **`9,113.2`** | **`0.0082`** | `7.93` |
| **Bifrost `KeyedExact`** | `default` (8 keys, 4w) | `2,545.0` | `8,291.5` | **`8,839.6`** | **`0.0082`** | `8.22` |
| **Bifrost `Fifo`** | `default` (4w) | `2,155.5` | `7,392.9` | **`7,736.9`** | **`0.0083`** | `8.37` |
| **Restate 1.8.1** | `default` (unlimited) | `2,673.6` | **`13,415.6`** | `6,693.4` | `0.0641` | **`0.79`** |
| **Warp `prefetch`** | `4w` (`PrefetchCount=4`) | `407.6` | `3,787.2` | `5,060.3` | `0.2009` | `1.95` |
| **Restate 1.8.1** | `live-send` (HTTP/2) | `773.7` | `3,873.3` | `3,358.9` | `0.0673` | `1.84` |
| **Restate 1.8.1** | `keyed-rules` (8 keys) | **`6,208.1`** | `12,446.6` | `2,452.7` | `0.1524` | `0.81` |
| **Restate 1.8.1** | `virtual-object` (8 keys) | `1,721.2` | `1,290.6` | `668.0` | `1.1260` | `0.88` |
| **TickerQ 10.3.0** | `strict4` (preload 4w) | `187.6` | `542.8` | `591.9` | `6.2799` | `1.40` |
| **Hangfire 1.8.25** | `w32` (preload 32w) | `222.1` | `343.4` | `423.6` | `21.0988` | `4.57` |
| **TickerQ 10.3.0** | `default` (preload 32w) | `217.6` | `494.6` | `312.9` | `6.5321` | `1.41` |
| **Hangfire 1.8.25** | `strict4` (preload 4w) | `74.4` | `253.0` | `68.0` | `23.2617` | `4.57` |

### Where Restate 1.8 Wins

Restate's custom Rust storage stack earns real respect in two regimes:

1. **Storage compactness (`0.79 KB/job` WAL):** Appending to a Bifrost Raft log and RocksDB LSM-tree avoids PostgreSQL's 8 KB `full_page_writes` B-tree page images, writing `7×` less WAL on drain (`0.79 KB/job` vs. `5.68 KB/job`).
2. **Short & moderate bursts (`N <= 2,048`):** Over multiplexed HTTP/2 streams, Restate leads raw unthrottled burst drain at `2,048` jobs (**`13,415.6/s`**, `21,274.4/s` handler window) and `64` jobs (**`6,208.1/s`** on `keyed-rules`), while `Bifrost KeyedRelaxed` (`13,149.9/s` at `2,048`) matches it under 8-key fairness.

### Why Set-Based PostgreSQL Wins `2.1×–5.3×` at Deep Backlogs & Keyed Concurrency

At `20,000` jobs, the architecture tradeoffs invert. Every Restate invocation runs over its own HTTP/2 stream across 24 Raft/RocksDB partitions; under a 20k backlog on 2 vCPUs, RocksDB L0 flushes and partition scheduling settle `restate-default` to **`6,693.4/s`**. Enabling Restate 1.8's scoped flow-control rules (`w128` or 8-key `keyed-rules`) more than doubles RocksDB WAL `fsync`s per job (`0.0641 -> 0.1524`) and drops drain to **`2,452.7/s`** (`668.0/s` for single-writer `virtual-object` keys).

PostgreSQL excels when work is expressed as sets. `handoff_relaxed_shard_batch` settles 128 completions and claims 128 fair replacements inside one buffer pool and **`0.0167` commits/job** (`9×` fewer syncs/job than `restate-keyed-rules`). Enforcing 8-key rotation and per-key caps is an in-cache `pool_shard_key` HOT update inside the same transaction, sustaining **`14,086.5/s` (`2.10×` Restate default)** and **`13,038.2/s` (`5.32×` Restate keyed-rules)** on standard PostgreSQL 16, with zero extra infrastructure to run. Meanwhile, per-job ORM/SQL schedulers remain bound by commit count: `6.28` commits/job in TickerQ (`591.9/s` at 4w, falling to `312.9/s` at 32w) and `21.10` commits/job in Hangfire (`423.6/s`).

---

## Reproduce Every Cell in One Command

Run the complete five-engine suite on Linux x64 with .NET 10, Python 3, Git, and Podman (or `--engine docker`):

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/postgres-dispatch-results
```

Explore the interactive timeline scrubber and `20,000` vs. `2,048` shootout matrix in `benchmarks/` (`<MigrationReplayChart />`).

---

## Appendix: LinkedIn 6-Slide Launch Thread Summary

- **Slide 1 — The Myth & The Scoreboard (`4.55/s → 14,086.5/s`):** Conventional wisdom says durable PostgreSQL queues cap near 500 jobs/sec with `fsync=on`. On a 2-vCPU / 4 GiB Postgres 16 container (`fsync=on`, `synchronous_commit=on`, `full_page_writes=on`), Migrations 19–22 took Bifrost from `4.55/s` to `14,086.5/s` (`Relaxed`) and `13,038.2/s` (8-key `KeyedRelaxed`) with zero external brokers.
- **Slide 2 — Acts 0 & 1: Fix Your $O(N^2)$ Bugs First (`24.99M` Updates & `73×` Plan Flip):** Our baseline stalled `95.1%` of backends on a shared generation lock, lost `13.26s` to three `4.95s` stale wakes, and updated `24,990,000` pending rows to rotate 8 keys. Pool-level `grant-next`, $O(1)$ `workflow_key_turn` markers (`0` pending-row updates), and reading stripe heads before validity joins (`11,903 -> 138` buffer hits, `73.7×` faster) reached `94.12/s`.
- **Slide 3 — Act 2: Hitting the `XLogFlush` Wall (`469.0/s`):** Migration 19 outbox release wakes eliminated every stall $\ge 250\text{ ms}$, and same-commit 4-slot refill hit `469.0/s` with just `36.4 ms` (`0.02%`) total slot idle time across 20,000 jobs—landing right on the NVMe `fsync` ceiling alongside Hangfire (`423.6/s`) and TickerQ (`591.9/s`).
- **Slide 4 — Acts 3 & 4: Single-CTE 128-Job Handoff + MultiQueue Shards (`14,057/s`):** Migration 20 fused 128 `UNNEST` fenced completions + 128 claims into one SQL round-trip (`0.0082` commits/job vs `6.28` in TickerQ and `21.10` in Hangfire), jumping `16.6×` to `7,780/s`. Migration 21 sharded priority stripes across `pool_shard` (`fillfactor=50`), reaching `14,057.1/s`.
- **Slide 5 — Act 5: Crushing `full_page_writes` WAL Bloat (`-41%` WAL, `+43.3%` `KeyedExact`):** Migration 22 added monotonic `UUIDv7` right-edge B-tree clustering, zero-write `fast_claim` lazy `work_history` synthesis, and partial unique indexes—cutting WAL to `5.68 KB/job` and lifting `KeyedExact` `+43.3%` to `8,839.6/s`.
- **Slide 6 — 5-Engine Shootout (Restate 1.8, Warp, TickerQ 10.3, Hangfire 1.8):** Restate 1.8's Rust Raft + RocksDB engine wins short/moderate bursts (`13,415.6/s` at `2,048`) and raw WAL size (`0.79 KB/job`). At `20,000` jobs and 8-key fairness, set-based Postgres 16 leads Restate `default` by `2.10×` (`14,086.5/s` vs `6,693.4/s`) and `keyed-rules` by `5.32×` (`13,038.2/s` vs `2,452.7/s`). Reproduce: `python3 verification/benchmarks/postgres-dispatch/compare.py`.
