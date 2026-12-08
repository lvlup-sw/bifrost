# Durable Dispatch at 64 and 2,048 Jobs: Warm Start and Drain Tail

Bifrost `Relaxed` now drains 64 jobs in a median 23.6 ms, down from 30.8 ms, against Restate 1.8.1's 20.3 ms on the same host. At 2,048 jobs it takes 254.8 ms against Restate's 373.4 ms, a lead of 1.47×. The work had two parts: a fairer harness, where both engines start the clock from a warm state, and two engine changes for sharded relaxed pools: `PostgresWorkDispatcher.WarmAsync` and a shorter end to each drain.

These numbers come from a different, slower host than [the published comparison](postgres-dispatch-comparison.md), so compare them only with each other.

## Setup

- **Host**: 4 vCPU Intel Xeon @ 2.10 GHz shared by the engine container and the .NET worker (the published comparison used an i9-13900K). Docker 29.9 with `--cpus=2 --memory=4g` per engine container, and `DOTNET_PROCESSOR_COUNT=4`.
- **Durability**: PostgreSQL 16.16 with `fsync=on`, `synchronous_commit=on` and `full_page_writes=on`. Restate 1.8.1 with a synchronous Raft log and an fsync'd RocksDB WAL. No setting was changed from the published suite.
- **Runs**: 5 per cell, reporting the median drain and its range. Every cell starts from a fresh database or a fresh Restate container.
- **Commits**: baseline `2a02390` (harness changes on top of `main` at `c137654`); after `cfdae5a`.
- **Command**: `compare.py OUT --depths 64,2048 --bifrost-modes default,cold --external-modes none --restate-modes restate-default,restate-w128,restate-keyed-rules --skip-warp --engine docker --repeats 5`.

## Harness changes

| Asymmetry | Before | After |
| --- | --- | --- |
| State when the clock starts | Bifrost used a new `NpgsqlDataSource`: cold connections, nothing prepared. Restate had its deployment registered and HTTP/2 connections open | Bifrost reuses the warmed pool and calls `WarmAsync()` first. The old behaviour stays available as the `cold` mode |
| Runs per cell | One | `--repeats` (default 5), with `summary.csv` reporting the median and range |
| Start-up visibility | None | `first_handler_s` column. `BIFROST_BENCH_TRACE=1` prints the statements the timed drain ran |
| Commit counts with a warm pool | Pooled backends flushed `pg_stat_database` counters outside the window | The harness waits for the flush before the window and closes the pool after it |
| Restate on IPv4-only hosts | Restate's default `[::]` listeners failed to bind | Listeners bound to `0.0.0.0` |

The `cold` rows below reproduce the published method. On this host they put Restate 2.2 to 3.6× ahead at 64 jobs, as in the published table. The warm pool alone removes about half of that gap.

## Results

Median drain in milliseconds, with the range of 5 runs. Lower is better.

| Engine and policy | 64 jobs, before | 64 jobs, after | 2,048 jobs, before | 2,048 jobs, after |
| --- | ---: | ---: | ---: | ---: |
| **Bifrost `Relaxed`** | 30.8 (25.6–33.2) | **23.6** (22.0–27.0) | 262.4 (258.3–404.1) | **254.8** (243.0–326.4) |
| **Bifrost `KeyedRelaxed`** | 34.2 (30.2–38.1) | **28.7** (26.0–31.2) | 302.5 (280.6–321.7) | 320.8 (303.0–1,358.3) |
| Bifrost `Exact` | 24.3 (23.3–36.2) | 25.9 (24.4–26.7) | 375.8 (345.6–389.8) | 382.1 (369.2–405.3) |
| Bifrost `Fifo` | 30.4 (27.9–33.1) | 25.0 (22.9–28.2) | 366.3 (350.7–390.0) | 370.9 (362.8–377.7) |
| Bifrost `Relaxed`, `cold` | 60.4 (56.2–68.1) | 59.4 (58.1–72.1) | 288.7 (272.7–293.2) | 309.7 (305.5–463.1) |
| Restate `default` | 21.7 (19.2–39.2) | 20.3 (18.2–25.4) | 355.5 (337.3–388.3) | 373.4 (353.8–422.6) |
| Restate `w128` | 22.4 (20.4–37.4) | 25.8 (21.2–37.9) | 366.4 (326.0–408.6) | 380.5 (358.9–392.0) |
| Restate `keyed-rules` | 23.3 (20.4–39.6) | 27.1 (20.4–36.4) | 366.5 (340.3–392.5) | 384.5 (339.9–386.2) |

The before and after columns are separate sessions on a shared host, so Restate moved by up to 4 ms at 64 jobs and 18 ms at 2,048 without any change. An interleaved A/B rerun (3 rounds of 2 runs per build, alternating builds) confirmed the direction:

- **`Relaxed`, 64 jobs**: 35.2 ms to 26.4 ms, with time to first handler 17.9 ms to 10.3 ms.
- **`Relaxed`, 2,048 jobs**: 332.0 ms to 275.1 ms.
- **`KeyedRelaxed`, 64 jobs**: 39.2 ms to 35.3 ms. At 2,048 jobs it was unchanged at 315 ms.
- **`Exact`, `Keyed`, `KeyedExact`**: within noise at both depths. These policies use the single-session path, where the warm pool already kept Npgsql's prepared statements and the drain already ended on its last handoff.

`KeyedRelaxed` at 2,048 jobs has an occasional run of about 1.3 s, inside the SQL, in both builds. It predates this work.

Raw summaries: [baseline](postgres-startup-baseline.csv) · [after](postgres-startup-after.csv).

## Where the time went, and what changed

The statement trace for a 64-job `Relaxed` drain showed the fixed cost:

| Statement in the timed window | Before (warm pool) | After |
| --- | ---: | ---: |
| `ensure_pool_shards` | 1 call, about 3 ms | 0 (done in `WarmAsync`) |
| `grant_relaxed_shard_batch` | 6 calls | 2 calls |
| `handoff_relaxed_shard_batch` | 2 calls | 2 calls |
| `SELECT EXISTS` on `workflow_pending` (read-only) | 0 | 2 calls, about 0.02 ms each |

Four of the six grants came back empty: two probes to prove the drain had ended, and two repeats by a shard right after a short answer. The changes:

- **`WarmAsync`** opens the shard connections, runs `ensure_pool_shards` and prepares the statements before work arrives. The next run takes those sessions.
- **A handoff can end the drain.** A handoff that completes the run's only outstanding leases and grants nothing answers the same question as the empty grant that followed it.
- **A read-only check replaces the final probe.** Once nothing is leased or being granted, `SELECT EXISTS (SELECT 1 FROM workflow_pending WHERE pool = $1)` returning false ends the drain without a write or a commit.
- **No repeated short answers.** While draining, a shard does not repeat a grant or handoff that just came back short until another grant or handoff changes something.
- **No sleep in a drain.** The drain re-probes at once instead of waiting `PollDelay` (5 ms).

None of these changes durability: every outcome still commits synchronously before it counts.

## What is left at 64 jobs

The remaining 64-job time is mostly the SQL itself. On this host a 32-job grant costs about 8–10 ms and a 32-job handoff about 7–14 ms of PostgreSQL execution, with two shards sharing two vCPUs. So the floor is roughly one grant plus one handoff. Getting under Restate's 20.3 ms needs cheaper writes per job, which is option 4 of the scope (HOT-friendly `intent` updates and synthesized `attempt_event` rows).
