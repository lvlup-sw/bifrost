# Durable Dispatch at 64 and 2,048 Jobs: Smaller Writes per Job

Bifrost `Relaxed` now drains 64 jobs in a median 17.8 ms and 2,048 jobs in 231.9 ms. In the same session Restate 1.8.1 took 21.6 to 29.9 ms at 64 jobs and 363.1 to 390.9 ms at 2,048 jobs, depending on its configuration. Bifrost leads every Restate arm at both depths, by 1.57× at 2,048 jobs against Restate `default`. This follows [the warm-start and drain-tail work](postgres-dispatch-startup.md) and uses the same host, so compare it only with that page, not with [the published comparison](postgres-dispatch-comparison.md).

## What changed

- **Allocator migration 23 keeps the happy-path attempt journal virtual.** A fast claim that completes on its first lease wrote two `attempt_event` rows, three index entries and two foreign-key row locks, and the `log_work_attempt` trigger ran for each statement. Now `intent.fast_lease_id` records the lease the fast claim issued, and `read_attempt_journal` rebuilds the same two rows from the intent and the lease-backed first outcome. A re-claim writes the omitted grant row before its own rows, so the physical journal stays gap-free once anything leaves the happy path.
- **The relaxed handoff's steal bounds its lock waits.** Two shards of a keyed relaxed pool could each hold their own key-turn locks and steal from the other. PostgreSQL broke the cycle only after `deadlock_timeout` (1 s), which showed as a drain of about 1.3 s in roughly one `KeyedRelaxed` 2,048-job run in four. The steal now runs with `lock_timeout = 25ms` in a subtransaction, and a steal that times out is rolled back and retried by a later call. Ten runs afterwards logged no deadlock.
- **`PostgresWorkDispatcherOptions.AsynchronousGrantCommit`**, off by default, commits grant-only statements with `synchronous_commit = off`. Completions and handoffs stay synchronous.

## Results

Median drain in milliseconds with the range of 5 runs, from one `compare.py` session (`--depths 64,2048 --bifrost-modes default,cold,asyncgrant --restate-modes restate-default,restate-w128,restate-keyed-rules --repeats 5`). Lower is better.

| Engine and policy | 64 jobs | 2,048 jobs |
| --- | ---: | ---: |
| **Bifrost `Relaxed`** | **17.8** (17.6–24.0) | **231.9** (215.7–242.0) |
| Bifrost `Relaxed`, `asyncgrant` | 15.9 (15.4–16.7) | 251.8 (207.2–276.1) |
| Bifrost `KeyedRelaxed` | 25.3 (23.9–45.3) | 268.6 (250.2–293.6) |
| Bifrost `Exact` | 19.5 (18.4–23.9) | 299.3 (296.5–320.3) |
| Bifrost `Fifo` | 18.4 (18.0–18.9) | 318.7 (288.5–334.0) |
| Bifrost `Relaxed`, `cold` | 52.4 (50.4–58.9) | 312.0 (278.8–329.0) |
| Restate `default` | 25.1 (21.6–41.9) | 364.7 (357.4–425.2) |
| Restate `w128` | 29.9 (25.8–47.9) | 390.9 (371.1–420.5) |
| Restate `keyed-rules` | 21.6 (20.4–41.8) | 363.1 (353.7–386.4) |

Restate ran 2 to 5 ms slower at 64 jobs than in the previous session on the same host, with no change on its side, so the before-and-after effect of this work comes from an interleaved A/B against the PR 393 head (6 runs per cell, alternating builds):

| Cell | Before | After |
| --- | ---: | ---: |
| `Relaxed`, 64 jobs | 21.0 | 18.5 |
| `Relaxed`, 2,048 jobs | 263.9 | 217.9 |
| `KeyedRelaxed`, 64 jobs | 27.7 | 25.8 |
| `KeyedRelaxed`, 2,048 jobs (8 and 10 runs) | 283.8, with 2 runs at about 1.28 s | 242.1, none above 270 |
| `Exact`, 2,048 jobs | 356.4 | 311.2 |
| `Relaxed`, `cold`, 64 jobs | 58.3 | 54.7 |
| `Relaxed`, 20,000 jobs (3 runs) | 2,253.8 | 1,868.3 |
| `KeyedRelaxed`, 20,000 jobs (3 runs) | 3,098.8 | 2,671.9 |

`AsynchronousGrantCommit` takes about 2 ms off a 64-job drain, one fsync on the first grant of each shard. At 2,048 jobs almost every claim rides on a handoff, which still commits synchronously, so the option changes nothing there.

## Write volume

Physical WAL of a 2,048-job `Relaxed` drain, read with `pg_walinspect` over the timed window (`BIFROST_BENCH_WAL=1`):

| Per job | Before | After |
| --- | ---: | ---: |
| WAL bytes | about 2,780 | about 2,180 |
| B-tree leaf inserts | 15.2 | 12.3 |
| Heap inserts | 3.0 | 1.0 |
| Heap row locks | 5.1 | 4.2 |
| Statements (`pg_stat_statements`, `track = all`) | 4.27 | 1.29 |

The `wal_b_per_job` column of `bifrost.csv` sums `pg_stat_statements.wal_bytes`. With `track = all` it counts a statement inside a function again, so it reads about twice the physical WAL.

## What is left

- **HOT completions (option 4a of the scope)** were not done. Of the 12.3 index entries per job, 5 come from the completion update of `intent`, which cannot be HOT while `outcome_kind` sits in the predicates of `intent_open_pool` and `intent_open_fairness`. Removing them means moving open-work tracking to its own table and rewriting about a dozen readers that count open work per pool.
- **The parity-gate targets** of the scope (under 10 ms at 64 jobs and under 150 ms at 2,048 jobs) are not met in absolute terms on this host, although Bifrost now leads Restate at both depths. A 64-job drain is still about one grant plus one handoff of PostgreSQL execution.
- **More shard sessions** do not help on a 2-vCPU PostgreSQL. Two sessions were fastest in a sweep of 1, 2, 4 and 8. Wait sampling during a 20,000-job `Relaxed` drain found the handoffs on CPU about 90% of the time and waiting on the key-turn advisory lock about 1.4%.

Raw summary: [postgres-write-volume-summary.csv](postgres-write-volume-summary.csv).
