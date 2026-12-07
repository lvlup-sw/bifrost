# Durable slot refill and SQL batches

## Production defaults with allocator migration 19

> **Updated in allocator migrations 20–21 (`286be5bf`):** `PostgresWorkDispatcher` now defaults to set-based CTE batch handoff and stripe-sharded relaxed-priority pools (`14,057/s` `Relaxed`, `11,399/s` `KeyedRelaxed`, `7,678/s` `Exact` at 20,000 jobs). See [PostgreSQL dispatch comparison vs. Warp, TickerQ, and Hangfire](postgres-dispatch-comparison.md).

These hosted runs used eight competing keys, four slots, one live job per key, four relaxed-priority stripes, and a 200-job warmup. Each job had its own workflow scope. The executor claimed admitted work through the existing worker API. The timed path includes Marten visit links, validated worker outcomes, Wolverine messages and same-transaction refill. Supervised grant-and-lease and supervisor slot reuse were exercised separately in production integration tests.

| Backlog | Prior hosted completions/s | Indexed and batched hosted completions/s | Whole drain | Outcomes per commit |
|---:|---:|---:|---:|---:|
| 64 | 35.09 | 83.12 | 0.770 s | 1.39 |
| 2,048 | 33.10 | 171.58 | 11.936 s | 1.46 |

Both throughput columns include consumer startup and end at the last durable completion. The prior scores come from the hosted controls below on the same machine. These are single runs. At 2,048 jobs the database recorded 1,403 distinct outcome-writing transactions. Of these, 460 settled multiple jobs and the largest settled four. The first-to-last outcome window measured 176.81 completions/s. At 64 jobs it measured 154.58/s. The 20,000-job figures below predate migration 19.

The database restart test killed PostgreSQL after two outcomes and two replacements had been staged. After restart, both original leases still owned their slots and both replacements were pending. Replaying the completions settled both jobs and admitted both replacements under one PostgreSQL transaction ID. A separate test interrupted a supervised lease handoff and verified that rollback exposed no replacement lease to the polling worker.

## Earlier allocator experiments

At 20,000 jobs, validating the indexed queue fronts and replacing completed work in the same commit delivered **469 completions/s**. Separate SQL batches reached **183/s** before the lookup change. Warp's default dispatcher reached **2,044/s**. The production change fixes how a completed workflow wakes its successor. The full production workflow host completed all 20,000 jobs at **15.22/s**. The SQL and lease experiments are allocator prototypes.

Each test began with a backlog, four execution slots and an immediate handler. The allocator used one tenant, eight rotating keys, one live job per key, four priority stripes, and one shared generation. Warp used its default dispatcher on one native queue with four workers and zero extra prefetch. PostgreSQL 16.16 ran on the same i9-13900K with a two-CPU quota, 4 GiB of memory, fsync, synchronous commit and full-page writes. Each primary table cell used a fresh database and a 200-job warmup. The primary matrix reports single trials on a shared host. Separate repeated pairs below quantify the variance. Timing at depth 64 is particularly sensitive to startup and background load. The hosted control used an independent loopback database with the same settings.

## Throughput

All seven Bifrost rows below use the earlier indexed per-key turn prototype as their control. The production workflow measurements appear under “Three hosted gaps.” Completions per second span the first to last persisted terminal event. Warp assigns the event time in its worker before flushing. Bifrost assigns it in the outcome write. The CSVs also give whole-drain wall time, including waiting for all outcomes to become durable. Bifrost’s allocator starts with its connections open. Warp starts its worker host inside its wall-time window.

| Path | 64 jobs | 2,048 jobs | 20,000 jobs | Whole drain at 20,000 |
|---|---:|---:|---:|---:|
| Native, waves of four | 166.8 | 77.0 | 54.3 | 368.38 s |
| Native, continuous refill | 44.2 | 47.6 | 48.6 | 411.43 s |
| Refill with grant and lease together | 59.7 | 61.4 | 75.0 | 266.78 s |
| SQL grant and completion batches | 328.9 | 254.2 | 182.7 | 109.53 s |
| SQL completion and replacement in one commit | 493.9 | 383.6 | 168.4 | 118.83 s |
| SQL batches with indexed front validation | 209.6 | 299.3 | 340.7 | 58.72 s |
| Indexed front validation and same-commit replacement | 232.7 | 500.5 | 469.0 | 42.66 s |
| Warp default dispatcher | 1,153.7 | 1,450.5 | 2,043.9 | 9.84 s |

## Where the slots went

Bifrost counts a slot as occupied from the client’s acknowledgment of the grant commit to acknowledgment of its terminal commit. The integral of free slots stops at the last grant while backlog still exists. This includes initial fill and database fence waits. In a same-commit handoff the retiring and incoming jobs change occupancy at the same instant. Very low durable-slot idle time can coexist with substantial database work per job.

| Path | Idle slot-seconds, 2,048 | Idle share | Idle slot-seconds, 20,000 | Idle share | Application commits/job, 20,000 |
|---|---:|---:|---:|---:|---:|
| Native, waves of four | 42.037 | 39.46% | 535.097 | 36.32% | 3.0000 |
| Native, continuous refill | 61.869 | 35.86% | 597.590 | 36.31% | 3.0000 |
| Refill with grant and lease together | 70.903 | 53.11% | 558.782 | 52.37% | 2.0000 |
| SQL grant and completion batches | 19.135 | 59.26% | 381.022 | 86.97% | 0.5000 |
| SQL completion and replacement in one commit | 0.046 | 0.22% | 0.294 | 0.06% | 0.2500 |
| SQL batches with indexed front validation | 14.591 | 53.14% | 131.447 | 55.97% | 0.5000 |
| Indexed front validation and same-commit replacement | 0.037 | 0.23% | 0.036 | 0.02% | 0.2500 |

At 20,000 jobs, continuous refill encountered 14,992 short grant attempts. PostgreSQL returned zero rows from the generation-and-reservation fence on exactly 14,992 of its 34,992 calls. The wave control had zero misses. All fixture jobs share one generation, so a worker finishing a different job can briefly block the selected winner. Combined grant and lease removes a commit per job while retaining native allocator checks.

Before the lookup change, same-commit replacement kept idle time to 0.06% but delivered 0.92× the throughput of separate SQL batches. With indexed front validation, same-commit replacement delivered **1.38×** the throughput of separate batches and **22.9% of Warp**. It spent **36.4 ms** of aggregate durable slot time idle. The remaining time includes fair selection and durable writes while the slots are occupied. Warp recorded 0.425 adjusted database commits per job. Bifrost's commit column counts successful application transactions and excludes rolled-back short visits.

Warp’s separate diagnostic runs enabled its existing worker busy and idle meters after warmup. At 2,048 jobs its four workers recorded 4.24 idle and 0.069 busy worker-seconds. At 20,000 jobs they recorded 71.80 idle and 0.380 busy worker-seconds. This clock starts at local slot return and stops at the next pickup. It excludes first pickup and shutdown tail. Warp can buffer outcomes across that interval. Its worker-local clock and Bifrost’s durable-capacity clock answer different questions.

## Three hosted gaps

The historical 64-job run retained three aggregate gaps. The instrumented reproduction below records the release commit, admission handler entry, first new receipt, first lease of the job that completed next, and its outcome commit. Milliseconds are relative to the preceding outcome commit.

| Gap | Handler entry | First receipt | Next completer’s lease | Next outcome commit |
|---|---:|---:|---:|---:|
| 1 | 1,315.0 ms | 1,336.3 ms | 1,339.1 ms | 1,343.1 ms |
| 2 | 2,818.6 ms | 4,933.4 ms | 4,939.8 ms | 4,947.4 ms |
| 3 | 3,393.9 ms | 4,943.3 ms | 4,948.3 ms | 4,954.3 ms |

The old release picked a pending invocation before checking its capacity retry. Concurrent releases could target the same token. An admission that grants another visit or renews that token can make later deliveries stale. The native queue also waits up to five seconds to poll an idle admission listener. The trace shows both an initial delivery delay and, in two gaps, additional time between handler entry and a valid receipt.

The fix stages the releasing invocation and work ID in the outcome outbox when backlog exists. Delivery checks the committed outcome and active generation, then takes one current fair turn under the pool lock. Explicit deferral, the winning visit’s authorization and the original retry timer still apply. An idle admission listener now polls every 100 ms. That bounds the configured idle interval at the cost of up to ten polling opportunities per second per idle listener. Wolverine accepts a listener-level override.

| 64-job hosted run | Event-window completions/s | Gaps ≥250 ms | Longest commit gap |
|---|---:|---:|---:|
| Original directed wake, inherited poll | 5.33 | 3 | 4,954.3 ms |
| Filtered retry selection, 100 ms poll | 3.66 | 5 | 4,851.1 ms |
| Release wake, five-second poll | 12.64 | 2 | 2,465.6 ms |
| Release wake, 100 ms poll | 42.66 | 0 | 74.9 ms |
| Release wake, integrated repeat | 46.59 | 0 | 152.2 ms |

The full workflow host used the production allocator, one workflow scope and generation per job, a Wolverine durable listener and Marten visit links. The test executor polled admitted work every 5 ms and claimed and completed up to four jobs concurrently. Each result counts distinct completed invocations and checks the persisted outcome census. Wall time includes starting the consumer after preloading.

| Hosted backlog | Event-window completions/s | Whole drain | Whole-drain completions/s |
|---:|---:|---:|---:|
| 64 | 46.59 | 1.82 s | 35.09 |
| 2,048 | 33.42 | 61.88 s | 33.10 |
| 20,000 | 15.22 | 1,314.74 s | 15.21 |

At depth 20,000, the 99th percentile gap between database outcome timestamps was 399.5 ms. 617 gaps reached 250 ms. The longest was 1,460.1 ms. In that interval, the next completing job received its grant at 1,431.3 ms and its lease at 1,457.2 ms. This larger run used durable database timestamps and omitted the per-handler trace.

Production query counters, including the 200-job warmup, show the cost of keeping turn order on every pending row. The winner query returned 34,278,680 candidate rows across 27,524 visits. Rotating keys updated 24,992,400 pending rows. Taking the pool-row lock averaged 423.4 ms with a 4,004.0 ms maximum under contention. The indexed prototype maintains one turn record per key and reads only the indexed fronts when they are valid.

Later PR commits added opt-in run history and extended in-memory dispatch. A fresh build at `02031e54` replayed the same workload with the default history settings and reached 62.06/s at 64 jobs (largest commit gap 0.055 s) and 38.48/s at 2,048 jobs (largest commit gap 3.665 s).

An independent 20,000-job run on the earlier integrated host lost its benchmark process after 15,967 completed workflows. A fresh consumer attached to the same durable queue and finished the remaining 4,033. The database contained exactly 20,000 distinct invocations, work IDs and outcomes, 20,000 initial lease attempts and zero pending reservations. There were 145.88 seconds between the last pre-interruption outcome and the first recovered outcome. That run is recovery evidence and is excluded from the throughput table.

At depth 2,048, 13 inter-completion gaps exceeded 250 ms. The 99th percentile was 121 ms. The longest gap, 6.428 s, followed completion ten. Fourteen admission handlers started during that interval. The first entered at 0.770 s, the first receipt arrived at 6.403 s, and the next completing worker took its lease at 6.413 s. For this database, PostgreSQL recorded 3,217 pool-lock queries averaging 173 ms with a 6.441 s maximum, including warmup. These timings show a queue of concurrent admission attempts at the pool row. The 100 ms interval controls the idle listener poll. It cannot cap time spent selecting a winner or waiting for the database. The fixture also consumed the test producer’s initial backlog from its admission queue while release wakes used the standard production queue.

## What changed in the database

Separate profiling runs enabled nested statement tracking for a complete 20,000-job drain. These two queries each ran once per fair turn. A buffer hit counts a page access satisfied from PostgreSQL’s cache. The indexed key lookup also validates the selected key in a separate check costing 0.003 ms and two hits per turn.

| Server query | Previous mean | Indexed mean | Previous buffer hits/call | Indexed buffer hits/call |
|---|---:|---:|---:|---:|
| Select the next tenant and key | 3.500 ms | 0.102 ms | 1,424 | 81 |
| Select the winning stripe head | 0.837 ms | 0.054 ms | 697 | 29 |

After the lookup change, the largest nested statements by total execution time wrote the completion batch (1.355 ms per four) and the grant batch (1.069 ms per four). Those costs include journal and history triggers. Server planning, client round trips and commit acknowledgment also contribute to elapsed time. Nested timings overlap their parents and cannot be added to whole-drain time.

To reproduce the query profile, run the separate SQL batch arms (`sql` and `front`) with `pg_stat_statements.track = all` on fresh databases. Filter `pg_stat_statements` by the workload database OID and `NOT toplevel`. Compare `mean_exec_time` and `shared_blks_hit / calls` for the key and stripe selections. The primary throughput runs used top-level statement tracking.

Fresh-database trials repeated the indexed handoff and the unchanged Warp dispatcher. The first repeat shared the physical host with a second PostgreSQL server preloading workflows. The second paused that separate preload before the timed runs. Within each size, the two systems ran sequentially against the same database server. The primary table retains the original results.

| Jobs | Other workload | Indexed handoff | Warp | Indexed handoff share of Warp |
|---:|---|---:|---:|---:|
| 2,048 | Concurrent preload | 563.3/s | 408.0/s | 138.1% |
| 20,000 | Concurrent preload | 509.7/s | 413.4/s | 123.3% |
| 2,048 | Preload paused | 530.3/s | 610.7/s | 86.8% |
| 20,000 | Preload paused | 619.2/s | 794.2/s | 78.0% |

The ratio is sensitive to the Warp denominator. The shared-host repeat is evidence about this test environment. It cannot establish equivalent framework throughput across machines or job types. Warp’s native queue also has different scheduling and journaling requirements.

In the paused-preload 20,000-job pair, PostgreSQL attributed 4,402 bytes of write-ahead log and 1.026 ms of database execution to Bifrost per job across 5,001 grant or handoff calls. Warp reported 1,997 bytes and 0.093 ms per job across its measured library statements. Bifrost wrote about 2.2 times as much WAL while persisting strict turns, leases, attempts, outcomes and history. Those counters identify work to reduce. They do not assign the entire elapsed-time gap to WAL or locking. [Warp counter definitions](https://github.com/moberghr/warp/blob/128ac1bbc9cf67f121446175766ab0557001d1e7/src/benchmarks/Warp.Comparison/Measurement.cs)

## What the SQL prototypes cover

- The wave and continuous controls use the same one-job grant, lease and completion calls. They differ in whether a finished worker waits for its peers. The fused arm grants and claims in one transaction when the executor is known.
- The SQL grant plans a bounded prefix under the pool lock, checks the current generation, then writes receipts, lease fences, first attempts, queue removals and rotation markers for the entire prefix in one data-modifying statement. Each call is one client statement. It still runs server-side selection and locking queries per fair turn. A busy winner ends the prefix.
- SQL completion uses one set-based statement over the input leases. Only a matching tenant, active generation, live lease and unsettled work can write the outcome and attempt journal. It returns accepted IDs. The handoff uses that accepted count as the upper bound on replacement grants, all in one commit. With immediate handlers the measured SQL arms usually have four results ready together.
- The indexed lookup reads the oldest reservation for each candidate key and the first ranked row in each stripe of the winning key. It groups active capacity by tenant and key once per turn. It validates the selected fronts against their deadlines and current generations. A stale front triggers the full eligibility search. A busy winner retains its place.
- These prototypes run inside the allocator fixture for homogeneous, preauthorized native work. The SQL specialization checks the keyed four-stripe topology and one active slot per key. The fixture validates every ranking cursor against .NET. Production routes can also require distinct receipt retention, external cutoffs, Marten visit links, Wolverine envelopes and independent recovery permits. At the time of these experiments the public workflow path used the release-wake fix and the v18 allocator.

## Verification and reproduction

The differential test checks each SQL winner against the existing allocator across tenants, keys, priorities, a late cold tenant and a locked winning generation. Concurrent PostgreSQL clients competed for four slots under independent tenant and key caps. Mixed batches rejected a stale lease and accepted its valid neighbors. Expired leases, replacement generations, wrong tenants and replayed completions could not settle new work.

Four separate PostgreSQL hard-kill tests exercised the indexed native control, combined grant/lease, SQL outcome/grant handoff and indexed-front handoff. Four completed outcomes survived, four open completions and four replacements rolled back, and the prior leases retained capacity after restart. Recovery returned the same winning invocations with fresh work IDs. The SQL run finished with twelve outcomes, twenty-four attempt events and no pending reservations or key markers. Fourteen focused fairness and capacity cases passed. Four concurrent clients submitted overlapping completion pairs. Every initial lease settled once, each client received exactly as many replacements as its accepted completions, and replay granted zero additional slots. The production durable suite passed 226 cases and skipped 43 conditional cases. A separate run with workload and recovery-control databases passed 36 cases.

Run `python3 verification/benchmarks/postgres-grant-next/compare.py <new-results-directory> --refill` with .NET 10, Git and Podman. Add `--hosted-depths` to measure the full workflow host at the two larger depths. The harness fixes Warp at `128ac1bbc9cf67f121446175766ab0557001d1e7`. Its optional worker observer changes only the comparison program and subscribes to Warp’s existing counters in a separate trial.

The control allocator started at `325d72e0` with the isolated indexed overlay. Commit `40fedd27` contains the production wake fix. Commits `74f6b423` and `97346280` contain the benchmark arms and qualification fixtures. The first 64- and 2,048-job full-host scores used the production allocator from `74f6b423`. The uninterrupted 20,000-job score used the integrated production code at `02031e54`. The deep runner loads the entire unclaimed backlog in a separate stage, warms the consumer on a separate pool, and starts timing when it opens the measured consumer. The allocator fixture installs the prototype SQL only in its own database. After concurrent authoring and in-memory changes landed, the integrated product suite at `43de5d33` passed 230 cases with 43 conditional skips and the independent recovery suite passed 36. A clean overlay at `02031e54` passed all 14 focused cases and all four hard restarts. Commit `8cda77a8` contains the staged benchmark runner, has identical durable product source, and passed the full product suite again (230 passed, 43 conditional skips). At `09610351`, after the public workflow DSL retirement, the durable product source still matched the timed build. The Release build, 230 product cases, 14 focused cases, all four crash cases and a hosted smoke test passed.

[Bifrost counters](postgres-refill.csv) · [Warp counters and worker times](postgres-refill-warp.csv) · [Hosted gap traces](postgres-release-gaps.csv) · [Prior indexed and batched comparison](postgres-warp.md)
