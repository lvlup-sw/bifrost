# Dispatch policy performance

## Matched terminal completions

Both dispatchers began with 64 pending jobs and one tenant. The pool, tenant and each fairness key could run up to four jobs. Clients owned every fourth or sixteenth ticket. Timing starts at simultaneous release and ends when every assigned job has a successful terminal outcome. The local clients observe public ticket completion. PostgreSQL clients observe the commit of a successful claim and completion. Both used the same key distribution, work-class sequence, one-minute interactive credit for ranked policies, and 16 logical stripes for relaxed ranking. Each handler returned immediately. Durable execution includes independent admission and completion transactions. The local dispatcher pushes ready work. The durable clients poll for specific requests.

| Policy | Keys | Local, 4 clients (jobs/s) | PG, 4 clients (jobs/s) | Local, 16 clients (jobs/s) | PG, 16 clients (jobs/s) |
|---|---:|---:|---:|---:|---:|
| Fifo | — | 266,112 | 29.74 | 239,521 | 13.98 |
| Exact | — | 265,560 | 10.19 | 250,980 | 11.22 |
| Relaxed | — | 429,242 | 7.55 | 430,686 | 11.28 |
| Keyed | 1 | 448,808 | 12.27 | 436,264 | 16.94 |
| Keyed | 8 | 499,220 | 63.24 | 466,133 | 9.73 |
| KeyedExact | 1 | 396,530 | 7.95 | 417,482 | 10.47 |
| KeyedExact | 8 | 514,469 | 7.83 | 412,637 | 8.02 |
| KeyedRelaxed | 1 | 647,773 | 7.78 | 701,754 | 8.85 |
| KeyedRelaxed | 8 | 274,443 | 8.54 | 228,083 | 8.87 |

For eight-key relaxed priority, p95 time from release to observed terminal completion was 0.233 ms locally and 7.46 s on PostgreSQL at 4 clients, 0.272 ms locally and 7.20 s on PostgreSQL at 16 clients. This short local burst includes worker wakeup and client notification.

## Where PostgreSQL spends time

Each client loops over its assigned requests. A rejected poll receives `Full`, commits and puts the request at the end of its local queue. All clients in this workload use the same tenant and generation scope. Each admission locks that generation row before checking pool capacity and the fair turn. A claim and a completion also use the generation fence. More clients can therefore wait on the same row while the holder issues its remaining statements and commits. The benchmark imposed no retry delay.

Across four profiled eight-key relaxed drains, 4,129 admission attempts produced 256 grants. The capacity query short-circuited 4 attempts. The other 3,869 rejections reached turn selection and named a request that did not own the next turn. The counts come from the difference between capacity and turn-query executions.

The primary eight-key relaxed runs delivered 8.56 and 8.88 committed grants/s at 4 and 16 clients, respectively. The matched table also waits for the final committed completion.

| Eight-key relaxed priority | 4 clients | 16 clients |
|---|---:|---:|
| Admission attempts per success | 16.69 | 17.75 |
| Rejected admission, client-ms/job | 359.30 | 1512.98 |
| Accepted admission, client-ms/job | 23.33 | 81.37 |
| All admission commits, client-ms/job | 60.09 | 65.01 |
| Claim, client-ms/job | 20.04 | 76.89 |
| Record completion, client-ms/job | 1.38 | 1.89 |
| Final commit, client-ms/job | 3.59 | 3.64 |

Client times sum across concurrent clients and include round trips. Each row is the median of three runs divided by 64 jobs. A separate pair of instrumented runs per client count sampled active backends every 5 ms and took statement-statistics deltas around each drain.

| Eight-key relaxed priority, server observations | 4 clients | 16 clients |
|---|---:|---:|
| Active samples waiting on the generation lock | 76.4% | 95.1% |
| Active samples doing commit I/O | 14.3% | 2.7% |
| Active samples executing the turn selection | 4.5% | 0.9% |
| Generation lock statement execution, backend-ms/job | 314.35 | 2155.57 |
| Pool lock statement execution, backend-ms/job | 0.13 | 0.19 |
| Turn query planning, backend-ms/job | 11.01 | 13.15 |
| Turn query execution, backend-ms/job | 4.68 | 5.75 |

Statement execution includes lock waits. Commit I/O is visible in the activity samples and client commit spans. The optional WAL-byte counter also includes preloading the pending intents. These measurements overlap. All builds used the same PostgreSQL v18 allocation logic and schema. The specified-request retry protocol and shared generation fence account for most of this drain. A consumer with different scopes or a different polling protocol can see different rates. [Statement and wait samples](postgres-dispatch-profile.csv)

## Deep in-memory drains

A single tenant preloaded 65,536 tickets in a paused pool. Pool and tenant active limits equaled the worker count. The candidate reuses rotation-list nodes and lets the completing ordered worker take the next fair turn, with a fresh capacity check and a thread-pool reschedule after 64 handoffs. The existing relaxed hot-key worker path also competes in this matrix. Each process pair compares the candidate with the previous #351 head on the same host. Entry p95 measures time since release.

| Policy | Keys | 4 workers, M jobs/s | Paired gain | Entry p95, ms | 16 workers, M jobs/s | Paired gain | Entry p95, ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| Fifo | — | 0.618 | 0.96× | 101.9 | 0.515 | 0.94× | 113.7 |
| Exact | — | 0.603 | 1.01× | 103.9 | 0.529 | 0.97× | 110.1 |
| Relaxed | — | 1.587 | 0.93× | 37.6 | 2.151 | 0.96× | 27.6 |
| Keyed | 1 | 0.872 | 1.38× | 70.7 | 0.812 | 1.41× | 72.0 |
| Keyed | 8 | 0.872 | 1.27× | 72.1 | 0.824 | 1.51× | 75.5 |
| KeyedExact | 1 | 0.816 | 1.19× | 77.0 | 0.853 | 1.44× | 72.1 |
| KeyedExact | 8 | 0.857 | 1.33× | 73.2 | 0.759 | 1.40× | 82.9 |
| KeyedRelaxed | 1 | 1.768 | 1.11× | 34.0 | 2.272 | 0.97× | 25.4 |
| KeyedRelaxed | 8 | 0.751 | 0.99× | 83.8 | 0.773 | 1.18× | 78.9 |

The former experimental default was also rerun. In paired runs at 4 and 16 workers, plain eight-key rotation reached 1.31× and 1.39× its throughput. One hot relaxed key reached 3.13× and 4.03× its throughput. The archived June CPQ comparison remains a separate workload. [June investigation](https://github.com/lvlup-sw/bifrost/issues/353)

Before the fix, the previous #351 head was 1.002× and 0.993× the historical control in this repeat. The earlier 10% deficit varied between runs. The new worker path beat both controls.

Five additional alternating process pairs isolated one hot relaxed key with 65,536 tickets. Both arms used logical CPUs 0–15 on the same eight performance cores. Each process discarded seven warmups and scored twelve rounds per worker count. The successful dequeue path matches the previous implementation. Slot validation for a late cancellation runs on the cancellation path.

| Workers | Previous #351, M jobs/s | Candidate, M jobs/s | Paired ratio |
|---:|---:|---:|---:|
| 4 | 1.752 | 1.766 | 1.02× |
| 16 | 2.459 | 2.260 | 0.97× |

In a separate eight-key plain-rotation diagnostic, each counter covers the whole 65,536-ticket drain, including runtime continuations. One node per ready tenant and key now serves repeated rotations.

| Workers | Old thread-pool work items | New work items | Old drain B/ticket | New drain B/ticket |
|---:|---:|---:|---:|---:|
| 4 | 131,072 | 66,546 | 741 | 330 |
| 16 | 131,072 | 66,553 | 745 | 331 |

An independent unkeyed control measured the bare queue and public ticket completion with a shared caller token.

| Workers | Bare CPQ, M pops/s | Shared caller, M jobs/s | Paired share |
|---:|---:|---:|---:|
| 4 | 15.33 | 1.80 | 11.8% |
| 16 | 34.99 | 2.19 | 6.6% |

## Keyed submission allocations

One producer filled 128 keys at 256 configured stripes with dispatch paused. Below are producer-thread bytes per accepted ticket. The parent used blocks 51–53 and the candidate used 71–73. Crossing the threshold now starts copying one source stripe per admission. Selection and cancellation stay on the compact queue until every surviving ticket is represented in the concurrent queue. The CPQ still needs its stripe heaps for keys that continue growing.

| Tickets per key | Old, 4 workers | New, 4 workers | Old, 16 workers | New, 16 workers |
|---:|---:|---:|---:|---:|
| 4 | 685 | 689 | 685 | 689 |
| 256 | 472 | 472 | 472 | 472 |
| 257 | 1,969 | 493 | 1,968 | 493 |
| 320 | 1,791 | 959 | 1,789 | 959 |
| 511 | 1,415 | 1,461 | 1,415 | 1,462 |
| 512 | 1,414 | 1,461 | 1,414 | 1,461 |
| 513 | 1,445 | 1,492 | 1,445 | 1,491 |

At 512 tickets per key, cumulative allocation was 3.3% higher than on the previous head. Incoming tickets still enter the compact queue until the last source stripe is mirrored. The 511–513 sweep measures this completion boundary.

These figures measure cumulative allocation on the producer thread. Peak and retained heap sizes are separate audit items. [Allocation audit](https://github.com/lvlup-sw/bifrost/issues/357)

## Reproduce

The i9-13900K ran .NET SDK 10.0.404, runtime 10.0.15, normal workstation GC, and `DOTNET_PROCESSOR_COUNT=16`. The deep runs selected 64 stripes automatically. Revisions were `a8619eab` (candidate dispatch, measured before the rebase at `b2782961` with identical local dispatch, queue and PostgreSQL allocator source), `e03efa45` (previous #351) and `f1e5522c` (historical default without the experimental switch). Copy the comparison driver into each checkout, including the historical one. Compare Release builds, run arms serially, and rotate their order over blocks 71–73. Local runs discard two warmups and take the median of five rounds per cell, then the median of the three process medians. Paired gains are median within-block ratios. PostgreSQL 16.16 used loopback, fsync, synchronous commit, JIT, and statement planning statistics. For each client count, use a fresh database per round. Run three unobserved rounds and two separate eight-key profiles after warmup. The three primary runs used statement statistics without an activity sampler. Active backends are sampled only during the profiled burst. Each policy uses a fresh pool in the round’s database. [Process medians and database rounds](dispatch-policy-results.csv)

```sh
export DOTNET_PROCESSOR_COUNT=16
dotnet run -c Release --project scripts/benchmarks/DispatchPolicies -- 71 deep.csv
dotnet run -c Release --project scripts/benchmarks/DispatchPolicies -- 71 local.csv matched
dotnet run -c Release --project scripts/benchmarks/DispatchPolicies -- 71 coordination.csv coordination
BIFROST_BENCH_ROUNDS=19 taskset -c 0-15 dotnet run -c Release --project scripts/benchmarks/DispatchPolicies -- 81 hot.csv hot
dotnet run -c Release --project scripts/benchmarks/DispatchPolicies -- 71 allocation.csv shallow 257
dotnet run -c Release --project scripts/benchmarks/CancellationDrain -- 71 7 current --profile-gc

# Set STRATEGOS_ALLOCATION_TEST_CONN to a fresh disposable PostgreSQL database.
# Preload pg_stat_statements, enable pg_stat_statements.track_planning, and create the extension.
export BIFROST_PG_ROUND=1 BIFROST_PG_CLIENTS=4 BIFROST_PG_DISPATCH_CSV=pg.csv
dotnet run -c Release --project tests/Bifrost.Durable.Tests -- \
  --treenode-filter '/*/*/PostgresDispatchBenchmark/MeasureDispatchPolicies'
# For a separate profile, use a fresh database and output paths.
export BIFROST_PG_EIGHT_KEYS=1 BIFROST_PG_PROFILE_CSV=profile.csv BIFROST_PG_DISPATCH_CSV=profile-outcomes.csv
dotnet run -c Release --project tests/Bifrost.Durable.Tests -- \
  --treenode-filter '/*/*/PostgresDispatchBenchmark/MeasureDispatchPolicies'
```
