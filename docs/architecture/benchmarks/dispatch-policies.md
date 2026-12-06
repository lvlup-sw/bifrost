# Dispatch policy performance

These measurements use the public local dispatcher and the PostgreSQL workflow allocator. The local control used the previous #351 default on `f1e5522c` with its experimental switch off. The candidate used the automatic policy selection in `fde858c4`. The rebase onto main retained the measured dispatch implementation and moved comments to match the repository convention. Both measured revisions ran the same driver without an allocator override. The PostgreSQL allocator and schema are identical on these revisions. [Process medians and database rounds](dispatch-policy-results.csv)

## In memory

A single tenant submitted 65,536 immediate jobs to a paused pool with one shared caller token. Each keyed case used one or eight active keys. The single-stripe special case was not used. The relaxed pools selected 64 stripes from the configured 16 logical processors. The drain ran from worker release to delivery of every public ticket. Both revisions ran serially on the same machine. Handler-entry p95 measures time since worker release for a rotating sample of tickets. The paired speedup divides the old drain by the new drain within each process pair.

| Policy | Keys | 4 workers, M tickets/s | Paired speedup | Entry p95, ms | 16 workers, M tickets/s | Paired speedup | Entry p95, ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| Fifo | — | 0.610 | 1.01× | 103.7 | 0.586 | 1.04× | 103.6 |
| Exact | — | 0.602 | 0.93× | 104.3 | 0.594 | 1.08× | 104.5 |
| Relaxed | — | 1.621 | 2.68× | 36.2 | 2.456 | 4.55× | 23.4 |
| Keyed | 1 | 0.650 | 1.05× | 96.9 | 0.614 | 1.25× | 101.5 |
| Keyed | 8 | 0.600 | 0.89× | 105.3 | 0.555 | 0.90× | 113.3 |
| KeyedExact | 1 | 0.578 | 0.95× | 108.2 | 0.558 | 1.16× | 111.3 |
| KeyedExact | 8 | 0.597 | 0.99× | 105.9 | 0.539 | 0.97× | 115.0 |
| KeyedRelaxed | 1 | 1.402 | 2.39× | 44.8 | 2.436 | 4.23× | 22.7 |
| KeyedRelaxed | 8 | 0.694 | 1.12× | 91.2 | 0.759 | 1.43× | 82.5 |

FIFO and exact priority rank across the pool. Plain keyed rotation in this fixture uses zero class offsets. The two keyed priority cases give interactive jobs a one-minute credit. All workers run the same handler and check every result. Changes on paths shared by both builds, including FIFO and exact, give a sense of run-to-run variation.

### Submission and bare queue controls

- With 4 workers, 512 jobs across 128 four-ticket keys at 256 stripes used 0.385 → 0.351 MB on the submitting thread. The deep eight-key default at 64 stripes used 30.71 MB for 65,536 tickets.
- With 16 workers, 512 jobs across 128 four-ticket keys at 256 stripes used 0.385 → 0.351 MB on the submitting thread. The deep eight-key default at 64 stripes used 30.71 MB for 65,536 tickets.

The 128-key depth sweep measured the cost of switching representations. The local allocator keeps projected queues compact up to one pending ticket per logical stripe. Crossing that threshold allocates the concurrent heaps and copies the pending entries under the pool gate. A key pays that conversion once while its queue remains live.

| Jobs per key, 256 stripes | Previous B/ticket | Default B/ticket |
|---:|---:|---:|
| 4 | 752 | 685 |
| 5 | 709 | 639 |
| 8 | 698 | 624 |
| 16 | 616 | 539 |
| 32 | 604 | 525 |
| 64 | 602 | 522 |
| 128 | 601 | 521 |
| 256 | 552 | 472 |
| 257 | 552 | 1,968 |

These are producer-thread allocations at 16 workers with dispatch paused during submission. They include both the compact representation and the new heaps when a key converts. The allocation cliff for a burst that stops just after conversion is an open cost. [Allocation audit #357](https://github.com/lvlup-sw/bifrost/issues/357)

| Workers | Bare CPQ, M pops/s | Shared caller, M tickets/s | Paired share | Private token, M tickets/s | No caller token, M tickets/s |
|---:|---:|---:|---:|---:|---:|
| 4 | 16.95 | 1.89 | 11.53% | 1.68 | 2.45 |
| 16 | 35.28 | 2.11 | 6.23% | 2.08 | 3.31 |

This separate 65,536-entry unkeyed drain uses the same stripe count and work classes for bare CPQ and dispatch. Bare CPQ ends when the last worker pops its last entry. Dispatch ends when the aggregate waiter receives all individual results. Throughput columns and within-process shares are aggregated separately.

The archived June CPQ comparison uses mixed producer and consumer workloads as well as drains. Its [comparison harness](../../../scripts/benchmarks/compare-june-cpq.py) belongs to [the separate CPQ parity investigation](https://github.com/lvlup-sw/bifrost/issues/353).

### Rebased implementation

One additional process pair ran on the rebased implementation `d2e81773` against the same previous default. At 4 and 16 workers respectively, the paired throughput gains were 3.61× and 4.10× for unkeyed relaxed, 2.59× and 4.35× for one hot key, and 1.17× and 1.35× for eight competing keys. Shared-caller dispatch reached 11.10% and 6.38% of bare CPQ. Block 44 in the CSV contains this repeat. The tables above summarize blocks 41–43.

## PostgreSQL

Each cell preloaded 64 requests, then 4 or 16 clients polled for their assigned requests. Pool, tenant and per-key active caps stayed at four. A successful client committed the grant, claimed the job and committed completion. Receipt latency starts at simultaneous client release and ends at observation of the committed grant. The last completion is outside the rate calculation. This measures the polling workload on loopback PostgreSQL with durable commits.

| Policy | Keys | 4 clients, grants/s | Receipt p95, s | 16 clients, grants/s | Receipt p95, s |
|---|---:|---:|---:|---:|---:|
| Fifo | — | 46.51 | 1.34 | 10.97 | 5.77 |
| Exact | — | 11.93 | 5.34 | 8.63 | 7.29 |
| Relaxed | — | 9.48 | 6.70 | 6.93 | 9.20 |
| Keyed | 1 | 39.83 | 1.56 | 8.35 | 7.61 |
| Keyed | 8 | 54.28 | 1.15 | 10.68 | 5.94 |
| KeyedExact | 1 | 12.16 | 5.23 | 5.92 | 10.78 |
| KeyedExact | 8 | 10.11 | 6.28 | 7.74 | 8.23 |
| KeyedRelaxed | 1 | 8.92 | 7.13 | 7.69 | 8.29 |
| KeyedRelaxed | 8 | 8.52 | 7.46 | 8.68 | 7.32 |

## Reproduce

The i9-13900K ran .NET SDK 10.0.404 and runtime 10.0.15 with normal workstation GC. PostgreSQL 16.16 used fsync and synchronous commit. Set `DOTNET_PROCESSOR_COUNT=16`. Use Release builds and run benchmarks serially. For local dispatch, rotate policy order in each round, discard two warmups, and retain five rounds per process. The tables report the median of three process medians. For PostgreSQL, run one warmup round and three scored rounds per client count, with a fresh database for each round and client count. Each cell uses a fresh physical pool. Earlier cells in the same database leave committed receipts. The 16-stripe durable topology uses a selector count of four.

```sh
export DOTNET_PROCESSOR_COUNT=16
# Repeat for blocks 41, 42 and 43 on both revisions. Use the candidate drivers in both trees.
dotnet run -c Release --project scripts/benchmarks/DispatchPolicies -- 41 memory.csv
dotnet run -c Release --project scripts/benchmarks/DispatchPolicies -- 41 shallow.csv shallow
# Depth sweep: blocks 31–33, job counts per key from the table above.
dotnet run -c Release --project scripts/benchmarks/DispatchPolicies -- 31 depth.csv shallow 257
dotnet run -c Release --project scripts/benchmarks/CancellationDrain -- 41 7 defaults --profile-gc > tickets.csv

# Set STRATEGOS_ALLOCATION_TEST_CONN to a disposable database. Repeat for rounds 0–3 and clients 4 and 16.
BIFROST_PG_DISPATCH_CSV=postgres.csv BIFROST_PG_ROUND=1 BIFROST_PG_CLIENTS=4 \
  dotnet run -c Release --project tests/Bifrost.Durable.Tests -- \
  --treenode-filter '/*/*/PostgresDispatchBenchmark/MeasureDispatchPolicies'
```
