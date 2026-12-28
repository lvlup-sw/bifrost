# A successful step can leave an HTTP/2 workflow running

These pre-sync diagnostics used the experimental workflow drivers before the kernel rebase. Only the combined stack qualifies for final results.

The first paired [workflow screen](2026-12-11-workflow-screen.csv) found a correctness failure on the migration 36 revision. At 20,000 submissions, **19,999 workflows reached durable success**. This cell has no qualifying rate. The partial round cannot establish a speedup or a five-round median.

| Transport | Workflows submitted | PR 541 completions/s | Revised completions/s |
|---|---:|---:|---:|
| Embedded | 2,048 | 673.4 | 894.7 |
| Embedded | 20,000 | 473.9 | 473.1 |
| HTTP/2 | 2,048 | 460.8 | 837.1 |
| HTTP/2 | 20,000 | 697.2 | Incomplete |

The database contained 20,063 successes including 64 warm-ups. One run, `run-19503`, remained at revision 1, node `step1`. Its intent had a successful result, no current lease and a completion timestamp 7.279 ms after admission. The checkpoint still requested step 1. All 60,190 recorded intents had succeeded. Both the pending and open-work tables were empty. The two missing steps explain the difference from 60,192 expected outcomes. The recovery query for an existing operation returned true on 358 calls during the diagnostic capture. The synthetic PostgreSQL dump of the allocator and server schemas has SHA-256 `35ab439d20bfc8c6ff5da8137b0c2c2f3dd28717d625d90a9b3d97416be6f728`.

The [lease visibility design](../../designs/2026-12-11-server-lease-visibility.md) describes a candidate cause. A deterministic two-connection test observed the lease at handler entry only when the experimental dispatcher committed first. That establishes that visibility can differ. The original run did not trace the exact order of the two transactions.

## Diagnostic WAL attribution

[Raw record groups](2026-12-11-workflow-wal.csv) come from separate runs of 2,048 successful workflows each on the revised build. A record counts once, including its full-page image. A record with no resolvable single relation is unattributed. The LSN span also includes alignment and WAL page headers. Statement totals exclude harness queries and cover the measured database, while the WAL reader sees the entire isolated cluster.

| Quantity | Embedded | HTTP/2 |
|---|---:|---:|
| Start LSN | 0/1CDF648 | 0/1C4FFD0 |
| End LSN | 0/3635128 | 0/391ED68 |
| WAL span in bytes | 26,565,344 | 30,207,384 |
| WAL record bytes | 26,273,043 | 29,925,062 |
| Unattributed record bytes | 47,436 | 63,230 |
| Top-level statement WAL bytes | 26,198,160 | 29,860,136 |
| Statement bytes per completion | 12,792.1 | 14,580.1 |

The HTTP/2 allocator intent heap alone used 4,445 bytes per run. The checkpoint and workflow run heaps added 2,153 and 2,023. Embedded run and result documents consumed 2,282 and 1,664 bytes per run. Neither transport met the 7,500-byte gate. The HTTP/2 trace also counted 6,144 unconfirmed-effect reads and 2,048 deployment reads. Any read batching must retain the tenant, invocation, work and effect checks.

## Reproduction

Use the [workflow protocol](../../../benchmarks/engines/postgres-dispatch/README.md) on the isolated West US 2 Standard_D8ads_v6 with PostgreSQL 16.16, stock 16 MiB WAL, .NET 10.0.11 and the [physical CPU assignments](2026-12-11-dispatch-bounds.md#reproduction). This VM measured 44,292 single-write 8 KiB fdatasync operations/s. PR head was `f38aacb811b25575276444a849bf800acf891775`. The revised product patch including migration 36 had SHA-256 `3c8de4d7e4374e383b21c9945d0a08b9d742c3298b46dd8b771762961298412d`. Use a fresh PostgreSQL cluster per transport and build. For WAL diagnosis only, set `BIFROST_BENCH_WAL=1 BIFROST_BENCH_TRACE=1` and select depth 2,048. Run both depths without tracing for qualification.

## Recovery check

On a disposable restore of the dump above, the [recovery statement](../../../src/Bifrost.Server/Runtime/ServerWorkflowRuntime.Recovery.cs) matched the same tenant, operation, deployment, graph, effect scope, generation, invocation, work ID, node and revision as the unchanged checkpoint. The first execution inserted one operator event and moved the run to `ReviewRequired`. The second inserted zero. Both left all 60,190 intents and 20,063 successful workflows intact. The step result contains its ordinal alone. It cannot establish which continuation the worker would have returned.

The [integration test](../../../tests/Bifrost.Server.Tests/ServerRecoveryAndSoakTests.cs) separately covers cancellation, concurrent sweeps and restart. It also checks a superseded generation, altered identity, mismatched revision, different effect scope and an unavailable result. A review remains outside the completed workflow numerator.

## Follow-up screens

The [one-round controls](2026-12-11-workflow-controls.csv) are diagnostic. Committing the lease before HTTP/2 execution allowed 2,048 and 20,000 durable completions at 751 and 778 workflows/s. At the larger depth this consumed 2.001 ms of store CPU and 14,856 WAL bytes per completion. Two fully busy store CPUs at this cost could serve about 1,000 workflows/s. The stretch objective requires 0.600 ms or less.

| HTTP/2 experiment | 2,048 workflows/s | 20,000 workflows/s | Effect queries at 20,000 | Deployment queries at 20,000 |
|---|---:|---:|---:|---:|
| Commit first and recover stranded runs | 727 | 735 | 60,000 | 20,000 |
| Group concurrent effect reads | 725 | 680 | 57,886 | 20,000 |
| Share concurrent deployment reads | 496 | 868 | 60,000 | 18,668 |

Each experiment closed the group before opening the database snapshot. The effect check used a bounded ordinal lookup on tenant, invocation and work ID. The deployment check admitted only calls for the same tenant. Grouping removed 3.5% and 6.7% of their respective queries. The effect variant slowed the larger workload. The deployment variant gave opposite results at the two depths. Neither qualifies for promotion.

### Embedded plans

With nested statistics enabled, the foreign-key lookup of generation executed 60,000 times at the larger depth and accumulated 16.94 seconds of execution time. These nested times overlap the parent statements. They cannot be added to total CPU. A separate sampled plan with buffers and WAL showed a lookup filtering 13,142 generation rows for a single match. A cursor lookup discarded 8,145 rows to return 32.

On a disposable cluster the diagnostic setting `enable_seqscan=off` caused a 210-second timeout. During that run 3,332 checks for pending work spent 44.67 seconds in JIT optimization and 30.91 seconds in code emission. An across-the-board planner override is unsafe guidance. The stock control reached 734 and 454 completed workflows/s. The timeout is excluded from rates and counts as a failed experiment.

With JIT disabled for both sides of a separate one-round diagnostic, disabling sequential scans raised throughput from 687 to 902 at 2,048 submissions and from 444 to 1,030 at 20,000. At the larger depth the store consumed 1.358 ms of CPU per success, down from 4.165 ms. Even at full utilization that cost limits two cores to about 1,473 completions/s. This identifies a plan sensitivity. It does not justify changing planner settings for unrelated queries or pooled callers.

A separate experiment skipped the per-completion pending check only when the host could stage a deduplicated pool wake after commit. The original check still ran for the other paths.

| Embedded path | Runs | Completed/s | Store CPU ms/run | Statements/run | Commits/run | WAL bytes/run |
|---|---:|---:|---:|---:|---:|---:|
| Control | 2,048 | 782.5 | 1.552 | 6.768 | 0.795 | 13,026 |
| Unconditional batched wake | 2,048 | 1,115.9 | 1.144 | 3.620 | 1.062 | 11,590 |
| Control | 20,000 | 446.8 | 4.014 | 5.716 | 0.793 | 13,117 |
| Unconditional batched wake | 20,000 | 549.6 | 3.361 | 3.862 | 1.647 | 12,109 |

The larger run more than doubled commits per success. Keep the pending check until a group can make the decision once per affected pool without losing a wake or adding empty transactions. Neither experiment is a qualifying build.
