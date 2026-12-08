# Durable Workflow Host: Batch Dispatch

With `DurableWorkflowOptions.BatchDispatch`, a hosted durable drain of two-step workflows ran 3.2× faster at 64 runs, 8.3× at 2,048 runs and 12.3× at 20,000 runs than on the per-visit path. PostgreSQL commits per step fell from between 26 and 89, depending on depth, to between 6 and 7. The design is in [2026-12-08-durable-batch-dispatch.md](../../designs/2026-12-08-durable-batch-dispatch.md).

## Results

Steps per second, higher is better. Each workflow has two steps. The mean and range cover 3 runs at 64 and 2,048 runs, and 1 run at 20,000. Raw rows: [durable-batch-dispatch.csv](durable-batch-dispatch.csv).

| Queued runs | Per-visit path | Batch path | Speed-up | Commits per step (per-visit → batch) | WAL bytes per step (per-visit → batch) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 103.0 (83.9–129.7) | 334.6 (265.9–372.8) | 3.2× | 25.9 → 6.0 | 16,307 → 15,714 |
| 2,048 | 70.7 (69.3–71.6) | 586.6 (514.9–636.6) | 8.3× | 83.1 → 6.9 | 25,593 → 15,707 |
| 20,000 | 30.5 | 374.9 | 12.3× | 88.9 → 7.4 | 42,282 → 20,102 |

The per-visit path slows as the queue grows, because each grant locks the pool row and walks candidates in its own transaction. The batch path also slows from 2,048 to 20,000 runs, but much less. Its cost per step is now dominated by the Marten and Wolverine documents of each visit, run and outbox message, and those tables grow with the drain.

## On the final base

The results above were measured before this change was rebased onto #412, which orders key-turn locks (allocator migration 25). Migration 26 now composes with it: seeds take their turn lock shared through `claim_turn_locks`, and retirements keep #412's ordering rule. The batch path was re-measured on the final base with the same settings. Raw rows: [durable-batch-dispatch-rebased.csv](durable-batch-dispatch-rebased.csv).

| Queued runs | Batch path, steps/s | Commits per step |
| ---: | ---: | ---: |
| 64 | 278.2 (246.4–317.6) | 7.7 |
| 2,048 | 506.9 (429.8–557.0) | 7.0 |
| 20,000 | 426.5 | 7.4 |

Against the per-visit means above, that is 2.7× at 64 runs, 7.2× at 2,048 and 14.0× at 20,000. The per-visit path was not re-measured. On this shared 4-core host, runs at 2,048 spread from 515 to 637 steps/s within the first session. That spread is as large as the difference between the two sessions.

After review, retirements went back to migration 25's locking of every key they delete from, and recorded visits on a batch pool skip eager admission. The batch path at 2,048 runs then ran at 479.7 steps/s (404.3–518.7, 3 runs, 7.2 commits per step). Raw rows: [durable-batch-dispatch-review.csv](durable-batch-dispatch-review.csv).

## Where the time went

`pg_stat_statements` over one 2,048-run drain of each path at 64 slots and 16 completers:

| | Per-visit path | Batch path |
| --- | ---: | ---: |
| Statements per step | 481 | 57 |
| PostgreSQL server time per step | 111.7 ms | 3.6 ms |
| Largest statement | pool-row lock in the per-visit grant, 191 s over 6,087 calls | `grant_workflow_batch`, 4.1 s over 661 calls (4,096 grants) |
| Second largest | pool verify while recording a visit, 135 s over 2,048 calls | `workflow_pending` insert, 2.4 s |

Most of the per-visit server time is lock waiting. On the batch path, PostgreSQL uses about 1.4 of the host's 4 cores at 600 steps/s. The remaining CPU goes to the .NET host on the same machine.

## Tuning sweep

Batch path at 2,048 runs, one run per cell. Raw rows: [durable-batch-dispatch-sweep.csv](durable-batch-dispatch-sweep.csv).

| Slots \ completers | 8 | 16 | 32 |
| ---: | ---: | ---: | ---: |
| 32 | 331 / 322 | 403 / 350 | 331 / 330 |
| 64 | 298 / 305 | 379 / 374 | 386 / 403 |
| 128 | 333 / 328 | 398 / 420 | 441 / 454 |

Each cell gives steps/s at a completion batch of 32 / 128. Every cell is within 298 to 454 steps/s. Eight completers is too few, and the completion batch size makes no consistent difference. The results table uses 128 slots and 32 completers for both paths.

The sweep ran before the results table, in a separate session. Compare its cells with each other, not with the results table.

## Before migration 26

Batch path at 2,048 runs, 64 slots and 16 completers, one run each, before the rebase onto #412: 302 steps/s without the recording migration and 403 steps/s with it. The per-visit path in the same session ran at 79 steps/s.

## Method

`WorkflowCoordinatorTests.MeasureHostedDurableDrain` in `tests/Bifrost.Durable.Tests` runs the real coordinator with Wolverine, Marten and the wake listener. The production fast path is on, so no transaction observer is attached. Each cell:

1. creates a fresh database,
2. warms up with 64 runs,
3. preloads the queued runs with 16 parallel starts, then runs `VACUUM ANALYZE`, and
4. times the drain until every step is applied.

The per-visit path runs W workers that each grant, claim and complete one visit at a time, with eager admission on. The batch path runs one pump that calls `GrantBatchAndClaimAsync` for the free slots, and W completers. Both complete through the #404 completion batch writer.

```bash
BIFROST_ALLOCATION_TEST_CONN="Host=localhost;Username=postgres;Database=bifrost_alloc;Maximum Pool Size=200" \
BIFROST_DURABLE_DRAIN_CSV=/tmp/drain.csv BIFROST_DURABLE_DRAIN_MODES=visit,batch \
BIFROST_DURABLE_DRAIN_DEPTHS=64,2048 BIFROST_DURABLE_DRAIN_REPEATS=3 \
BIFROST_DURABLE_DRAIN_SLOTS=128 BIFROST_DURABLE_DRAIN_WORKERS=32 BIFROST_DURABLE_DRAIN_BATCH=128 \
dotnet run -c Release --project tests/Bifrost.Durable.Tests/Bifrost.Durable.Tests.csproj -- \
  --treenode-filter "/*/*/WorkflowCoordinatorTests/MeasureHostedDurableDrain"
```

Optional settings:

- `BIFROST_DURABLE_DRAIN_GRANT` caps one batch (default 128).
- `BIFROST_DURABLE_DRAIN_STATS` names a directory for `pg_stat_statements` dumps.

**Host.** 4 vCPU, PostgreSQL 16 on the same machine, .NET 10 Release.
