# Durable Workflow Batch Dispatch

- **Date:** 2026-12-08
- **Issue:** [#406](https://github.com/lvlup-sw/bifrost/issues/406)
- **Status:** Implemented. On by default for hosts that poll as the workflow supervisor (`DurableWorkflowOptions.BatchDispatch`)
- **Measurements:** [durable-batch-dispatch.md](../architecture/benchmarks/durable-batch-dispatch.md)

## Summary

A durable workflow host can now grant visits in batches. One transaction calls the same set-based `grant_workflow_batch` that `PostgresWorkDispatcher` uses, takes the lease with the grant, and links every granted visit document. Outcomes and recorded visits no longer each run their own grant. They mark the pool for the next batch instead. Allocator migration 26 lets visit recording run alongside grants instead of queueing behind them.

On the hosted drain benchmark, two-step workflows at 2,048 runs drain at 587 steps/s on average against 71 steps/s on the per-visit path (8.3×), and at 20,000 runs at 375 against 30.5 (12.3×). Re-measured after rebasing onto #412, the batch path ran at 507 steps/s at 2,048 runs and 427 at 20,000, within the run-to-run spread of the host. PostgreSQL commits drop from 83 to 7 per step, WAL from 25.6 KB to 15.7 KB per step, and PostgreSQL server time from 111.7 ms to 3.6 ms per step.

## Background

PR #404 gave `PostgresWorkDispatcher` set-based grants and completions. The durable host (`DurableCoordinator`, `DurableDispatcher`, the supervisor) did not use them. For every visit it ran a separate transaction that:

1. locked the pool row `FOR UPDATE`,
2. selected one winner,
3. fenced it and authorized it against its Marten visit document, and
4. granted it.

A second transaction then wrote the claim. After each outcome the host ran a refill grant in the outcome transaction. With eager admission on, each recorded visit also tried an immediate grant.

The hosted drain benchmark (below) showed what this costs. At 2,048 queued runs, a step cost 481 statements and 111.7 ms of PostgreSQL server time. Most of that time was waiting for locks:

- The pool-row `SELECT … FOR UPDATE` that each per-visit grant takes accounted for 191 s over 6,087 calls.
- The pool verify that each recorded visit takes accounted for 135 s over 2,048 calls.

Every recorder and every grant of a pool ran one at a time. The `seed_workflow_turn` trigger serialized them a second time per key, with an exclusive advisory lock per `(pool, tenant, key)`.

`PostgresWorkDispatcher` could not simply be pointed at the durable pools either. Its grants do not link visit documents, so a durable pool drained by it would leave every visit unlinked. Its registration now refuses that.

## Design

### Default and eligibility

`DurableWorkflowOptions.BatchDispatch` is a `bool?`. Unset, a host that registers supervisor polling (`UseBifrostWorkflowSupervisor(SupervisorPollingPolicy)`) uses the batch path and any other host keeps the per-visit path. An outcome on a batch pool no longer refills in its own transaction, so only a host that polls may batch. `true` or `false` overrides the default. A pool uses the batch path only when all of the following hold. Otherwise the host keeps the per-visit path for that pool, and both paths can serve one database.

- **No recovery session is attached.** Recovery replays the per-visit transaction shape, so `WorkflowTransactions.BatchDispatchAvailable` is false while one is attached.
- **Every route of the physical pool agrees on its `AllocationLimits`.** `grant_workflow_batch` takes one limits value, so `DurableDispatchRoutes.GetBatchLimits` returns null otherwise.
- **No route of the pool has an external-work binding.** External work is admitted per visit, by the worker that owns it.

### Batch grant (`DurableDispatcher.GrantBatchAndClaimAsync`)

One `ExecuteScopedAsync` transaction does all of the following:

1. It calls `PostgresAllocator.GrantBatchAsync(tx, pool, wanted, limits, leaseDuration)`. That runs `grant_workflow_batch` with `p_claim`, so each grant returns its lease.
2. It loads the granted visit documents with one `LoadManyAsync`.
3. It checks each visit:
   - the tenant matches,
   - the visit is still reserved,
   - its route pool and limits are the ones granted,
   - it has no external-work binding,
   - the host's activation roles can dispatch it, and
   - a lease came back.

   If any check fails, the whole transaction rolls back. No grant survives without its linked visit, and the method returns null so the caller falls back to the per-visit path.
4. It stores each visit as `LinkReceipt(…)` with its wake timer and capacity-retry flag cleared, and returns one `SupervisedClaim` per visit.

The grant, the lease and the link commit together. That removes the separate claim transaction and the window in which a grant exists without its claim.

### Outcomes and recorded visits pulse instead of granting

On a batch host:

- **Outcomes.** `DurableCapacityWakes.NotifyAsync` no longer runs a refill grant in the outcome transaction. It stages a pool wake (`StagePoolWake`), which `NOTIFY`s after commit.
- **Recorded visits.** `DurableCoordinator.StageWorkflowVisitAsync` no longer tries an eager grant. It stores the visit with one wake timer at its admission deadline (`CapacityRetry = true`), stages a pool wake, and schedules one `DurableAdmissionMessage` for the deadline. A visit that is never batched is still refused at its deadline by the existing admission handler, exactly as before.

The supervisor's polling loop calls `GrantBatchAndClaimAsync` for its free slots before its per-visit loop and continues with the per-visit loop only when the batch path is unavailable. The pool wake shortens the wait for the next tick.

### Migration 26: concurrent recording

`20261204000026_ConcurrentWorkflowRecording` builds on migration 25 (#412), which routes every key-turn lock through `claim_turn_locks` and orders them so that no wait cycle can form. It makes two changes:

| Object | Before | After |
| --- | --- | --- |
| `claim_turn_locks`, `seed` mode | exclusive advisory lock per key | shared advisory lock per key. A seed is `ON CONFLICT DO NOTHING` and only needs exclusion from a retirement or sweep. Retirement and sweep keep migration 25's ordering rule, and a shared lock adds no wait edge |
| `grant_workflow_batch` | pool row `FOR UPDATE` | pool row `FOR NO KEY UPDATE` |

With `sharePool`, a batch host records a visit under `FOR KEY SHARE` on the pool row (`ShareAndVerifyWorkflowPoolSql`). It retries with `FOR UPDATE` only if the pool is not yet configured. `FOR KEY SHARE` does not conflict with `FOR NO KEY UPDATE`, so recorders and the batch grant run concurrently. Grants still exclude each other.

The `grant_workflow_batch` body is long and otherwise unchanged. Instead of restating it, the migration rewrites only the lock clause from `pg_get_functiondef` and raises if the clause is not found. A later change to that function therefore fails migration instead of silently keeping the old lock.

### Guard

`AddPostgresWorkDispatcher` for a pool that durable routes feed (`DurableDispatchRoutes.GetPoolCeiling(pool)` is not null) now throws `InvalidOperationException` when the dispatcher is resolved. The message points at `BatchDispatch`.

## Semantics that change on a batch host

- **The pending cap is soft by the number of concurrent recorders.** Recorders verify the pool under a shared lock, so two recorders can each see one free pending slot. The overshoot is bounded by the recorders in flight. The per-visit path keeps the exact cap.
- **Refill happens on the next batch grant, not in the outcome transaction.** Only pools the batch serves pulse instead of granting. A pool with an external-work binding or mixed route limits keeps its immediate admission and refill on a batch host (`APoolTheBatchCannotServeKeepsThePerVisitPathInABatchHost`). A pool the batch serves needs a supervisor that polls it, which is why the option is opt-in.
- **Recorded visits on a batch pool skip eager admission.** The recorder holds the pool row `FOR KEY SHARE`, and two recorders that each upgraded to the grant's `FOR UPDATE` would deadlock. `ABatchHostWithEagerAdmissionRecordsConcurrentVisitsWithoutAGrantInTheirTransaction` records 16 visits at once with eager admission on.
- **An abandoned turn row can remain more often.** Migration 25 already lets a retirement skip a key whose lock it cannot take in order, leaving a `workflow_key_turn` row with no pending rows. A shared seed lock held by a concurrent recorder can now also make that out-of-order try fail. The row costs one index probe in dispatch, and a later retirement or the empty-pool sweep removes it. `AKeyTurnIsRetiredWhenItsLastPendingVisitIsGrantedAndSeededAgainOnTheNextRecord` covers the normal retire and reseed.
- **Recovery hosts never batch.**

## Tuning

The drain benchmark at 2,048 runs swept supervisor slots {32, 64, 128} × completers {8, 16, 32} × completion batch {32, 128}. Each cell ran once, on a 4-core host shared by PostgreSQL and the .NET host.

- **The batch path is not sensitive to tuning.** All 18 cells landed between 298 and 454 steps/s.
- **Eight completers is too few at every slot count.** 16 or more is enough.
- **The completion batch size made no consistent difference.**
- **More slots help when there are enough completers.** 128 slots with 32 completers was the best cell, and the final measurements use it.

The design therefore adds no tuning knob. A batch takes the supervisor's free slots, and the completion batch keeps its #404 default.

## Alternatives considered

- **Point `PostgresWorkDispatcher` at durable pools.** Rejected because its grants do not link visit documents, so durable visits would never be applied. The guard makes this a startup error.
- **Batch only the claim and keep per-visit grants.** This removes one transaction per visit but keeps the pool-row serialization that dominated server time.
- **Keep the exclusive seed lock and only batch grants.** Measured during the prototype: recorders then queue behind each batch grant on the pool row and the advisory lock. At 2,048 runs with 64 slots and 16 completers the batch path drained at 302 steps/s without the recording migration and 403 steps/s with it (one run each).

## Verification

- `WorkflowCoordinatorTests.BatchDispatch` (13 tests):
  - a batch links every visit with its lease in one transaction;
  - a batch takes only free capacity, and an outcome pulses instead of refilling;
  - a rejected batch (foreign activation, or a fault cut at the link write) rolls back every grant;
  - a recorded visit waits with one timer at its deadline;
  - the default follows supervisor polling, and an explicit value overrides it;
  - a recorded visit on a batch pool skips eager admission;
  - key turns are retired and reseeded;
  - the `PostgresWorkDispatcher` guard refuses durable pools;
  - a pool the batch cannot serve keeps the per-visit path on a batch host.
- `Bifrost.Durable.Tests` in full on the final base, with the recovery control store on a second cluster: 419 total, 408 passed, 0 failed, 11 skipped. This includes #412's four key-turn lock interleaving tests.
- `WorkflowCoordinatorTests.MeasureHostedDurableDrain` is the benchmark. It is skipped unless `BIFROST_DURABLE_DRAIN_CSV` is set.

## Follow-ups

- **Marten and Wolverine work per step.** It is now the cost: visit, run and outbox documents, about 57 statements per step. Batching the visit document writes of one completion batch is the next lever.
- **Batch grants for external-work pools.** These need a grant loop on the external worker's side.
