# A Fifo claim walks the ordered index and keeps one plan

> Migration 36 supersedes the two-stage claim below. The ordered scan now continues past blocked rows until it fills the available room. See the [Azure follow-up](../architecture/benchmarks/2026-12-11-dispatch-bounds.md).

Date: 2026-12-11. Status: proposed. Source: issue #525 items 2 and 3, measured on the head of PR #531 (`aec0c425`). Rebased on the head of PR #538 (`2b377347`).

## Design & Rationale

### Problem Statement

`Fifo` pools that meet the fast-path conditions (`FirstInFirstOut`, `PerTenant >= Pool`, no fairness key, no admission window, no relaxed topology) claim work through two inline statements in `PostgresAllocator.Batch.cs`: `LockWakeFifoSql` (the `locked` CTE) and `HandoffFastFifoSql` (the `grant_locked` CTE). Both join `workflow_pending` to `intent` and `generation`, filter eligibility, order by `wp.position`, and take `LIMIT n ... FOR UPDATE SKIP LOCKED`.

Issue #525 reports that `Bifrost Fifo strict4` falls from 3,974 jobs/s at 2,048 jobs to 1,715 jobs/s at 20,000 jobs, with 3.35 times the store CPU per job. It names dead index tuples at the head of `(pool, position)` as the cause. The measurements on the head of #531 (2 store CPUs, 2 worker CPUs, PostgreSQL 16) show other causes:

1. **The claim is planned again on every call.** With `pg_stat_statements.track_planning` on, the 20,000-job strict4 drain spent 12.1 s planning `HandoffFastFifoSql` against 7.0 s executing it: 2.4 ms of planning for each four-job batch. The 2,048-job drain spent 2.7 ms planning in total. Under the default `plan_cache_mode`, PostgreSQL compares the generic plan with the custom plans of the first five executions. The generic plan does not know `LIMIT n`, so its estimate grows with the backlog, and on a deep backlog the custom plan wins every time. The hosted 20,000-job drain plans `LockWakeFifoSql` again at about 1 ms per call.
2. **The plan can sort the whole backlog.** The planner multiplies the selectivity of the `intent` filters (`admitted_at IS NULL`, `deadline`, `first_grant_after`, `external_recheck_at`, the generation join). It cannot see that every pending row has an unadmitted intent. With a history of finished work, it estimates that few pending rows qualify, so an ordered walk looks expensive, and it reads every eligible pending row through `workflow_pending_deadline` and sorts them. Custom and generic plans both choose this on a test database with 4,096 pending rows and a history of finished intents. Each claim then costs time in proportion to the backlog.

With `plan_cache_mode = force_generic_plan` alone, strict4 at 20,000 jobs went from 786 to 2,043 jobs/s and hosted from 9,943 to 12,519 jobs/s on this host. That pin keeps whatever plan the statistics give, so it does not fix cause 2.

The invariants that apply: **U-1** (durable behavior stays in `Bifrost.Durable`), **U-9** (no public surface changes; the change is internal). No Contracts shape, DSL or generator output changes.

### Chosen Approach

Split each Fifo claim into an ordered candidate window that reads only `workflow_pending`, and an eligibility and lock step over that window. The window has no join and no `intent` predicate, so the only cheap way to produce it in position order is the partial index `workflow_pending_fifo (pool, position) WHERE dispatch_stripe = -2`. Move both claims into store functions whose `SET plan_cache_mode = force_generic_plan` clause applies only while they run, so each statement is planned once per backend and the setting never reaches a pooled connection. When the window is full and does not give enough eligible rows, the same statement continues past the window, so the claim grants exactly the rows it grants today.

### DR-1: The Fifo claim reads pending rows in position order through the ordered index

Source: issue #525 item 3; `LockWakeFifoSql` and `HandoffFastFifoSql` in `PostgresAllocator.Batch.cs`, which store migration 34 moves into `bifrost_allocation.lock_wake_fifo` and `bifrost_allocation.handoff_fast_fifo`.

Each Fifo fast-path claim first selects a window of pending rows of the pool from `workflow_pending` alone: `pool = $pool`, `dispatch_stripe = -2`, `dispatch_deadline > now`, ordered by `position`, limited to the claim size plus a fixed slack. The window is a `MATERIALIZED` CTE, so the planner cannot merge it with the joins. The eligibility step joins the window to `workflow_pending` (by primary key, to lock the row), `intent` and `generation` with today's predicates, orders by `position`, takes the claim size, and locks with today's `SKIP LOCKED` clauses. Rows outside the window are not read when the window gives enough rows.

**Acceptance criteria:**
- Given a pool with 4,096 pending rows and a history of finished intents in other pools, when the deployed bodies of `lock_wake_fifo` and `handoff_fast_fifo` are prepared and explained as generic plans, then each reads its candidate window with `workflow_pending_fifo` and no plan node of the window sorts `workflow_pending` rows.
- Given the same pool, when `random_page_cost` is 1.1 (a common SSD setting) or 10 (ten times the PostgreSQL default), then the window still comes from `workflow_pending_fifo`. A setting that makes every random read far dearer than a sequential one (from about 40 here) makes a sequential scan and a sort of the pool's pending rows cheaper, and the window then costs time in proportion to the pool's backlog, as the claim does today.
- Given a backlog of 20,000 rows, when strict4 drains it, then store CPU per job stays within 1.3 times the 2,048-row value on the same host.

### DR-2: A claim past a blocked head grants the same rows as today

Source: the eligibility predicates of the two statements; `first_grant_after` and `external_recheck_at` can keep a pending row ineligible for a long time.

When the window is full and the eligibility step finds fewer rows than the claim size, the statement claims the rest from pending rows after the last window position, with today's join and predicates, ordered by `position`. This step runs only under that condition (a one-time filter on the window count). Rows from the window come first in the grant order. The claim therefore grants the first eligible, unlocked rows in position order, which is the set the current statement grants.

**Acceptance criteria:**
- Given a Fifo pool whose first 200 pending rows have `first_grant_after` in the future and whose next 10 rows are eligible, when a claim of 4 runs, then it grants the 4 lowest-position eligible rows.
- Given an eligible row inside the window and eligible rows after it, when a claim larger than the window's eligible count runs, then the grants are in ascending position order across the window boundary.
- Given a pool whose window rows are all locked by another transaction, when a claim runs, then it skips them and grants later eligible rows, as today.
- Given the existing Fifo dispatch tests (batch dispatch, low-rate latency, crash recovery, warm dispatch), when they run, then they pass unchanged.

### DR-3: The Fifo claims run on cached generic plans inside store functions

Source: issue #525 item 2 and 3 measurements; `PreparedBatchSession` in `PostgresWorkDispatcher.cs`; the `SET enable_seqscan = off` precedent of store migration 24.

Store migration 34 creates `bifrost_allocation.lock_wake_fifo` and `bifrost_allocation.handoff_fast_fifo` in PL/pgSQL. Each returns its claim statement with `RETURN QUERY` and carries `SET plan_cache_mode = force_generic_plan`. PL/pgSQL caches the statement plan for the life of the backend, and the `SET` clause applies only while the function runs. `LockWakeFifoSql` and `HandoffFastFifoSql` call the functions, so the caller sends one statement for each claim and the dispatcher session changes no setting. Other policies keep the default. An `ANALYZE` of a table that a plan reads still replaces the cached plan.

Revised on 2026-12-11, twice. The first form set the mode for the whole session and relied on Npgsql to reset it on return to the pool. Bifrost data sources set `NoResetOnClose`, so the setting stayed on the pooled connection and the pooled-state architecture guard failed. The second form set the mode for each transaction with an extra statement in the same batch. The operator chose the function form to drop that statement.

**Acceptance criteria:**
- Given the allocator store at migration 34, when `pg_proc.proconfig` of `lock_wake_fifo` and `handoff_fast_fifo` is read, then each holds `plan_cache_mode=force_generic_plan`.
- Given a Fifo and a relaxed dispatcher session on a data source with the Bifrost defaults and a pool of one connection, when each has run a claim and its connection goes back to the pool and is opened again, then `SHOW plan_cache_mode` returns `auto` on the session connection and on the reused connection.
- Given a 20,000-job strict4 drain, when it runs, then it stays within 1.3 times the 2,048-row store CPU per job, which needs the claim plans to be cached.

### DR-4: Evidence and notes

Source: issue #525 acceptance gates.

A five-round session of `compare.py` for `Fifo` `strict4` and `hosted` at 2,048 and 20,000 jobs runs on the base and on the change, on the same host. The results go to `docs/architecture/benchmarks/` with the host file. `CHANGELOG.md` records the change under `[Unreleased]`. The issue's absolute gates were set on a different host. The notes give the ratio to the 2,048-row asymptote and the spread on this host, and say that the absolute gates need the benchmark host.

**Acceptance criteria:**
- Given the benchmark notes, when a reader compares base and change, then each cell shows median, minimum, maximum and spread for both, and the host is named.
- Given the changelog, when a host author reads it, then it says that deep Fifo backlogs claim in constant time per batch when the head of the pool is eligible, that the Fifo claims keep generic plans inside store functions, and that store migration 34 adds them.

### Technical Design

- `20261204000034_GenericPlanFifoClaims.cs` (allocator store): creates `lock_wake_fifo(text, integer, integer, interval)` and `handoff_fast_fifo(text[], uuid[], uuid[], smallint[], text[], text[], text, integer, boolean, integer, interval, interval)`. Each body is the claim statement: a `fifo_window` (or `grant_window`) CTE (`SELECT tenant, invocation_id, position FROM workflow_pending WHERE pool = $1 AND dispatch_stripe = -2 AND dispatch_deadline > t.now ORDER BY position LIMIT $2 + 4`), then `locked_window` (the old `locked` body joined to the window by `(tenant, invocation_id)`), then `locked_tail` (the old `locked` body with `wp.position > (SELECT max(position) FROM window)`, gated by `(SELECT count(*) FROM window) = $2 + 4 AND (SELECT count(*) FROM locked_window) < $2`, limited to the remainder). `locked` is the union of the two. The handoff uses `$8` as the claim size. The lock-wake window reads no rows when the pool has no room, as the handoff window does. The slack of 4 is a constant in the SQL text. The eligibility step joins and sorts every window row, so a larger slack costs every claim: with a slack of 32, the 2,048-row cells lost about 20%.
- `StoreDefinition.cs`: the shape digest of migration 34.
- `PostgresAllocator.Batch.cs`: `LockWakeFifoSql` and `HandoffFastFifoSql` select from the two functions.
- No index change and no public surface change. `PostgresWorkDispatcher.cs` and `PostgresAllocator.WarmPlans.cs` keep the shape of #538.

### Integration Points

- The plpgsql grant and handoff functions (`grant_workflow_batch`, `handoff_workflow_batch`) and the non-fast Fifo paths keep their SQL. They serve Fifo pools with fairness keys, admission windows or per-tenant limits. A follow-up can apply the same window if a benchmark shows the same plans there.
- The Relaxed, Server and workflow threads of #525 own their own statements and plan settings.

### Alternatives considered

- **Pin generic plans only.** Measured and kept as DR-3, but the cached plan can still be the backlog sort.
- **A session-wide pin (`SET plan_cache_mode` on the dispatcher connection).** Rejected: Bifrost data sources set `NoResetOnClose`, so the setting stayed on the pooled connection for its next user.
- **A transaction-local pin (`set_config(..., true)` first in each claim batch).** Measured: it gave the same throughput as the function form within noise, but adds a statement to each claim and makes the session run batches. The operator chose the function form.
- **`enable_sort = off` on the session.** Rejected: the generic handoff plan then walks the whole `intent_tenant_work_id_key` index to avoid sorting four completions.
- **An in-memory lower-bound cursor on `position` (the issue's proposal).** Rejected: positions come from a sequence and commit out of order, so a lower bound can skip a row that commits late, and the cause it targets is not the measured one.
- **Double-buffered Fifo prefetch (issue item 2).** Not in this change. The measured bimodal rounds match the plan flip of cause 1, which this change removes. The five-round spread in DR-4 decides whether a separate change is needed.
- **Pool and window as literals in the SQL text.** Rejected: the custom plan with every value known still chose the backlog sort.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": [
    "DR-1",
    "DR-2",
    "DR-3",
    "DR-4"
  ],
  "tasks": [
    {
      "id": "T-01",
      "title": "Claim Fifo work from an ordered window in store functions that keep generic plans",
      "implements": [
        "DR-1",
        "DR-2",
        "DR-3"
      ],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Schema/Allocator/Migrations/20261204000034_GenericPlanFifoClaims.cs",
        "src/Bifrost.Schema/StoreDefinition.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Batch.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.FifoOrderedClaim.cs",
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.GenericPlans.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Prepared and explained as generic plans, the deployed bodies of lock_wake_fifo and handoff_fast_fifo read their candidate window with workflow_pending_fifo and no node of the window sorts workflow_pending rows, on a pool of 4,096 pending rows beside a history of finished intents, at random_page_cost 1.1, 4 and 10.",
        "With the first 200 pending rows not yet due (first_grant_after in the future) and 10 eligible rows after them, a claim of 4 grants the 4 lowest-position eligible rows.",
        "A claim larger than the eligible rows of the window grants in ascending position order across the window boundary.",
        "Window rows locked by another open transaction are skipped and later eligible rows are granted.",
        "pg_proc.proconfig of lock_wake_fifo and handoff_fast_fifo holds plan_cache_mode=force_generic_plan.",
        "On a data source with the Bifrost defaults and a pool of one connection, Fifo and relaxed sessions leave plan_cache_mode at auto on their connection and on the reused pooled connection.",
        "The existing allocator tests (batch dispatch, low-rate latency, crash recovery, warm dispatch, plan stability, migrations) pass."
      ],
      "instructions": "Add allocator store migration 34 with the two PL/pgSQL claim functions and their SET plan_cache_mode clause, record its shape digest, and make LockWakeFifoSql and HandoffFastFifoSql select from them. Each body is a MATERIALIZED window over workflow_pending alone (pool, stripe -2, dispatch_deadline, ORDER BY position, LIMIT claim size plus 4), an eligibility step joined to the window, and a tail step after the last window position that runs only when the window is full and short of the claim size. Keep every eligibility predicate and SKIP LOCKED clause. Drive the functions directly on PostgreSQL in the tests and through PostgresWorkDispatcher for the end-to-end order checks.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "Record the benchmark evidence and the changelog entry",
      "implements": [
        "DR-4"
      ],
      "blockedBy": [
        "T-01"
      ],
      "files": [
        "docs/architecture/benchmarks/fifo-ordered-claim.md",
        "docs/architecture/benchmarks/postgres-dispatch-2026-12-11-fifo-base-summary.csv",
        "docs/architecture/benchmarks/postgres-dispatch-2026-12-11-fifo-change-summary.csv",
        "docs/architecture/benchmarks/postgres-dispatch-2026-12-11-fifo-host.json",
        "CHANGELOG.md"
      ],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "acceptance",
      "acceptance": [
        "The notes give median, minimum, maximum and spread for Fifo strict4 and hosted at 2,048 and 20,000 jobs, base and change, five rounds each, on one named host.",
        "The changelog says that deep Fifo backlogs claim in constant time per batch when the head of the pool is eligible, that the Fifo claims keep generic plans inside store functions, and that store migration 34 adds them."
      ],
      "instructions": "Run compare.py with --bifrost-modes strict4,hosted --bifrost-policies Fifo --depths 2048,20000 --repeats 5 on the base and on the change. Copy the summaries and the host file. State that the issue's absolute gates were set on another host.",
      "parallelizable": false
    }
  ],
  "decisions": []
}
```
