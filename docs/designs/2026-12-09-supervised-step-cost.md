# Cut the supervised workflow step cost (W1)

Date: 2026-12-09. Status: proposed. Decision D-1 answered by Reed (option A). Source: issue #463 (item **W1** of epic #461) and the reviewed [state-ownership design](2026-12-09-bifrost-state-ownership.md), Phase 1a, row W1 (in #460 until merged). Base: PR #491's branch (`claude/project-thread-z1xkfb` at 1dcd523).

## Design & Rationale

### Problem Statement

#459 measured the shipped trusted-host topology (`AddBifrostInProcessWorker` plus `UseBifrostWorkflowSupervisor`) at 23 runs/s on three-step workflows. Each run took seven transaction-scoped advisory locks, which used 11 s of 19 s of statement time in a 512-run cell. The pool budget lock in `SupervisorStore.LockBudgetAsync` ranks first: every reservation and every closure of every launch in a budget serializes on one `pg_advisory_xact_lock`, taken early and held through the rest of the transaction. Around it, each step pays for transactions that repeat work the previous transaction just did: a clock transaction after `BeginAsync`, an authority transaction before the start, a restore read on the lookup of a launch this process just reserved, and an idle sweep that opens one read-write transaction per active launch on every tick.

The invariants that apply: **U-1** (durable behavior stays in `Bifrost.Durable` over PostgreSQL, Marten and the Wolverine outbox; nothing moves out), **U-7** (launch and budget documents are replaced, never mutated in memory), **U-9** (no public API change: the hint for a fresh launch is internal). U-2 to U-6 and U-8 are not touched.

### Chosen Approach

Keep every admission limit exact and keep the supervisor as the path for external work, spend budgets and dependency quotas. Remove the global serialization and the repeated round trips only where the state they check was established in the same process by the transaction that just committed.

### DR-1: The budget lock is taken only when a count-based limit can be reached

Source: #463 scope item 1; state-ownership design W1 (1); `SupervisorStore.cs:196,456,585,653,700,804`.

`CpuSlots`, `ProviderPermits`, `SpendLimit` and `WaitSlots` are enforced by one guarded, atomic SQL change of the budget document's counters, issued as the last statement of the transaction that reserves, parks, resumes, defers or closes a launch. The guard checks the counters after the change against the pinned limits. A reservation or a park that would cross a limit rolls its whole transaction back and reads as `Throttled` (reserve) or `false` (park), exactly as today. Closures apply their decrements the same way. A closure takes a row lock on its own launch document before it rereads it, so two closers of the same launch cannot both release its budget. The pool advisory lock stays only for a reservation under `TenantProviderPermits`, the one limit that is a count of launch documents and cannot be guarded by a counter. The budget document is created once, outside the admission transaction, and its pinned limits are still checked on every read.

**Acceptance criteria:**
- Given `CpuSlots = 3` and 12 concurrent reservations from 4 supervisors sharing the budget, when they race, then at most 3 hold a CPU slot at any time and the counters return to 0 after every launch closes.
- Given a launch whose reservation would exceed `SpendLimit`, when the supervisor advances it, then it reads `Throttled` and the budget counters are unchanged.
- Given no `TenantProviderPermits`, when a launch is reserved and closed, then no transaction takes the pool budget advisory lock.
- The existing supervisor budget, spend, wait and quota suites pass unchanged.

### DR-2: An idle sweep reads once and writes nothing

Source: #463 scope item 2; `AttemptSupervisor.cs:145`, `SupervisorStore.cs:420,445`.

`SweepRetiredAsync` asks one read-only query for the open launches of its budget whose visit is retired (a newer active generation, or a recorded outcome, for the launch's own work and generation). It opens no transaction per active launch. Each returned launch is stopped and settled as today; `SettleRetiredAsync` still rechecks retirement inside its own transaction, so a stale read can never settle a live launch. `VerifyRetirementAuthorityAsync` is unchanged.

**Acceptance criteria:**
- Given 8 active, unretired launches, when the supervisor sweeps, then no read-write transaction commits.
- Given one retired launch among active ones, when the supervisor sweeps, then only the retired launch is stopped and settled.

### DR-3: The lookup of a launch this process just reserved skips the restore read

Source: #463 scope item 3; `InProcessWorkerLauncher.cs:85-99,117`.

When `BeginAsync` inserts a new launch, the supervisor marks the launch it hands to the launcher as freshly reserved by this process, for that advance only. The in-process launcher then answers the lookup and the start from memory, without reading `InProcessLaunchOutputDocument`. The lookup itself still runs, and the start still verifies launch authority, so a launch that another host took over is never started twice. A launch that is advanced again later, after a restart or by another host, is looked up and restored as today. The mark is internal; `IsolatedWorkerLaunch`'s public surface does not change.

**Acceptance criteria:**
- Given a freshly reserved in-process launch, when the supervisor starts it, then no `InProcessLaunchOutputDocument` is read before the handler runs.
- Given a completed in-process launch and a new launcher instance (a restart), when the supervisor advances it, then the output is restored and the handler does not run again.

### DR-4: The clock and authority checks ride on the transaction that established them

Source: #463 scope item 4; `AttemptSupervisor.cs:221,250`, `SupervisorStore.cs:377,482`.

`BeginAsync` already renews the lease and reads the database clock in its transaction, so it returns that time and the advance uses it instead of a separate `ClockAsync` transaction. For a launch that `BeginAsync` reserved in that same transaction, the supervisor skips its own `VerifyLaunchAuthorityAsync` before the start: the reservation just checked the lease, deadlines, recovery epoch and expired grants, and every runner still enforces launch authority when it accepts the start (`EnforcesLaunchAuthority`). A launch that was reserved earlier keeps the separate authority check.

**Acceptance criteria:**
- Given a fresh launch on the in-process launcher, when the supervisor advances it from claim to start, then it commits the claim, begin and runner-authority transactions and no clock or supervisor-authority transaction.
- Given a reserved launch whose lease another supervisor took over, when the first supervisor advances it, then the runner refuses the start and the handler does not run.

### Verification and measurement

The behavior gates above are tests in `tests/Bifrost.Durable.Tests`. The #463 throughput target (at least 3× runs/s, at least 70 runs/s at 2,048 runs; advisory-lock wait under 5% of statement time) is measured with `verification/benchmarks/postgres-dispatch/BifrostWorkflowBench` before and after on the build host and reported in the PR. It is not a settle gate, because the bar is defined on the E1 host (#462), which this change does not run on.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": ["DR-1", "DR-2", "DR-3", "DR-4"],
  "tasks": [
    {
      "id": "T-01",
      "title": "Guard budget counters with atomic deltas and take the budget lock only for tenant permits",
      "implements": ["DR-1"],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorStore.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorDocuments.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.SupervisorBudget.cs"
      ],
      "testFiles": ["tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.SupervisorBudget.cs"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "With CpuSlots 3 and 12 concurrent reservations from 4 supervisors sharing the budget, at most 3 CPU slots are ever held and the counters return to 0 after every launch closes.",
        "A reservation that would exceed SpendLimit reads Throttled and leaves the budget counters unchanged.",
        "Without TenantProviderPermits, reserving and closing a launch takes no pool budget advisory lock.",
        "The existing supervisor budget, spend, wait and quota tests pass unchanged."
      ],
      "instructions": "Replace LockBudgetAsync's read-modify-write with one guarded UPDATE of the budget document's counters as the last statement of each transaction; a failed guard rolls the transaction back and maps to the current refusal. Serialize closures of one launch with a row lock on its launch document. Keep the advisory lock only under TenantProviderPermits.",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "Sweep retired launches with one read-only query",
      "implements": ["DR-2"],
      "blockedBy": ["T-01"],
      "files": [
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorStore.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/AttemptSupervisor.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.SupervisorBudget.cs"
      ],
      "testFiles": ["tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.SupervisorBudget.cs"],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "With 8 active unretired launches, a sweep commits no read-write transaction.",
        "With one retired launch among active ones, only the retired launch is stopped and settled."
      ],
      "instructions": "Return only retired launches from one read-only SQL query over the launch documents and the allocator intent and generation rows; keep SettleRetiredAsync's in-transaction recheck.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "Start a freshly reserved launch without the clock, authority and restore round trips",
      "implements": ["DR-3", "DR-4"],
      "blockedBy": ["T-02"],
      "files": [
        "src/Bifrost.Durable/Workflow/Supervisor/AttemptSupervisor.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorStore.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorContracts.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/InProcessWorkerLauncher.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.SupervisorBudget.cs"
      ],
      "testFiles": ["tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.SupervisorBudget.cs"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A freshly reserved in-process launch starts without reading InProcessLaunchOutputDocument.",
        "After a restart, a completed in-process launch is restored and its handler does not run again.",
        "A fresh launch commits no clock or supervisor-authority transaction between begin and start.",
        "A reserved launch whose lease another supervisor took over is refused at start and its handler does not run."
      ],
      "instructions": "Return the database time and a fresh-reservation flag from BeginAsync, carry an internal fresh mark on IsolatedWorkerLaunch for that advance only, and skip ClockAsync, the supervisor's VerifyLaunchAuthorityAsync and the launcher's restore reads only under that mark.",
      "parallelizable": false
    }
  ],
  "decisions": [
    {
      "id": "D-1",
      "question": "Budget lock: how are the pool budget counters kept exact without the advisory lock?",
      "default": "Option A: one guarded atomic counter update at the end of each transaction; the advisory lock stays only for TenantProviderPermits.",
      "status": "answered",
      "answer": "A (Reed, 2026-12-09): guarded atomic counter updates; the advisory lock stays only for TenantProviderPermits.",
      "tier": "fork",
      "contrast": {
        "input": "Concurrent reservations and closures of launches in one supervisor budget",
        "optionA": "Guarded atomic SQL delta on the budget counters as the last statement; a failed guard rolls back and reads Throttled. Advisory lock only under TenantProviderPermits.",
        "optionB": "Keep the advisory lock and Marten read-modify-write for every launch, but take it as the last step of the transaction to shorten the hold.",
        "frame": "Lock-free counters versus a shorter global lock"
      },
      "appliesTo": ["DR-1"],
      "round": 1
    },
    {
      "id": "D-2",
      "question": "Sweep: one SQL query over launch documents and allocator rows, or a Marten read plus one allocator query?",
      "default": "One SQL query, following PostgresWorkerDemandSource's precedent for reading launch documents in SQL.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": ["DR-2"],
      "round": 1
    }
  ]
}
```
