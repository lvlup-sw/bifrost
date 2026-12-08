# Competitive Capability & Security Audit: Bifrost vs Restate, DBOS, and Temporal

- **Date:** 2026-12-07
- **Primary Scored Baseline:** `main` at `7499cb5f` (includes merged PRs `#361`–`#370`, `#374`, `#375`, `#377`, and `#384`).
- **In-Flight RC Stack (Tracked as `+RC` Delta in Section 6):** `#378` (`47d2f4a6`), `#379` (`f619c108`, including `#383`), and `#382` (`01876d2f`).
- **Method:** Direct verification against `src/`, `enterprise/`, `contracts/`, `verification/`, and `tests/` on `7499cb5f` and `01876d2f`, cross-checked against current Restate, DBOS, and Temporal documentation as of 2026-12-07.
- **Evidence Rule:** Every Bifrost claim rests on a production source path and an automated test. Where `README.md`, `PERFORMANCE.md`, or `docs/` disagree with `src/`, this audit scores `src/` and flags the documentation drift.

---

## 1. BLUF

1. **Bifrost is an ahead-of-field PostgreSQL job dispatcher and workload pacer, paired with an incomplete durable-workflow layer.** `PostgresAllocator` and `AttemptSupervisor` have the strongest transaction-boundary evidence in the repository: fenced leases, revisioned outcomes, token-bucket dependency quotas, virtual-time priority, DST-safe PostgreSQL cron journals, an explicit external-effect review state machine (`ReviewRequired`), and CI-rehearsed PostgreSQL PITR recovery. By contrast, workflow-level primitives evaluators test first remain missing even at the top of `#382`: durable `Sleep`/timer nodes, external `Signal`/awakeable/promise waits, per-call `ctx.run` memoization inside handlers, durable `attach`-to-result, cooperative in-process cancellation, failed-workflow resume/fork-from-step, and user state upcasting.
2. **PRs `#365` and `#374` unified workflow *verbs*, not workflow *runtimes*.** Making `Workflow<TState>.Create()` and `ServiceBuilder` internal (`#365`) and adding `SagaWorkflow<TState>` alongside `ServiceWorkflow<TState>` (`#374`) gave both paths matching C# collection-expression syntax (`Flow => [...]`), while leaving **two disjoint runtimes that share zero state, schema, or fault-test coverage**: Runtime A (Roslyn-emitted Wolverine sagas with in-process `RetryTimes` and zero crash tests) and Runtime B (`DurableCoordinator` on `PostgresAllocator`). Worse, `.exarchos/invariants.md` (`U-1`) still asserts that all workflows lower exclusively to Wolverine sagas via `Bifrost.Generators`, formally contradicting `Bifrost.Durable`.
3. **The new Operator UI (`LevelUp.Bifrost.Inspector` in `#374`) is in-memory only and has a fail-open production auth footgun.** `enterprise/Bifrost.Inspector` does not reference `Bifrost.Durable`. Its sole `IBifrostInspectorStateProvider` across `main` and `#382` is `InMemoryInspectorStateProvider` (wrapping `LocalDispatcher`, capped at 256 runs in RAM), it requires a paid commercial license (`LICENSE-ENTERPRISE.md`) outside `Development`/CI, and setting `AllowProductionHosting = true` without configuring `AuthorizationPolicy` leaves `GET /api/*`, `/api/events` (SSE), and `POST /api/commands/burst-probe` unauthenticated.
4. **Durable dispatch throughput is now published (`14,086.5 jobs/s` in `#375`), with critical harness caveats.** Unlike `c8284bf7` (in-memory benchmarks only), `main` ships `docs/research/2026-12-06-postgres-14k-dispatch-replay.md` and `verification/benchmarks/postgres-dispatch/compare.py`. However, `BifrostBench` drives `PostgresWorkDispatcher` directly **in-process** over pre-seeded SQL rows (`CompletionBatchSize = 128`, skipping HTTP, Wolverine, Marten, and `DurableCoordinator`), whereas `RestateBenchRunner` invokes an ASP.NET Core worker over loopback HTTP/2 via unofficial community `Restate.Sdk 0.5.0`. Multi-step durable workflow throughput, durable p50/p99 latency, and timed crash-recovery RTO remain unmeasured.
5. **Security posture combines strong HTTP/MCP cryptography with missing storage encryption and sandboxing.** `/bifrost/v1` double-binds tenant claims, `ScopedQueryCursor` uses AES-256-GCM with tenant/grant/query AAD, and `McpToolSource.ForScopedPeer` re-verifies tool JSON schemas on every call against mid-session rug-pulls. Conversely, all workflow state and job payloads sit in PostgreSQL as plaintext JSON (no Temporal `DataConverter` equivalent), multi-tenant tables lack PostgreSQL Row-Level Security (RLS), and `IWorkerIsolationBackend` has no production container or microVM implementation.
6. **In `.NET`, Temporal is the primary functional competitor; in naming and licensing, Restate is the primary collision.** Temporal ships an official `.NET` SDK (`1.22.0`), MIT licensing, and official **Microsoft Agent Framework (`.NET` and Python)** integration. Meanwhile, `main` (`#374`/`#375`) adopted BSL 1.1 with an Additional Use Grant forbidding third-party NuGet/SDK redistribution and a `TRADEMARKS.md` claiming `Bifrost` in durable execution—colliding directly with Restate's pre-existing `restate-bifrost` Raft log and Maxim AI's Apache-2.0 `bifrost` agent gateway.

---

## 2. Revised Scoring & Evidence Scales

To avoid collapsing 10%-complete and 85%-complete capabilities into a single `partial` bucket, this audit uses a **6-tier relative capability scale (0–5)** paired with a **5-tier empirical proof grade (`E0`–`E4`)**.

### Relative Capability Tier (Bifrost vs Competitor)

| Score | Label | Meaning |
|:---:|---|---|
| **0** | Absent | No comparable capability exists in Bifrost. |
| **1** | Nascent | Architectural stub, dead/unwired contract, or narrow special case (<25% of competitor capability). |
| **2** | Developing | Working subset with major functional, runtime-split, or production-wiring gaps (25–65%). |
| **3** | Near-Parity | Covers primary production use cases; misses secondary ergonomics or edge capabilities (65–90%). |
| **4** | Parity | Functionally equivalent for production workloads. |
| **5** | Ahead | Materially stronger guarantees, expressive power, or native `.NET` integration than the competitor. |

### Empirical Proof Grade (Highest-Proven Bifrost Path)

| Grade | Meaning |
|:---:|---|
| **`E0`** | Claimed in docs/comments, or dead/unwired code in `src/` with no runtime caller. |
| **`E1`** | Unit or in-memory test (`LocalDispatcher`, `InMemoryRedisBus`, `InMemoryInspectorStateProvider`, Roslyn compilation test). |
| **`E2`** | Real PostgreSQL (Testcontainers) or packed-nupkg integration test without mid-transaction fault injection. |
| **`E3`** | In-process checkpoint fault injection on real PostgreSQL (`ITransactionObserver` / `FaultObserver.Cut` or SQL lease expiry) proving clean rollback and recovery. |
| **`E4`** | Real OS process kill (`Process.Kill`) or container `SIGKILL` during active execution/commit with verified single-effect recovery. |

---

## 3. Architectural Baseline on `main` (`7499cb5f`)

| Runtime | Public Authoring Surface (`7499cb5f`) | Execution Engine | Persistence & Wake Substrate | Highest Proof |
|---|---|---|---|---|
| **A. Generated Wolverine Sagas** | `SagaWorkflow<TState>` (`src/Bifrost/Workflows/SagaWorkflow.cs:16-20`), static `[Workflow("name")]` `StepPlan<TState>` (`src/Bifrost/Steps/Declarations/StepPlan.cs:18-98`), `StepPlan<TState>.Compile()`, `.workflow.json` import | `StepPlanLowerer` → `SagaEmitter.cs:194` (`partial class … : Saga, IPhaseAwareSaga, JasperFx.IRevisioned`) + `WorkerHandlerEmitter` (in-process `RetryTimes` / `RetryWithCooldown`) | Marten saga document + inline event-stream aggregate snapshot (`StateApplicationHelper.cs:56-60`, `ExtensionsEmitter.cs:328-336`); Wolverine queues if host configures them | `E1` / `E2` (zero crash or fault-cut tests) |
| **B. DurableCoordinator** | `ServiceWorkflow<TState>` (`src/Bifrost/Services/ServiceWorkflow.cs:668-671`), `[Service]` / `[Workflow]` property `WorkflowRoute<TState>` (`src/Bifrost/Services/Routes/RouteDeclarations.cs:11-35`), `.service.json` import | `ServiceDeclarationPipeline` → `CompiledService` (`WorkflowTransitionTable` + `ActivationManifest`); `src/Bifrost.Durable/Workflow/DurableCoordinator.cs` + `AttemptSupervisor` | Marten `WorkflowRunDocument` + `WorkflowResultDocument` per dispatch visit, 6 EF Core PostgreSQL stores (`Bifrost.Schema`), Wolverine Postgres outbox, `PostgresWakeNotifier` (`LISTEN/NOTIFY`) + `PeriodicTimer` fallback | `E3` (31 SQL cut sites) & narrow `E4` |
| **C. Local Twin** | Same `CompiledService` as Runtime B | `src/Bifrost/Execution/LocalDispatcher.cs` (`LocalPool` MultiQueue slabs) | In-memory only; CI verifies behavioral parity against Runtime B (`samples/Bifrost.RuntimeParity`, `scripts/ci/durable-validation.sh:146,166`) | `E1` |

**Unresolved structural seams on `main`:**
- **Zero convergence between A and B:** `#365` hid the legacy fluent builders (`Workflow<TState>.Create()` and `ServiceBuilder` are now `internal`), and `#374` aligned verb names, yet Runtime A and Runtime B share no runtime state, no tables, and no cross-runtime parity test.
- **Remaining documentation drift after `#370`/`#375`:** `#370` eliminated the broken `LevelUp.Strategos.Marten` / `.AddMartenPersistence()` snippets, **but** `docs/src/content/docs/reference/platform-architecture.md` (`lines 294, 610–681, 906, 1119, 2234`) still teaches ~10 retired `Workflow<TState>.Create()` fluent snippets that no longer compile; guide tutorials do not yet cover `SagaWorkflow<TState>` or `ServiceWorkflow<TState>`; and `docs/src/content/docs/learn/comparison.md` introduces new inaccuracies detailed in Section 5.12.
- **Dead / unwired code in `src/`:** `WorkflowActivationCatalog.AllowLegacyDrain` (`src/Bifrost/Execution/Continuation/WorkflowActivation.cs:150`) is assigned and never read; `IStepExecutionLedger` / `InMemoryStepExecutionLedger` (`src/Bifrost/Abstractions/IStepExecutionLedger.cs:26`) is benchmarked in `PERFORMANCE.md` ("cache hit 17 ns") yet never injected or called by Runtime A, Runtime B, or `Bifrost.Agents`; and `Bifrost.Identity.Abstractions` ships header/provider contracts with zero runtime implementations. *(Note: unlike `c8284bf7`, `ConcurrentPriorityQueue` in `contracts/Concurrency/` is now actively wired on `main` into both `LocalPool.ConcurrentDequeue.cs` via `#361` and `PostgresWorkDispatcher.cs` via `#366`.)*

---

## 4. Revised 12-Dimension Scorecard

Scores reflect `main` (`7499cb5f`), with `→` indicating score upgrades once the open RC stack (`#378` → `#379` → `#382`) merges.

| # | Dimension | Proof (`main` → `+RC`) | vs Restate | vs DBOS | vs Temporal | `+RC (#378–#382)` Impact Summary |
|---|---|:---:|:---:|:---:|:---:|---|
| **D1** | Runtime Architecture, Convergence & Replay Model | `E3` (B) / `E1` (A) | **2** | **3** | **2** | Unchanged: two disjoint runtimes remain (`SagaWorkflow` vs `ServiceWorkflow`). |
| **D2** | Transactional Enlistment & External Effect Safety | `E3` → `E3` | **5** | **3 → 4** | **5** | `#382` adds caller-owned `NpgsqlTransaction` job admission (workflow start & completion remain separate). |
| **D3** | Workflow Control-Flow, Waiting & Compensation | `E3` | **2** | **2** | **2** | Unchanged: no graph `Sleep` or external `Signal`/Promise (`#316` unstarted). |
| **D4** | Workload Pacing, Fair Queuing, Quotas & Cron | `E4` | **5** | **4** | **4** | `#379` adds advisory Redis Pub/Sub wake (`E1`); `#382` adds Postgres priority class watermarks (`E2`). |
| **D5** | Keyed Stateful Entities & Concurrency Semantics | `E3` | **2** | **4** | **3** | Unchanged: fairness-key `Concurrency=1` + scope supersession; no Virtual Object K/V state. |
| **D6** | Invocation Lifecycle, Attach & Cancellation | `E4` | **3** | **3** | **2** | `#379` adds NDJSON search streaming only; durable `attach`-to-result & in-proc cancel remain absent. |
| **D7** | Versioning, Schema Evolution & API Stability | `E2` → `E2` | **2** | **2** | **2** | `#382` renames v4.0.0 `strategos_*` DBs to `bifrost_*`; no `patch()`, state upcasting, or runtime PublicAPI baselines. |
| **D8** | Operations, Fleet Recovery, Tracing & Operator UI | `E4` (PITR) / `E1` (UI) | **2 → 3** | **2 → 3** | **2** | `#382` adds partial `Bifrost.Durable` spans, 31-day search, & health check; `Inspector` UI remains in-memory only. |
| **D9** | Security, Multi-Tenancy & Execution Sandboxing | `E2` | **3** | **4** | **2** | Strong HTTP/MCP/Runner auth; plaintext DB state, no RLS, no `IWorkerIsolationBackend`, fail-open prod `Inspector` reads. |
| **D10** | Durable Performance & Benchmark Integrity | `E2` | **2** | **2** | **2** | `14.1k/s` single-job PG drain on `main`; lacks multi-step workflow, p50/p99 latency, RTO, & symmetric RPC competitor harness. |
| **D11** | Verification Depth: Static Proofs vs Runtime Chaos | `E3` / `E4` (narrow) | **4** | **4** | **4** | Unmatched compile-time proof kernel + 31 SQL cut tests; lacks mid-step worker-kill chaos suite. |
| **D12** | Agentic AI, Polyglot Reach & Commercial Posture | `E2` | **2** | **3** | **2** | `.NET 10/11` native + governed MCP/inference, offset by no per-tool `ctx.run`, Temporal's MAF `.NET` support, BSL NuGet clause, & `Bifrost` mark collision. |

---

## 5. Dimensional Analysis

### 5.1 D1 — Runtime Architecture, Convergence & Replay Model

**Bifrost evidence:**
- **Checkpoint/cursor transition without user-code replay (Runtime B, `E3`):** `DurableCoordinator` (`src/Bifrost.Durable/Workflow/DurableCoordinator.cs:154,262-291,318,408-440`) persists one `WorkflowResultDocument` per `Dispatch` visit and executes pure `Step`/`Branch`/`Loop` reducers inline in the transition transaction, plus durable terminal message emission (`DurableCoordinator.Terminal.cs`, `#362`). User handlers are never replayed from the top to reconstruct state, eliminating replay non-determinism traps (`WorkflowCoordinatorTests.EveryBoundaryRollsBackAndResumeStagesExactlyOneSuccessor`).
- **Fenced lease & revision admission (`E3`):** `PostgresAllocator` (`src/Bifrost.Durable/Allocation/PostgresAllocator.cs`, `PostgresAllocator.Outcomes.cs`) fences every grant and outcome by lease and revision (`PostgresAllocatorTests.ExpiredLeaseCannotWriteBeforeOrAfterReplacementAndOutcomeCanRollBack`, `AllocationRetentionAndFaultTests.InterruptionAfterEachAllocationWriteLeavesNoPartialState`).
- **Unconverged Runtime A (`E1`/`E2`):** `SagaWorkflow<TState>` / `StepPlan<TState>` still lowers to Wolverine `Saga` handlers whose retries (`WorkerHandlerEmitter.cs:600-621`) are in-process `RetryTimes`/`RetryWithCooldown` continuations that do not survive process death, with zero crash-recovery tests and no automatic Wolverine durable Postgres inbox setup in `ExtensionsEmitter`.

**Competitors:**
- **Restate:** Journals every step in its Bifrost log and replays handler code on failure, skipping completed journal entries; defaults to **pausing** invocations on retry exhaustion (https://docs.restate.dev/foundations/key-concepts, https://docs.restate.dev/develop/ts/durable-steps, https://docs.restate.dev/services/configuration).
- **DBOS:** Checkpoints step outputs in PostgreSQL and re-runs workflow functions while skipping completed steps, throwing `DBOSStepNondeterminismError` on replay divergence (https://docs.dbos.dev/architecture, https://docs.dbos.dev/python/tutorials/step-tutorial).
- **Temporal:** Replays event history with strict workflow determinism enforcement; Cloud caps single-run history at 51,200 events or 50 MB before requiring `Continue-As-New` (https://docs.temporal.io/workflow-definition, https://docs.temporal.io/cloud/limits).

**Assessment (`2` vs Restate/Temporal, `3` vs DBOS):** Runtime B avoids replay determinism bugs cleanly, but shipping two disconnected workflow runtimes and lacking intra-handler step journaling (`ctx.run`) keeps Bifrost below parity.

### 5.2 D2 — Transactional Enlistment & External Effect Safety

**Bifrost evidence:**
- **Two-transaction same-DB effect fencing & external `ReviewRequired` state machine (`E3`):** `WorkflowEffectJournal.ExecuteTransactionalAsync` (`src/Bifrost.Durable/Workflow/Effects/WorkflowEffectJournal.cs:147-192`) commits user SQL atomically with the **effect journal receipt** (`bifrost_effects`), fenced before and after via `SAVEPOINT effect_transactional`. The **job outcome** (`bifrost_allocation.outcome` + `WorkflowResultDocument`) commits afterward in a separate transaction (`DurableOutcomeWriter.cs:233-257`); a crash between the two commits prevents duplicate SQL execution via the journal row and routes reconciliation (`WorkflowEffectJournalTests.EffectJournalTransactionalEffectAndJournalRollBackTogether`). For external effects, at most one send authorization is granted per `(tenant, occurrence, itemKey)` unless a reconciler proves `ProvenNotApplied`; `Unknown` transitions to `ReviewRequired` for audited operator decision (`WorkflowEffectJournal.cs:229-304,387`).
- **Caller-owned transaction enlistment (`E0` on `main` → `E2` for jobs in `#382`):** On `main`, `WorkflowTransactions.ExecuteScopedAsync` always opens its own connection and transaction, so callers cannot atomically commit domain SQL and admit Bifrost work without an external outbox. `#382` (`WorkflowTransactions.CallerOwned.cs`) adds `IPostgresRemoteJobAdmission.SubmitAsync(NpgsqlTransaction, ...)` and `AddBifrostTypedJobAdmission` for caller-owned `ReadCommitted` transactions, while `DurableWorkflowClient.StartWorkflowAsync` and job completion still open separate transactions.

**Competitors:**
- **DBOS:** `@DBOS.transaction` executes application SQL and workflow step checkpointing inside one shared Postgres transaction (https://docs.dbos.dev/python/tutorials/transaction-tutorial). External `@DBOS.step` retries are at-least-once with no `ReviewRequired` operator state.
- **Restate & Temporal:** Run external state servers; neither can enlist step journaling in an application's own Postgres transaction, and neither models `Unknown` external side effects as a typed operator-review state (https://docs.restate.dev/develop/ts/durable-steps, https://docs.temporal.io/activity-definition).

**Assessment (`5` vs Restate/Temporal, `3 → 4` vs DBOS):** Bifrost is ahead of all three on ambiguous external side-effect safety, and `#382` closes half the same-DB transaction enlistment gap against DBOS.

### 5.3 D3 — Workflow Control-Flow, Waiting & Compensation

**Bifrost evidence:**
- **Absent graph primitives (verified through `#382`):** `NodeKind` (`src/Bifrost/Services/WorkflowDefinition.cs:43-71`) contains `Step, Dispatch, Branch, Fork, Join, Loop, Approval, Subworkflow, End`. There is **no workflow `Sleep`/Timer node**, **no external `Signal`/Awakeable/DurablePromise/Update node**, **no general inter-workflow messaging**, and **no event/stream subscription API**.
- **Step-level CPU-releasing yield (`E2`):** For supervised workers, `DurableWorkerHandlerBuilder.BindResumable` (`src/Bifrost.Durable/Workflow/Supervisor/DurableWorkerHandlers.cs:69-76`) and `AttemptSupervisor.CompleteAsync` (`AttemptSupervisor.cs:313-333`) allow a handler to return `DurableHandlerYield(RecheckAt, Reason)`, release its worker slot and lease, persist `external_recheck_at`, and re-enter on a fresh fenced claim with `PreviousYield` (`tests/installed-durable-worker/HandlerReentry.cs`).
- **Child workflows, fork/join, and approvals (`E3`):** Runtime B supports `Subworkflow` (`DurableCoordinator.Child.cs`), parallel `Fork`/`Join` (`DurableCoordinator.Fork.cs`), durable terminal message emission (`DurableCoordinator.Terminal.cs`), and `Approval` with outbox-scheduled timeout escalation (`DurableCoordinator.Approval.cs`).
- **Split compensation semantics (`E3` sync reducer in B / `E1` async saga in A):** Runtime A's `CompensationJournalEmitter.cs:97-266` derives async inverse saga compensation from action-calculus contracts with fork-quiescence guards and rollback deadlines. Runtime B's `DurableCoordinator.CancelAndCompensateAsync` (`DurableCoordinator.Compensation.cs:44-166`) rejects child workflows and fork arms (`line 97`), applies to one visit, and runs a **pure synchronous reducer**—it cannot dispatch async external compensating jobs.

**Competitors:**
- **Restate:** `ctx.sleep` (unbounded duration), awakeables, durable promises, multi-shot signals, one-way/delayed service calls; sagas written in user `try/catch` code (https://docs.restate.dev/develop/ts/durable-timers, https://docs.restate.dev/develop/ts/external-events, https://docs.restate.dev/guides/sagas).
- **DBOS:** `DBOS.sleep`, `send`/`recv`, `set_event`/`get_event`, `write_stream`/`read_stream`, parent-cancelled child workflows; manual saga steps (https://docs.dbos.dev/python/tutorials/workflow-communication).
- **Temporal:** Timers, Signals, Queries, synchronous validated Updates (`Update-With-Start`), Child Workflows, `Continue-As-New`, Nexus cross-namespace RPC; manual `Saga` helper patterns (https://docs.temporal.io/encyclopedia/workflow-message-passing, https://docs.temporal.io/nexus).

**Assessment (`2` across all three):** Missing workflow-level `Sleep` and `Signal`/Awakeable blocks standard durable-execution tutorials, and Bifrost's headline async saga compensation lives only on unhardened Runtime A.

### 5.4 D4 — Workload Pacing, Fair Queuing, Quotas & Cron

**Bifrost evidence:**
- **Multi-tenant capacity, fairness & priority (`E3`):** Pool and tenant concurrency/pending limits, per-fairness-key ordering (`PostgresAllocator.Fairness.cs`), virtual-time priority (interactive boost / batch penalty), tenant rotation credits, relaxed MultiQueue sharded stripes (`#366`–`#368`), and priority class watermarks (extended from `LocalPool` to PostgreSQL in `#382`, `PostgresAllocator.WorkflowPending.cs`).
- **Database-time token-bucket dependency quotas (`E4`):** Named dependency rate/concurrency quotas shared across jobs, pools, and tenants survive process restarts without refilling burst or leaking retained external-wait permits (`tests/installed-durable-worker/NamedDependencies.cs`).
- **Low-latency wakes (`E2` on `main`, `E1` Redis in `#379`):** `PostgresWakeNotifier` (`src/Bifrost.Durable/Allocation/PostgresWakeNotifier.cs`, `#368`) multiplexes coalesced `LISTEN/NOTIFY` on `bifrost_pool_wake` with polling fallback; `#379` adds optional `LevelUp.Bifrost.Durable.Redis` advisory Pub/Sub wakes (`InMemoryRedisBus` unit test).
- **PostgreSQL schedule journal (`E3`):** 5-field cron, jittered intervals, one-shot timers, versioned IANA calendars with DST gap/fold handling, and `Skip`/`Coalesce`/`Replay` missed-occurrence policies (`ScheduleJournalTests.SimultaneousDuplicateWakesAndAbortedCursorWriteEmitOneOccurrence`). Debounce is absent.

**Competitors:**
- **Restate:** VQueues two-level concurrency limits (default in 1.8); native rate limits and priorities remain planned roadmap items, and cron requires DIY loop-and-sleep Virtual Objects (https://docs.restate.dev/services/flow-control, https://docs.restate.dev/guides/rate-limiting, https://docs.restate.dev/guides/cron).
- **DBOS:** Worker and global concurrency, `limiter` rate limits, partitioned queues, priority, `deduplication_id`, **debounce**, delay, and cron with backfill (https://docs.dbos.dev/python/tutorials/queue-tutorial, https://docs.dbos.dev/python/tutorials/scheduled-workflows).
- **Temporal:** Schedules with overlap policies and backfill; priority keys (1–5) and weighted fairness keys (fairness operates per Worker Deployment Version backlog rather than across version boundaries) (https://docs.temporal.io/schedule, https://docs.temporal.io/develop/task-queue-priority-fairness).

**Assessment (`5` vs Restate, `4` vs DBOS and Temporal):** Workload pacing and dependency quota enforcement are Bifrost's most mature runtime differentiator.

### 5.5 D5 — Keyed Stateful Entities & Concurrency Semantics

**Bifrost evidence:** `FairnessKey` with `Concurrency = 1` serializes job execution per key (`LocalFairnessTests`, `WorkflowCoordinatorTests.Fairness`), while workflow scopes serialize writers via `FOR UPDATE` on the generation row where newer generations **supersede** older ones (`PostgresAllocator.cs:355`, `AllocationRetentionAndFaultTests.SupersedingSeesAnAdmissionCommittedWhileWaitingAndFreesItsCapacity`). There is no keyed K/V entity state API or queued actor mailbox.

**Competitors:** Restate Virtual Objects provide per-key durable K/V state, serialized exclusive write mailboxes, and concurrent shared read handlers (https://docs.restate.dev/foundations/services). Temporal models entities as long-lived Workflow IDs receiving queued Signals/Updates with `Continue-As-New`. DBOS has no keyed actor object.

**Assessment (`2` vs Restate, `4` vs DBOS, `3` vs Temporal).**

### 5.6 D6 — Invocation Lifecycle, Attach & Cancellation

**Bifrost evidence:**
- **Idempotent admission & conflict fencing (`E4`):** `DeliveryId = SHA256(tenant, kind, service, job, version, deliveryKey)` returns HTTP `202` on start and `200` on replay, rejects payload mismatches on key reuse, retains tombstones after receipt pruning so pruned operations never re-allocate (`PruningTerminalReceiptNeverAllocatesForTheSameOperationAgain`), and survives producer `Process.Kill` (`WorkflowCoordinatorTests.WolverineCli`).
- **Missing durable attach & in-process cooperative cancel:** `BifrostClient` (`src/Bifrost.Client/BifrostClient.Start.cs:20-41`) polls `GetStatusAsync`/`GetResultAsync` (`#379` streams NDJSON search pages, not invocation result waits). `RequestStopAsync` (`PostgresAllocator.WorkStop.cs:9-52`) cancels unleased work and marks leased work `ReviewRequired` without cancelling an in-process C# handler's `CancellationToken`; only supervised isolated workers receive out-of-process `SweepRetiredAsync` → `PUT /launches/{id}/retire` stop commands and start-blocking ledger tombstones (`TrustedWorkerRunner.cs:178-246`). Ingress is HTTP-only (no gRPC or Kafka).

**Competitors:** Restate provides `GET /restate/attach/{id}`, cancel, kill, pause/resume, and Kafka ingress (https://docs.restate.dev/services/invocation/managing-invocations). DBOS provides workflow handles (`get_result`), cancel, resume, and fork (https://docs.dbos.dev/python/tutorials/workflow-management). Temporal provides gRPC/HTTP clients, result awaiting, cooperative Activity heartbeat cancellation, force terminate, and `Update-With-Start` (https://docs.temporal.io/workflow-execution/workflowid-runid).

**Assessment (`3` vs Restate/DBOS, `2` vs Temporal).**

### 5.7 D7 — Versioning, Schema Evolution & API Stability

**Bifrost evidence:**
- **Pin-and-retain graph activations (`E2`):** Runs pin `(GraphDigest, ActivationId)` and resume on retained activations in `WorkflowActivationCatalog` (`WorkflowCoordinatorTests.TerminalEmission.FormatTwoCoordinatorDrainsAFormatOneApprovalOnItsPinnedActivation`, `#362`). `AllowLegacyDrain` is unread dead code, live code patching (`patched()`/`GetVersion`) is absent, and `WorkflowRunDocument` has no user-state schema version or upcaster.
- **Database store migrations (`E2`):** 6 EF Core stores (`allocator` with 21 migrations on `main`, `scheduler` 11, `effects` 4, `control` 2, `catalog` 1, `runner` 1) verify model snapshots, live-lease schema upgrades (`VirtualPrioritySchemaUpgradeTests`), zero-DDL runtime host startup (`DmlOnlySchemaHostTests`), and `#382`'s transactional `strategos_* → bifrost_*` v4.0.0 schema rename (`LegacySchemaRename.cs`, verified against a 1,173-line v4.0.0 dump).
- **Incomplete `PublicAPI` baselines:** `#377` split `PublicAPI.{Shipped,Unshipped}.txt` across `net10.0` and `net11.0` for **5 packages only** (`Bifrost`, `Ontology`, `Ontology.MCP`, `Ontology.MCP.Hosting`, `Identity.Abstractions`), leaving `Bifrost.Durable`, `AspNetCore`, `Client`, `Aspire`, `Quartz`, `Agents`, `Agents.Mcp`, `Schema`, and `Testing` unbaselined.

**Competitors:** Restate pins immutable service deployments and supports pause/resume migration when journals match (https://docs.restate.dev/services/versioning). DBOS supports `application_version` routing plus `DBOS.patch()`/`deprecate_patch()` (https://docs.dbos.dev/python/tutorials/upgrading-workflows). Temporal supports GA Worker Versioning (`Pinned` and `Auto-Upgrade` deployments), `patched()`, and `WorkflowReplayer` history tests in `.NET` (https://docs.temporal.io/worker-versioning).

**Assessment (`2` across all three):** Store schema migrations are top-tier, while user workflow code/state evolution and runtime package API baselining remain incomplete.

### 5.8 D8 — Operations, Fleet Recovery, Tracing & Operator UI

**Bifrost evidence:**
- **Fleet PITR & epoch fencing (`E4` — Ahead):** `eng/Bifrost.Recovery` and `tests/Bifrost.Recovery.Rehearsal` execute real PostgreSQL `initdb`, WAL archive hooks killed mid-transfer (`Program.cs:248`), PITR restore, standby loss, fenced `pg_promote`, and runtime callback epoch fencing (`RecoveryRuntimeTests.FencesStaleCallbacksAndAllowsOnlyReconciledScopes`).
- **HTTP management, rerun & `#382` additions (`E2`):** `/bifrost/v1` exposes status, attempt/outcome/launch/wait/audit histories, scope/pool/archive search (`#382` widens max window from 1 day to 31 days and `#379` adds NDJSON streaming), `#382` `AddBifrostDurableHealth()`, effect review decisions, and lineage-tracked rerun of effect-free or reviewed-external visits (`DurableCoordinator.WorkRerun.cs`). **Absent:** resuming failed runs after retry exhaustion and restart/fork-from-step.
- **Observability (`E2` metrics; partial `E1` spans in `#382`):** `main` exports OTel meters (`Bifrost.Dispatch.PostgreSql`, `Bifrost.Durable`, `Bifrost.Execution`, `Bifrost.Scheduling`, `Bifrost.Steps`) but has **zero `ActivitySource` spans on Runtime B** (`Bifrost.Steps` instruments Runtime A only, and `BifrostAspireExtensions` on `main` lists mismatched meter/source names). `#382` fixes `BifrostAspireExtensions` (`TelemetryNameTests`) and adds `"Bifrost.Durable"` spans for `DurableDispatcher.AdmitAsync` and `AttemptSupervisor`, **leaving `DurableCoordinator`, `WorkflowEffectJournal`, HTTP endpoints/client, and Wolverine envelope `traceparent` propagation uninstrumented**.
- **In-memory-only Operator UI (`E1`):** `enterprise/Bifrost.Inspector` (`#374`) serves DAG SVGs, pool occupancy matrices, approval decision actions, and SSE updates at `/bifrost`, **but does not reference `Bifrost.Durable`**. Its only provider (`InMemoryInspectorStateProvider`) wraps `LocalDispatcher` (max 256 items in RAM via manual host callbacks), offering zero PostgreSQL visibility and zero UI for durable search, stop, effect review, or rerun.

**Competitors:** Restate ships a bundled UI, SQL introspection (`sys_invocation`, `sys_journal`), OTLP spans, and restart-as-new from any journal index (https://docs.restate.dev/services/introspection). DBOS provides CLI management, OTel spans, and Conductor HA/fork-from-step console (https://docs.dbos.dev/architecture). Temporal ships Web UI, batch CLI visibility operations, reset-by-event, and `Temporalio.Extensions.OpenTelemetry` end-to-end traces (https://docs.temporal.io/web-ui, https://docs.temporal.io/develop/dotnet/observability).

**Assessment (`2 → 3` vs Restate/DBOS, `2` vs Temporal):** Database PITR rehearsal and effect review lead the field, while the unbacked `Inspector` UI, partial tracing, and missing fork/resume hold back day-2 operations.

### 5.9 D9 — Security, Multi-Tenancy & Execution Sandboxing

**Bifrost evidence:**
- **Fail-closed HTTP & runner control planes (`E2`):** `MapBifrostJobHttp` (`src/Bifrost.AspNetCore/JobHttpEndpoints.cs`) mandates `.RequireAuthorization()`, single-identity + single-`bifrost:tenant` claims (`JobHttpAuthorization.cs:15-40`), anti-enumeration `404`/`403` responses, `Cache-Control: no-store`, zeroed `ArrayPool` buffers (`clearArray: true`), parameterized `tenant = $1` SQL, hashed lease UUIDs in history (`sha256(uuid_send(...))`), and outbound `Receipt.TenantId == principal.TenantId` checks. `MapBifrostTrustedWorkerRunner` requires a non-empty `authorizationPolicy`, 1 MiB body limit, distinct workload/runner Postgres `system_identifier`s, `@sha256:` pinned container digests, and zero DB credentials in `IsolatedWorkerRequest`.
- **MCP & Agent cryptographic protections (`E1`/`E2`):** `AddScopedOntologyTools` encrypts pagination cursors with **AES-256-GCM** bound to `(catalog, graphVersion, grant, tenantId, principalId, authorities, queryShape)` (`ScopedQueryCursor.cs:42-75`) and restricts filters via a closed recursive-descent parser (`ScopedOntologyFilter.cs`). `AgentToolSession` checks live grants before JSON deserialization without logging model arguments (`AgentTools.cs:60,146-169`). `McpToolSource.ForScopedPeer` pins server identity and `DeepEquals`-verifies input/output JSON schemas on **every tool call** (`McpToolSource.cs:377-384`), defeating mid-session MCP tool-definition rug-pulls. `#382`'s `DurableTracing` excludes tenant, scope, and payloads from span attributes.
- **Concrete security & isolation gaps:**
  1. **`MapBifrostInspector` fail-open production read/probe routes:** In `enterprise/Bifrost.Inspector/BifrostInspectorExtensions.cs:76-100,275-330`, setting `AllowProductionHosting = true` outside `Development` without setting `AuthorizationPolicy` (default `null`) exposes `GET /api/overview`, `/api/workflows`, `/api/workflows/{name}/{version}/runs`, `/api/pools`, `/api/approvals` (all tenants), `/api/events` (SSE), and `POST /api/commands/burst-probe` **unauthenticated** (only `POST /api/approvals/{id}/decide` checks `IsAuthenticated`).
  2. **Plaintext payloads at rest:** All job payloads, `WorkflowRunDocument` state, `WorkflowResultDocument` outputs, and Runtime A exception traces are stored unencrypted in PostgreSQL (`#378`'s `VersionedBlobCodec` compresses with Brotli/Zstd; it provides no encryption). Secret scrubbing covers only URI `user:pass@` user-info (`UriRedaction.cs:12-16`).
  3. **No PostgreSQL Row-Level Security (RLS)** on multi-tenant runtime tables, and `IBifrostInspectorStateProvider` has no tenant parameter.
  4. **No production `IWorkerIsolationBackend`** (test fakes only; `#379`'s `SuspendedProcessLauncher` is `.NET 11` pre-exec OS process suspension for local handle attachment, not a container/microVM sandbox), plus footgun unscoped helpers (`AddOntologyTools` and cleartext-capable `McpToolSource.ForHttpEndpoint`).

**Competitors:** Temporal provides Namespace isolation, mTLS/RBAC, and zero-knowledge client-side **Data Converter** payload encryption with **Codec Server** UI decryption (https://docs.temporal.io/dataconverter). Restate provides Ed25519 request-identity signing (`restate-signature`), separated ingress/admin/fabric ports, and client-side journal encryption (https://docs.restate.dev/services/security). DBOS provides `@DBOS.required_roles` RBAC and outbound-only `wss://` Conductor links without payload-level DB encryption (https://docs.dbos.dev/python/tutorials/authentication-authorization).

**Assessment (`3` vs Restate, `4` vs DBOS, `2` vs Temporal):** Bifrost's MCP/HTTP authorization engineering is unusually rigorous, but `MapBifrostInspector`'s fail-open option and missing Temporal-style payload encryption at rest must be closed for regulated workloads.

### 5.10 D10 — Durable Performance & Benchmark Integrity

**Bifrost evidence on `main` (`E2`):**
- `#366`–`#368` and `#375` landed 128-job single-CTE batch handoff (`handoff_relaxed_shard_batch`), `pool_shard` striping, UUIDv7 right-edge indexing, `docs/research/2026-12-06-postgres-14k-dispatch-replay.md`, and `verification/benchmarks/postgres-dispatch/compare.py`. On single-node `--cpus=2 --memory=4g` PostgreSQL 16.16 (`fsync=on`, `synchronous_commit=on`, `full_page_writes=on`), Bifrost drains 20,000 pre-seeded jobs at **`14,086.5 jobs/s` (`Relaxed`)**, **`13,038.2/s` (`KeyedRelaxed`)**, and **`9,113.2/s` (`Exact`)** vs Restate 1.8.1 `6,693.4/s` (`default`) / `2,452.7/s` (`keyed-rules`), while Restate leads at `2,048` jobs (`13,415.6/s`), at `64` keyed jobs (`6,208.1/s`), and on WAL amplification (`0.79 KB/job` vs `5.68 KB/job`).
- **Methodological caveats blocking apples-to-apples workflow claims:**
  1. **In-process SQL preload vs HTTP/2 RPC:** `BifrostBench/Program.cs:100-109` invokes `PostgresWorkDispatcher` directly in-process over pre-seeded SQL rows (`PrefetchPerWorker = 31`, `CompletionBatchSize = 128`, `0.0168` commits/job), bypassing HTTP ingress, Wolverine, Marten, and `DurableCoordinator`. `RestateBenchRunner.cs:74-106` dispatches every job over loopback HTTP/2 to an ASP.NET Core Kestrel worker (and includes a `live-send` arm at `3,358.9/s` that `BifrostBench` lacks).
  2. **Unofficial Restate SDK:** `ExternalSchedulersBench.csproj:22` drives Restate via community `Restate.Sdk 0.5.0` rather than an official Restate SDK. (Note: container replication factor *is* matched at 1 node inside `compare.py`; the 3-way replication difference applies only when comparing against Restate's 3-AZ blog benchmarks.)
  3. **Missing workflow, p50/p99, and RTO figures:** `src/Bifrost.Benchmarks` and the `"Simple 3-step (547 ns)"` / `"Concurrent 100 (17.4K/sec)"` rows in `PERFORMANCE.md:15,81-85` remain 100% in-memory. Durable multi-step workflow throughput, durable per-step p50/p99 latency, and timed crash-recovery RTO are unmeasured.

**Competitors:** Restate reports 3-AZ replicated step overhead of p50 `2.5 ms` / p99 `9 ms` at >10k actions/s and 1–9 step cluster throughput/p99 tables (https://www.restate.dev/blog/durable_coroutines, https://restate.dev/blog/announcing-restate-1.2). DBOS reports ~40 ms 5-step latency and ~20k no-op workflows/s per Postgres shard (1M/s across 50 PgDog shards, no p99 reported) (https://www.dbos.dev/blog/one-million-workflows). Temporal Cloud publishes regional 200 ms p99 SLOs and measured Aug 2026 p99 latencies (`StartWorkflowExecution` 78 ms, `StartActivity` 45 ms) (https://docs.temporal.io/cloud/slo).

**Assessment (`2` across all three):** Moving from zero durable numbers to a reproducible `fsync=on` Postgres harness is a major step forward, but symmetric transport multi-step workflow and p50/p99 benchmarks are still needed.

### 5.11 D11 — Verification Depth: Static Proofs vs Runtime Chaos

**Bifrost evidence:**
- **Compile-time verification (`E1` — Ahead of all three):** 136+ static/preflight diagnostics (`46 AGWF` single-sourced in `AgwfCatalog.tsp`, `30 BF` service-graph and host-preflight codes, `50` Roslyn-emitted `AONT` analyzer diagnostics out of 59 `AONT` IDs, `8 AGAG`, and `2 AGSR`), plus a CDCL/finite-domain action-calculus refinement and inverse proof solver (`FiniteDomainSolver.cs`, `ActionContractProof.cs`, ~200 generator proof tests). Note: `.exarchos/invariants.md` intentionally sets `mode: audit` so mechanical checks execute as fail-loud C# tests in `DeterministicChecksTests.cs` rather than silent YAML grep trees—though `U-1` itself is currently stale against `Bifrost.Durable`.
- **Runtime fault evidence (`E3` pervasive, `E4` narrow):** 31 `FaultObserver.Cut` call sites abort real PostgreSQL transactions after every named write (`InterruptionAfterEachAllocationWriteLeavesNoPartialState`), seeded concurrency histories and a 6-mutant mutation proof (`eng/Bifrost.QueueMutationProof`) verify `ConcurrentPriorityQueue` (now wired on `main` into both `LocalPool.ConcurrentDequeue.cs` and `PostgresWorkDispatcher.cs`), and 5 real process/container kill tests exercise crash boundaries: `WolverineCli` producer `Process.Kill`, `samples/Bifrost.ManagedWork` replay exit, `Bifrost.Recovery.Rehearsal` WAL-hook kill, `#362` `TerminalEmission` resume-checkpoint `Process.Kill`, and `#368` `PostgresAllocatorTests.CrashRecovery` Postgres container `SIGKILL` during an open grant.
- **Chaos gaps:** Zero tests kill a worker, supervisor, or coordinator process mid-step during active handler execution; lease expiry is SQL-forced (`ExpireLeaseAsync`); and Runtime A has zero fault-injection tests.

**Competitors:** None of the three competitors performs compile-time workflow-graph or action-calculus contract verification. At runtime, Restate runs an internal nightly Jepsen suite as a release gate (https://github.com/restatedev/jepsen), DBOS runs multi-worker random-kill and DB-disconnect chaos suites (https://www.dbos.dev/blog/how-to-test-durable-execution), and Temporal runs multi-node functional fault-injection clusters (https://github.com/temporalio/temporal/blob/main/docs/development/testing.md).

**Assessment (`4` across all three):** Unrivaled compile-time and per-SQL-statement rollback proofs balance against narrower whole-process chaos coverage.

### 5.12 D12 — Agentic AI, Polyglot Reach & Commercial/License Posture

**Bifrost evidence:**
- **Governed inference & MCP (`E2`), without per-turn `ctx.run` journaling:** `AgentWorker` and `DurableInferenceCompletion` fence final LLM completions with actor, model, and evidence digests (`InferenceCompletionFencesActorAndPinsAndCommitsFinalWithItsEvidence`), Thompson-sampling model routing, `Bifrost.Agents.Mcp` scoped MCP client, and `Bifrost.Ontology.MCP` (`2026-07-28` MCP spec, `ModelContextProtocol` 2.2.0). However, `AgentTools.cs` does not journal individual model turns or tool calls, so a retry re-executes every turn and tool invocation, and Microsoft Agent Framework (`#380`) remains hand-written sample glue (`samples/Bifrost.AgentFramework`).
- **`.NET 10` / `.NET 11`-only execution (`E2`):** `#377` multi-targets `net10.0` and `net11.0` (`runtime-async=on`). `@lvlup-sw/bifrost-contracts` (`0.2.0`) provides conformance-tested TypeSpec/JSON Schema/Zod wire types, but zero non-`.NET` workers or client SDKs exist.
- **Licensing, trademarks & `comparison.md` drift on `main` (`#374`, `#375`):**
  - **3-ring licensing:** Core runtime packages (`LevelUp.Bifrost`, `Durable`, `Agents`, `AspNetCore`, `Ontology*`, `Quartz`, `Schema*`, `Testing`) use **BSL 1.1** (`4`-year change to Apache-2.0) whose Additional Use Grant (`LICENSE.md:19`) forbids distributing the work to third parties *"as a standalone library, SDK, NuGet/package distribution, developer framework"*; `Contracts`, `Client`, and `Aspire` use **Apache-2.0**; `LevelUp.Bifrost.Inspector` uses proprietary **`LICENSE-ENTERPRISE.md`** (paid subscription required outside `Development`/CI/sandbox).
  - **Trademark collision:** `TRADEMARKS.md` claims `Bifrost` in durable execution and AI agent software, colliding with Restate's `restate-bifrost` durable log (https://docs.restate.dev/references/architecture, https://github.com/restatedev/restate/tree/main/crates/bifrost) and Maxim AI's Apache-2.0 `bifrost` LLM/MCP gateway (https://github.com/maximhq/bifrost).
  - **`learn/comparison.md` inaccuracies on `main`:** Credits Restate with `:white_check_mark: SDK (0.5)` and `Apache-2.0 (Restate.Sdk)` under `.NET 10 native` as if official; omits Temporal's official Microsoft Agent Framework (`.NET` and Python) integration while framing MAF as Azure-only; omits `LICENSE-ENTERPRISE.md` on `Inspector`; still labels durability `"Event-sourced sagas + set-based SQL leases"`; and cites single-job SQL preload drain (`14,086.5/s`) in the workflow comparison table without disclosing scope or transport differences.

**Competitors:** Temporal (MIT SDKs & Server) has `.NET 1.22.0`, 8 official language SDKs, and official Microsoft Agent Framework integration (https://docs.temporal.io/integrations). Restate (BSL 1.1) has 6+ official non-`.NET` SDKs and `@restatedev/harness` (TypeScript durable agent loop + MCP, https://docs.restate.dev/harness/index). DBOS (MIT `Transact`, paid Conductor) has Python/TS/Go/Java SDKs, agent integrations, and no official `.NET` SDK (https://docs.dbos.dev/).

**Assessment (`2` vs Restate/Temporal, `3` vs DBOS).**

---

## 6. In-Flight RC Stack (`#378` → `#379` → `#382`)

| PR | Branch (`HEAD`) | Verified Contents | Dimensional Delta When Merged |
|---|---|---|---|
| **#378** | `pr351/14-perf-caching-embeddings-compression-and-wakes` (`47d2f4a6`) | Bounded `BitFaster.Caching` caches replacing unbounded dictionaries; opt-in `LevelUp.Bifrost.Caching.Fusion` (L1 memory + optional Redis L2); FP16 SIMD cosine embedding cache; Brotli/Zstd `VersionedBlobCodec` (compression only, not encryption). | Lowers memory/embedding overhead; adds optional Redis cache dependency; **no tier score changes**. |
| **#379** (+**#383**) | `pr351/15-perf-wire-ndjson-durable-and-redis-wake` (`f619c108`) | `LevelUp.Bifrost.Durable.Redis` advisory Pub/Sub wake backplane (PostgreSQL stays source of truth; tested on `InMemoryRedisBus`, `E1`); NDJSON paginated work/pool/archive search streaming; zero-DOM `Utf8JsonReader` wire validators; `.NET 11` pre-exec `SuspendedProcessLauncher`; `#383` hang-guard bounds on timing-sensitive Durable/Quartz tests. | Improves large-cluster wake fan-out (D4) and search pagination UX (D6/D8); **no tier score changes**. |
| **#382** | `claude/project-thread-2ojqgz` (`01876d2f`) | Transactionally renames v4.0.0 `strategos_*` Postgres schemas/routines to `bifrost_*` (`E2`); caller-owned `NpgsqlTransaction` job admission (`IPostgresRemoteJobAdmission.SubmitAsync`, `E2`); `"Bifrost.Durable"` `ActivitySource` on `DurableDispatcher.AdmitAsync` and `AttemptSupervisor` + exact Aspire telemetry lists (`TelemetryNameTests`); `AddBifrostDurableHealth()`; Postgres priority `ClassWatermarks`; 31-day search window; supervisor `ExternalReference` + per-job launcher routing. | **D2 (vs DBOS): `3 → 4`** (caller-owned tx job admission). **D8 (vs Restate/DBOS): `2 → 3`** (durable health, 31d search, v4 DB rename, partial durable spans). |

---

## 7. Ranked Gap List & Pre-RC / Post-RC Priorities

Impact: **Blocker** = security/integrity/contract defect before RC/GA; **H** = blocks head-to-head competitor evaluations; **M** = visible operational or enterprise gap. Effort: **XS** < 2 days, **S** < 1 week, **M** 1–3 weeks, **L** 3–6 weeks.

| Rank | Gap / Remediation | Dim. | Impact | Effort | Why This Rank |
|:---:|---|---|:---:|:---:|---|
| **1** | **Fail-close `MapBifrostInspector` outside `Development`:** Require authorization on all `/api/*`, SSE, and `/api/commands/burst-probe` routes when `AllowProductionHosting = true` unless explicitly overridden. | D9 | **Blocker** | XS | Closes unauthenticated cross-tenant approval/run inspection and burst-probe execution in production hosts. |
| **2** | **Eliminate Runtime A (`SagaEmitter` / `SagaWorkflow`) cleanly and converge on `DurableCoordinator`:** Make `DurableCoordinator` + `LocalDispatcher` the single canonical runtime, port ontology action-calculus binding proofs (`WorkflowBindingProofAnalyzer`) and multi-visit async compensation onto `CompiledService`, delete dead `AllowLegacyDrain` / `IStepExecutionLedger` / `Bifrost.Identity.Abstractions` ghosts, and update `U-1`. | D1, D3, D11 | **H** | L | Ends the two-runtime split, removes untested Wolverine in-proc retry paths, and aligns code, docs, and invariants onto one proven engine. |
| **3** | **Add `PublicAPI` baselines across all shipped runtime packages** (`Durable`, `AspNetCore`, `Client`, `Aspire`, `Agents`, `Agents.Mcp`, `Quartz`, `Schema`, `Testing`, `Caching.Fusion`, `Durable.Redis`) and **fix remaining `comparison.md` / `platform-architecture.md` drifts**. | D7, D10, D12 | **Blocker** | S | Locks RC binary/source compatibility and removes easily debunked competitor claims before external review. |
| **4** | **Durable `Sleep` (Timer) and typed `Signal` / `DurablePromise` workflow nodes (`#316`)** with `FaultObserver.Cut` proofs at every transaction boundary. | D3 | **H** | M | Every Restate, DBOS, and Temporal evaluation starts with timers and external signals; approval parking and scheduled wakes already provide the substrate. |
| **5** | **Wire `Bifrost.Inspector` to PostgreSQL (`DurableInspectorStateProvider`) + complete end-to-end durable OTel tracing** (`DurableCoordinator`, `WorkflowEffectJournal`, HTTP, and Wolverine `traceparent` propagation) + **extend caller-owned `NpgsqlTransaction` enlistment to `StartWorkflowAsync`**. | D2, D8 | **H** | M | Turns `Inspector` into a real durable operations UI, finishes `#382`'s partial tracing, and completes atomic workflow start enlistment. |
| **6** | **Per-call `ctx.run` effect/turn journaling inside handlers + first-class Microsoft Agent Framework adapter (`#380`).** | D2, D12 | **H** | M–L | Prevents re-running costly LLM turns and tool calls on retry and directly answers Temporal's `.NET` MAF integration. |
| **7** | **Symmetric multi-step durable workflow benchmark suite (HTTP ingress, live admission, p50/p99 latency, crash RTO)** against Temporal `.NET 1.22.0` and official Restate/DBOS SDKs. | D10 | **H** | M | Replaces asymmetric in-process SQL batch-drain numbers with defensible end-to-end `.NET` workflow metrics. |
| **8** | **Clarify BSL 1.1 NuGet redistribution clause (`LICENSE.md:19`) & complete `Bifrost` trademark clearance** against `restate-bifrost` and Maxim AI `bifrost`. | D12 | **Blocker (GA)** | S–M | Unblocks enterprise procurement and downstream NuGet consumption (`basileus`, `exarchos`, `valkyrie`, `dynatoi`). |
| **9** | **Pluggable client-side payload encryption/redaction codec (`IBifrostPayloadProtector`) & optional PostgreSQL RLS policies.** | D9 | **M** | M | Matches Temporal `DataConverter` zero-knowledge storage for HIPAA/PCI/regulated agent state. |
| **10** | **Durable `Attach` (SSE/long-poll), cooperative in-process handler cancellation, failed-workflow resume/restart-from-node, and state schema upcasters.** | D6, D7, D8 | **M** | M–L | Completes request/response ergonomics, day-2 failure recovery, and long-lived run state evolution. |
| **11** | **Mid-step OS process-kill chaos suite & a reference container/Kubernetes `IWorkerIsolationBackend`.** | D9, D11 | **M** | M–L | Elevates `E3` SQL cut proofs to full distributed `E4` chaos assurance and makes zero-trust worker isolation turnkey. |
