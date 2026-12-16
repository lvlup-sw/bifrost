# Expand WorkflowKernel eligibility: bounded zero-backoff retry, non-terminal failure edges, and the Stage 2 durability boundary

Date: 2026-12-15. Status: approved. Base: `14256c79` (`main`).
Sources: [#575](https://github.com/lvlup-sw/bifrost/issues/575),
[#574](https://github.com/lvlup-sw/bifrost/pull/574) (imperative workflow lowering and `Step`/`Branch` kernel eligibility),
[#533](https://github.com/lvlup-sw/bifrost/issues/533) ([embedded workflows on the shared kernel](2026-12-11-embedded-workflows-on-the-shared-kernel.md)),
[retry releases tenant place](2026-12-10-retry-releases-tenant-place.md), and
[post-T2 performance tuning](2026-12-14-post-t2-performance-tuning.md).

## Design & Rationale

### Problem Statement

On `main` (`14256c79`), `DurableWorkflowOptions.UseWorkflowKernel` defaults to `true`, and `EmbeddedWorkflowKernelService.ComputeGraphEligibility` admits workflow graphs composed of non-emitting `End`, non-compensable `Step`, `Branch`, `Loop`, and single-attempt `Dispatch` (`Retry.MaxAttempts <= 1`, non-success edges targeting non-emitting `End` only). In paired PostgreSQL 16 benchmarks on `Step -> Dispatch -> Branch -> Step -> Dispatch -> Finish` (512 runs x 4 ABBA cells, 16 producers, 128 slots), `WorkflowKernel` runs at `1,827.1` mean / `2,037.4` peak runs/s (`0` Marten documents) versus `1,056.9` mean / `1,077.1` peak runs/s on the Marten fallback (`1.73x-1.93x` speedup).

Adding a single `Retry.UpTo(3)` (`RetryPolicy(3, TimeSpan.Zero)`) or an `OnFailure` recovery step (`try/catch` in `#574` imperative workflows) to one `Dispatch` node drops the entire workflow off `WorkflowKernel` onto Marten + `AttemptSupervisor`. Beyond `ComputeGraphEligibility`, four runtime couplings cause or constrain this gap:

1. **Pool-wide supervision coupling (`DurableDispatchRoutes.HasAuthoredRetry`)**: Any `node.Retry is { MaxAttempts: > 1 }` marks its job's entire physical pool as `PoolRequiresSupervision = true`, excluding that pool from `DirectPoolsFor(...)` (`EmbeddedWorkflowKernelService` never registers the pool) and waking `SupervisorPollingService`. Deleting `HasAuthoredRetry` naively would route caller-transaction Marten fallback visits on that pool into `DirectStepExecutionService`, which currently commits the first failure without retrying, whereas keeping `SupervisorPollingService` active on direct pools adds idle poll statements that threaten `G-WFE-STMT <= 0.20` statements/run.
2. **Final-failure and effect-plan parity (`InProcessStepExecutor` vs. `AttemptSupervisor`)**: `InProcessStepExecutor` currently maps every thrown exception to `error.GetType().Name` without honoring `NonRetryableJobException`, and `EmbeddedWorkflowKernelService` / `DirectStepExecutionService` do not yet mirror `JournalWorkerEffectReconciler`'s `ReviewRequired` quarantine when a host's `IWorkerEffectPlan` declares non-empty or unknown external effects on a failed step.
3. **Slot-holding vs. slot-releasing retry delays**: `WorkflowKernel.TryRotateKernelLeaseForRetryAsync` (`RotateKernelLeaseForRetrySql`) already exists for zero-delay lease rotation (`attempt = attempt + 1`, preserving `current_effect_scope`), whereas `TryYieldKernelLeaseAsync` (`YieldKernelLeaseSql`) retains the `workflow_slot` row and `pool_tenant_active` count and therefore cannot be used for `Delay > TimeSpan.Zero` without violating the `PerTenant` retry-place release contract (`2026-12-10-retry-releases-tenant-place.md`).
4. **Stage 2 boundary (`Sleep`, `Signal`, `Approval`)**: Issue #575 asks for a formal architectural decision on whether durable timers, signals, and approvals belong in `bifrost_server`, behind a phase-level promotion handoff, or on Marten + Wolverine.

### Applicable Invariants and Precedents

- **U-1 (`workflow-durability`)**: `WorkflowKernel` remains a storage representation entered exclusively through `DurableCoordinator` and compiled `WorkflowTransitionTable` / `ContinuationPlanner` rules. Transitions requiring caller-owned `NpgsqlTransaction` atomicity or Wolverine outbox atomicity (such as terminal `Emit`) stay on Marten + Wolverine. `src/Bifrost` takes zero storage dependencies.
- **U-4, U-5, U-6, U-7**: No public DSL vocabulary (`Node`, `Edge`, `Graph`) or `AGWF*` diagnostic ID changes; new internal helpers are `sealed`; workflow state transitions remain immutable snapshots.
- **U-9 (`idiomatic-public-api`) & schema immutability**: `PublicAPI.*.txt` and `src/Bifrost.Platform.Contracts/` remain untouched (`StepExecutionOutcome.IsFinalFailure` is `internal`), keeping Stage 1A a non-priority PR with zero schema migrations (`StoreDefinition` digests `0001..0002` for `workflow` and `0002..0044` for `allocator` stay unchanged in Stage 1A).
- **Settled precedents**:
  - `2026-12-10-retry-releases-tenant-place.md` (`allocator` migration `0029`): A scheduled retry with a future wake time must release its `PerTenant` and fairness-key running place and re-check capacity when due; `NonRetryableJobException` ends a step immediately with its bounded message and no retry after effect reconciliation.
  - `2026-12-11-embedded-workflows-on-the-shared-kernel.md` & `2026-12-14-post-t2-performance-tuning.md` (`DR-4`): Kernel and document representations must produce identical terminal state, step/effect history, cancellation, and `IWorkflowRunClient` observations, including mixed services where non-qualifying runs fall back to Marten documents.

### Chosen Approach

Deliver #575 in two clean execution tiers plus a settled Stage 2 architectural boundary:

1. **Stage 1A (This Plan — Zero Schema Migration, Standard PR)**:
   - Admit `NodeKind.Dispatch` with zero-backoff bounded retry (`RetryPolicy(N, TimeSpan.Zero)`, `1 < N <= 32`) on `WorkflowKernel` (`DR-1`). *(Note: `NodeKind.Step` is a pure synchronous reducer in `DurableCoordinator.ResolveCursor` and cannot carry a `RetryPolicy`, so its `node.Retry` check is vacuous.)*
   - Execute zero-backoff retries in-place in both `EmbeddedWorkflowKernelService` (via `TryRotateKernelLeaseForRetryAsync`) and `DirectStepExecutionService` (for caller-transaction or mixed-graph Marten fallback visits on the same pool), narrowing `DurableDispatchRoutes.HasAuthoredRetry` to `Delay > TimeSpan.Zero` (or custom non-journal `IWorkerEffectReconciler`) so `SupervisorPollingService` stays dormant on direct pools (`G-WFE-STMT` preserved).
   - Enforce full `AttemptSupervisor` parity on failures: `NonRetryableJobException` aborts retries with `SupervisorStore.BoundFinalReason`, non-empty/unknown `IWorkerEffectPlan` projections quarantine failed steps to `ReviewRequired`, `EffectId` (`current_effect_scope`) and `PostgresAttemptStepMemoizer` sub-step memos persist across attempts, and crash-recovery lease takeovers enforce the `MaxAttempts` ceiling (`DR-1`).
   - Admit non-terminal `EdgeKind.Failure` continuations on `NodeKind.Dispatch` (`OnFailure` / `#574` imperative `try/catch` routing to `Step`, `Branch`, `Loop`, or fallback `Dispatch`) through `EnqueueFusedStepHandoffAsync` (`DR-2`).
   - Prove equivalence with differential parity tests and a paired PostgreSQL 16 ABBA benchmark report (`DR-3`), and record the Stage 1B and Stage 2 architectural boundary (`DR-4`).
2. **Stage 1B (Follow-Up PR — Append-Only `workflow` Migration `0003`)**:
   - Support `RetryPolicy(N, Delay > TimeSpan.Zero)` by releasing `workflow_slot` and `pool_tenant_active` into `workflow_queue` (`not_before timestamptz`, `park_retry_lease_v1`, `claim_queued_leases_v2`) so timed retries never hold a tenant place during backoff.
3. **Stage 2 Boundary Decision (`DR-4`)**:
   - **`NodeKind.Sleep`**: Eligible for compact in-kernel execution atop Stage 1B's slot-releasing `workflow_queue.not_before` mechanism (zero new tables, zero external ingress races).
   - **`NodeKind.Signal`**: Remains statically on Marten + Wolverine because early signals can arrive before the run reaches `NodeKind.Signal`, requiring `WorkflowSignalMailboxDocument` FIFO buffering, schema validation, payload-conflict checks, and shipped `WorkflowSignalCursorDocument` receipts.
   - **`NodeKind.Approval` (and cold-branch `Fork`/`Subworkflow`/conditional `Emit`)**: Never duplicated in `bifrost_server` tables; stays on Marten + Wolverine today, with lazy one-way Kernel-to-Marten promotion inside `WorkflowTransactions` reserved if production workloads exhibit hot kernel prefixes gated by rare (<5%) cold approval/emit branches.

### DR-1: Zero-backoff bounded Retry on WorkflowKernel and DirectStepExecutionService

Source: [#575](https://github.com/lvlup-sw/bifrost/issues/575) Stage 1 & Acceptance Criteria 1-2; [retry releases tenant place](2026-12-10-retry-releases-tenant-place.md) DR-3.

Admit `NodeKind.Dispatch` with `RetryPolicy(MaxAttempts > 1, Delay == TimeSpan.Zero)` onto `EmbeddedWorkflowKernelService` while preserving `DirectPoolsFor` compatibility and `G-WFE-STMT` (`<= 0.20` statements/run):

- **Final-failure propagation**: Add `internal bool IsFinalFailure { get; init; }` to `StepExecutionOutcome` (`src/Bifrost.Durable/Workflow/IStepExecutor.cs`, zero `PublicAPI.*.txt` delta). Update `InProcessStepExecutor.ExecuteAsync` to catch `NonRetryableJobException`, record final-failure telemetry matching `InProcessWorkerLauncher`, and return `AllocationOutcome(AllocationOutcomeKind.Failed, SupervisorStore.BoundFinalReason(final.Message))` with `IsFinalFailure = true`.
- **Effect-plan reconciliation parity**: If a host registers a custom `IWorkerEffectReconciler` other than `JournalWorkerEffectReconciler`, routes with `MaxAttempts > 1` stay supervised (`RequiresSupervision = true`). When `IWorkerEffectPlan` is registered alongside `JournalWorkerEffectReconciler`, evaluate `plan.Describe(workerRequest)` locally on step failure: `null` or `Count > 0` transitions the visit to `AllocationOutcomeKind.ReviewRequired` (`"Isolated worker effect requires reconciliation."`) with no retry; only `Count == 0` (or hosts without `IWorkerEffectPlan`) may retry or settle `Failed`.
- **In-place kernel retry rotation**: In `EmbeddedWorkflowKernelService.RunKernelGrantAsync`, when `stepOutcome.Outcome.Kind == AllocationOutcomeKind.Failed`, effect-plan verification allows retry, `!stepOutcome.IsFinalFailure`, `payload.Attempt < maxAttempts`, and `clock.GetUtcNow() < payload.Intent.AdmissionDeadline`, call `poolKernel.TryRotateKernelLeaseForRetryAsync`. On rotation, update `currentLease`, `trackedLease.LeaseId`, and `payload = payload with { Attempt = payload.Attempt + 1 }` while keeping `WorkId`, `InvocationId`, and `EffectId` (`current_effect_scope`, preserving `PostgresAttemptStepMemoizer` replay), and re-execute immediately. A `null` rotation exits via `HandleFencedKernelTransitionAsync`.
- **Crash-recovery attempt cap**: `claim_expired_leases_v1` increments `wr.attempt` on lease takeover (`TryReconstructRecoveredStepPayload` hydrates `Attempt = step.Attempt + 1`). When `maxAttempts > 1` and `payload.Attempt > maxAttempts` (crash during final attempt `maxAttempts`), settle immediately via `PlanEmbeddedKernelContinuation` as `Failed` (or `ReviewRequired` if `IWorkerEffectPlan` is non-empty/unknown). Keep `maxAttempts == 1` expired-lease replay unchanged.
- **Direct fallback parity**: Narrow `DurableDispatchRoutes.HasAuthoredRetry` to `node.Retry is { MaxAttempts: > 1, Delay.Ticks: > 0 }` (or custom non-journal `IWorkerEffectReconciler`), and run the same zero-delay retry loop in `DirectStepExecutionService.ExecuteAndCompleteVisitAsync` so caller-transaction Marten fallback starts retry identically while `SupervisorPollingService` stays idle.

**Acceptance criteria:**
- `Dispatch` with `Retry.UpTo(3)` (`TimeSpan.Zero`) runs on `WorkflowKernel` (`0` Marten docs, `0` `intent` rows), reuses one `EffectId` and sub-step memos across attempts 1..3, and settles `Succeeded` on attempt 3.
- `NonRetryableJobException("bad input")` on attempt 1 settles immediately after 1 attempt with bounded detail `"bad input"`; `null` or non-empty `IWorkerEffectPlan` settles failed attempts as `ReviewRequired`.
- Lease expiry during attempt `N` of `Retry.UpTo(N)` (`N > 1`) settles as `Failed` without an `N + 1`-th attempt; caller-transaction starts on the same pool retry identically via `DirectStepExecutionService` with `SupervisorPollingService` idle.

### DR-2: Non-terminal OnFailure continuation handoffs on WorkflowKernel

Source: [#575](https://github.com/lvlup-sw/bifrost/issues/575) Summary & Stage 1; [#574](https://github.com/lvlup-sw/bifrost/pull/574) imperative `DispatchOutcomeHandlers.OnFailure`.

`EmbeddedWorkflowKernelService.ComputeGraphEligibility` currently rejects any `NodeKind.Dispatch` whose non-success edge targets a node other than non-emitting `NodeKind.End`, because `DurableCoordinator.PlanEmbeddedKernelContinuation` forces terminal settlement whenever `outcome.Kind != AllocationOutcomeKind.Succeeded || cursor.Node is null`. However, `ContinuationPlanner.Plan` already applies the `EdgeKind.Failure` reducer (passing `DispatchFailure(FailureCode, Detail)`) and computes `mutation.State` and `mutation.NextNode`.

Relax `ComputeGraphEligibility` and `PlanEmbeddedKernelContinuation` for `EdgeKind.Failure`:
- In `ComputeGraphEligibility`, allow `EdgeKind.Failure` on `NodeKind.Dispatch` to target any kernel-eligible node (`Step`, `Branch`, `Loop`, `Dispatch`, or non-emitting `End`) by enqueuing `edge.Target` into the normal graph BFS traversal. Keep `EdgeKind.Cancelled`, `EdgeKind.Superseded`, and `EdgeKind.ReviewRequired` restricted to non-emitting `NodeKind.End` (or terminal settlement).
- In `PlanEmbeddedKernelContinuation`, treat a transition as non-terminal whenever `cursor.Node is not null` and `outcome.Kind is AllocationOutcomeKind.Succeeded or AllocationOutcomeKind.Failed`, staging the next `DispatchIntent` (after resolving intermediate `Step` / `Branch` / `Loop` nodes via `ResolveCursor`) and committing via `EnqueueFusedStepHandoffAsync` (`status = 'Running'`, `attempt` reset to `0`, new `EffectId` minted for the recovery `Dispatch` visit). When `cursor.Node is null` after an `EdgeKind.Failure` edge reaches `NodeKind.End` (for example, a `try/catch` that handles the error and finishes normally, vs. an unreduced failure terminal edge), preserve exact `DurableCoordinator` terminal status parity (`Succeeded` when an authored `OnFailure` reducer routes to a normal `End`, vs. `Failed` on the default unhandled failure edge — verified against `DurableCoordinator` document-path `TerminalOutcome` rules).

**Acceptance criteria:**
- Check `DurableCoordinator` document-path `TerminalOutcome` semantics for `EdgeKind.Failure` with and without a recovery `Step`/`Dispatch` before `End`, and assert `100%` `TerminalOutcome`, `State`, `Revision`, and `workflow_checkpoint` node-sequence parity between `UseWorkflowKernel = true` and `UseWorkflowKernel = false`.
- An imperative or fluent workflow `Step -> Dispatch(Retry 3, OnFailure -> RecoveryStep -> FallbackDispatch) -> End` executes end-to-end on `WorkflowKernel` with zero Marten documents when primary retries exhaust or throw `NonRetryableJobException`.

### DR-3: Differential parity suite and retrying PostgreSQL 16 benchmark report

Source: [#575](https://github.com/lvlup-sw/bifrost/issues/575) Acceptance Criteria 2-3.

Add a dedicated differential test suite (`tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.KernelRetry.cs`) running identical compiled services (both fluent `Workflow<TState>` and `#574` imperative `[DurableBody]` workflows) against `UseWorkflowKernel = false` and `UseWorkflowKernel = true`, asserting equal `TerminalOutcome`, final `State`, `Revision`, per-visit `EffectId` reuse count, `PostgresAttemptStepMemoizer` replay count, `IWorkflowRunClient` status/history, and crash-recovery outcomes across:
1. Transient failure succeeding on attempt `K <= MaxAttempts` (`0`, `1`, and `MaxAttempts - 1` failures).
2. Retry exhaustion (`MaxAttempts` failures) settling terminally and routing through `OnFailure -> Step -> Dispatch -> End`.
3. `NonRetryableJobException` short-circuiting remaining attempts and propagating `DispatchFailure.Detail` to `OnFailure`.
4. Non-empty and `null` `IWorkerEffectPlan` quarantining failed attempts into `ReviewRequired`.
5. Caller-owned `NpgsqlTransaction` start fallback on the same direct pool.
6. Lease expiry mid-attempt on attempt `1` vs. attempt `MaxAttempts` across two hosts.

Measure and commit a paired PostgreSQL 16 ABBA benchmark report (`docs/architecture/benchmarks/2026-12-15-kernel-retry-benchmark.md`) on `Step -> Dispatch(Retry 3) -> Branch -> Step -> Dispatch(Retry 3) -> Finish` (512 runs x 4 ABBA cells, 16 producers, 128 slots) across `0%`, `5%`, and `25%` transient first-attempt failure rates, reporting mean/peak runs/s, `pg_stat_statements` top-level statements/run (verifying `0%` failure stays within noise of single-attempt kernel throughput and `<= 0.20` statements/run at certification depth), and `pg_walinspect` / `pg_current_wal_lsn` WAL bytes/run.

**Acceptance criteria:**
- Every differential parity case in `WorkflowCoordinatorTests.KernelRetry.cs` passes against PostgreSQL with identical terminal state, effect counts, memo replay counts, and history between `UseWorkflowKernel = true` and `UseWorkflowKernel = false`.
- `docs/architecture/benchmarks/2026-12-15-kernel-retry-benchmark.md` records reproducible ABBA throughput, statements/run, and WAL bytes/run across `0%`, `5%`, and `25%` transient failure rates, with `0` Marten documents written on the kernel arm.

### DR-4: Stage 1B and Stage 2 architectural boundary record

Source: [#575](https://github.com/lvlup-sw/bifrost/issues/575) Stage 2, Non-Goals, and Acceptance Criterion 4; [U-1 invariant](../architecture/invariants/U-1-workflow-durability-via-wolverine-marten.md).

Document the architectural boundary governing timed waits, external coordination primitives, and permanent Marten + Wolverine responsibilities (captured in `## Stage 1B & Stage 2 Architectural Boundary (ADR)` below and cross-linked from `docs/adrs/system-index.md`):

1. **Stage 1B (`RetryPolicy(N, Delay > TimeSpan.Zero)`)**: Must not hold `workflow_slot` or `pool_tenant_active` during backoff (`TryYieldKernelLeaseAsync` is rejected for timed retries). Instead, Stage 1B introduces append-only `workflow` store migration `20261204000003_KernelTimedWaits` adding `not_before timestamptz NULL` (with a partial index `WHERE not_before IS NOT NULL`) to `bifrost_server.workflow_queue`, `park_retry_lease_v1` (fencing the active lease, freeing `workflow_slot` and `pool_tenant_active`, incrementing `wr.attempt`, and queuing `not_before`), and `claim_queued_leases_v2` (admitting due `wr.revision >= 1` rows under `Pool` and `PerTenant` caps).
2. **Stage 2A (`NodeKind.Sleep` only)**: Admitted in-kernel on top of Stage 1B's `workflow_queue.not_before` queue (`status = 'Waiting'`, slot released during sleep, zero new tables, zero external ingress races; `RecoveryRuntimeSession` hosts already stay on Marten).
3. **Stage 2B/2C (`NodeKind.Signal` and `NodeKind.Approval`)**: Do **not** build parallel approval-ticket or embedded-signal tables in `bifrost_server`.
   - `NodeKind.Signal` remains statically on Marten + Wolverine because early buffered arrivals (`DeliverSignalAsync` before the run reaches `NodeKind.Signal`), per-`(SignalName, PayloadSchema)` FIFO mailboxes (`WorkflowSignalMailboxDocument`), duplicate payload-conflict checks, and public `WorkflowSignalCursorDocument` receipts (`U-9`) cannot be lazily deferred and have low kernel ROI over external webhook dwell times.
   - `NodeKind.Approval` (and cold-branch `Fork`, `Subworkflow`, or conditional `Emit` in signal-free, non-compensable graphs) remains on Marten + Wolverine today; if production workloads later show hot kernel prefixes rejected solely due to a rare (<5%) cold branch, the sanctioned extension is **one-way lazy Kernel-to-Marten promotion** inside `WorkflowTransactions` when `ResolveCursor` actually enters the cold node (fenced `DELETE` of `workflow_run` + `release_slot_v1` paired with `WorkflowRunDocument` + `workflow_run_cursor` + Wolverine outbox/schedule staging in one transaction, preserving `U-1`).
4. **Permanent Marten + Wolverine Non-Goals (`U-1`)**: Caller-owned `NpgsqlTransaction` starts, unconditional terminal `Emit`, `Compensation`, `RecordHistoryEnabled = true`, `RecoveryRuntimeSession`, and supervised isolated/metered/batch/dependency-quota routes.

**Acceptance criteria:**
- This design document and `docs/adrs/system-index.md` record the Stage 1B and Stage 2 architectural boundary, including the explicit rejection of `TryYieldKernelLeaseAsync` for timed backoff and the split disposition of `Sleep` vs. `Signal` vs. `Approval` vs. `U-1` outbox/transactional non-goals.

## Stage 1B & Stage 2 Architectural Boundary (ADR)

### Evaluation Matrix Across Candidate Primitives

| Construct | Wall-Clock Profile | External Ingress / Outbox Coupling | Public Receipt / `U-9` Surface | Selected Disposition |
|---|---|---|---|---|
| `Dispatch` + `Retry(N, 0)` & `OnFailure` | Sub-ms to ms (CPU/IO hot loop) | None (in-process `IStepExecutor`) | `IWorkflowRunClient`, `JobStatusV1`, `AllocationAttemptHistory` (already kernel-backed) | **Stage 1A: In-kernel** (`TryRotateKernelLeaseForRetryAsync`, zero migration) |
| `Dispatch` + `Retry(N, Delay > 0)` | 10 ms to minutes | None, but **must release `PerTenant` & `Pool` slot** while parked | Same as above | **Stage 1B: In-kernel** via append-only `workflow` migration `0003` (`workflow_queue.not_before`) |
| `Delay` / `DelayUntil` (`NodeKind.Sleep`) | Milliseconds to hours | No external ingress race; recovery-gated hosts already bypass kernel | `CompleteSleepAsync` / `WorkflowSleepDocument` (internal Wolverine wake handler unless `RecoveryEnabled`) | **Stage 2: In-kernel** reusing Stage 1B's `workflow_queue.not_before` (`status = 'Waiting'`, zero extra tables) |
| `WaitForSignal` (`NodeKind.Signal`) | Seconds to days | **Early buffered signals** can arrive while step 1 runs; FIFO per `(Name, Schema)` + payload-conflict check | `DeliverSignalAsync` returns shipped `WorkflowSignalCursorDocument` (`U-9`) | **Keep statically on Marten + Wolverine** (early-arrival race rules out lazy promotion; `bifrost_server.workflow_signal` lacks `service_schema`, `payload_schema`, `actor`, and cursor receipts) |
| `Approve` (`NodeKind.Approval`) | Minutes to days (human/governance) | Authenticated operator RBAC `ApprovalGrant` check + timeout wake race (`cursorId`-addressed, no early arrival) | `DecideApprovalAsync` returns shipped `WorkflowApprovalDocument` (`U-9`) | **Keep on Marten + Wolverine** (zero throughput ROI in duplicating RBAC/audit tickets; eligible for **one-way lazy Kernel->Marten promotion** if rare cold-branch graphs warrant) |
| `Parallel` (`Fork`/`Join`), `Call` (`Subworkflow`) | Multi-branch / child lifecycle | Multi-cursor fan-out, child run coordination, parent wake | `WorkflowForkDocument`, child run lineage | **Keep on Marten + Wolverine** (eligible for one-way lazy promotion only on cold branches) |
| Terminal `Emit`, Caller `NpgsqlTransaction`, `Compensation`, `RecordHistoryEnabled` | Transaction / audit bound | Requires atomic commit with caller `NpgsqlTransaction`, Wolverine outbox, or per-visit `CompensableEffect` chain | Outbox messages, `WorkflowVisitDocument` rollback lineage, `WorkflowHistoryRecord` | **Permanent Marten + Wolverine (`U-1`)** (conditional cold-branch `Emit` may promote lazily inside `WorkflowTransactions` before emitting) |

### Invariant Conformance (`U-1` through `U-9`)

| Invariant | Conformance |
|---|---|
| **U-1** (`workflow-durability`) | Preserved. Kernel retries and failure-edge handoffs execute exclusively through `DurableCoordinator` / `ContinuationPlanner` and `EmbeddedWorkflowKernelService`. Caller transactions and Wolverine outbox emissions never use kernel flush lanes. |
| **U-2, U-3, U-8** (Ontology & MCP) | Untouched. |
| **U-4** (`dsl-nomenclature`) | Preserved; no public types or diagnostics expose graph-theory terms. |
| **U-5** (`tiered-validation-stable-ids`) | Preserved; existing `Retry.Validate` (`JobRecovery.Idempotent` and `1..32` attempt bounds) remains authoritative with zero `AGWF*` changes. |
| **U-6** (`sealed-by-default`) | Preserved; all internal helpers and records are `sealed`. |
| **U-7** (`immutable-state`) | Preserved; failed attempts discard uncommitted work and retry against the immutable prior checkpoint `State` snapshot; `EdgeKind.Failure` reducers produce fresh cloned `JsonElement` state snapshots. |
| **U-9** (`idiomatic-public-api`) | Preserved; `StepExecutionOutcome.IsFinalFailure` is `internal`, leaving `PublicAPI.Shipped.txt` and `PublicAPI.Unshipped.txt` completely unchanged across all packable projects. |

## Approved Decisions & Implementation Plan

### Approved Architectural Decisions

1. **D-1 (Direct-pool coexistence & `G-WFE-STMT`)**: Execute zero-delay retries directly in both `EmbeddedWorkflowKernelService` and `DirectStepExecutionService` and narrow `DurableDispatchRoutes.HasAuthoredRetry` to `Delay > TimeSpan.Zero` (or custom non-journal `IWorkerEffectReconciler`), keeping `SupervisorPollingService` dormant on direct pools (`0` background poll statements) while caller-transaction Marten fallback starts still retry identically.
2. **D-2 (Timed backoff slot release)**: Ship zero-backoff `RetryPolicy(N, TimeSpan.Zero)` in Stage 1A with zero schema changes, and defer `Delay > TimeSpan.Zero` to Stage 1B (`workflow` store migration `0003` with slot-releasing `workflow_queue.not_before`) rather than parking via `YieldKernelLeaseSql`, which would hold `workflow_slot` and `pool_tenant_active` during backoff.
3. **D-3 (Non-terminal `OnFailure` fusion)**: Admit non-terminal `EdgeKind.Failure` targets (`Step`, `Branch`, `Loop`, `Dispatch`, or non-emitting `End`) on `WorkflowKernel` in Stage 1A via `PlanEmbeddedKernelContinuation` and `EnqueueFusedStepHandoffAsync`.
4. **D-4 (Stage 2 boundary)**: Reuse Stage 1B's slot-releasing `not_before` timer queue for `NodeKind.Sleep`; keep `NodeKind.Signal` statically on Marten + Wolverine; and keep `NodeKind.Approval` on Marten + Wolverine without parallel `bifrost_server` tables (reserving one-way lazy Kernel-to-Marten promotion inside `WorkflowTransactions` only if rare cold-branch workflows justify it).

### Implementation Tasks (Stage 1A + Stage 2 ADR)

1. **Runtime (`DR-1`, `DR-2`)**:
   - `src/Bifrost.Durable/Workflow/IStepExecutor.cs` & `src/Bifrost.Durable/Workflow/Supervisor/InProcessStepExecutor.cs`: Add `internal bool IsFinalFailure { get; init; }` to `StepExecutionOutcome` and map `NonRetryableJobException` to `IsFinalFailure = true` with `SupervisorStore.BoundFinalReason(final.Message)`.
   - `src/Bifrost.Durable/Workflow/DurableDispatchRoutes.cs`: Narrow `HasAuthoredRetry` so zero-delay retries (`Delay == TimeSpan.Zero`) stay on direct pools unless the host registers a custom non-journal `IWorkerEffectReconciler`.
   - `src/Bifrost.Durable/Workflow/EmbeddedWorkflowKernelService.cs` & `src/Bifrost.Durable/Workflow/DirectStepExecutionService.cs`: Implement in-place zero-delay retry loops preserving `EffectId` (`current_effect_scope`) and sub-step memoization, enforcing `IWorkerEffectPlan` effect-free verification (`ReviewRequired` when `null` or non-empty), `NonRetryableJobException` short-circuiting, and crash-recovery `MaxAttempts` cap (`wr.attempt`).
   - `src/Bifrost.Durable/Workflow/EmbeddedWorkflowKernelService.cs` & `src/Bifrost.Durable/Workflow/DurableCoordinator.Kernel.cs`: Lift the terminal-`End`-only restriction on `EdgeKind.Failure` in `ComputeGraphEligibility` and hand off non-null `cursor.Node` continuations after `AllocationOutcomeKind.Failed` in `PlanEmbeddedKernelContinuation` while preserving exact `DurableCoordinator` terminal status parity when `EdgeKind.Failure` reaches `NodeKind.End`.
2. **Verification, Benchmarks, and Documentation (`DR-3`, `DR-4`)**:
   - `tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.KernelRetry.cs`: Full differential parity matrix (`UseWorkflowKernel = true` vs. `UseWorkflowKernel = false`) across fluent `Workflow<TState>` and `#574` imperative `[DurableBody]` workflows.
   - `docs/architecture/benchmarks/2026-12-15-kernel-retry-benchmark.md`: Paired PostgreSQL 16 ABBA benchmark report (`0%`, `5%`, `25%` transient failure rates on `Step -> Dispatch(Retry 3) -> Branch -> Step -> Dispatch(Retry 3) -> Finish`) capturing mean/peak runs/s, `pg_stat_statements` top-level statements/run, and WAL bytes/run.
   - `docs/adrs/system-index.md`: Cross-link this kernel eligibility and Stage 2 durability boundary design.
