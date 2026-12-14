# Server Binding Evaluation and Generation-Fenced Operator Verbs

- **Date:** 2026-12-09
- **Tracked by:** #478 (S2) · #461 (4.2.0 epic) · #396 (phase 1 spike)
- **Depends on:** #477 ([U-1 server-mode ADR](../adrs/2026-12-09-u1-server-mode-and-continuation-fusion.md))
- **Status:** Accepted specification for #479 (S3), #482 (B1), #483 (B2), #484 (B3), and #485 (B4)

## Overview

In embedded mode, `DurableCoordinator`, `ContinuationPlanner`, and `DurableDispatchRoutes` invoke compiled C# delegates in-process through `IContinuationBindings` and `Durable*Binding`. In server mode (`Bifrost.Server`), workflow state `TState` and user reducers live in out-of-process Handler SDK workers while `DurableCoordinator` and PostgreSQL remain the single durable authority (`U-1`).

Three facts from `src/Bifrost` and `src/Bifrost.Durable` shape the remote binding protocol:

1. **Job handlers never receive `TState`.** A `Dispatch` node projects `Request(TState) -> TRequest`, `Operation(TState) -> OperationKey`, and `Deadline(TState) -> DateTimeOffset`. The worker executes `IJobHandler<TRequest, TResult>`, and the coordinator reduces `(TState, TResult | DispatchFailure) -> TState'`, evaluates pure `Step`, `Branch`, and `Loop` transitions, and projects the successor node's request and `FairnessKey`.
2. **Eight workflow transition classes invoke bindings without a preceding step response.** Workflow starts, scheduled deliveries, signals, approvals, sleep wakes, child workflow links, fork-join merges, and server-synthesized failures or compensations all run coordinator bindings when no `steps:execute` call just returned.
3. **`run.Revision` can advance while a step is in flight.** A concurrent buffered signal or sibling fork arm completion can increment `workflow_run_cursor.revision` between step dispatch and step completion.

This document maps every `IContinuationBindings` and `Durable*Binding` call site in `src/Bifrost.Durable` onto three mechanisms (`B1`, `B2`, and `B3-lite`), specifies generation-fenced operator verbs (`pause`, `resume --deployment` with `IWorkflowStateUpcaster`, and `restart --from-step` over `U-7` snapshots), specifies `SignalWithStart` and typed `Awakeable<TPayload>` helpers, and defines the conformance fixture matrix.

---

## 1. Three-Tier Remote Binding Protocol (`B1`, `B2`, `B3-lite`)

### `B1`: Speculative continuation on `POST /bifrost/v1/steps:execute`

When `Bifrost.Server` dispatches a workflow step attempt to a Handler SDK worker that hosts both `WorkerManifest` and `CoordinatorManifest` for the run's pinned deployment:

1. **Dispatch envelope:** Alongside `(Tenant, InvocationId, WorkId, LeaseToken, JobKey, Attempt, RequestPayload, MemoSnapshot)`, `Bifrost.Server` attaches `ContinuationContext`:
   - `ExpectedRunRevision` (`long`): the `workflow_run_cursor.revision` observed when the step was staged.
   - `CurrentState` (`StateEnvelope`): inline `(SchemaId, SchemaVersion, Digest, Payload)` snapshot at `ExpectedRunRevision`.
   - `CurrentNode` (`string`), `LoopIterations` (`IReadOnlyDictionary<string, int>`), and `ActivationInputs` (`WorkflowActivationInputs`).
2. **In-SDK post-step planning:** Immediately after `IJobHandler<TRequest, TResult>` produces `TResult` (and before emitting the terminal `completed` NDJSON frame), the Handler SDK instantiates `ContinuationPlanner` over its compiled `CoordinatorManifest` and evaluates:
   - The outcome edge reducer `(TState, TResult) -> TState'`.
   - Contiguous pure `NodeKind.Step` functions, `NodeKind.Branch` guards, and `NodeKind.Loop` guards (`ResolveCursor`).
   - The successor staging projection: next `Dispatch` (`Request`, `Operation`, `Deadline`, `DurableFairnessBinding.Select`), dynamic `Sleep` duration, `Child` input projection, or `End` `TerminalEmission` projection.
3. **Unconditional outcome commit with CAS continuation (`W3` decoupling):** Inside `PostgresAllocator.ExecuteFusedWorkflowBatchAsync`:
   - The step outcome (`TResult`, `completed_at`, optional `WorkflowInferenceEvidence`) commits **unconditionally** whenever `LeaseToken` is still valid on `bifrost_allocation.intent`. Completed LLM or tool work is never discarded on a cursor race.
   - The speculative continuation applies in the same single-RTT CTE **if and only if** `workflow_run_cursor.revision == ExpectedRunRevision` and the completed step is not waiting on unmerged sibling arms at a `Join` barrier.
   - If `workflow_run_cursor.revision != ExpectedRunRevision` (for example, a signal arrived mid-step) or the step completes the final arm of a `Fork`/`Join`, the CTE commits the step outcome and flags the row `ContinuationDeferred`. `Bifrost.Server` immediately resolves the continuation via `B2` against the fresh committed cursor revision.

### `B2`: Batched pure binding evaluation (`POST /bifrost/v1/bindings:evaluate`)

`bindings:evaluate` is a stateless unary HTTP/2 endpoint exposed by the Handler SDK for all pure coordinator, dispatcher, and schedule projections that cannot piggyback on `B1`:

1. **Zero database locks during user code:** `Bifrost.Server` always invokes `bindings:evaluate` **outside** any open PostgreSQL transaction, validates returned schemas and digests, and commits state transitions under `(Generation, ExpectedRevision)` SQL compare-and-swap. On a concurrent revision bump, `Bifrost.Server` reloads the cursor and re-evaluates the pure batch item.
2. **Cross-run batching:** A single `POST /bifrost/v1/bindings:evaluate` request carries `Items[]` (`1..128` independent evaluation items targeting the same pinned deployment), amortizing HTTP/2 framing across concurrent starts, signals, wakes, joins, and deferred continuations.
3. **Client-side pre-evaluation optimization:** Typed `.NET` callers using `Bifrost.Client` with local compiled manifests may pre-evaluate initial `Start` projections (`ExpectedRunRevision = 0`), avoiding an initial `B2` hop while raw HTTP/JSON callers use server-driven `B2`.

### `B3-lite`: Compiler-emitted RFC 6901 JSON Pointers

To eliminate network hops for single-property key selectors without introducing a user-authored wire expression language (`U-4`, `U-5`):

1. When `Bifrost.Generators` compiles a `FairnessKey`, `OperationKey`, or single-property projection whose C# lambda body is a direct non-computed property chain on the JSON-serialized input record (for example, `req => req.TenantBucket` or `state => state.Customer.AccountId`), the compiler emits an optional RFC 6901 `jsonPointer` string (`"/tenantBucket"` or `"/customer/accountId"`) on `BindingReference`.
2. When `jsonPointer` is present and the payload envelope is cleartext JSON, `Bifrost.Server` resolves the pointer in-process over `JsonElement` in $O(\text{depth})$ time with zero HTTP calls.
3. If `jsonPointer` is absent, or if the resolved JSON token is missing or null when a non-empty key is required, `Bifrost.Server` delegates to `B2` so compiled C# behavior remains authoritative.

---

## 2. Exhaustive `src/Bifrost.Durable` Call-Site Mapping

Every `IContinuationBindings`, `ContinuationPlanner`, `Durable*Binding`, and `ScheduleProjection` call site in `src/Bifrost` and `src/Bifrost.Durable` maps deterministically as follows:

| Source file & call site | Binding / method invoked | Transition class | Server mechanism | Notes |
| --- | --- | --- | --- | --- |
| `ContinuationPlanner.cs:106` | `bindings.Invoke(dispatch.Request, [state])` | Successor or initial `Dispatch` request projection | **`B1`** after a step; **`B2`** on non-step transitions & revision misses | Projects `TState -> TRequest` without exposing `TState` to `IJobHandler`. |
| `ContinuationPlanner.cs:109` | `bindings.Invoke(dispatch.Operation, [state])` | Successor or initial `OperationKey` projection | **`B3-lite`** when pointer present; else **`B1`** / **`B2`** | Single-property idempotency keys resolve inline via RFC 6901 pointer on raw starts. |
| `ContinuationPlanner.cs:111` | `bindings.Invoke(dispatch.Deadline, [state])` | `Dispatch` attempt deadline computation | **`B1`** after a step; **`B2`** on non-step transitions | Evaluated using deterministic `OutcomeAt` / server clock seed passed in context. |
| `ContinuationPlanner.cs:167, 175, 181` | `Planner.PrepareCompensation` (`compDispatch.Request`, `Operation`, `Deadline`) | Async multi-visit compensation step staging | **`B2`** (`EvaluateKind.PrepareCompensation`) | Triggered after failure or cancellation enters `WorkflowRollbackState`. |
| `ContinuationPlanner.cs:305` | `Planner.Plan` (`bindings.Invoke(reducer, [state, outcome])`) | Post-dispatch edge reducer `(TState, TResult \| Failure) -> TState'` | **`B1`** on worker-completed steps; **`B2`** on server-synthesized timeout/crash/cancel | Server-observed lease expiry or cancellation has no step response, so `B2` runs the failure reducer. |
| `DurableCoordinator.FusedContinuation.cs:71` | `execution.Planner.Plan(...)` + `ResolveCursor` | Co-located `W3` fused step continuation | **`B1`** primary; **`B2`** on `ContinuationDeferred` | Commits step outcome unconditionally; applies `B1` continuation iff `revision == ExpectedRunRevision`. |
| `DurableCoordinator.cs:337` | `execution.Planner.Plan(notice, ...)` | Split-role / outbox outcome continuation | **`B1`** (when precomputed on outcome) or **`B2`** | Preserves identical transition semantics when Wolverine outbox delivers an outcome. |
| `DurableCoordinator.cs:653` | `execution.Planner.Prepare(run, node, id, cursor.State)` | Cursor entry into `NodeKind.Dispatch` (start and non-step wakes) | **`B1`** (post-step) / **`B2`** (start & non-step transitions) | Typed `Bifrost.Client` callers may pre-evaluate at `Revision = 0`. |
| `DurableCoordinator.cs:675, 687, 697` | `ResolveCursor` (`Step` `definition.Function`, `Branch` guard, `Loop` guard) | Pure synchronous node traversal between wait/dispatch boundaries | **`B1`** (chained after step reducer) / **`B2`** (chained after start, signal, approval, sleep, child, join) | Chained inside one SDK call so an entire run of pure steps/branches costs zero extra round trips. |
| `DurableCoordinator.Signal.cs:249, 549, 591` | `bindings.Invoke(signaledEdge.Function, [state, payload])` | External signal delivery (live wait & buffered FIFO drain) | **`B2`** (`EvaluateKind.SignalDelivered`) | Also covers `SignalWithStart` and `Awakeable<TPayload>` resolution. |
| `DurableCoordinator.Signal.cs:381` | `bindings.Invoke(timeoutReducer, [state])` | Signal wait deadline expiration | **`B2`** (`EvaluateKind.SignalTimedOut`) | Fired by scheduled wake when no matching signal arrives before deadline. |
| `DurableCoordinator.Approval.cs:243-244, 270` | `ResolveCursor` + `EnterCursorAsync` + `StageTerminalAsync` | Human approval decision (`Approved` / `Rejected`) or timeout | **`B2`** (`EvaluateKind.ApprovalDecided`) | Grant check (`node.ApprovalGrant`) stays server-enforced before `B2` runs. |
| `DurableCoordinator.Sleep.cs:245` | `bindings.Invoke(node.Function, [state])` + post-wake `ResolveCursor` | Dynamic `Sleep` duration projection & post-sleep wake | **`B1`** when entering `Sleep` from a step; **`B2`** on post-sleep wake (or non-step entry) | Fixed `node.Timeout` sleeps need zero binding calls on entry. |
| `DurableCoordinator.Child.cs:147` | `parentExecution.Bindings.Invoke(link.Input, [cursor.State])` | Parent-to-child subworkflow input projection | **`B1`** when child follows a step; **`B2`** otherwise | Projects child initial state from parent `U-7` snapshot. |
| `DurableCoordinator.Child.cs:117` | `execution.Bindings.Invoke(link.Completion, [parent.State, terminal.State])` | Child workflow completion reducing back into parent | **`B2`** (`EvaluateKind.ChildCompleted`) | Triggered asynchronously when child run reaches terminal state. |
| `DurableCoordinator.Fork.cs:196` | `execution.Planner.Plan(outcome.Notification, ...)` | Individual fork arm step completion | **`B1`** for arm-local continuation; defers join barrier to **`B2`** | Non-final arms advance or park in `W3` without `B2`. |
| `DurableCoordinator.Fork.cs:398, 442` | `bindings.Invoke(merge, [seed, valuesDoc.RootElement])` | Structured `Fork`/`Join` barrier merge | **`B2`** (`EvaluateKind.ForkJoinMerge`) | PostgreSQL transaction identifies the final arriving arm; `B2` merges all arm states and resolves post-join cursor. |
| `DurableCoordinator.Compensation.cs:138, 151, 569, 701` | `Planner.Plan`, `compFunction`, `OnCompensated` reducer | Synchronous and multi-visit compensation reduction | **`B2`** (`EvaluateKind.CompensationReduce`) | Runs under rollback cursor CAS outside DB locks. |
| `DurableTerminalMessages.cs:107, 119` | `bindings.Invoke(emission.Projection, [finalState, evidence])` | Named `End` node `TerminalEmission` projection | **`B1`** when step transitions straight to `End`; **`B2`** when approval, signal, join, or child reaches `End` | Receipt + Wolverine outbox envelope still commit atomically with the terminal cursor (`#358`). |
| `DurableDispatchRoutes.cs:99` (`DurableFairnessBinding`) | `DurableFairnessBinding.Select(request)` | Per-key fairness bucket extraction (`FairnessKey`) | **`B3-lite`** when `jsonPointer` present; else **`B1`** / **`B2`** | Eliminates callback hops for standalone job admissions and shared-DB `admit_remote_v1`. |
| `DurableDispatchRoutes.cs:102` (`DurableSubmissionBinding`) | `DurableSubmissionBinding` projection | Standalone job priority, deadline, or operation policy | **`B3-lite`** (key fields) or **`B2`** (`EvaluateKind.StandaloneSubmission`) | Evaluated before `PostgresWorkDispatcher` admission when not supplied by typed client. |
| `DurableDispatchRoutes.cs:100-101` (`DurableExternalWorkBinding`, `DurableDependencyBinding`) | External launch & dependency resource key projection | Supervised external-work and dependency-quota routes | **`B2`** (`EvaluateKind.SupervisedDispatchPolicy`) | Only invoked for routes opting into `AttemptSupervisor` (`W5`, `R6`). |
| `PostgresScheduleDelivery.cs:22, 65` (`ScheduleProjection`) | `ScheduleProjection.Project(occurrence)` + `DurableFairnessBinding` | Scheduled cron/cadence occurrence delivery | **`B2`** (`EvaluateKind.ScheduleOccurrence`) + **`B3-lite`** | Projects `ScheduleOccurrence` into workflow start state or standalone job input. |

---

## 3. Generation-Fenced Operator Verbs and Schema Upcasting

All operator mutations act on a run identity `(Tenant, WorkflowName, WorkflowVersion, Scope)` and require an authenticated operator principal authorized for `Tenant` (`B6`). Every destructive or deployment-changing verb advances `Generation` (`checked(run.Generation + 1)`) inside PostgreSQL so any delayed callback, memo write, or outcome from a superseded lease token fails closed with `409 Conflict` (`I-1`, `I-2`).

### 3.1 `pause`

`POST /bifrost/v1/workflows:pause` (inputs: `Tenant`, `WorkflowName`, `WorkflowVersion`, `Scope`, `ExpectedGeneration?`, `Reason`, `Actor`):

1. Acquires the run's PostgreSQL generation lock and verifies `Status` is `Running` or `Waiting` (idempotent `200 OK` if already `Paused` at the matching reason/generation; `409 Conflict` if terminal or `ExpectedGeneration` mismatches).
2. Increments `Generation`, sets `LifecycleState = Paused`, records an immutable `WorkflowOperatorEvent("Paused", Actor, Reason, PriorGeneration, NewGeneration, Revision)`, and revokes any active allocator lease(s) for the run's open invocations.
3. For each in-flight HTTP/2 `steps:execute` stream belonging to the superseded generation, `Bifrost.Server` resets the HTTP/2 stream (`RST_STREAM` with `CANCEL`), tripping `HttpContext.RequestAborted` in the worker immediately.
4. While `Paused`:
   - Incoming external signals are durably appended to the run's FIFO signal buffer without advancing the cursor.
   - Scheduled sleep, approval-timeout, and signal-timeout wakes record due status without staging dispatches until `resume`.

### 3.2 `resume --deployment` and `IWorkflowStateUpcaster`

`POST /bifrost/v1/workflows:resume` (inputs: `Tenant`, `WorkflowName`, `WorkflowVersion`, `Scope`, `ExpectedGeneration?`, `TargetDeploymentId?`, `Reason`, `Actor`):

1. **Same-deployment resume (`TargetDeploymentId == null` or equal to pinned deployment):**
   - Verifies `LifecycleState == Paused`, increments `Generation`, restores `LifecycleState = Active`, and re-stages the suspended node (re-dispatching an interrupted `Dispatch` node under a fresh `InvocationId` while preserving `EffectScope` memos from interrupted sub-steps, or draining buffered signals / due timers via `B2`).
2. **Cross-deployment migration (`TargetDeploymentId != run.DeploymentId`):**
   - **Compatibility preflight:** Loads the target immutable deployment (`B3`) and verifies:
     1. `CurrentNode` exists in the target deployment's `WorkflowTransitionTable` with compatible node kind (or is explicitly mapped).
     2. If the run's `StateEnvelope.(SchemaId, SchemaVersion)` differs from the target deployment's state `(SchemaId, TargetSchemaVersion)`, the target deployment declares a contiguous, cycle-free chain of `IWorkflowStateUpcaster` steps `v_current -> v_{current+1} -> ... -> v_target`.
   - **SDK upcast interface (`LevelUp.Bifrost.Server.Sdk`):**
     ```csharp
     public interface IWorkflowStateUpcaster
     {
         string SchemaId { get; }
         int FromVersion { get; }
         int ToVersion { get; }
         JsonElement Upcast(JsonElement priorState);
     }
     ```
   - **Lock-free evaluation, fenced commit:** `Bifrost.Server` calls `POST /bifrost/v1/bindings:evaluate` (`EvaluateKind.UpcastAndPrepare`) on the target deployment outside SQL. The Handler SDK runs the pure `IWorkflowStateUpcaster` chain `v1 -> v2`, validates the resulting `TState_v2`, and prepares the resumed cursor (`Dispatch` intent or buffered-signal reduction). `Bifrost.Server` then commits `(NewGeneration, Revision + 1, TargetDeploymentId, TargetActivationId, UpcastStateEnvelope, NextIntent)` atomically under `(ExpectedGeneration, ExpectedRevision)` CAS.

### 3.3 `restart --from-step` over `U-7` snapshots (no code replay)

`POST /bifrost/v1/workflows:restart` (inputs: `Tenant`, `WorkflowName`, `WorkflowVersion`, `Scope`, `FromNode`, `ExpectedGeneration?`, `TargetDeploymentId?`, `ClearMemos = false`, `Reason`, `Actor`):

1. **Snapshot lookup without replay:** `U-7` makes state immutable, but the durable `WorkflowVisitDocument` does not keep a loop map, and the current-cursor row is overwritten. So `Bifrost.Server` writes its own checkpoint history: one `bifrost_server.workflow_checkpoint` row per revision, with the entry `StateEnvelope`, the `LoopIterations` map and the staged dispatch for that visit. `Bifrost.Server` locates the most recent committed entry snapshot for `FromNode` in the run's history (`404` / `409` if `FromNode` was never visited in this run). No upstream steps are re-executed or replayed through handler code.
2. **Preservation of approvals and memos by default:**
   - Prior `WorkflowApprovalDocument` receipts decided at or after earlier visits remain retained in the audit log; if `FromNode` precedes an approval gate, re-entering that approval gate later creates a fresh `CursorId` ticket while preserving historical receipts. If `FromNode` is downstream of an already-approved gate, that approval is **not** re-prompted because the restored `U-7` snapshot already reflects the post-approval state!
   - Completed `AttemptStepMemo` entries remain intact for prior visits; for `FromNode` itself, if `ClearMemos == false` (default), sub-step memos recorded under `FromNode`'s `EffectScope` are preserved so restarting after fixing a downstream tool bug reuses completed LLM calls, whereas `ClearMemos == true` mints a fresh `EffectScope` for `FromNode`.
3. **Fenced commit:** Increments `Generation` (fencing all in-flight leases and timers from the prior generation), optionally applies `IWorkflowStateUpcaster` via `B2` if `TargetDeploymentId` is supplied, resets `LoopIterations` to the snapshot's recorded map at `FromNode`, stages `FromNode`'s `DispatchIntent` (or wait ticket), and records `WorkflowOperatorEvent("RestartedFromStep", FromNode, ...)`.

---

## 4. `SignalWithStart` and Typed `Awakeable<TPayload>` Helpers

### 4.1 `SignalWithStart`

`POST /bifrost/v1/workflows:signal-with-start` (and `BifrostClient.SignalWithStartAsync`):

- **Problem solved:** Eliminates the classic two-RPC race where an external webhook arrives before or simultaneously with workflow creation.
- **Inputs:** `(Tenant, WorkflowName, WorkflowVersion, Scope, InitialState, SignalName, SignalPayload, SignalDeduplicationId, OperationKey?)`.
- **Atomic semantics:**
  1. `Bifrost.Server` checks whether an active or waiting run exists for `(Tenant, WorkflowName, WorkflowVersion, Scope)`.
  2. **If no run exists:** `Bifrost.Server` evaluates initial `Start` via `B2` (and if the initial cursor immediately parks on `NodeKind.Signal` matching `SignalName`, reduces `SignalPayload` in the **same** `B2` call; otherwise enqueues `SignalPayload` under `SignalDeduplicationId` at `Order = 0` in the run's durable FIFO signal buffer) and commits run creation + signal receipt + first `DispatchIntent` in **one PostgreSQL transaction**.
  3. **If the run already exists and is non-terminal:** `InitialState` is ignored, and `SignalPayload` is delivered or FIFO-buffered idempotently under `SignalDeduplicationId` via `DurableCoordinator.Signal`.
  4. **If the run is already terminal:** Fails closed with `409 Conflict` (`RunAlreadyTerminal`) unless the caller specifies `DedupedReplay` matching an already-recorded `SignalDeduplicationId`.

### 4.2 Typed `Awakeable<TPayload>` over `DurableCoordinator.Signal`

Instead of adding a second callback storage engine alongside `DurableCoordinator.Signal`, `Awakeable<TPayload>` is a typed correlation projection over named workflow signal edges:

1. **Token structure (`AwakeableId`):** Deterministic URL-safe token encoding `(Tenant, WorkflowName, WorkflowVersion, Scope, Generation, SignalName, CorrelationId)` authenticated with the server's HMAC lease/token key (`B6`) so forged or cross-tenant awakeable completions fail closed (`401`/`403`) before touching PostgreSQL.
2. **Authoring & Minting:** Within a workflow step or `Dispatch` request projection, `Awakeable.Create<TPayload>(context, signalName)` mints `Awakeable<TPayload> { Id, SignalName }` using a deterministic `CorrelationId` derived from `(EffectId, signalName)` so retries produce the exact same `AwakeableId`.
3. **External resolution / rejection (`Bifrost.Client`):**
   - `BifrostClient.ResolveAwakeableAsync<TPayload>(string awakeableId, TPayload payload, CancellationToken cancellationToken = default)` validates the token signature, extracts `(Tenant, Scope, Generation, SignalName, CorrelationId)`, and delivers `{ "status": "resolved", "payload": ... }` to `DurableCoordinator.Signal` with `SignalDeduplicationId = CorrelationId`.
   - `BifrostClient.RejectAwakeableAsync(string awakeableId, string errorCode, string reason, CancellationToken cancellationToken = default)` delivers `{ "status": "rejected", "errorCode": ..., "reason": ... }` under the same `CorrelationId` fence, routing through the signal node's failure/rejection reducer.
   - If the run was restarted or superseded onto a newer `Generation` where `FromNode` preceded the awakeable wait, a stale awakeable callback from the old generation is rejected with `409 Conflict`.

---

## 5. Conformance Fixture Matrix

The following deterministic wire and state-transition fixtures anchor `#479` (`S3`), `#482` (`B1`), `#483` (`B2`), and `#485` (`B4`):

| Fixture ID | Mechanism | Scenario & required assertion |
| --- | --- | --- |
| `F-B1-01` | `B1` | Step completes on `steps:execute` with matching `ExpectedRunRevision`; server commits outcome, advances cursor, and leases step $k+1$ in 1 PostgreSQL commit with 0 `bindings:evaluate` calls. |
| `F-B1-02` | `B1` -> `B2` | Concurrent buffered signal increments `run.Revision` while step $k$ is in flight; `W3` CTE commits step $k$'s `TResult` **unconditionally** (handler is NOT re-run), flags `ContinuationDeferred`, and completes the transition via one `B2` call at the updated revision. |
| `F-B2-01` | `B2` | Batched `bindings:evaluate` carrying 8 items in one HTTP/2 request—start, signal delivery, signal timeout, approval decision, sleep wake, child completion, fork-join final merge, and failure compensation—evaluated with zero open PostgreSQL connections. |
| `F-B3-01` | `B3-lite` | `BindingReference` with `jsonPointer: "/customer/tier"` extracts `"enterprise"` fairness key in-process with 0 HTTP calls; missing `/customer/tier` falls back cleanly to `B2`. |
| `F-OP-01` | `pause` | Pausing a run mid-step increments `Generation`, sends HTTP/2 `RST_STREAM (CANCEL)`, rejects late attempt-1 completion with `409`, and buffers an arriving signal without dispatching. |
| `F-OP-02` | `resume --deployment` | Resuming a paused `v1` run onto deployment `v2` invokes `IWorkflowStateUpcaster` (`SchemaVersion 1 -> 2`) via `B2`, updates `(DeploymentId, ActivationId, Generation)`, and executes the next step with `v2` state. |
| `F-OP-03` | `restart --from-step` | Restarting a 4-step workflow from step 3 after an approval gate at step 2 restores step 3's `U-7` pre-step snapshot without re-running steps 1–2, keeps step 2's approval decision intact, and reuses step 3's prior sub-step memos when `ClearMemos = false`. |
| `F-OP-04` | `SignalWithStart` & `Awakeable<T>` | Concurrent `SignalWithStart` + duplicate webhook delivery starts at most one run and processes the signal exactly once; `ResolveAwakeableAsync` resumes the waiting signal cursor and rejects a tampered or stale-generation `AwakeableId`. |
