# Microsoft Agent Framework Integration (`LevelUp.Bifrost.Agents.AgentFramework`)

- **Date:** 2026-12-07
- **Issue:** [#380](https://github.com/lvlup-sw/bifrost/issues/380)
- **Status:** Implemented (`src/Bifrost.Agents.AgentFramework`)

## Overview

Applications hosting `Microsoft.Agents.AI` (`AIAgent` and `AgentSession`) on Bifrost previously wrote custom check-out stores, session serialization glue, per-session fairness wiring, and ad-hoc idempotency tables (`samples/Bifrost.AgentFramework` and `samples/Bifrost.ManagedWork`). `LevelUp.Bifrost.Agents.AgentFramework` eliminates that boilerplate while keeping Bifrost's workflow compiler, durable PostgreSQL runtime, and self-contained ontology free of unnecessary dependencies.

## Design Answers to `#380`

### 1. Package Shape

**Decision:** Ship an opt-in adapter package `LevelUp.Bifrost.Agents.AgentFramework` (`src/Bifrost.Agents.AgentFramework`) referencing `LevelUp.Bifrost`, `LevelUp.Bifrost.Agents`, and `Microsoft.Agents.AI` (`1.28.0`).

- `LevelUp.Bifrost.Agents` remains pinned to the minimal `Microsoft.Extensions.AI` (`10.5.2`) surface.
- `Microsoft.Agents.AI` `1.28.0` transitively pulls `Microsoft.Agents.AI.Abstractions`, `Microsoft.Extensions.AI` `10.11.0`, `Microsoft.Extensions.AI.Evaluation` `10.11.0`, `Microsoft.Extensions.Compliance.Abstractions`, `Microsoft.Extensions.VectorData.Abstractions`, and `Microsoft.ML.Tokenizers`. Isolating those transitive packages in `LevelUp.Bifrost.Agents.AgentFramework` keeps non-MAF consumers lean.
- `LevelUp.Bifrost.Agents.AgentFramework` takes zero dependency on `Npgsql`, `Marten`, `Wolverine`, `Quartz`, or `LevelUp.Bifrost.Durable`. The same `DurableAgentRunner` executes identically under `LocalDispatcher` / `LocalWorkflowRunner` and `LevelUp.Bifrost.Durable` PostgreSQL workers.

### 2. DSL and Execution Surface

**Decision:** Host `AIAgent` turns as typed `Job<AgentTurnEnvelope, AgentTurnOutcome>` dispatches inside canonical `Workflow<TState>` plans (`this.Dispatch(...)`) and standalone keyed pools (`WorkerBindings.BindDurableAgent(...)`), paired with `IChatClient.CreateDurableAIAgent(...)`.

- Workflow declarations stay in domain terms (`Dispatch`, `AwaitSignal`, `Delay`, `Approve`) rather than framework-specific node types (`U-4`).
- Every shipped class and record in `Bifrost.Agents.AgentFramework` is `sealed` (`U-6`).

### 3. Session State Placement

**Decision:** Support two complementary session continuity modes through `AgentTurnEnvelope`:

1. **Inline immutable workflow state (`U-7`, default for `Workflow<TState>`):** `Workflow<TState>` passes `state.SessionJson` via `AgentTurnEnvelope.FromSessionJson(...)` and applies `outcome.SerializedSessionJson` in a pure `Apply` reducer (`state with { SessionJson = outcome.SerializedSessionJson }`). Marten persists the session snapshot atomically alongside the workflow state document under the workflow generation fence. Failed or timed-out attempts never advance the workflow cursor, so prior session state remains untouched.
2. **External leased session store (`IDurableAgentSessionStore`):** Standalone pool consumers (or workflows with large multi-megabyte transcripts) omit `AgentTurnEnvelope.SerializedSession` and configure `DurableAgentRunnerOptions.SessionStore` (backed in-process by `InMemoryDurableAgentSessionStore` or by an application database store). `CheckOutAsync`, `CommitAsync`, and `ReleaseAsync` enforce single-writer exclusivity per `(Tenant, SessionId)`.

### 4. Durability and Sub-Turn Idempotency

**Decision:** Route every model round-trip (`MemoizingAgentChatClient`) and every tool execution (`MemoizingAIFunction` and `BifrostAgentToolBridge`) through `JobAttemptContext.RunAsync<T>`.

- Bifrost preserves `JobAttemptContext.EffectId` across retries of a logical workflow visit or pool dispatch.
- When an `AIAgent.RunAsync` turn executes multiple model calls and tool invocations and faults mid-loop, the retry attempt replays completed `ChatResponse` turns (including `FunctionCallContent` call identifiers) and completed tool outputs from `IAttemptStepMemoizer` (`InMemoryAttemptStepMemoizer` locally, `PostgresAttemptStepMemoizer` on PostgreSQL) without re-billing the model or repeating external tool side effects.

### 5. Per-Session Ordering and Concurrency

**Decision:** Configure per-session single-flight execution declaratively on the `Pool` (`FairnessKey = new PoolKeySelector<TTurn>(...)`) and bind local pool limits with `BifrostAgentFrameworkExtensions.CreateSessionFairnessBinding(...)` (`FairnessKey = new(pendingCapacity, concurrency: 1)`).

- Concurrent turns across distinct tenants or distinct session keys execute in parallel up to pool and per-tenant limits.
- Bursts within a single session queue in FIFO order up to `pendingCapacity` and reject excess turns deterministically with `LocalAdmissionOutcome.FairnessKeyFull`.

### 6. Cancellation and Attempt Timeouts

**Decision:** Forward the Bifrost attempt `CancellationToken` (linking host shutdown and `AttemptTimeout`) into `AIAgent.RunAsync` and check `cancellationToken.ThrowIfCancellationRequested()` before `SerializeSessionAsync` and before `IDurableAgentSessionStore.CommitAsync`, while `ReleaseAsync` always runs in `finally`.

- A timed-out turn never commits mutated conversation messages to either `Workflow<TState>` or `IDurableAgentSessionStore`, and its session lease releases immediately so successor turns proceed cleanly.

### 7. Ontology and MCP Tool Binding (`U-2`)

**Decision:** Keep `Bifrost.Ontology` independent of `Microsoft.Agents.AI` and bridge tools at the `Microsoft.Extensions.AI` `AITool` / `AIFunction` boundary plus `BifrostAgentToolBridge`.

- MCP and Ontology MCP surfaces already project tools as `AIFunction` / `AITool` instances; `CreateDurableAIAgent(tools: ...)` wraps them in `MemoizingAIFunction` with zero `Bifrost.Ontology` dependency.
- Host tools requiring Bifrost `AgentAuthority` grants use `BifrostAgentToolBridge.ToAITools(...)`, which delegates through `AgentToolSession` so live `IAgentToolAuthorizer` checks, `IAgentToolAudit` decisions, and input/output byte limits still run on every retry even when the tool callback result is memoized.

### 8. Positioning Relative to `Microsoft.Agents.AI.DurableTask`

**Decision:** Position `LevelUp.Bifrost.Agents.AgentFramework` + `LevelUp.Bifrost.Durable` as a self-hosted PostgreSQL alternative to `Microsoft.Agents.AI.DurableTask` (Azure Durable Task Scheduler / Durable Functions), not a wrapper around Durable Task orchestrations.

- Teams running on PostgreSQL gain portable compiled service graphs, ontology action-calculus proofs, multi-tenant fairness queues, multi-visit async saga compensation, and sub-turn `JobAttemptContext.RunAsync` memoization without running an Azure Durable Task sidecar or task hub.

### 9. OpenTelemetry Correlation

**Decision:** Emit `ActivitySource` `"Bifrost.Agents.AgentFramework"` (`AgentFrameworkTelemetry`) with nested spans `"bifrost.agent_framework.turn"`, `"bifrost.agent_framework.chat"`, and `"bifrost.agent_framework.tool"`, registered in `BifrostAspireExtensions.ActivitySourceNames`.

- Spans automatically parent to the active Bifrost workflow and job `Activity.Current` and carry `bifrost.tenant`, `bifrost.invocation.id`, `bifrost.effect.id`, `bifrost.agent.session_id`, and `bifrost.memo.replayed` tags.

## Invariant Conformance (`U-1` .. `U-8`)

| Invariant | Conformance |
| --- | --- |
| **U-1** (Workflows lower to deterministic runtime spine) | `Workflow<TState>` lowers via `Bifrost.Generators` to portable `ServiceDefinition` graphs executed by `LocalWorkflowRunner` and `DurableCoordinator` (Wolverine + Marten). |
| **U-2** (Ontology is self-contained) | `ServiceRoleDependencyTests` verifies `Bifrost.Ontology` has zero `Microsoft.Agents.AI` or `Bifrost.Agents` references, and `Bifrost.Agents.AgentFramework` has zero storage or `Bifrost.Ontology` references. |
| **U-3** (MCP tracks 2026-07-28 spec) | Unchanged; MCP `AITool` projections compose through `WithBifrostStepMemoization`. |
| **U-4** (Concrete domain nomenclature) | Uses `Workflow<TState>`, `Dispatch`, `AwaitSignal`, `AgentTurnEnvelope`, `AgentTurnOutcome`, and `DurableAgentRunner`. |
| **U-5** (Diagnostic catalog single-source) | No hand-authored diagnostic codes introduced. |
| **U-6** (Sealed by default) | All concrete classes and records in `Bifrost.Agents.AgentFramework` are `sealed`. |
| **U-7** (Immutable workflow state) | `AgentTurnEnvelope`, `AgentTurnOutcome`, and `AgentSessionLease` are immutable records; inline session continuity updates `TState` via non-destructive `with` expressions. |
| **U-8** (Polyglot descriptor identity) | Preserved; portable job schemas (`agent.turn.envelope.v1`, `agent.turn.outcome.v1`) remain language-neutral JSON contracts. |
