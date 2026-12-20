# Implementation Plan: Portable Workflows on the Bifrost .NET Runtime

17 December 2026 · Implementation plan · Baseline [`f734c161`](https://github.com/lvlup-sw/bifrost/commit/f734c161f28e7af9e1ca45ca0f1ab29329b95bed) · Design source: Charter `art_D14HPABMNZBMZ2B76ZYTYJ7WJM` (Revision 8, `sha256:26d3b906`)

## 1. Objective & Scope

Deliver portable, polyglot (C# and TypeScript) workflows executed natively by the Bifrost .NET runtime (`Bifrost.Durable` embedded and `Bifrost.Server` managed) over the PostgreSQL `WorkflowKernel`, without duplicating orchestration logic across languages or introducing remote per-expression callbacks.

### Architectural Pillars (Locked from Revision 8)
1. **Single Canonical IR (`ServiceDefinition v4`):** Evolve the executable service graph contract in TypeSpec under `src/Bifrost.Platform.Contracts/` with **RFC 8785 (JCS)** canonicalization + `i64`/fixed-scale `decimal` string encoding. `WorkflowDefinitionV1` remains a derived static projection for ontology/governance.
2. **Symmetric Polyglot Authoring:** Roslyn lambda-subset lowering in `Bifrost.Generators` (with stable `AGWF*` diagnostics) + strongly typed fluent expression builder in a new TypeScript SDK (`@lvlup-sw/bifrost`), plus declarative-only schema adapters in the closed expression IR.
3. **Micro-Optimized Decision Engine:** Flat immutable bytecode `CompiledPlan` (`Instruction[]` + resolved jump indices + UTF-8 `FieldPath[]` + reverse `NodeKeyMap`), single-flight byte-bounded plan cache, and a zero-allocation, bounded-gas Expression VM (`1,024` ops, depth `32`, width `256`, `256 KiB` state).
4. **Unified 3-Lane Kernel & `apply_wait_inputs_v2`:** Array-batched PL/pgSQL function wired into `WorkflowKernel`'s Continuation CAS Lane (≤128 runs/WAL flush) and usable as a 1-element array inside caller-owned `NpgsqlTransaction`s. Enforces canonical scope sort before locking, one global lock order (`generation → workflow_run → visit → input`), `VOLATILE` fresh post-lock snapshots, single-query cold IR bundle reads, and **snapshot-on-stale rejection** — achieving **0 ms DB lock hold during VM evaluation**, **1 RT** on same-pool handoffs / early buffering, and **2 RTs** on steady-state, cold-plan, and contended stale retries.
5. **Zero-DB-Hot-Path Capability Routing:** Tenant-scoped, versioned capability manifests cached via `ServerDeploymentRegistry`'s `TenantFingerprintSql` + `LISTEN bifrost_pool_wake` invalidation pattern.

### Explicit Non-Goals
- No Node.js orchestration runtime, WASM engine, native bridge, separate compiler microservice, new message broker, or distributed cache.
- No mutable cross-replica run-snapshot cache for approvals or signals.
- No removal of legacy `BindingReference` / `B1` / `B2` paths for already-pinned legacy runs.

---

## 2. PR Stack & Delivery Map

Per repository PR-shape rules (`≤150` changed files per PR, pure docs layers, minimal stack depth), deliver the full scope as **6 staged PRs** (each independently verifiable and safely rollable behind feature flags):

| Stage / PR | Scope | Primary Projects Touched | Est. Effort |
| --- | --- | --- | --- |
| **Stage 1** | `ServiceDefinition v4` TypeSpec contract, RFC 8785 JCS canonicalizer, diagnostics, cross-SDK fixtures | `Bifrost.Platform.Contracts`, `Bifrost.Contracts.Codegen`, `Bifrost` | 2–3 eng-weeks |
| **Stage 2** | Flat bytecode `CompiledPlan`, single-flight bounded cache, zero-alloc bounded-gas Expression VM, Roslyn lambda-subset lowering | `Bifrost`, `Bifrost.Generators`, `Bifrost.Services.Tests`, `Bifrost.Generators.Tests` | 4–5 eng-weeks |
| **Stage 3** | Batched `apply_wait_inputs_v2` PL/pgSQL migration, unified lock order, snapshot-on-stale, Continuation CAS Lane wiring, embedded & server adapters | `Bifrost.Schema`, `Bifrost.Durable`, `Bifrost.Server`, `Bifrost.Durable.Tests`, `Bifrost.Server.Tests` | 3–4 eng-weeks |
| **Stage 4** | Immutable PostgreSQL Program Registry, atomic active pointers, single-query cold IR bundle recovery, declarative schema adapters | `Bifrost.Schema`, `Bifrost.Durable`, `Bifrost.Server`, `Bifrost.Durable.Tests`, `Bifrost.Server.Tests` | 3–4 eng-weeks |
| **Stage 5** | TypeScript SDK (fluent expression builder, Zod validators, publisher, client, HTTP/2 worker adapter) + cached tenant capability routing | `sdk/typescript` (new), `Bifrost.Server`, `Bifrost.Server.Sdk`, `tests/Bifrost.Server.Tests` | 4–5 eng-weeks |
| **Stage 6** | Mixed-language acceptance suite, PG16 paired benchmarks, Npgsql wire-trace gates, telemetry/alerts, rollout & rollback runbooks | `tests/Bifrost.Scenarios`, `benchmarks/`, `docs/src/content/docs/`, `docs/operations/` | 2–3 eng-weeks |

**Total estimated effort:** 18–24 engineer-weeks (12–15 calendar weeks with 2 parallel tracks: Stage 5 TS authoring/worker SDK can start in parallel once Stage 1 contracts merge).

---

## 3. Architectural Constraints & Invariants

Every stage must satisfy [U-1 through U-9](../architecture/invariants/README.md):
- **U-1 (Pure-SQL Durability):** Zero Marten or Wolverine references in `src/Bifrost`, `src/Bifrost.Durable`, `src/Bifrost.Schema`, or `src/Bifrost.Server`. All durable workflow state, program registry rows, and receipts live in `LevelUp.Bifrost.Schema` PostgreSQL tables.
- **U-2 / U-3 (Ontology & MCP):** Ontology remains analyzer-only and consumes workflow descriptors one way; MCP protocol currency (2026-07-28) is untouched.
- **U-4 – U-9 (API, Diagnostics, Polyglot Identity):** Concrete domain nomenclature, sealed public types, immutable state records, stable `AGWF*` / `BF*` diagnostics registered in `AgwfCatalog.tsp`, zero CLR `System.Type` names in portable IR identities, and updated `PublicAPI.*.txt` baselines (priority review path).

---

## 4. Detailed Stage-by-Stage Implementation Plan

### Stage 1 — Canonical Contract (`ServiceDefinition v4`) & RFC 8785 JCS

**Goal:** Freeze the portable workflow IR, closed v1 expression AST schema, capability manifest contract, and cross-language digest vectors.

1. **TypeSpec Sources (`src/Bifrost.Platform.Contracts/`):**
   - Add `Workflow/ServiceDefinitionV4.tsp` defining:
     - `ServiceDefinitionV4` (`formatVersion: "4.0"`, `semanticsVersion`, `serviceKey`, `workflows`, `imports`, `schemas`, `adapters`, `requiredFeatures`).
     - `PortableExpressionV1` discriminated union covering all v1 operators:
       - Navigation & nullability: `field`, `index`, `exists`, `isNull`, `coalesce`.
       - Typed comparisons: `eq`, `ne`, `lt`, `le`, `gt`, `ge` over `i64` (decimal string), `decimal` (fixed-scale string), `string`, `bool`.
       - Checked arithmetic: `add.i64`, `sub.i64`, `add.dec`, `sub.dec`.
       - Boolean logic: `and`, `or`, `not`.
       - Temporal: `now`, `addDuration`, `compareTs`.
       - Immutable state updates: `setField`, `removeField`, `mergeObject`, `appendBounded`.
     - `PortableSchemaAdapterV1` (declarative `sourceSchemaDigest → targetSchemaDigest` projection expression).
     - `CapabilityManifestV1` (`tenant`, `jobKey`, `jobVersion`, `requestSchemaDigest`, `outcomeSchemaDigest`, `poolKey`, `effectPolicy`).
   - Register new diagnostics in `Diagnostics/AgwfCatalog.tsp` for non-portable C# lambda constructs, unbounded loops, unknown expression ops, and schema-digest mismatches.
   - Regenerate C# records (`Generated/*.g.cs`), JSON Schemas (`schemas/`), Zod validators, and `docs/diagnostics/agwf.md` via `src/Bifrost.Contracts.Codegen/`.
2. **RFC 8785 (JCS) Canonicalizer (`src/Bifrost/Services/Canonicalization/`):**
   - Implement `Rfc8785CanonicalJson.cs`: strict UTF-8 parser rejecting duplicate keys, normalizing numbers per JCS (rejecting unencoded unsafe integers where `i64` string is required), sorting object keys by UTF-16 code unit order per RFC 8785, and computing lowercase 64-hex SHA-256 `GraphDigest`.
   - Maintain backward compatibility: `ServiceDefinition` v3 continues using its existing digest routine so legacy runs are unaffected.
3. **Cross-SDK Conformance Fixtures (`src/Bifrost.Platform.Contracts/fixtures/v4/`):**
   - Author golden fixtures (valid invoice workflow, 6-op branch/loop, declarative schema adapter, invalid duplicate-key, overflow `i64`, missing required field, unknown feature flag) with expected canonical JCS bytes and SHA-256 digests.
4. **Stage 1 Verification:**
   - `dotnet test tests/Bifrost.Platform.Contracts.Tests` and `tests/Bifrost.Architecture.Tests`.
   - Node/TypeScript Zod + JCS fixture test verifying bit-identical canonical bytes and digests against .NET.

---

### Stage 2 — Compiler, Flat Bytecode `CompiledPlan`, Expression VM & Roslyn Lowering

**Goal:** Compile `ServiceDefinition v4` into a flat bytecode plan, execute all 11 workflow primitives in a zero-allocation bounded-gas VM, and lower C# lambdas via Roslyn.

1. **Flat Bytecode Plan (`src/Bifrost/Execution/Portable/`):**
   - `CompiledPlan.cs`: immutable value-type `Instruction[]` array, resolved `int` jump targets, pre-split UTF-8 `FieldPath[]` token table, pre-compiled JSON Schema validators, and `NodeKeyMap` reverse index (`int pc → string nodeKey`).
   - `PortablePlanCompiler.cs`: lowers validated `ServiceDefinitionV4` (via `ServiceCompiler`) into `CompiledPlan`. Verifies static type compatibility, loop upper bounds (≤256), AST depth (≤32), and closed operator set before emitting bytecode.
   - `CompiledPlanCache.cs`: bounded single-flight cache keyed by `(TenantIsolationDomain, GraphDigest, SemanticsVersion, PlanFormatVersion)` with `Lazy<Task<CompiledPlan>>` miss coalescing, global + per-tenant byte caps, LRU eviction of unreferenced plans, and ref-counted pinning while in use.
2. **Zero-Allocation, Bounded-Gas Expression VM (`src/Bifrost/Execution/Portable/PortableDecisionEngine.cs`):**
   - Implement `Advance(CompiledPlan plan, RunSnapshot snapshot, WorkflowInput input, RecordedFacts facts) → TransitionProposal | DecisionError`.
   - Stack/register VM reading UTF-8 JSON spans (`ReadOnlySpan<byte>` / `Utf8JsonReader`) and writing transformed state into a pooled `ArrayBufferWriter<byte>` (`Utf8JsonWriter`). Zero intermediate `JsonObject` allocations per node.
   - Enforce hard v1 gas limits: max `1,024` instructions/transition, max depth `32`, max collection/fork width `256`, max state/proposal payload `256 KiB`. Exhaustion returns deterministic `DecisionError(ProgramDigest, NodeKey, InstructionIndex, LimitKind)`.
   - Cover all 11 primitives (`Step`, `Branch`, `Loop`, `Dispatch`, `Sleep`, `Signal`, `Approval`, `Subworkflow`, `Fork`, `Join`, `End`) plus retry and reverse-order compensation policies.
3. **Roslyn Lambda-Subset Lowering (`src/Bifrost.Generators/Services/`):**
   - Add `PortableExpressionLowerer.cs` to `ServiceDeclarationPipeline.cs`: translates checked C# lambda expressions (property access, null-coalescing `??`, comparisons, checked `+`/`-`, boolean `&&`/`||`/`!`, record `with` expressions, `TimeSpan` additions) into `PortableExpressionV1` AST nodes.
   - Emit `AGWF*` diagnostics with exact `Location` spans for unsupported C# constructs (closures, method calls, LINQ, floating-point comparisons) when a workflow is marked portable; keep legacy delegate binding intact for non-portable workflows.
4. **Stage 2 Verification:**
   - Differential test harness in `tests/Bifrost.Services.Tests/PortableDecisionEngineDifferentialTests.cs`: run identical workflows (1, 6, and 100 pure nodes; all 11 primitives; retry + compensation) through legacy `ContinuationPlanner` and `PortableDecisionEngine`, asserting identical next state, cursor, loop counters, and ordered `DispatchIntent`s.
   - Allocation benchmark verifying zero per-node heap allocations during `Advance()`.
   - Roslyn generator tests in `tests/Bifrost.Generators.Tests/Services/PortableLambdaLoweringTests.cs` covering valid lowerings and every `AGWF*` rejection case.

---

### Stage 3 — Batched `apply_wait_inputs_v2` & Unified Kernel Lock Protocol

**Goal:** Eliminate the 6–8 RT mid-transaction lock-holding approval/signal paths in `EmbeddedWorkflowKernelStore.SignalsAndApprovals.cs`, unify lock ordering across all writers, and wire `ApplyWorkflowInputs` into `WorkflowKernel`'s Continuation CAS Lane.

1. **Additive Schema Migration (`src/Bifrost.Schema/Workflow/Migrations/20261217000001_BatchedWaitInputsV2.cs`):**
   - Create `bifrost_server.read_workflow_snapshot_v1(p_tenant, p_wf, p_ver, p_scope, p_known_digests text[])`: single non-locking query returning run state, revision, generation, pinned `graph_digest`, active visit (approval/signal/sleep), relevant buffered input evidence, and (when `graph_digest <> ALL(p_known_digests)`) the canonical IR bundle from the registry.
   - Create `VOLATILE` PL/pgSQL function `bifrost_server.apply_wait_inputs_v2(p_batch jsonb)`:
     - **Canonical sort:** Sort batch items by `(tenant, workflow_name, workflow_version, scope)` before acquiring any row locks to guarantee deadlock freedom across concurrent batches.
     - **Unified lock order:** For each item: optional generation lock → `SELECT ... FROM bifrost_server.workflow_run ... FOR UPDATE` → active visit row (`workflow_approval` / `workflow_signal_cursor`) → input/buffer row.
     - **Fresh post-lock snapshot:** Perform counterpart lookups (buffered signal vs. pending subscription) in a subsequent SQL statement after locking `workflow_run FOR UPDATE`.
     - **Duplicate-first resolution:** Check scoped receipt (`(ticket, decisionId)` or `(run, generation, signalName, deliveryId)`) *before* revision/visit CAS. Matching evidence returns `Duplicate(originalReceipt)`; conflicting reuse returns `Conflict`.
     - **Snapshot-on-stale rejection:** On revision/visit mismatch, return `Stale` carrying the current run snapshot and active visit in the result row so the host skips a separate read RT on retry.
     - **Atomic commit:** Consume visit/input, retire timer, advance revision once, update `workflow_run` (preserving `fillfactor = 32` HOT updates), stage successor queue row / outbox entry, and insert receipt atomically.
   - Audit and align lock order in existing cancellation, rerun, timer expiry, and wait registration functions so no writer locks `workflow_approval` or `workflow_signal_cursor` before `workflow_run`.
2. **Kernel Lane & Host Integration (`src/Bifrost.Durable/Workflow/Kernel/` & `src/Bifrost.Server/`):**
   - Add `WorkflowKernel.WaitInputs.cs`: route standalone `ApplyWorkflowInputs` through the **Continuation CAS Lane** (batching up to 128 independent runs per WAL flush under existing microsecond pacing).
   - Wire caller-owned transactions (`DeliverSignalInCallerTransactionAsync`) to invoke `apply_wait_inputs_v2` with a 1-element JSON array on the caller's `NpgsqlTransaction`, preserving savepoint semantics.
   - Introduce `PortableTransitionAdapter` translating `TransitionProposal` into kernel slot, handoff (`hand_off_lease_v1` for same-pool; slot-release + target-pool enqueue for cross-pool), and `apply_wait_inputs_v2` envelopes.
   - Gate behind feature flags (`UseBatchedWaitInputsV2`) for independent rollout and shadow comparison.
3. **Stage 3 Verification:**
   - Extend `tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.KernelSignalsAndApprovals.cs` and `tests/Bifrost.Server.Tests/` with:
     - Npgsql protocol/command interceptor asserting **≤2 PG RTs** for steady-state, cold-plan, and stale-retry paths, **1 RT** for early signal buffering and same-pool handoff, and **0 ms** lock hold during VM evaluation.
     - Multi-session concurrency tests exercising overlapping batches (0 deadlocks), approval-vs-timeout exact deadline ties, signal-before-wait vs. wait-before-signal races, duplicate retries after lost replies, and caller-transaction rollback.

---

### Stage 4 — Immutable PostgreSQL Program Registry & Cold Recovery

**Goal:** Make every published portable program durably recoverable on disposable containers without the author process or startup re-registration.

1. **Additive Schema Migration (`src/Bifrost.Schema/Workflow/Migrations/20261217000002_PortableProgramRegistry.cs`):**
   - Tables in `bifrost_server`:
     - `portable_program` (`tenant`, `graph_digest` PK, `format_version`, `semantics_version`, `canonical_ir_jsonb` / `bytea` RFC 8785 bytes, `imports_jsonb`, `schemas_jsonb`, `adapters_jsonb`, `published_at`, `published_by`). Immutable (`UPDATE`/`DELETE` restricted while referenced).
     - `portable_program_pointer` (`tenant`, `service_key`, `workflow_key` PK, `active_graph_digest`, `activation_id`, `updated_at`) for atomic CAS activation (`WHERE active_graph_digest = $expected`).
     - `tenant_capability_manifest` (`tenant`, `job_key`, `job_version` PK, `request_schema_digest`, `outcome_schema_digest`, `pool_key`, `effect_policy`, `registered_at`).
   - Add `program_digest` + `program_format` columns (nullable for legacy runs) to `workflow_run` so `read_workflow_snapshot_v1` joins `portable_program` on cold miss in a single query.
2. **Registry Service & Publication API (`src/Bifrost.Durable/Workflow/Registry/` & `src/Bifrost.Server/`):**
   - `PostgresProgramRegistry.cs`: validates `ServiceDefinitionV4` via `PortablePlanCompiler`, verifies tenant capability allowlist, stores immutable RFC 8785 bytes, and performs CAS pointer activation.
   - Expose `POST /bifrost/v1/programs` (publish) and `POST /bifrost/v1/programs/{service}/{workflow}:activate` (CAS pointer move) on `Bifrost.Server`, and `PublishProgramAsync` on embedded `DurableWorkflowClient`.
   - Integrate declarative `PortableSchemaAdapterV1` execution in `PortableDecisionEngine` when an incoming signal or job outcome schema digest differs from the pinned program's expected digest.
3. **Stage 4 Verification:**
   - Empty-disk container restart test: publish v1 → start run → enter wait → publish & activate v2 → destroy all in-memory caches/host instances → boot fresh host → resume v1 in 2 PG RTs without any author call.
   - Verify missing/retired digest quarantines only affected runs and emits structured alert telemetry without silent version substitution.

---

### Stage 5 — TypeScript SDK & Zero-DB-Hot-Path Capability Routing

**Goal:** Deliver idiomatic TypeScript authoring, publication, client submission, and HTTP/2 worker hosting, paired with cached cross-pool routing in `Bifrost.Server`.

1. **TypeScript SDK (`sdk/typescript/`, published as `@lvlup-sw/bifrost`):**
   - **Authoring & Expressions:** Fluent typed workflow and expression builder over Zod schemas (`expr.field(...)`, `gtI64`, `exists`, `coalesce`, `addDuration`, `setField`), emitting canonical RFC 8785 `ServiceDefinition v4` JSON with local preflight validation.
   - **Client & Publisher:** `BifrostClient` supporting `publishProgram`, `activateProgram`, `startWorkflow`, `sendSignal`, `submitApproval`, and idempotent delivery-key retries.
   - **HTTP/2 Worker Runtime:** Worker host implementing `/bifrost/v1/discovery` (advertising `CapabilityManifestV1`), HTTP/2 job execution, streamed outcomes, deadline propagation, cancellation, memo/effect permit callbacks, Zod input/output validation, and typed error mapping. Zero PostgreSQL access required.
2. **Cached Capability Routing (`src/Bifrost.Server/ServerCapabilityRouter.cs`):**
   - Extend `ServerDeploymentRegistry` to index `tenant_capability_manifest` and compatible worker replica endpoints by `(tenant, jobKey, jobVersion, requestSchemaDigest, outcomeSchemaDigest)`.
   - Invalidate caches using the existing `TenantFingerprintSql` + `LISTEN bifrost_pool_wake` mechanism (0 DB queries on the hot path).
   - Enforce schema-digest match on resolution (fail loudly on schema drift); apply bounded backpressure / durable wait + alert when no compatible worker replica is online.
3. **Stage 5 Verification:**
   - Cross-language integration tests running C# and Node.js workers against the same `Bifrost.Server` instance (both TS-authored and C#-authored workflows).
   - Fault tests: schema mismatch rejection, worker crash mid-job, cancellation propagation, lost bank/provider receipt entering `ReviewRequired`.

---

### Stage 6 — Mixed-Language Qualification, Benchmarks & Production Rollout

**Goal:** Qualify performance, fault tolerance, and operational readiness before broad tenant enrollment.

1. **Mixed-Language Acceptance Gate (`tests/Bifrost.Scenarios/MixedLanguageInvoiceAcceptanceTests.cs`):**
   - Automated end-to-end test: TypeScript author publishes invoice workflow v1 and terminates → C# worker extracts `$1,500` → VM routes to finance approval → all server instances are replaced and v2 is activated → fresh replica cold-loads v1 + snapshot in 1 query, accepts approval (defeating racing timeout), dispatches payment to TypeScript worker → simulated lost bank reply halts run in `ReviewRequired` for reconciliation.
2. **Paired PG16 Benchmarks (`benchmarks/`):**
   - Same-host paired regression (baseline `f734c161` vs. Rev 8, ≥5 alternating rounds): gate at **≥97%** baseline median throughput and **≤10%** rise in p99 latency / CPU per run.
   - Cross-language benchmark (C# + Node.js workers, 1 KiB & 256 KiB state, loopback + injected RTT): verify zero per-expression RPCs and publish p50/p99, CPU by process, and cross-pool queue age.
   - Approval/signal burst benchmark comparing baseline 6–8 RTs against batched `apply_wait_inputs_v2` (≤2 RTs, 0 ms lock hold during eval).
3. **Observability, Docs & Rollout (`docs/`):**
   - Add OpenTelemetry trace attributes (`programDigest`, `runId`, `revision`, `visitId`, `attemptId`) and alert definitions (queue age, overdue timers, missing pinned versions, unresolved `ReviewRequired`, outbox lag, stale-rejection rate, plan-cache evictions).
   - Author operator rollout/rollback runbook in `docs/operations/portable-workflows-rollout.md` and developer guide in `docs/src/content/docs/guide/portable-workflows.md`.

---

## 5. Risks & Mitigations

| Risk | Impact | Mitigation |
| --- | --- | --- |
| Cross-SDK RFC 8785 digest drift | Cold-load hash verification failures or duplicate registry entries | Golden byte-for-byte JCS test vectors shared in `Bifrost.Platform.Contracts/fixtures/v4/` gated in CI for both .NET and Node.js. |
| Lock-order mismatch during staged rollout | Deadlocks between legacy and v2 writers on overlapping runs | Audit all writers in Stage 3; enforce canonical batch sort in `apply_wait_inputs_v2`; isolate v2 path behind per-tenant opt-in flag until all legacy writers align. |
| Roslyn lambda-subset gaps frustrate C# authors | Friction adopting portable workflows | Provide exact-span `AGWF*` diagnostics with concrete fix suggestions and keep legacy C# delegate workflows supported side-by-side. |
| Plan cache memory pressure under multi-tenant churn | OOM or compile thrashing | Per-tenant + global byte caps, single-flight miss coalescing, and metrics/alerts on eviction rate and compile latency. |
| Cross-pool mixed-language latency mistaken for regression | False benchmark failure | Keep same-pool `.NET` regression gates separate from cross-pool mixed-language qualification benchmarks. |

---

## 6. Verification Checklist (Full Program Exit)

- [ ] Stage 1: Bit-identical RFC 8785 canonical bytes & SHA-256 digests across C# and TypeScript golden fixtures.
- [ ] Stage 2: Differential parity across all 11 primitives; zero per-node heap allocations in `Advance()`; deterministic gas-limit diagnostics; Roslyn lambda-lowering tests green.
- [ ] Stage 3: Npgsql wire traces prove ≤2 PG RTs on steady/cold/stale approval & signal paths, 1 RT on handoff/early buffer, 0 ms lock hold during VM eval, and 0 deadlocks under concurrent overlapping batches.
- [ ] Stage 4: Empty-disk full-fleet restart resumes pinned v1 without author; standby failover + recovery drill green.
- [ ] Stage 5: TypeScript SDK publishes, starts, signals, approves, and executes jobs via HTTP/2 with zero DB access; capability routing uses 0 hot-path DB queries.
- [ ] Stage 6: Mixed-language invoice acceptance test passes in both authoring directions; paired PG16 regression meets ≥97% throughput / ≤10% p99 & CPU gates; `scripts/ci/fast-gates.sh` and `Bifrost.Architecture.Tests` green.
