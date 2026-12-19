# Record U-1 conformance for server mode and co-located continuation fusion

**Decision for #477 (S1, part of #461 and #396).** Runtime-registered service graphs in `Bifrost.Server` enter through `ServiceCompiler.CompileJson`, execute through the single `DurableCoordinator` via remote `IContinuationBindings` and `DurableFairnessBinding` adapters, and commit co-located step outcomes together with their successor continuation in one PostgreSQL transaction (`W3`, #466). Wolverine's transactional outbox remains the transport for split-role deployments, scheduled wakes, and external terminal emissions. [U-1 invariant](../architecture/invariants/U-1-workflow-durability-via-wolverine-marten.md) · [State-ownership design](../designs/2026-12-09-bifrost-state-ownership.md) · [Server deployment design](../designs/2026-12-08-bifrost-server-deployment.md)

## Context

Invariant `U-1` requires a single workflow compiler and a single durable execution runtime:

1. Authoring declarations lower into validated portable `ServiceDefinition` graphs and role manifests (`CoordinatorManifest`, `DispatcherManifest`, `WorkerManifest`).
2. Durable execution runs exclusively through `Bifrost.Durable` (`DurableCoordinator`, `DurableDispatcher`, `DurableOutcomeWriter`) over PostgreSQL allocation, Marten document storage, and Wolverine outbox messaging.
3. `src/Bifrost` takes zero `Wolverine.*` or `Marten.*` package dependencies, and no hand-authored `: Saga` class or parallel `*SagaStore` exists anywhere in the repository.

An early draft of the server deployment design (#397) assumed `Bifrost.Server` would need a new runtime IR interpreter saga and treated `469.0 jobs/s` from Act 2 of [`docs/research/2026-12-06-postgres-14k-dispatch-replay.md`](../research/2026-12-06-postgres-14k-dispatch-replay.md) as a `469 commits/s` (`2.1 ms`) single-commit `fsync` ceiling. Both assumptions require correction before Phase 3 server implementation begins.

## Decision

### 1. Runtime-registered graphs enter through `ServiceCompiler.CompileJson`

`Bifrost.Server` does not introduce a second workflow representation, a runtime saga generator, or a separate server validator. When a handler deployment registers portable service declarations, `Bifrost.Server` compiles the payload with `ServiceCompiler.CompileJson(string json, modules)` (`src/Bifrost/Services/Compilation/ServiceCompiler.cs`).

`CompileJson` runs the same graph normalization and validation pipeline as build-time C# source generation (`ServiceDeclarationPipeline`):

- `GraphValidator.Normalize` and `GraphValidator.Validate`
- `WorkflowValidator` and the `AGWF*` diagnostic catalog
- Deterministic canonical graph digest computation and emission of `WorkflowTransitionTable`, `CoordinatorManifest`, `DispatcherManifest`, and `WorkerManifest`

Ontology action-reference validation (`WorkflowActionReference`, `AGWF040`) is not part of `CompileJson`. It needs the ontology action catalog, which exists only at build time. A handler built with the .NET Handler SDK gets that check from the source generator. Registration does not check action references again, so a portable declaration from another toolchain registers without it.

A portable declaration that passes `CompileJson` at deployment registration produces the exact same graph digest and transition table as its C# `[Service]` counterpart.

### 2. Remote handlers sit behind the single `DurableCoordinator`

> **Superseded in part.** [The 2026-12-17 decision record](2026-12-17-portable-workflows-expression-language.md) limits `B1` and `B2` to catalogs that are not portable (R-3), reverses the pointer-only rule for portable catalogs (R-4) and corrects the statement that the server runs through `DurableCoordinator` (R-5).

Out-of-process handlers do not run a parallel coordinator. `Bifrost.Server` drives runtime-registered `ServiceDefinition` graphs through `DurableCoordinator` and `ContinuationPlanner` by supplying remote implementations of the existing binding seams:

- **Speculative step-completion continuations (`B1`):** On `POST /bifrost/v1/steps:execute`, the Handler SDK evaluates `ContinuationPlanner` and `DurableFairnessBinding` in-process immediately after `IJobHandler<TRequest, TResult>` completes and tags the precomputed continuation with `ExpectedRunRevision`.
- **Batched pure binding callbacks (`B2`):** For the eight workflow transition classes without a preceding step response (workflow start, external signal delivery or timeout, approval decision or timeout, sleep wake, subworkflow completion, fork-join final arrival, server-synthesized failure or compensation, and standalone submission policies) and for `B1` cursor-revision misses, `Bifrost.Server` invokes a remote `IContinuationBindings` / `DurableFairnessBinding` adapter over `POST /bifrost/v1/bindings:evaluate` outside any open PostgreSQL transaction, then commits under `(Generation, Revision)` compare-and-swap.
- **Compiler-emitted JSON Pointers (`B3-lite`):** Optional RFC 6901 pointers on `BindingReference` allow zero-hop extraction of single-property fairness or operation keys without introducing a user-authored wire expression language (`U-4`, `U-5`). Reversed for portable catalogs by [the 2026-12-17 decision record](2026-12-17-portable-workflows-expression-language.md) (R-4).

### 3. Co-located `Outcome -> Continuation` fusion satisfies `U-1`

When a host holds both `ServiceRole.Coordinator` and `ServiceRole.Dispatcher`—always true in `Bifrost.Server` and standard co-located embedded hosts—committing a step's allocator outcome, Marten/cursor state transition, and successor step lease or pending admission inside one PostgreSQL transaction (`W3`, `PostgresAllocator.FusedWorkflow.cs` and `DurableCoordinator.FusedContinuation.cs`) preserves `U-1`'s single PostgreSQL + Marten transactional boundary.

Omitting intermediate internal `DurableOutcomeMessage` and `DurableAdmissionMessage` outbox hops on the co-located hot path removes four to five redundant PostgreSQL commits per step without weakening durability or fencing:

- Every step outcome commits unconditionally under its active `(Tenant, WorkId, LeaseId)` fence.
- Cursor state and `workflow_run_cursor` advance atomically under `ExpectedRunRevision` compare-and-swap in the same PostgreSQL commit.
- Wolverine's transactional outbox remains the authoritative transport for **split-role topologies** (where `Dispatcher` and `Coordinator` run on separate hosts without co-located fusion), **scheduled timer and deadline wakes**, and **external application messages** emitted at named workflow `End` nodes (`TerminalEmission` in `DurableCoordinator.Terminal.cs`).

### 4. Correction to #397's per-step commit latency model

[`docs/designs/2026-12-08-bifrost-server-deployment.md`](../designs/2026-12-08-bifrost-server-deployment.md) previously derived a `2.1 ms` per-commit floor by reading Act 2 of [`docs/research/2026-12-06-postgres-14k-dispatch-replay.md`](../research/2026-12-06-postgres-14k-dispatch-replay.md) (lines 71–74) as `469 commits/s`.

That figure mixed `jobs/s` with `commits/s`:

- The Act 2 replay drained `20,000` jobs in `42.66 s` (`469.0 jobs/s`) while grouping four completions and four replacement admissions per transaction—**`0.25` synchronous commits per job** (`5,001` `XLogFlush` calls total, or **`117.2 commits/s`**), because four worker slots waited serially on round-trip transaction execution rather than saturating WAL `fdatasync`.
- Single-commit WAL flush cost must instead be taken from `pg_test_fsync` on the calibrated `E1` benchmark host ([`postgres-dispatch-2026-12-09-e1-host.json`](../architecture/benchmarks/postgres-dispatch-2026-12-09-e1-host.json), lines 30–50): a single 8 KB `fdatasync` completes in **`559.0 us/op` (`1,788.7 ops/s`, `~0.56 ms`)** (`fsync`: `558.0 us/op`, `1,793.3 ops/s`).
- Adding SQL execution for a fused single-flight step commit (`W3` + `W4`) puts an unbatched single-node PostgreSQL step commit at roughly `0.8 ms` (`~0.56 ms` `fdatasync` + `~0.24 ms` prepared SQL), while cross-run batching (`B <= 128`) amortizes `XLogFlush` across concurrent runs (`0.015–0.05` commits/step).

## Invariant conformance (`U-1` through `U-9`)

| Invariant | Conformance |
| --- | --- |
| **U-1** (`DurableCoordinator` spine, zero `: Saga`, zero Wolverine/Marten in `src/Bifrost`) | Preserved. Runtime graphs compile via `ServiceCompiler.CompileJson` in `src/Bifrost` (zero Wolverine/Marten references) and execute via `DurableCoordinator` in `Bifrost.Durable`. No `: Saga` class or parallel runtime is introduced. |
| **U-2** (`Bifrost.Ontology` self-contained) | Untouched; ontology packages gain no server or persistence dependencies. |
| **U-3** (MCP protocol revision) | Untouched. |
| **U-4** (Concrete workflow domain nomenclature) | Preserved; `ServiceDefinition` and handler SDK APIs retain workflow domain terms (`Workflow`, `Step`, `Dispatch`, `Approval`, `Signal`) with no graph-theory DSL leakage. |
| **U-5** (Three-tiered validation and stable diagnostic IDs) | Preserved; `ServiceCompiler.CompileJson` enforces the same graph-level `AGWF*` catalog at registration time that `Bifrost.Generators` enforces at compile time, except ontology action-reference validation (`AGWF040`), which requires the build-time ontology action catalog and runs in `Bifrost.Generators` during C# compilation. |
| **U-6** (Sealed-by-default public types) | Preserved across all server and SDK concrete types. |
| **U-7** (Immutable record workflow state) | Preserved; steps and bindings consume and produce immutable `StateEnvelope` snapshots fenced by `(Generation, Revision)`. |
| **U-8** (Polyglot ontology identity) | Preserved; runtime registration uses portable monikers and schema IDs rather than in-process `System.Type` assumptions. |
| **U-9** (Intentional public API and `PublicApiAnalyzers`) | Preserved; all new packable server and SDK assemblies carry `PublicAPI.Shipped.txt` and `PublicAPI.Unshipped.txt` baselines. |
