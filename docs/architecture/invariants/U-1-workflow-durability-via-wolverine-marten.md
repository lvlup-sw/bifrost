# U-1: Workflows lower into portable service graphs and execute durably via pure-SQL Bifrost.Durable

Bifrost has one canonical workflow runtime. Authoring declarations (`[Service]` + `Workflow<TState>` or `Routes.WorkflowDefinition<TState>`) lower at compile time through `Bifrost.Generators` (`ServiceDeclarationPipeline`) into validated portable `ServiceDefinition` graphs and role manifests (`CoordinatorManifest`, `DispatcherManifest`, `WorkerManifest`). One planner, `WorkflowPlanner`, walks every graph. The embedded coordinator and the server commit each durable transition through the shared `WorkflowKernel` PostgreSQL protocol. Standalone jobs and application records use `DurableRecordStore`. Check 1.5 scans product sources for the single graph walk and rejects the retired coordinator store.

`LevelUp.Bifrost.Durable` takes zero `Marten` or `Wolverine` dependencies. All 11 `NodeKind`s, reverse `Compensation` unwinds, `WorkRerun`, caller-owned `NpgsqlTransaction` admissions/signals (via PostgreSQL `SAVEPOINT`s), and terminal emission receipts execute natively in SQL across `EmbeddedWorkflowKernelService` (`Bifrost.Durable`) and `ServerWorkflowRuntime` (`Bifrost.Server`). External Wolverine PostgreSQL transactional outbox delivery (`End.Emit` via `DatabaseEnvelopeTransaction` + `DurabilityAgent`) and inbound Wolverine envelope deduplication live exclusively in the opt-in adapter package `LevelUp.Bifrost.Durable.Wolverine`. Ordered delivery from PostgreSQL to RabbitMQ lives in the second opt-in adapter, `LevelUp.Bifrost.Durable.RabbitMQ`. No product project references either adapter, so none takes Wolverine transitively.

Core authoring (`src/Bifrost`) and `src/Bifrost.Durable` take zero `Wolverine` or `Marten` dependencies; `Marten` is absent from `src/` and `Directory.Packages.props`; `Bifrost.Durable` takes zero `Bifrost.Platform.Contracts` dependencies; and no hand-authored `: Saga` class or ad-hoc `*SagaStore` exists anywhere in the repository.

BFI001 names the stores that execute SQL. The carrier lease lives in the allocator, so the table inventory covers every partial file of `PostgresAllocator`. It also covers `PostgresAttemptStepMemoizer` and the standalone `DurableRecordSession`. The workflow inventory rejects a kernel writer whose owner does not list that table.

## Acceptance questions

- Does the proposal introduce durable workflow state outside `Bifrost.Durable`'s `LevelUp.Bifrost.Schema` PostgreSQL tables (`bifrost_server.*` and `bifrost_allocation.*`)?
- Does any project under `src/` reference `Marten`, or does any project under `src/` other than the adapters `src/Bifrost.Durable.Wolverine` and `src/Bifrost.Durable.RabbitMQ` reference `Wolverine`, or does a product project reference one of those adapters?
- Does an embedded workflow path bypass `DurableCoordinator` or violate caller-transaction `SAVEPOINT` or `ITerminalOutboxEmitter` atomicity?
- Does it declare a class deriving from Wolverine's `Saga` or introduce a parallel workflow runtime or `*SagaStore`?
- Do new workflow primitives lower through `ServiceDeclarationPipeline` into `WorkflowDefinition` / `WorkflowTransitionTable` and execute identically across `LocalWorkflowRunner`, `DurableCoordinator` (`EmbeddedWorkflowKernelService`), and `ServerWorkflowRuntime`?

## Repo-grounded checks

- `src/Bifrost.Generators/Services/ServiceDeclarationPipeline.cs` — compiles `[Service]` and `[IncludesWorkflow]` declarations into role manifests and typed handles
- `src/Bifrost.Durable/Workflow/DurableCoordinator.cs` — durable continuation, kernel start/continuation routing, child calls, forks, approvals, signals, and compensation over PostgreSQL
- `src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.cs` — shared set-based PostgreSQL workflow kernel owned by `Bifrost.Durable` and versioned by `Bifrost.Schema`
- `src/Bifrost.Durable/Bifrost.Durable.csproj` — zero `Marten.*` or `Wolverine.*` `PackageReference` entries
- `src/Bifrost.Durable.Wolverine/Bifrost.Durable.Wolverine.csproj` and `src/Bifrost.Durable.RabbitMQ/Bifrost.Durable.RabbitMQ.csproj` — the only product projects referencing `WolverineFx.*`, and referenced by no other product project

## Cross-cutting overlap

**axiom_overlap:** `DIM-6` (primary, Architecture — dependency direction) · `DIM-1` (Topology — which components compose at runtime)

## Severity guide

- **HIGH:** A file declares `: Saga` or an ad-hoc `*SagaStore`; any `src/` project adds a `Marten` `PackageReference` or any `src/` project outside the adapters `src/Bifrost.Durable.Wolverine` and `src/Bifrost.Durable.RabbitMQ` adds a `Wolverine` `PackageReference`, or a product project references one of those adapters; a parallel workflow runtime bypasses `ServiceDeclarationPipeline` and `DurableCoordinator`; or workflow-kernel tables are accessed outside `Bifrost.Schema`, `Bifrost.Durable`, and `Bifrost.Server`.
- **MEDIUM:** A workflow construct executes in `LocalWorkflowRunner` without a matching durable transition in `DurableCoordinator` / `WorkflowKernel` (or vice versa), or produces divergent state/outcome/history across runtimes.
- **LOW:** Documentation refers to legacy generated `: Saga` classes or states that `LevelUp.Bifrost.Durable` requires Marten or Wolverine.
