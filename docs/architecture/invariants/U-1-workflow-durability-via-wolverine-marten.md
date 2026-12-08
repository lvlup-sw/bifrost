# U-1: Workflows lower into portable service graphs and execute durably via Bifrost.Durable

Bifrost has one canonical workflow runtime. Authoring declarations (`[Service]` + `Workflow<TState>` or `Routes.WorkflowDefinition<TState>`) lower at compile time through `Bifrost.Generators` (`ServiceDeclarationPipeline`) into validated portable `ServiceDefinition` graphs and role manifests (`CoordinatorManifest`, `DispatcherManifest`, `WorkerManifest`). Durable execution runs exclusively through `Bifrost.Durable` (`DurableCoordinator`, `DurableDispatcher`, `DurableOutcomeWriter`), backed by PostgreSQL transactional allocation, Marten document storage, and Wolverine outbox messaging.

Core authoring (`src/Bifrost`) takes zero `Wolverine` or `Marten` dependencies. No hand-authored `: Saga` class or ad-hoc `*SagaStore` exists anywhere in the repository.

## Acceptance questions

- Does the proposal introduce durable workflow state outside `Bifrost.Durable`'s PostgreSQL and Marten transaction boundary?
- Does it declare a class deriving from Wolverine's `Saga` or introduce a parallel workflow runtime or `*SagaStore`?
- Does `src/Bifrost/Bifrost.csproj` take a direct `PackageReference` on `Wolverine.*` or `Marten.*`?
- Do new workflow primitives lower through `ServiceDeclarationPipeline` into `WorkflowDefinition` / `WorkflowTransitionTable` and execute identically across `LocalWorkflowRunner` and `DurableCoordinator`?

## Repo-grounded checks

- `src/Bifrost.Generators/Services/ServiceDeclarationPipeline.cs` — compiles `[Service]` and `[IncludesWorkflow]` declarations into role manifests and typed handles
- `src/Bifrost.Durable/Workflow/DurableCoordinator.cs` — durable continuation, child calls, forks, approvals, and multi-visit rollback over Marten + Wolverine + PostgreSQL
- `src/Bifrost/Bifrost.csproj` — zero `Wolverine.*` or `Marten.*` `PackageReference` entries

## Cross-cutting overlap

**axiom_overlap:** `DIM-6` (primary, Architecture — dependency direction) · `DIM-1` (Topology — which components compose at runtime)

## Severity guide

- **HIGH:** A file declares `: Saga` or an ad-hoc `*SagaStore`; `src/Bifrost` adds a Wolverine or Marten `PackageReference`; a parallel workflow runtime bypasses `ServiceDeclarationPipeline` and `DurableCoordinator`.
- **MEDIUM:** A workflow construct executes in `LocalWorkflowRunner` without a matching durable transition in `DurableCoordinator` (or vice versa).
- **LOW:** Documentation refers to legacy generated `: Saga` classes instead of compiled role manifests and `DurableCoordinator`.
