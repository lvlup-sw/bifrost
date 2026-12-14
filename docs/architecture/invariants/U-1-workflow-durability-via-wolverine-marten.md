# U-1: Workflows lower into portable service graphs and execute durably via Bifrost.Durable

Bifrost has one canonical workflow runtime. Authoring declarations (`[Service]` + `Workflow<TState>` or `Routes.WorkflowDefinition<TState>`) lower at compile time through `Bifrost.Generators` (`ServiceDeclarationPipeline`) into validated portable `ServiceDefinition` graphs and role manifests (`CoordinatorManifest`, `DispatcherManifest`, `WorkerManifest`). Durable execution runs exclusively through `Bifrost.Durable` (`DurableCoordinator`, `DurableDispatcher`, `DurableOutcomeWriter`), backed by PostgreSQL transactional allocation, Marten document storage, the versioned PostgreSQL workflow kernel (`WorkflowKernel` in `src/Bifrost.Durable/Workflow/Kernel/`), and Wolverine outbox messaging.

On embedded hosts, the PostgreSQL workflow kernel is a second run storage representation entered exclusively through `DurableCoordinator` and the compiled transition tables—never a parallel runtime. Kernel flush lanes commit on their own PostgreSQL connections outside caller-owned and Wolverine outbox transactions, so transitions requiring outbox atomicity or a caller-owned transaction stay on the Marten document and Wolverine outbox path.

Core authoring (`src/Bifrost`) takes zero `Wolverine` or `Marten` dependencies. `Bifrost.Durable` takes zero `Bifrost.Platform.Contracts` dependencies. No hand-authored `: Saga` class or ad-hoc `*SagaStore` exists anywhere in the repository.

## Acceptance questions

- Does the proposal introduce durable workflow state outside `Bifrost.Durable`'s PostgreSQL, Marten, and versioned workflow-kernel storage boundary?
- Does an embedded workflow path bypass `DurableCoordinator` or use a kernel flush lane for a transition that requires atomicity with a caller's transaction or a Wolverine outbox message?
- Does it declare a class deriving from Wolverine's `Saga` or introduce a parallel workflow runtime or `*SagaStore`?
- Does `src/Bifrost/Bifrost.csproj` take a direct `PackageReference` on `Wolverine.*` or `Marten.*`?
- Do new workflow primitives lower through `ServiceDeclarationPipeline` into `WorkflowDefinition` / `WorkflowTransitionTable` and execute identically across `LocalWorkflowRunner` and `DurableCoordinator`?

## Repo-grounded checks

- `src/Bifrost.Generators/Services/ServiceDeclarationPipeline.cs` — compiles `[Service]` and `[IncludesWorkflow]` declarations into role manifests and typed handles
- `src/Bifrost.Durable/Workflow/DurableCoordinator.cs` — durable continuation, kernel start/continuation routing, child calls, forks, approvals, and multi-visit rollback over PostgreSQL + Marten + Wolverine
- `src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.cs` — shared set-based PostgreSQL workflow kernel owned by `Bifrost.Durable` and versioned by `Bifrost.Schema`
- `src/Bifrost/Bifrost.csproj` — zero `Wolverine.*` or `Marten.*` `PackageReference` entries

## Cross-cutting overlap

**axiom_overlap:** `DIM-6` (primary, Architecture — dependency direction) · `DIM-1` (Topology — which components compose at runtime)

## Severity guide

- **HIGH:** A file declares `: Saga` or an ad-hoc `*SagaStore`; `src/Bifrost` adds a Wolverine or Marten `PackageReference`; a parallel workflow runtime bypasses `ServiceDeclarationPipeline` and `DurableCoordinator`; workflow-kernel tables are accessed outside `Bifrost.Schema`, `Bifrost.Durable`, and `Bifrost.Server`; or a kernel lane is used where caller-transaction or Wolverine outbox atomicity is required.
- **MEDIUM:** A workflow construct executes in `LocalWorkflowRunner` without a matching durable transition in `DurableCoordinator` (or vice versa), or produces divergent state/outcome/history between the Marten document path and the workflow kernel.
- **LOW:** Documentation refers to legacy generated `: Saga` classes instead of compiled role manifests and `DurableCoordinator`.
