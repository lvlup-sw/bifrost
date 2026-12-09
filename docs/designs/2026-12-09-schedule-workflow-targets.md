# Schedules that start workflows, occurrence history and generated bindings

Date: 2026-12-09. Status: built; plan below awaiting approval. Source: register gaps S1, S6 and S7 from the 4.1.0-rc.5 consumer host, carried over from `2026-12-09-rc5-consumer-gaps` (DR-11, DR-12's occurrence half, DR-13), which Reed split out to ship after the rest of that design. Precedent: D-8, D-11 and D-12 of that design were delegated with the defaults restated below.

## Problem

A consumer host on 4.1.0-rc.5 hit three schedule gaps that the rc.5 gaps PR leaves open:

- **S1.** A catalog schedule can only name a job (`IScheduledJob<TRequest>`). A host that wants a nightly *workflow* declares a throwaway job whose handler starts the workflow, which loses the occurrence's identity, its admission outcome and its exactly-once start.
- **S6.** The operator route can read one occurrence by id and the change log, but not page the occurrences of a schedule. `IWorkflowScheduleHistory.ReadHistoryAsync` already does this in process; nothing serves it on the wire.
- **S7.** A local host must hand-write `LocalScheduleBinding`s for every schedule. With none, `LocalDispatcher` throws `NotSupportedException` at start, even though the catalog already declares each schedule's target and `Input` projection.

## Invariants that apply

- **U-1.** The target kind is part of the compiled `ScheduleDefinition`, lowered by the generator; no runtime-only routing. Durable delivery stays inside `Bifrost.Durable`.
- **U-4.** Authoring words are domain words: a schedule has a *target*, which is a job or a workflow.
- **U-5.** The new compile-time refusal gets a stable id in the existing `BF*` family at the builder/emitter tier.
- **U-6, U-7.** New types are sealed; the generated bindings are internal and stateless.
- **U-9.** `IScheduledJob<TRequest>` becomes `IScheduleTarget<TRequest>` as a clean break (no `[Obsolete]` shim), tracked in the PublicAPI baselines. The wire change is additive and bumps the contracts version.

## Design & Rationale

### DR-1 A schedule can start a workflow (S1)

`IScheduledJob<TRequest>` becomes `IScheduleTarget<TRequest>`, implemented by `Job<TRequest, TResult>` and by the catalog's workflow declarations with `TRequest` = `TState`. `CatalogSchedule<TRequest>.Job` becomes `Target`. `ScheduleDefinition` gains a `Target` kind (`Job` or `Workflow`), written only when it is `Workflow`, so the graph digest of every existing catalog is unchanged. Each occurrence of a workflow schedule starts one run with the projected state through the normal start path, under the schedule's own principal with no start facts and without the host's start policy (D-1), including the rc.5 admission rule: when the run's first visit can't be admitted the start is `Full`, which defers the occurrence, or rejects it when the schedule rejects on full. The run identity is tenant = the schedule's tenant, scope `schedule-{key}-{occurrence id}`, generation 1 (D-8), so each occurrence is its own run and a replayed delivery is a duplicate start. The local runtime and the durable runtime both deliver it. The validator refuses a workflow target whose state schema does not match the `Input` projection's output with a new stable diagnostic id.

**Acceptance criteria:**
- Given a schedule that targets a workflow, when an occurrence is due, then exactly one run starts with the projected state, locally and durably, and a redelivered occurrence starts no second run.
- Given a catalog compiled before this change, when it compiles now, then its graph digest is unchanged.
- Given a workflow target whose state schema differs from the projection's output, when the catalog compiles, then it fails with the new diagnostic id.

### DR-2 Operators can page a schedule's occurrences (S6)

The operator route gains an `occurrences` action that pages `IWorkflowScheduleHistory.ReadHistoryAsync` for the authorized scope, with an optional status filter, a `limit` of 1 to 100 (default 50) and an opaque continuation cursor. The receipt carries the page newest first (nominal time, then occurrence id, both descending, matching the journal cursor; D-11) with each occurrence's id, generation, nominal time, disposition and work id, plus the next cursor. An empty or exhausted history returns outcome `Found` with an empty page and no cursor (D-12). A cursor that does not decode for this scope and filter is a 400. The TypeSpec change is additive; the generated C#, schemas and TypeScript are regenerated, and the wire contracts version is bumped.

**Acceptance criteria:**
- Given delivered occurrences, when an operator posts `occurrences`, then the receipt pages them newest first with their dispositions and work ids, and following the cursor returns the rest exactly once.

### DR-3 Local schedule bindings are generated (S7)

The generator emits an internal `{Catalog}ScheduleBindings` with `CreateLocal(...)` from each schedule's declared target and `Input` projection, and registers it for the catalog's service key. No `CreatePostgres(...)` is generated: `PostgresScheduleBindings` needs each job's deployment route (physical pool and limits), which the catalog does not declare, so durable hosts keep building it. A workflow schedule needs no route there. Local registration uses the generated bindings when the host passes none. The fail-closed throw stays for a hand-built manifest with schedules and no bindings.

**Acceptance criteria:**
- Given a catalog with schedules and no hand-written bindings, when a local host starts, then schedule delivery runs.
- Given a hand-built manifest with schedules and no bindings, when the dispatcher starts, then it still refuses.

## Technical design

- **Graph.** `ScheduleDefinition` gets `[JsonIgnore(WhenWritingDefault)] ScheduleTargetKind Target`. When it is `Workflow`, `Job` holds the workflow's key; the validator checks the workflow is declared, its state schema equals `Input.OutputSchema`, and the input schema is the occurrence schema. A job-target schedule serializes exactly as before.
- **Durable.** The scheduler's claim transaction stages the start with the coordinator's existing caller-transaction start (`StartProducerInCallerTransactionAsync`), so the occurrence settles and the run is written in one commit. The start's admission result maps to `Delivered`, `Deferred` or `Rejected` like a job admission. The delivery host must run the coordinator role; a host with an independent recovery session settles workflow occurrences for review, because a caller-owned start cannot run under that session (D-7).
- **Local.** A workflow occurrence starts the run on the host's `LocalWorkflowRunner` with the same run identity and settles `Delivered` when the run starts; the run continues in the background (D-2). The local runner has no start admission, so a local workflow occurrence is never `Full`.
- **Wire (S6).** `contracts/main.tsp`: `occurrences` joins `ScheduleOperatorActionV1`; the request gains `status?` and `cursor?`; the receipt gains `occurrences?: ScheduleOccurrenceV1[]` (max 100) and `nextCursor?`. The cursor is a base64url encoding of the journal cursor, bound to the scope and filter.

## Integration points

`Bifrost` core (schedule targets and definitions, validator, local delivery and registration), `Bifrost.Generators` (target kind, generated bindings, new diagnostic), `Bifrost.Durable` (scheduled start, Postgres bindings), `Bifrost.AspNetCore` (operator action), `contracts/` (wire), `docs/handoffs/` and `CHANGELOG.md`.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": ["DR-1", "DR-2", "DR-3"],
  "tasks": [
    {
      "id": "T-1",
      "title": "Compile a schedule whose target is a workflow",
      "implements": ["DR-1"],
      "blockedBy": [],
      "files": ["src/Bifrost/Services/Routes/CatalogDeclarations.cs", "src/Bifrost/Services/Routes/RouteDeclarations.cs", "src/Bifrost/Services/ScheduleDefinition.cs", "src/Bifrost/Services/ServiceBuilder.cs", "src/Bifrost/Services/Compilation/GraphValidator.cs", "src/Bifrost.Generators/Services/DeclarationInterpreter.Catalog.cs"],
      "testFiles": ["tests/Bifrost.Generators.Tests/Services/ServiceDeclarationTests.WorkflowSchedules.cs"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": ["A catalog schedule and a builder schedule that target the same workflow compile to the same graph digest.", "Existing catalog digest goldens are unchanged.", "A workflow target that is not included, or whose state schema differs from the projection's output, fails with BF112."],
      "instructions": "Run the generator tests with the tree-node filter for ServiceDeclarationTests and PortableInputCoverageTests.",
      "parallelizable": false
    },
    {
      "id": "T-2",
      "title": "Deliver workflow schedules locally from generated bindings",
      "implements": ["DR-1", "DR-3"],
      "blockedBy": ["T-1"],
      "files": ["src/Bifrost/Execution/Scheduling/LocalScheduleDelivery.cs", "src/Bifrost/Execution/LocalExecutionRegistration.cs", "src/Bifrost/Execution/BifrostRegistration.cs", "src/Bifrost.Generators/Services/ServiceDeclarationPipeline.ScheduleBindings.cs", "src/Bifrost/Execution/Scheduling/InMemoryWorkflowScheduleJournal.cs"],
      "testFiles": ["tests/Bifrost.Durable.Tests/ScheduleJournalTests.WorkflowTarget.cs"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": ["A local host with no hand-written bindings starts one workflow run per occurrence.", "A workflow schedule without a LocalWorkflowRunner fails when delivery is resolved.", "A hand-built manifest with schedules and no bindings still refuses."],
      "instructions": "Run ScheduleJournalTests in Bifrost.Durable.Tests with the tree-node filter.",
      "parallelizable": false
    },
    {
      "id": "T-3",
      "title": "Start one durable run per scheduled occurrence",
      "implements": ["DR-1"],
      "blockedBy": ["T-1"],
      "files": ["src/Bifrost.Durable/Workflow/Scheduling/PostgresScheduleDelivery.cs", "src/Bifrost.Durable/Workflow/Scheduling/PostgresWorkflowScheduleJournal.WorkflowStart.cs", "src/Bifrost.Durable/Workflow/Scheduling/PostgresWorkflowScheduleJournal.Delivery.cs", "src/Bifrost.Durable/Workflow/Scheduling/ScheduledVisitIssuer.cs"],
      "testFiles": ["tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ScheduledWorkflows.cs"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": ["Each delivered occurrence names exactly one run in scope schedule-{key}-{occurrenceId} with the projected state, and a second start for the same occurrence replays it.", "The run starts while the host's workflow start policy denies every caller."],
      "instructions": "Run WorkflowCoordinatorTests/*Schedul* and ScheduleJournalTests against PostgreSQL, with an independent recovery control cluster.",
      "parallelizable": true
    },
    {
      "id": "T-4",
      "title": "Page a schedule's occurrences on the operator route",
      "implements": ["DR-2"],
      "blockedBy": [],
      "files": ["contracts/main.tsp", "contracts/ScheduleOperatorRules.cs", "src/Bifrost.AspNetCore/ScheduleOperatorEndpoints.cs", "src/Bifrost.AspNetCore/ScheduleOccurrenceCursor.cs", "src/Bifrost/Services/Scheduling/ScheduleContracts.cs", "src/Bifrost.Durable/Workflow/Scheduling/PostgresWorkflowScheduleJournal.Operations.cs"],
      "testFiles": ["tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ScheduleOccurrences.cs"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "acceptance",
      "acceptance": ["Posting occurrences pages delivered occurrences newest first with dispositions and work ids, following the cursor returns the rest exactly once, and an empty history is Found with no cursor.", "A cursor that does not decode for the scope and filter is a 400."],
      "instructions": "Run ScheduleOperatorPagesOccurrencesNewestFirst for the in-memory and durable journals, and the contracts generation check.",
      "parallelizable": true
    }
  ],
  "decisions": [
    { "id": "D-1", "question": "S1: should a scheduled workflow start ask the host's start policy first?", "default": "No, the schedule is the grant.", "status": "answered", "answer": "A: no, the schedule is the grant. The run starts under the schedule's principal with empty facts.", "tier": "fork", "contrast": { "input": "A workflow schedule on a host whose IDurableWorkflowStartPolicy denies the schedule's tenant.", "optionA": "The run starts; the schedule's compiled declaration is the authority.", "optionB": "The start is refused and the occurrence settles for review." }, "appliesTo": ["DR-1", "T-3"], "round": 1 },
    { "id": "D-2", "question": "S1 locally: when is a workflow occurrence counted as delivered?", "default": "When the run starts.", "status": "answered", "answer": "A: when the run starts; the run continues in the background.", "tier": "fork", "contrast": { "input": "A local workflow occurrence whose run takes ten minutes.", "optionA": "The occurrence is Delivered as soon as the run starts.", "optionB": "The occurrence stays claimed until the run completes." }, "appliesTo": ["DR-1", "T-2"], "round": 1 },
    { "id": "D-3", "question": "S1: which run identity does an occurrence start?", "default": "Tenant of the schedule, scope schedule-{key}-{occurrenceId}, generation 1 (precedent D-8 of 2026-12-09-rc5-consumer-gaps).", "status": "delegated", "appliesTo": ["DR-1"], "round": 1 },
    { "id": "D-4", "question": "S6: in which order does a page run?", "default": "Newest first by nominal time, then occurrence id (precedent D-11).", "status": "delegated", "appliesTo": ["DR-2"], "round": 1 },
    { "id": "D-5", "question": "S6: what does an empty history return?", "default": "Found with an empty page and no cursor (precedent D-12).", "status": "delegated", "appliesTo": ["DR-2"], "round": 1 },
    { "id": "D-6", "question": "S7: does the generator also emit PostgreSQL schedule bindings?", "default": "No. Job routes are deployment settings the catalog does not declare, so durable hosts keep building PostgresScheduleBindings.", "status": "delegated", "appliesTo": ["DR-3"], "round": 1 },
    { "id": "D-7", "question": "S1 durably: what happens to a workflow occurrence on a host with an independent recovery session?", "default": "It settles for review with reason RecoveryProtected, because a caller-owned start cannot run under that session.", "status": "delegated", "appliesTo": ["DR-1", "T-3"], "round": 1 }
  ]
}
```
