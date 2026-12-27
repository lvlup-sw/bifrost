---
title: "Workflow route syntax"
description: "Author the portable service model in C# with catalog properties, typed nodes and named transitions."
---

A top-level static partial class marked with `[Service(key)]` declares a portable service. Its static properties describe the catalog. Include each workflow with `[IncludesWorkflow(typeof(TWorkflow))]`. A service can contain jobs and schedules without any workflows, or consist entirely of module pins. For collection expressions, use the [plan guide](/bifrost/guide/workflow-routes/). Both forms compile to a portable graph.

## Catalog properties

| Declaration | Configuration |
|---|---|
| `ServiceOptions` | One optional property. Set `NormalizationVersion`, `RequiredCapabilities`, `RoleContracts` and `Imports`. Each role contract specifies the role, schema version and capabilities. Each module reference specifies a versioned key and its pinned digest. |
| `Pool(key)` | Set `Ordering` to a `PoolOrdering` value, `PerTenantConcurrency`, and `PendingCapacity` with `Default`, `Minimum` and `Maximum`. Use `Tenant` and `FairnessKey` for optional dispatcher bindings. Each takes a `new PoolKeySelector<TInput>(inputSchema, select)` with a named static method returning a string. `PerTenantConcurrency` is 1 when you do not set it. The in-process dispatcher applies it. A durable host applies `AllocationLimits.PerTenant` of its job route instead, and `Bifrost.Server` applies no limit per tenant. |
| `Job<TRequest,TResult>(key, version)` | Set `Pool`. `InputSchema` and `ResultSchema` default to `{key}.input.v{version}` and `{key}.result.v{version}`, and `HandlerKey` defaults to the job key; set them only to adopt an existing contract. Optional settings are `Recovery`, `Dependency`, `ReceiptRetention`, and `StandaloneRetry = new(maxAttempts, delay)`. The worker host supplies the implementation for the handler key. |
| `Schedule<TRequest>(key, generation)` | Set `Target`, `Cadence` and `Input`. `Target` is a job, or `new WorkflowTarget<TWorkflow, TState>()` to start one run of an included workflow per occurrence. The target accepts the value returned by `Input(ScheduleOccurrence)`: the job's request, or the workflow's initial state. `TimeZone` defaults to UTC. Set `Missed` to `Skip`, `Coalesce`, or `Replay`. Supply a positive `ReplayLimit` for replay. |

`CadenceDefinition` supplies `CronExpression(expression)`, `Every(interval)`, `Every(interval, jitter, minimumSpacing)`, `Once(instant)` and `Custom(id, version, payloadJson, minimumSpacing)`. The payload text is part of a custom calendar's identity. Use the existing schedule compiler to validate a cadence and time zone.

Use literal collections and descriptor constructors for nested options. For example, a worker can require `RoleContracts = [new(ServiceRole.Worker, 1, ["orders.write"])]`. For `Imports = [new(new("common", 3), digest)]`, pass the matching module JSON as an MSBuild `AdditionalFiles` item with `BifrostServiceModuleVersion="3"`. Supply transitive modules as well. The generated catalog resolves the same module versions when a host reads `CompiledService`.

A schedule that targets a workflow must name a workflow the catalog includes, and its input projection must return the workflow's state schema; otherwise the catalog fails with `BF112`. Each occurrence starts one run under the schedule's own principal (`schedule:{key}`) with no start facts, in a run scope named `schedule-{key}-{occurrenceId}`. The host's `IDurableWorkflowStartPolicy` is not consulted: the schedule is the grant. Locally the occurrence is delivered when its run starts, and the run continues in the background on the registered `LocalWorkflowRunner`. On PostgreSQL the run is staged in the transaction that settles the occurrence, so the schedule delivery host must also run the coordinator.

For local execution the generator emits `{Catalog}ScheduleBindings.CreateLocal(compiled, serializers)` and registers it, so `UseLocalExecution` needs no hand-written `LocalScheduleBindings`. Durable hosts still build `PostgresScheduleBindings`, because job routes are deployment settings the catalog does not declare.

A local worker can use a declared job directly with `ToTypedJob()` from `Bifrost.Execution`. For example, `RouterCatalog.Answer.ToTypedJob()` supplies the versioned job and both schemas to `WorkerBindings.Bind` and `LocalDispatcher.TryDispatch`. The host uses `RouterCatalog.CompiledService` for the graph and role contracts.

### Installation-relative schedules

Use `InstallRelativeSchedule<TRequest>` for a one-shot schedule whose due instant depends on installation. It takes the same key, generation, target, input projection, time zone and missed-occurrence settings as a fixed schedule.

```csharp
public static InstallRelativeSchedule<string> DailyReport { get; } = new("daily-report", 1)
{
    Target = Report,
    OnceAfterInstall = TimeSpan.FromHours(1),
    Input = Project,
};
```

Compile the catalog with an explicit anchor. Persist that anchor with the installation and reuse it on restart. The generated `Compile(installationAnchor)` resolves the positive offset to an absolute UTC `Once` before producing the graph digest and role artifacts. Two installations with different due instants have different graph identities. Read manifests, requirements and job catalogs from the compiled installation. Build-time role lookup has no entry for an unbound installation. Fixed catalogs continue to expose `CompiledService` and their build-time role artifacts.

## Workflow declarations

Declare a non-generic class deriving directly from `Routes.WorkflowDefinition<TState>` in the catalog's compilation. Mark it with `[Routes.Workflow(key, version, stateSchema)]`. Mark each workflow node with `[Node(key)]` and each application method with `[Binding(id)]`. The explicit keys and schema IDs carry portable identity across CLR renames. A binding ID reused in the same role must keep its method and portable signature.

Use get-only auto-properties with direct initializers. Catalog properties are static and workflow nodes are instance properties. Omit explicit constructors on declaration types. The generator reads Roslyn symbols and operations. It can resolve forward references without running constructors, getters or application bindings.

## Nodes and transitions

In the workflow's `Define(WorkflowRoute<TState> flow)`, select one entry with `StartWith(node)`. Continue a chain or start another statement with `flow.From(source)`. An end can itself be the entry. Sources and destinations are properties on the same workflow instance.

| Node | Configuration | Outgoing route |
|---|---|---|
| `Step<TState>` | `Run(state)` returns the next state. | `Then(target)` or `Complete()`. |
| `Dispatch<TState,TRequest,TResult>` | `Job`, `Request`, `AdmissionDeadline`, `OnSuccess`. Optional `OperationKey`, `OnFailure`, `OnCancelled`, `OnSuperseded`, `OnReviewRequired`. | From the dispatch, use optional `IfFailed`, `IfCancelled`, `IfSuperseded`, `IfReviewRequired`, then declare the success destination. |
| `Branch` | Guards are named static predicates. | One or more `When(label, guard, target)` in first-match order, then `Otherwise(target)`. |
| `Fork` | Arm order is significant. | `ForkTo(first, second)` uses the target keys as labels. Use `ForkTo(new Routes.ForkArm("files", first), new Routes.ForkArm("schema", second))` for independent labels. |
| `Join`, `Join<TState>` | Set `Merge` on the typed join for an all-terminal merge of the original state and ordered `ImmutableArray<JoinedWorkflowArm<TState>>`. | `WaitFor(firstPredecessor, secondPredecessor).Then(target)`. Declare the incoming edges on their source nodes. |
| `Loop<TState>` | `While(state)` and positive `MaxIterations`. | `Iterate(body).ExitTo(exit)`. Declare the body's return to the loop explicitly. |
| `Approval` | `RequiredGrant`. Optional visit timeout bounds the decision window. | `IfRejectedOrTimedOut(rejected).Then(approved)`. Expiry uses the rejected edge and retains its own receipt. |
| `Subworkflow<TState,TChild,TWorkflow>` | Include the child declaration. Set `Input(TState) → TChild` and `OnCompleted(TState, TChild) → TState`. | `Then(target)` or `Complete()`. |
| `End<TState>`, `End<TState,TMessage>(schema, version)` | An emitting end requires `Emit(TState, CompletionReceipt) → TMessage`. | An explicit terminal has zero outgoing edges. |

`FinishWith(end)` enters a named end. `Complete()` writes an edge with a null target. A null target on a review-required outcome parks the visit for reconciliation. A review-required destination must be an approval.

A dispatch with no review target also parks for review. The run does not end and does not move. When the dispatch has an `OnReviewRequired` reducer, the reducer runs first, so the run state can show the wait. Without a reducer the generator reports warning `BF113`. An operator ends parked work in one of three ways. Rerun it, when the work is eligible for a rerun. Resolve its effect case, when the work has one. Fail or cancel it through `MapBifrostWorkReviewResolution`, when the work has no effect case and no open launch. A failure takes the dispatch's failure edge, and a cancellation takes its cancellation edge. Non-success outcomes can route without a state reducer or apply a reducer without a successor. To configure these outcomes on an entry dispatch, declare `flow.StartWith(jobNode);` and its outgoing routes in `flow.From(jobNode)`.

Pass a label to preserve a non-default edge identity, for example `IfCancelled(closed, "abandoned")`, `Then(target, "copied")` or `Complete("finished")`.

All node kinds support `Retry = new(maxAttempts, delay)`, `Timeout`, `Context` and `Diagnostic`. Set `Compensation = new(key, reducer)` on a state-typed node. Use `Approval<TState>`, `Fork<TState>`, `Branch<TState>` or `Join<TState>` when one of those nodes needs compensation. Visit retry and timeout govern node execution. A dispatch's admission deadline governs queue admission, and a job's standalone retry governs durable standalone attempts.

### Typed approval reviews

Use the approval node's `RequiredGrant` for authorization. Add `Review` to declare what the reviewer sees and how each choice maps to a decision.

```csharp
[Node("human-review")]
public Approval HumanReview { get; } = new()
{
    RequiredGrant = "coder.review",
    Review = new ApprovalReview<HumanDeveloper>("human-developer")
    {
        Prompt = "Please review the generated code before marking as complete.",
        Options =
        [
            new("approve", "Approve", "Accept the implementation", ApprovalDecision.Approved),
            new("reject", "Reject", "Request changes", ApprovalDecision.Rejected),
        ],
    },
};
```

`HumanDeveloper` identifies the reviewer in application code. The explicit reviewer ID survives CLR renames. Use `ApprovalDecision` from `Bifrost.Models`. The generated catalog's `ApprovalReviews` collection supplies the review client with the service, workflow version, node, required grant, prompt and ordered options. Serialize that companion contract when the client runs in another process. Deploy the review contract with the workflow version it describes. Graph JSON and role manifests carry the execution contract, so graph parity alone cannot verify the reviewer-facing text or decision mapping.

The client submits an option ID for the pending visit. Resolve the ID against the server's matching review contract and enforce the grant against the authenticated principal. Use the approved and rejected edges declared in `Define` to choose the next node. A label such as “Request changes” has no routing effect by itself.

## Compilation and compatibility

Both C# authoring forms and portable JSON feed the same graph validator and role compiler. Normalization 1 is the historical default. Normalization 2 retains declared join-source order and fills omitted default dispatch outcomes in JSON. Normalization 3 keeps those rules and also replaces CRLF and CR line endings in each custom cadence payload with LF, so a catalog checked out with Windows line endings compiles to the same digest. Selecting a newer version changes the graph digest once, so move an existing graph to it as a new deployment. Branch guard and fork arm order are significant under every version. Workflows with plain ends use graph format 1. Emitting ends select format 2.

Set `BifrostServiceRole` to `Coordinator`, `Dispatcher`, or `Worker` for a role-specific build. Each role has its own manifest, requirements, and job catalog. The coordinator owns workflow bindings, the dispatcher owns pool selectors and schedule inputs, and the worker owns handler contracts. `<Catalog>.CompiledService` exposes the normalized graph and digest. Generated job and workflow handles preserve their typed wire contracts.

The [authoring guide](../../guide/workflow-routes/) shows a complete route and a migration check. To change a graph that already has durable runs, follow [Change a deployed workflow](../../guide/change-a-workflow/): keep the old activation on each role and drain it with the run census. When migrating, compare canonical graph bytes, the digest, and each role artifact. Keep IDs, versions, normalization, policy values and ordered edges intact.


## Terminal delivery

Set `BifrostServiceSchemaVersion` to 2 for a format-2 coordinator. Dispatcher and worker role manifests use schema 1 and the new graph digest. The coordinator owns the projection, both input schemas, the output codec and the `bifrost.terminal-emission.postgresql.v1` capability. Workflow versions, normalization versions and message versions are independent.

In portable JSON the End has zero edges and carries the following descriptor.

```json
"emit": {
  "projection": {
    "id": "assurance.emit-review-assessed",
    "inputSchemas": ["assurance.evaluation.v1", "bifrost.terminal-receipt.v1"],
    "outputSchema": "assurance.review-assessed.v1"
  },
  "messageVersion": 1
}
```

Register the projection in the activation's coordinator bindings. Call `AddWorkflowTerminalMessage<T>(schema, version, readerDigest, codec)` on the coordinator's services. The message implements `IWorkflowTerminalMessage` and copies `CompletionReceipt.EmissionId`. Add `LevelUp.Bifrost.Durable.Wolverine` to configure a PostgreSQL Wolverine destination with a durable outbox and a consumer with a durable inbox, or supply a custom `ITerminalOutboxEmitter`. Match the Wolverine JSON serializer to the registered `JsonTypeInfo<T>`. Startup validates current and retained codecs and routes. A serialization mismatch rolls back the transition.

The coordinator stages the final run, the SQL emission receipt in `bifrost_server.workflow_emission_receipt`, and the outgoing message together. Approval provenance includes the winning grant, actor and decision. Dispatch provenance includes the invocation, work ID and outcome revision. Use `WorkflowEmissionReceipt.Key(run, revision, end)` to locate the committed bytes after a lost reply. A case handler calls `ReadCurrentAsync` inside its inbox transaction, then records its effect under the stable emission ID. A stale generation returns null. Retain the receipt, case key, codec and referenced artifacts through the recovery horizon.

The [portable fluent API inventory](../portable-fluent-inventory/) maps the former builder methods to properties and routes and explains how to migrate runtime-composed catalogs.


### Share a terminal contract with the host

Declare a `MessageContract<T>` as a static get-only auto-property with a direct initializer. Pass that property to `End<TState, T>` and to the coordinator’s terminal route. The generator reads the schema and version from the declaration in the same compilation. A static constructor on the contract’s containing type prevents static verification. Existing `End<TState, T>(schema, version)` declarations continue to work.

```csharp
internal static class Messages
{
    internal static MessageContract<PatchAuthorized> Authorized { get; } =
        new("assurance.patch-authorized.v1", 1);
}

// On the workflow declaration:
[Node("publication-authorized")]
public End<RepairState, PatchAuthorized> Authorized { get; } =
    new(Messages.Authorized) { Emit = AuthorizePatch };
```

The `Bifrost.Durable.Hosting` namespace in `LevelUp.Bifrost.Durable.Wolverine` supplies Wolverine host declarations. Apply a `WolverineRole` to the shared host, or select it inside an existing coordinator or dispatcher role check. `Publish<T>` and `Listener` use the named PostgreSQL queue and opt in to the durable outbox and inbox independently. `TerminalRoutes` always uses a durable outbox. Its declared codecs and reader digests participate in the same coordinator startup checks as a native terminal registration.

```csharp
internal static PostgresQueue Cases { get; } = new("assurance_case");

internal static WolverineRole Coordinator { get; } = new()
{
    Listen = [new(Cases) { DurableInbox = true }],
    Handlers = [typeof(AssuranceCaseHandler)],
    TerminalMessages = new(Cases)
    {
        Contracts = [TerminalRoute.For(Messages.Authorized)],
        ReaderDigest = AssuranceDefinition.ComponentDigest,
        Json = AssuranceJson.Options,
    },
};
```

Configure the coordinator and PostgreSQL storage at startup.

```csharp
Coordinator.Apply(options);
options.UseBifrostWorkflowPostgresql(connectionString, new DurableWorkflowSchemas
{
    Documents = documentSchema,
    Messages = messageSchema,
    Queues = queueSchema,
});
```

Store application case tables alongside the workflow store and query them inside the active Npgsql transaction. Queue names, listener ownership, and store schemas are deployment settings. Only the workflow's message schema, version and projection enter the portable graph.

See [Durable workflow history](../workflow-history/) to observe approval decisions, isolated worker attempts, and terminal emissions across host restarts.
