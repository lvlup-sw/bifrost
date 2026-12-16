---
title: "Declare a workflow with a plan or named routes"
description: "Use C# properties to declare a portable service, then connect its nodes with typed routes."
---

For the application that runs a declaration, see [Start, reconnect and observe a workflow](../workflow-consumption/). Declare a versioned `WorkflowSignal<TPayload>` once and pass it to both `AwaitSignal` in the plan and `SignalAsync` on the run.

## Start with a plan

Import `Bifrost.Services` and `Bifrost.Services.Routes`. Use a collection expression for a sequence with local branches. For a network of shared destinations, see the named routes below. Both compile to the same portable model.

<!-- snippet: invoice-authoring -->
```csharp
public sealed record InvoiceState(string Id, DateTimeOffset Deadline, string Status = "issued", string? MessageId = null);

public sealed record Reminder(string InvoiceId);

public sealed record Delivery(string MessageId);

[Service("billing")]
[IncludesWorkflow<RemindCustomer>]
public static partial class Billing
{
    public static Pool Mail { get; } = new("mail");

    public static Job<Reminder, Delivery> Send { get; } = new("send", 1)
    {
        Pool = Mail,
        Recovery = JobRecovery.Idempotent,
    };
}

[Workflow("remind", 1, "invoice.v1")]
public sealed class RemindCustomer : Workflow<InvoiceState>
{
    public override WorkflowPlan<InvoiceState> Flow =>
    [
        Dispatch(Billing.Send,
            request: static s => new Reminder(s.Id),
            deadline: static s => s.Deadline,
            onSuccess: static (s, receipt) => s with { Status = "sent", MessageId = receipt.MessageId },
            onReviewRequired: static (s, _) => s with { Status = "awaiting-review" },
            retry: Retry.UpTo(3)),
        Finish("done"),
    ];
}
```

`Dispatch` describes work. Only a host starts it. Keep declarations synchronous and reserve names such as `StartWorkflowAsync` for operations. The architecture tests check the authoring vocabulary in `eng/api/workflow-vocabulary.yml` including existing route exceptions.

### Preserve identities when migrating

A single dispatch takes its key from the job. Give **every** occurrence an explicit key when repeating a job (BF115). The compiler derives each inline binding ID from the workflow name and version, occurrence key and parameter role. Moving files, formatting and renaming parameters leave these IDs stable. Changing the job name can change an inferred key.

For a deployed plan, carry over each previous binding ID. For example, replace a deadline method with the following argument.

```csharp
deadline:
    [Binding("invoice.deadline")]
    static (s) => s.Deadline,
```

Compare canonical JSON and graph digests before rollout. Keep the prior coordinator activation available for pinned runs. Binding IDs describe the interface. Changing a binding implementation can change the activation even when the graph is identical.

| Example | Explicit visit keys | Binding attributes | Named binding methods | Nested policy arguments |
| --- | ---: | ---: | ---: | ---: |
| Full invoice before migration | 6 | 9 | 9 | 1 |
| Full invoice with existing IDs | 5 | 9 | 1 | 0 |
| New two-visit reminder above | 1 | 0 | 0 | 0 |
| Three dispatches and silent finish, original control | 4 | 4 | 4 | 0 |

Both concise examples replace a nested policy with one direct retry argument. The full example in `samples/Bifrost.SleepAndSignals` keeps one named method so inline lambdas and named bindings appear together. The workflow and sender share `ReminderCatalog.PaymentReceived`, a `WorkflowSignal<PaymentReceived>` that pairs `billing.payment-received` with the version 1 payload contract. When migrating, verify that the compiled signal name, payload schema, version, timeout and delivery trace stay the same. A waiting invoice cannot establish dispatch-only kernel eligibility. See [kernel eligibility](/bifrost/reference/configuration/) before benchmarking a deployment.

### Keep decisions deterministic

Use static expression lambdas for projections, recorded deadlines and immutable updates. The compiler checks operations including source and built-in Bifrost workflow record properties, positional record construction, `with`, built-in arithmetic and comparisons, conditional expressions and supported `TimeSpan.From…` factories. BF114 points to unsupported expressions such as a captured variable, an arbitrary call, current time or a random ID. Record outside inputs in jobs. Keep existing static binding methods for reviewed logic beyond this subset.

Spread a plan property with `..Prepare` to inline visits in order. Reuse a linear fragment with `..Scope("left", Prepare)` and `..Scope("right", Prepare)`. Limit expanded fragment bodies to 4,096 entries per workflow, counting nested spreads. Cycles, dynamic sequences, duplicate keys and unreachable tails are errors. Use `Call` for a separately identified child workflow.

Choose a destination with a static switch expression or a named selector. List each enum value once and give its route a stable label. This keeps C# pattern matching in the selector and route descriptions in the plan. The final case supplies the portable fallback. Guarded switch arms and incomplete route sets are rejected.

```csharp
Branch("decision", Choose,
[
    When(Destination.Accept, "authorized", [Finish("approved")]),
    When(Destination.Decline, "declined", [Finish("refused")]),
    When(Destination.Review, "requires-review", [Finish("manual")]),
])
```

A declined payment succeeds as a job and commits the decision. An attempt failure follows the retry and failure policy. `Retry.UpTo(3)` allows three calls including the first. Use 1–32 attempts and a fixed delay between zero and 4,294,967,294 milliseconds. Multiple attempts require an idempotent job. Use either `retry` or `policy.Retry`.

For complex outcomes, supply `reduce: Apply` with a named static binding. Switch directly on `DispatchOutcome<T>` in the method's expression body. Handle `Succeeded`, `Failed`, `Cancelled`, `Superseded` and `ReviewRequired` with unguarded type patterns. A discard alone cannot cover a missing case. Each case uses the existing callback edge and the binding prefix plus its role, such as `payment.apply:onSuccess`. Keep simple named callbacks when only one or two paths update state. Routing and compensation stay on the dispatch.

For workflow dispatch and compensation, the retry check also applies to
hand-built graphs and imported declarations. Give each explicit timeout a
positive duration. An approval timeout keeps its own decision in the receipt
and follows the rejected edge.

Keep inline expressions within the supported deterministic subset. Move a
custom conversion, getter or copy operation to a named binding with a stable
identity. Check every generated role after the change. Register versioned
readers for nested decisions, including those reached through collections,
serialized fields and signal payloads. Host preflight checks the actual JSON
contract and refuses opaque converters it cannot verify.

### Read outcomes on both targets

The Contracts package owns admission, terminal completion and business case serialization. `WorkflowStartResult.Accepted` carries a receipt and replay flag. `Rejected` carries a reason. Only `WorkflowCompletion<TState>` describes terminal success, failure, cancellation or supersession. Approval and signal delivery can still be pending. Cancellation requests can race with completion and recovery can resume work. These operations keep their existing contracts.

C# 15 consumers on .NET 11 can exhaustively match the closed families. On .NET 10 use the corresponding abstract records with a defensive fallback. Existing binaries can load, but recompiling an external derived admission record on .NET 11 fails with CS9382. Use composition for application-specific metadata.

For business data, register a `WorkflowUnionConverter<TUnion>` with explicit stable tags, versioned schemas, case-sensitive JSON metadata and validation for each case. Use a C# 15 union or a .NET 10 value wrapper with the same case records. Both read this decision.

```json
{"version":1,"tag":"declined","schema":"payment.declined.v1","value":{"reason":"insufficient-funds"}}
```

Unknown versions, null or default cases, extra fields and tag/schema mismatches fail closed. Retain old readers when evolving a schema. The independent fixtures in `contracts/tests/payment-union.json` include a retained checkpoint. Existing payloads and storage layouts stay unchanged.

## Read a repair route

```csharp
using Bifrost.Services;
using R = Bifrost.Services.Routes;

[R.Workflow("repair-finding", 1, "assurance.repair-state.v1")]
internal sealed class RepairFinding : R.WorkflowDefinition<RepairState>
{
    public override void Define(R.WorkflowRoute<RepairState> flow) =>
        flow.StartWith(AuthorizeSpend)
            .IfRejectedOrTimedOut(Closed)
            .Then(BuildCandidate)
            .Then(ApprovePatch)
            .IfRejectedOrTimedOut(Closed)
            .FinishWith(Authorized);

    [R.Node("authorize-repair")]
    public R.Approval AuthorizeSpend { get; } = new()
    {
        RequiredGrant = "assurance.repair.spend",
        Timeout = TimeSpan.FromHours(24),
    };

    [R.Node("prepare-patch")]
    public R.Dispatch<RepairState, RepairRequest, Patch> BuildCandidate { get; } = new()
    {
        Job = Assurance.Repair,
        Request = Bindings.RepairRequest,
        OperationKey = Bindings.RepairKey,
        AdmissionDeadline = Bindings.RepairDeadline,
        OnSuccess = Bindings.AttachPatch,
    };

    [R.Node("approve-patch")]
    public R.Approval ApprovePatch { get; } = new()
    {
        RequiredGrant = "assurance.repair.apply",
        Timeout = TimeSpan.FromHours(24),
    };

    [R.Node("publication-authorized")]
    public R.End<RepairState, PatchAuthorized> Authorized { get; } = new("assurance.patch-authorized.v1", 1)
    {
        Emit = Bindings.AuthorizePatch,
    };

    [R.Node("closed-without-change")]
    public R.End<RepairState, RepairClosed> Closed { get; } = new("assurance.repair-closed.v1", 1)
    {
        Emit = Bindings.Close,
    };
}
```

Approval of spend releases one worker invocation. Success attaches its result before the patch approval opens. Both rejected decisions follow the shared end. An expired decision records a timed-out receipt and follows the same edge. Reaching `Authorized` commits a `PatchAuthorized` message containing the approved candidate. Reaching `Closed` commits a `RepairClosed` message identifying the gate that rejected or timed out.

## Register jobs and workflows

Reference `LevelUp.Bifrost` from a .NET 10 project. The package includes the service generator. The authoring types use the `Bifrost.Services` and `Bifrost.Services.Routes` namespaces. Add each workflow explicitly to a top-level static partial service catalog. Here the domain supplies `RepairState`, `RepairRequest`, `Patch`, and the methods on `Bindings`.

```csharp
[Service("pr-assurance")]
[R.IncludesWorkflow(typeof(RepairFinding))]
internal static partial class Assurance
{
    public static R.Pool Repairs { get; } = new("repairs")
    {
        PerTenantConcurrency = 1,
        PendingCapacity = new() { Default = 8, Minimum = 1, Maximum = 32 },
    };

    public static R.Job<RepairRequest, Patch> Repair { get; } =
        new("prepare-patch", 1)
        {
            InputSchema = "assurance.repair-request.v1",
            ResultSchema = "assurance.patch.v1",
            Pool = Repairs,
            HandlerKey = "assurance.repair.run",
        };
}
```

Add another `IncludesWorkflow` for the review flow. Its route can be as short as `flow.StartWith(ReviewHead).FinishWith(Assessed)`. The per-job constructor names the wire schemas even for request or result types supplied by another package. Omitted pool options and job recovery use the existing service builder defaults.

## Bind application methods and workers

Use static method groups with explicit binding IDs. A reducer takes the previous state and the committed result and returns the new state. For example:

```csharp
[R.Binding("repair.attach-patch")]
public static RepairState AttachPatch(RepairState state, Patch candidate) =>
    state with { Candidate = candidate };
```

The generator emits `Assurance.CompiledService`, `Assurance.Jobs.PreparePatchV1`, and `Assurance.Workflows.RepairFindingV1`. In a local host, register a scoped worker with DI and bind it to the generated handle:

```csharp
services.AddScoped<RepairWorker>();
var jobs = services.AddBifrost(Assurance.CompiledService, serializers).UseLocalExecution();
jobs.For(Assurance.Jobs.PreparePatchV1).Use<RepairWorker>();
```

Implement `Bifrost.Execution.IJobHandler<RepairRequest, Patch>` with `ValueTask<Patch> HandleAsync(RepairRequest request, JobAttemptContext context, CancellationToken cancellationToken)`. The existing scoped binding pipeline resolves the implementation for each attempt. Register the application's start policy and all declared local jobs when starting the host. For an isolated worker registered by `AddBifrostDurableWorker`, the same `jobs.For(handle).Use<TWorker>()` syntax binds the implementation inside the issued launch’s DI scope. The worker checks the pinned activation, executable, and schema readers before calling the handler.

## Migrate and verify

The full Order Export fixture has a parent workflow, a typed child, two jobs sharing the same CLR request and result types, and a schedule. Its parent route reads as follows.

```csharp
public override void Define(WorkflowRoute<ExportState> flow)
{
    flow.StartWith(LoadMetadata).ForkTo(LoadWindow, LoadColumns);
    flow.From(LoadWindow).Then(MetadataReady);
    flow.From(LoadColumns).Then(MetadataReady);
    flow.From(MetadataReady).WaitFor(LoadWindow, LoadColumns).Then(Group);
    flow.From(Group).Then(PageOrders);

    flow.From(PageOrders).Iterate(ConsumePage).ExitTo(PreviewPolicy);
    flow.From(ConsumePage).Then(PageOrders);

    flow.From(PreviewPolicy)
        .When("preview", ExportFlow.NeedsPreview, Preview)
        .Otherwise(Write);
    flow.From(Preview).Then(PreviewApproval);
    flow.From(PreviewApproval).IfRejectedOrTimedOut(Closed).Then(Write);
    flow.From(Write).FinishWith(Closed);
}
```

The join waits for both metadata steps. The bounded loop processes up to five pages. If the preview is required, the preview job must succeed and a human must approve before the write runs. A separate catalog schedule dispatches the export job directly at 02:30 in Los Angeles with a replay limit of two. Each job declares its handler key and its own result schema.

The [complete C# fixture](https://github.com/lvlup-sw/bifrost/blob/main/tests/Bifrost.Generators.Tests/Services/RouteFixtures/OrderExportRoutes.cs.txt) includes every node, both versioned workflows, the schedule and all projection and reducer implementations. The [fluent fixture](https://github.com/lvlup-sw/bifrost/blob/main/tests/Bifrost.Services.Tests/OrderExportDeclaration.cs) and [portable JSON](https://github.com/lvlup-sw/bifrost/blob/main/tests/Bifrost.Generators.Tests/Services/RouteFixtures/order-export.service.json) declare the same service.

1. Keep the service, workflow, job, node, schema and binding keys from the fluent declaration. Keep grants, deadlines, pool options, recovery and timeout policies identical.
2. Declare get-only properties and map outgoing edges in `Define`. Each required rejection route is explicit. Moving a property or renaming a C# member preserves its portable key.
3. Compare `CompiledService.PortableJson` and `Digest` against the accepted JSON fixture. Build for coordinator, dispatcher and worker and compare each role's manifest, requirements and job catalog. Keep the original activation and readers available while their runs drain.

Run the generator's service tests to check the pinned Order Export bytes and the fixtures for policies, schedules, modules and terminal messages.

```shell
dotnet run -c Release --project tests/Bifrost.Generators.Tests -- --treenode-filter '/*/Bifrost.Generators.Tests.Services/*/*'
```

When extending the portable model, add a non-default use of each new field and every new enum member to the property and JSON fixtures. The inventory test discovers the public model recursively. Extend the property declaration and verify the canonical JSON and each role output against the reviewed fixture.

The runnable Assurance sample checks the combined review and repair graph against checked-in JSON and the generated coordinator manifest. It also verifies the original review-only definition. From the repository root, run:

```shell
dotnet run -c Release --project samples/Bifrost.PrAssurance -- --check-definition
```

With `BIFROST_ALLOCATION_TEST_CONN` set to a disposable PostgreSQL server, run the same command with `--verify` to exercise both repair gates and the bound worker.

See the [route syntax reference](../../reference/workflow-routes/) for the complete supported grammar and the [two-workflow regression fixture](https://github.com/lvlup-sw/bifrost/tree/main/tests/Bifrost.Generators.Tests/Services/RouteFixtures) for the equivalent review and repair definitions.

## Refill a bounded set of children

In a dependency graph with two slots, A and B start together. C depends only on B. To start C as soon as B finishes, use an `AwaitFirstChild` node on the parent. Include the parent and child workflow classes in the same service. Each node declares one child workflow type and state schema. The application can vary the keys and inputs at each visit.

```csharp
[Node("ready")]
public AwaitFirstChild<GraphState, string, DependencyTask> Ready { get; } = new()
{
    MaxOutstanding = 2,
    Select = Select,
    OnFirst = Reduce,
};

public override void Define(WorkflowRoute<GraphState> flow) =>
    flow.StartWith(Ready).Complete();
```

The [compiled example](https://github.com/lvlup-sw/bifrost/blob/main/tests/Bifrost.Scenarios/FirstChildConsumerTests.cs) checks the graph for missing dependencies and cycles before starting. Run it with `dotnet test --project tests/Bifrost.Scenarios --treenode-filter '/*/*/FirstChildConsumerTests/*'`.

1. Return a `ChildSelection<string>` from the pure selector. Start A and B and include both keys in the eligible set. Use distinct, nonempty keys up to 128 characters. The limit of 1 through 128 counts every unconsumed child, including a terminal child outside the eligible set.
2. The reducer receives one `ChildCompletion<string>` with the key, call ID, final state and outcome. Handle success, failure and cancellation explicitly. Keep review cases open until reconciled. Update immutable state to remove the winner. A sibling keeps running.
3. On the next selection, start C and include A and C. When all children have been consumed, return `new([], [], Complete: true)`. An empty nonterminal selection is invalid. Give the generated bindings JSON metadata for both envelopes as well as the application state.

### Recover a waiting parent

Local execution uses the order observed by the runner. PostgreSQL orders terminal receipts under a lock scoped to one parent. The earliest eligible unconsumed receipt wins even if a later child's notification arrives first. Each reduction commits with its consumption marker, new wait or successor and outgoing messages. A repeated wake cannot consume the same call twice. A child already terminal when its key becomes eligible prompts a new wake.

Keep the coordinator with `first-child.v1`, the original activation and all child workers available until the unfinished run census reaches zero. Install the additive workflow document mappings before enabling the new route. Use `WorkflowHistoryReader.ReadChildSelectionAsync` with the authorized, pinned parent identity and an optional past wait ID to inspect eligibility, terminal order, winner and successor. Inspect `ChildStarted`, `ChildWaitOpened` and `ChildSelected` in workflow history when enabled. A trusted coordinator can replay a missing wake with `ResumeChildAsync` using the recorded parent and call ID. A wake supplies no result. The coordinator checks ownership and reads the committed receipt.

Durable parent cancellation stops refills and drains the current children before compensating the parent. A child waiting for external review still needs a decision. For rollback, stop new starts, keep the pinned deployment running and confirm there are no unfinished parents or children before removing it.
