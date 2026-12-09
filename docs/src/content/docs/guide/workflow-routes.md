---
title: "Declare a service workflow with named routes"
description: "Use C# properties to declare a portable service, then connect its nodes with typed routes."
---

Start a new portable workflow with a property-authored catalog. Version 4.0 compiles fixed catalogs from properties. A property-authored workflow has two parts. The node properties describe the work. One `Define` method connects them. The Bifrost service generator compiles both into the versioned service graph used by both local execution and durable hosts.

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
