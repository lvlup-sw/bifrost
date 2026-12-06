---
title: "Declare a service workflow with named routes"
description: "Use C# properties for approval and dispatch nodes and a typed route for their transitions."
---

A property-authored workflow has two parts. The node properties describe the work. One `Define` method connects them. The Bifrost service generator compiles both into the versioned service graph used by the existing `ServiceBuilder`, local execution and durable hosts.

## Read a repair route

```csharp
using Strategos.Services;
using R = Strategos.Services.Routes;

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

Reference `LevelUp.Bifrost` from a .NET 10 project. The package includes the service generator. The authoring types use the `Strategos.Services` and `Strategos.Services.Routes` namespaces. Add each workflow explicitly to a top-level static partial service catalog. Here the domain supplies `RepairState`, `RepairRequest`, `Patch`, and the methods on `Bindings`.

```csharp
[Service("pr-assurance")]
[R.IncludesWorkflow(typeof(RepairFinding))]
internal static partial class Assurance
{
    public static R.Pool Repairs { get; } = new("repairs")
    {
        PerTenantConcurrency = 1,
        PendingCapacity = new(Default: 8, Minimum: 1, Maximum: 32),
    };

    public static R.Job<RepairRequest, Patch> Repair { get; } =
        new("prepare-patch", 1, "assurance.repair-request.v1", "assurance.patch.v1")
        {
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

Implement `Strategos.Execution.IJobHandler<RepairRequest, Patch>` with `ValueTask<Patch> HandleAsync(RepairRequest request, JobAttemptContext context, CancellationToken cancellationToken)`. The existing scoped binding pipeline resolves the implementation for each attempt. Register the application's start policy and all declared local jobs when starting the host. For an isolated worker registered by `AddBifrostDurableWorker`, the same `jobs.For(handle).Use<TWorker>()` syntax binds the implementation inside the issued launch’s DI scope. The worker checks the pinned activation, executable, and schema readers before calling the handler.

## Migrate and verify

1. Keep the service, workflow, job, node, schema and binding keys from the fluent declaration. Keep grants, deadlines, pool options, recovery and timeout policies identical.
2. Declare get-only properties and map outgoing edges in `Define`. Each required rejection route is explicit. Moving a property or renaming a C# member preserves its portable key.
3. Compare `CompiledService.PortableJson`, `Digest`, the coordinator, dispatcher and worker `RoleArtifacts.Write(...)`, and role requirements. Keep the original activation and readers available while their runs drain.

The runnable Assurance sample checks the combined review and repair graph against fluent C# and checked-in JSON. It also verifies the original review-only definition. From the repository root, run:

```shell
dotnet run -c Release --project samples/Bifrost.PrAssurance -- --check-definition
```

With `STRATEGOS_ALLOCATION_TEST_CONN` set to a disposable PostgreSQL server, run the same command with `--verify` to exercise both repair gates and the bound worker.

See the [route syntax reference](../../reference/workflow-routes/) for the complete supported grammar and the [two-workflow regression fixture](https://github.com/lvlup-sw/bifrost/tree/main/tests/Bifrost.Generators.Tests/Services/RouteFixtures) for the equivalent review and repair definitions.
