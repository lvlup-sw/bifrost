---
title: "Change a deployed workflow"
description: "Know which edits make a new graph, keep the old graph running beside the new one, and drain it before you remove it."
---

A durable run belongs to the graph that started it. Each run records its activation identity, and that identity contains the graph digest. A host resumes a run only when it serves that activation. Use this guide when you change a workflow that already has runs in production.

## Know when the graph changes

The compiler writes one service graph and one digest from the whole catalog. A change to any of these items makes a new digest:

- The nodes, routes and branch or fork order of a workflow.
- The names of bindings that a node uses, and the workflow state schema.
- A job key, a job version, its input or result schema, its handler key, its pool or its retry and recovery settings.
- A pool, its ordering, its selectors or its capacity settings.
- A schedule, its target, its cadence or its input.
- `ServiceOptions`, including the normalization version, role contracts and module pins.

A change to the body of a handler or a binding implementation does not change the graph digest. It does change the activation identity, because the `ActivationManifest` also records the artifact, handler and reader digests of each role and the effective settings. A new activation identity needs the same steps as a new graph. To compare two builds, read `CompiledService.Digest` and `ActivationManifest.Identity` from each. The [reference](../../reference/workflow-routes/#compilation-and-compatibility) describes the canonical bytes.

## Keep the old graph beside the new one

For each graph that you deploy, save `CompiledService.PortableJson` and every value that you pass to `ActivationManifest.Create`: the artifact digest, each `ActivatedJobExecutable` with its worker, handler and reader digests, and the effective settings. The activation identity is a hash of all of them. When you deploy a new graph, read the old one with `ServiceCompiler.ReadPortableJson`, compile it, and build its activation from the saved values, so that each role can serve both activations until the old runs finish. Do not rebuild the old pins from the new build: one different digest or setting makes another identity, and the old runs stay `NotServed`. The coordinator's binding and reader digests are part of the identity too. The generated bindings report the artifact digest that you pass to `Activate` for each of them, so the saved artifact digest restores them. If the old activation used bindings that report other component digests, save those digests and restore bindings that report the same values.

The coordinator also needs the old binding implementations. The generated `Activate` of a catalog checks every binding that the coordinator manifest names, and throws `ArgumentException` when one is missing. The current catalog's bindings therefore activate the old coordinator only when the new catalog still declares every binding of the old one, with the same readers. Before you remove or rename a binding, keep the old catalog class in the build beside the new one, and activate the old coordinator with its generated bindings.

Each role needs the old activation:

1. **Coordinator.** Pass the old activation as a retained activation: `new WorkflowActivationCatalog(current, [retained])`. Give the same catalog to `UseDurableExecution`.
2. **Dispatcher.** Pass both dispatcher manifests to `DurableDispatchRoutes`, so that admission accepts intents from both graphs.
3. **Worker.** Call `Retain` on the worker builder for each old activation. One `Bind` serves a job in every activation that has the same job key and schemas, so the old runs use the current handler code. `JobAttemptContext.Executable` still names the executable that the old activation pinned. When the old runs need the old behavior, branch on `JobAttemptContext.ActivationId` in the handler. A job that only the old graph declares needs its own `Bind`.
4. **Role checks.** Add a `HostActivationCheck` for the old activation to each role, so that the supervisor claims its work.

```csharp
// The values that you passed to ActivationManifest.Create when you deployed a graph. Save them with its portable JSON.
public sealed record DeployedPins(string ArtifactDigest, ActivatedJobExecutable[] Workers, JsonElement Settings);

// Build one activation per graph from its own binding implementation and its own saved pins.
static WorkflowActivation Activate(CompiledService graph, IActivatedContinuationBindings bindings, DeployedPins pins)
{
    var manifest = ActivationManifest.Create(graph.Coordinator, graph.Worker, pins.ArtifactDigest, bindings.Bindings, bindings.Readers,
        pins.Workers, pins.Settings);
    return new WorkflowActivation(manifest, graph.Coordinator, bindings);
}

var current = OrderExportDefinition.CompiledService;
var previous = ServiceCompiler.Compile(ServiceCompiler.ReadPortableJson(saved.PortableJson, out var diagnostic)
    ?? throw new InvalidOperationException(diagnostic?.ToString())).Service!;
var currentActivation = Activate(current,
    new OrderExportDefinitionContinuationBindings(ExportJson.Default.Options).Activate(current.Coordinator, currentPins.ArtifactDigest),
    currentPins);

// The previous catalog class stays in the build until its runs drain, so its generated bindings serve the old coordinator.
var previousActivation = Activate(previous,
    new PreviousOrderExportDefinitionContinuationBindings(ExportJson.Default.Options).Activate(previous.Coordinator, saved.Pins.ArtifactDigest),
    saved.Pins);

services.AddSingleton(new WorkflowActivationCatalog(currentActivation, [previousActivation]));
services.AddSingleton(new DurableDispatchRoutes([current.Dispatcher, previous.Dispatcher], [.. currentRoutes, .. previousRoutes]));
services.AddBifrostDurableWorker(current.Worker, currentActivation.Manifest, currentActivation.Manifest.Workers, ExportJson.Default.Options)
    .Retain(previous.Worker, previousActivation.Manifest, previousActivation.Manifest.Workers)
    .Bind(OrderExportDefinition.Export, ExportAsync);
```

`currentPins` are the values for the build that you deploy now. `saved` holds the portable JSON and the pins of the old graph, exactly as you deployed it. `PreviousOrderExportDefinition` is the old catalog class, kept under a new name until its runs drain. `currentRoutes` and `previousRoutes` are the `DurableJobRoute` lists of each graph, with the graph digest of that graph.

`Retain` refuses an activation from another service, an activation whose graph digest is not the digest of the role manifest that you pass with it, and an activation that the builder already serves. At startup, the build fails when a retained job has no handler. The error names the retained activation. A request for an activation that the worker does not serve fails. It does not run under another activation.

## Read work across versions

A new graph often moves a job to a new version. Operator reads accept both versions:

- `IRemoteTenantCounts` counts a job that the current or a retained activation declares. `IRemotePoolTenantCounts`, at `GET /bifrost/v1/jobs/tenant-counts/{service}/{physicalPool}`, reads the same pool census without a job.
- Set `AllVersions` on a scope or pool search to find each version of the named job. The host asks your search access policy once for each version that it finds, and leaves out a version that the policy refuses. An HTTP host also leaves out a version that it does not declare. Local hosts refuse `AllVersions`.

## Drain a host that does not keep the old graph

Some hosts cannot keep two graphs, for example when the old build is gone. Drain such a host before you deploy the new graph:

1. Stop new starts of the old graph. Refuse them at your start endpoint, and pause the schedules that start the workflow.
2. Read the census for the old activation until `Unfinished` is zero. Runs that sleep or wait for a signal, an approval or a review stay unfinished until they wake or you end them.
3. Deploy the new graph.

## Drain the old graph

Remove a retained activation only when it has no unfinished runs. Register the census with `AddBifrostWorkflowRunCensus<TAccess>()` and read it with `IWorkflowRunCensus.ReadAsync`, or over HTTP at `GET /bifrost/v1/workflows/run-census/{service}?tenant=&activation=` with `BifrostClient.ReadRunCensusAsync`.

The census groups unfinished runs by activation and workflow version. A run is unfinished until it records a terminal outcome. That includes a run that sleeps, waits for a signal or an approval, or rolls back. Each entry gives the counts of sleeping runs and runs that wait for a signal or an approval. Each entry also gives its standing on the reading host:

| Standing | Meaning |
|---|---|
| `Current` | The host serves this activation as its current graph. |
| `Retained` | The host serves this activation as a retained graph. |
| `NotServed` | No role on this host can resume these runs. Deploy their graph again as a retained activation, or end the runs. |

When a retained activation reads zero unfinished runs, remove it from each role and deploy again.
