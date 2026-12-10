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

Save `CompiledService.PortableJson` for each graph that you deploy. When you deploy a new graph, read the old one with `ServiceCompiler.ReadPortableJson` and compile it, so that each role can serve both activations until the old runs finish.

Each role needs the old activation:

1. **Coordinator.** Pass the old activation as a retained activation: `new WorkflowActivationCatalog(current, [retained])`. Give the same catalog to `UseDurableExecution`.
2. **Dispatcher.** Pass both dispatcher manifests to `DurableDispatchRoutes`, so that admission accepts intents from both graphs.
3. **Worker.** Call `Retain` on the worker builder for each old activation. One `Bind` serves a job in every activation that has the same job key and schemas, so the old runs use the current handler code. `JobAttemptContext.Executable` still names the executable that the old activation pinned. When the old runs need the old behavior, branch on `JobAttemptContext.ActivationId` in the handler. A job that only the old graph declares needs its own `Bind`.
4. **Role checks.** Add a `HostActivationCheck` for the old activation to each role, so that the supervisor claims its work.

```csharp
// Build one activation per graph, the same way for the current graph and the saved one.
static WorkflowActivation Activate(CompiledService graph, string artifactDigest, JsonSerializerOptions json)
{
    var bindings = new OrderExportDefinitionContinuationBindings(json).Activate(graph.Coordinator, artifactDigest);
    var manifest = ActivationManifest.Create(graph.Coordinator, graph.Worker, artifactDigest, bindings.Bindings, bindings.Readers,
        graph.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, artifactDigest, artifactDigest,
            artifactDigest, artifactDigest)),
        JsonSerializer.SerializeToElement(new { environment = "production" }));
    return new WorkflowActivation(manifest, graph.Coordinator, bindings);
}

var current = OrderExportDefinition.CompiledService;
var previous = ServiceCompiler.Compile(ServiceCompiler.ReadPortableJson(savedPortableJson, out var diagnostic)
    ?? throw new InvalidOperationException(diagnostic?.ToString())).Service!;
var currentActivation = Activate(current, currentArtifactDigest, ExportJson.Default.Options);
var previousActivation = Activate(previous, previousArtifactDigest, ExportJson.Default.Options);

services.AddSingleton(new WorkflowActivationCatalog(currentActivation, [previousActivation]));
services.AddSingleton(new DurableDispatchRoutes([current.Dispatcher, previous.Dispatcher], [.. currentRoutes, .. previousRoutes]));
services.AddBifrostDurableWorker(current.Worker, currentActivation.Manifest, currentActivation.Manifest.Workers, ExportJson.Default.Options)
    .Retain(previous.Worker, previousActivation.Manifest, previousActivation.Manifest.Workers)
    .Bind(OrderExportDefinition.Export, ExportAsync);
```

The `artifactDigest` values are the digests of the builds that you deployed for each graph. Keep the old build's digest with its portable JSON. `currentRoutes` and `previousRoutes` are the `DurableJobRoute` lists of each graph, with the graph digest of that graph.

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
