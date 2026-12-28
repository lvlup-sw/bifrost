# LevelUp.Bifrost

Typed service authoring, generated roles, and local execution.

The package includes the workflow runtime and source generator.

## Declare, bind and submit

Declare a job as a get-only `Bifrost.Services.Routes.Job<TRequest, TResult>` property on a static partial `[Service]` catalog. The generator emits a versioned handle, such as `Documents.Jobs.RenderV1`, and a compiled service catalog. The input schema, result schema and handler key default from the job's key and version; set them only to adopt an existing contract.

<!-- snippet: local-declare -->
```csharp
[Service("documents")]
public static partial class Documents
{
    public static Pool Renders { get; } = new("renders");

    public static Job<RenderRequest, Pdf> Render { get; } = new("render", 1) { Pool = Renders };
}

public sealed class PdfRenderer(IRenderer renderer) : IJobHandler<RenderRequest, Pdf>
{
    public ValueTask<Pdf> HandleAsync(RenderRequest request, JobAttemptContext context, CancellationToken cancellationToken) =>
        renderer.RenderAsync(request, cancellationToken);
}
```

Register the catalog with the application's source-generated JSON metadata and bind the handler. `Use<T>()` registers the handler as scoped unless the application already did.

<!-- snippet: local-register -->
```csharp
builder.Services.AddBifrost(Documents.CompiledService, AppJson.Default)
    .UseLocalExecution()
    .For(Documents.Jobs.RenderV1).Use<PdfRenderer>();
```

After the host starts, resolve `IJobClient` from a scope. Producers in the same process need no setup: until the application registers its own `RemoteJobPrincipal` and `IJobStartPolicy`, an in-process caller is allowed and every remote caller is denied. Keep the delivery key across retries. The start result carries the receipt, and the reads take that receipt. A rejected start says why, such as a full pool.

<!-- snippet: local-submit -->
```csharp
var jobs = scope.ServiceProvider.GetRequiredService<IJobClient>();
var start = await jobs.StartJobAsync(Documents.Jobs.RenderV1, new RenderRequest("invoice-42"), "invoice-42", cancellationToken);
if (start is not JobStartResult<Pdf>.Accepted { Ticket: var ticket })
{
    return null;
}

var status = await jobs.GetStatusAsync(ticket, cancellationToken);
```

When status is terminal, read the typed outcome:

<!-- snippet: local-result -->
```csharp
var result = await jobs.GetResultAsync(ticket, cancellationToken);
```

Call `RecoverAsync` with the same handle and delivery key after a lost reply. Tune receipts and pool limits with `UseLocalExecution(options => ...)`; `options.ConfigurePool(Documents.Renders, limits => limits with { Concurrency = 4 })` starts from the compiled defaults. Local receipts belong to the process. `LevelUp.Bifrost.Durable` provides PostgreSQL-backed execution and recovery across restarts.

## Declare a workflow

Add a `Workflow<TState>` (or `Bifrost.Services.Routes.WorkflowDefinition<TState>`) class to the catalog with `[IncludesWorkflow<TWorkflow>]` and `[Workflow(name, version, stateSchema)]`. The generator validates the portable graph, proves ontology action-calculus bindings when present, and emits role manifests and typed handles. [Portable workflow routes](https://lvlup-sw.github.io/bifrost/guide/workflow-routes/)

## Observe a local pool

A host can enable bounded process-local observations on a pool by setting
`LocalPoolLimits.Observation`. Obtain its observer through
`LocalDispatcher.GetPoolObserver(pool)`. The host authorizes the tenant before
calling `SubscribeWork(tenant, invocationId)` or `ReadDeadLetters(tenant)`.
Use `SubscribeScaling()` for pool-wide target changes. Each subscription has
its own drop-oldest buffer and dropped-event counter. Cancelling or disposing
the reader detaches it. Consumers read events outside dispatch locks.

Rejections carry an invocation and admission outcome. Accepted transitions also
carry a work ID. The bounded dead-letter buffer retains the latest failed
attempts and rejections. The default payload setting records only metadata.
Enabling `IncludePayload` retains the submitted object reference until
eviction. Configure this only for observers trusted to inspect the work.

## Standalone priority queue

The package also contains the public
`Bifrost.Concurrency.ConcurrentPriorityQueue<TElement, TPriority>`. It can be
used without registering a job or starting a host. Its relaxed dequeue samples
striped queues. Use the best-observed operations when inspecting or removing
the smallest observed priority under a caller-provided comparer. Enumeration
copies one stripe at a time. Bounded queues reject new entries when all slots
are reserved.
