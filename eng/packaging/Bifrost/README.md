# LevelUp.Bifrost

Typed service authoring, generated roles, and local execution.

The package includes the workflow runtime, identity interfaces, and source generator.

## Declare, bind and submit

Declare a job as a get-only `Strategos.Services.Routes.Job<TRequest, TResult>` property on a static partial `[Service]` catalog. The generator emits a versioned handle, such as `Echo.Jobs.EchoV1`, and a compiled service catalog. Register an application `IJobStartPolicy`, the trusted caller in its DI scope, and the handler. This example uses source-generated JSON metadata for the request and result.

```csharp
builder.Services.AddScoped<EchoHandler>();
builder.Services.AddBifrost(Echo.CompiledService, SampleJson.Default.Options)
    .UseLocalExecution()
    .Bind(Echo.Jobs.EchoV1, (services, request, _, ct) =>
        services.GetRequiredService<EchoHandler>().HandleAsync(request, ct));
```

After the host starts, resolve `IJobClient` from the authenticated scope. Keep the delivery key across retries. The start result identifies an accepted job or explains its rejection.

```csharp
var jobs = scope.ServiceProvider.GetRequiredService<IJobClient>();
var started = await jobs.StartJobAsync(Echo.Jobs.EchoV1, new EchoRequest("hello"), deliveryKey, ct);
if (started is JobStartResult.Accepted accepted)
{
    var id = Guid.Parse(accepted.Receipt.WorkId);
    var status = await jobs.GetStatusAsync(Echo.Jobs.EchoV1, id, ct);
}
```

Call `RecoverAsync` with the same handle and delivery key after a lost reply. When status is terminal, `GetResultAsync` returns the typed outcome. Local receipts belong to the process and honor the configured retention limit. `LevelUp.Bifrost.Durable` provides PostgreSQL-backed execution and recovery across restarts.

## Declare a workflow

For a portable workflow, add the workflow type to the catalog with `[IncludesWorkflow]`. Declare nodes as properties and connect them in `Define`. For a typed Wolverine saga, put a static `StepPlan<TState>` property on a partial `[Workflow]` class. Applications using fluent builders can keep their declarations. [Portable workflow routes](https://lvlup-sw.github.io/bifrost/guide/workflow-routes/) · [Typed step plans](https://lvlup-sw.github.io/bifrost/guide/typed-step-plans/)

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
