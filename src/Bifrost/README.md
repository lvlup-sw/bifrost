# Bifrost workflows

Declare services and workflows with canonical `[Service]` catalogs and `Workflow<TState>` plans (or `Bifrost.Services.Routes.WorkflowDefinition<TState>` route graphs). Start with [portable workflow routes](../../docs/src/content/docs/guide/workflow-routes.md).

## Installation

```bash
dotnet add package LevelUp.Bifrost
```

## Canonical workflow

Given an immutable `OrderState` record and `[Binding]`-annotated static reducers, `Workflow<OrderState>` declares the workflow plan directly on `Flow`:

```csharp
using Bifrost.Services;
using Bifrost.Services.Routes;

[Service("orders")]
[IncludesWorkflow<ProcessOrderWorkflow>]
public static partial class OrdersService
{
    public static Pool Main { get; } = new("main");
}

[Workflow("process-order", 1, "orders.state.v1")]
public sealed class ProcessOrderWorkflow : Workflow<OrderState>
{
    public override WorkflowPlan<OrderState> Flow =>
    [
        Step("validate-order", ValidateOrder),
        Step("process-payment", ProcessPayment),
        Step("send-confirmation", SendConfirmation),
        Finish("done"),
    ];

    [Binding("orders.validate")]
    private static OrderState ValidateOrder(OrderState state) => state;

    [Binding("orders.pay")]
    private static OrderState ProcessPayment(OrderState state) => state;

    [Binding("orders.confirm")]
    private static OrderState SendConfirmation(OrderState state) => state;
}
```

The package includes the Roslyn source generator, which compiles `[Service]` catalogs into portable graphs, role manifests, typed job/workflow handles, and compile-time ontology action-refinement proofs.

## Documentation

- **[Getting Started Guide](https://lvlup-sw.github.io/bifrost/guide/)** - Installation and first workflow
- **[Workflow API Reference](https://lvlup-sw.github.io/bifrost/reference/api/workflow)** - Complete API documentation
- **[Examples](https://lvlup-sw.github.io/bifrost/examples/)** - Real-world workflow patterns

## License

BSL 1.1 (converts to Apache 2.0). See [`LICENSE`](../../LICENSE) for terms and the Additional Use Grant.

### Local schedule fault recovery

A local host can register a `LocalScheduleRestartPolicy` singleton for its compiled schedule delivery loop. The first fault within a window retries immediately. Later faults use the configured backoff. A zero backoff uses the normal polling interval after the first restart. When the restart budget is exhausted, the schedule loop stops and writes an error. The loaded schedule cursor and delivery receipts remain available for inspection in the journal.

A compiled local schedule host can opt in to `AddBifrostLocalScheduleRetention` for exact service, tenant and schedule scopes. The background sweep moves a bounded batch of confirmed deliveries out of the mutable dispatch index after their admission deadlines. It keeps the configured number of newest automatic records and honors a separate manual retention period. The immutable archive preserves occurrence IDs, work receipts and manual replay markers for the life of the process. Archive storage grows with retained evidence.
