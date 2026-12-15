# Bifrost workflows

Declare services and workflows with canonical `[Service]` catalogs and `Workflow<TState>` plans (or `Bifrost.Services.Routes.WorkflowDefinition<TState>` route graphs). Start with [portable workflow routes](../../docs/src/content/docs/guide/workflow-routes.md).

## Installation

```bash
dotnet add package LevelUp.Bifrost
```

## Canonical workflow

Import `Bifrost.Services` and `Bifrost.Services.Routes`. The job supplies the request and result types and the key for this single dispatch. The host runs the job after admission.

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

Use explicit keys for repeated jobs. Preserve existing binding IDs with `[Binding]` when migrating deployed workflows. The [workflow guide](../../docs/src/content/docs/guide/workflow-routes.md) covers fragments, retry limits, outcome reducers and .NET 10 compatibility.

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
