# Bifrost workflows

Declare new workflows with C# properties. For a versioned service with jobs and workers, start with [portable workflow routes](../../docs/src/content/docs/guide/workflow-routes.md). For a Wolverine saga with typed steps, use a step plan.

## Installation

```bash
dotnet add package LevelUp.Bifrost
```

## Typed workflow

Given an order state and three `IWorkflowStep<OrderState>` implementations, the plan lists the steps in execution order.

```csharp
using Strategos.Attributes;
using Strategos.Steps.Declarations;

[Workflow("process-order")]
public static partial class ProcessOrderWorkflowDefinition
{
    public static StepPlan<OrderState> Plan => new()
    {
        Steps =
        [
            new RunStep<OrderState, ValidateOrder>(),
            new RunStep<OrderState, ProcessPayment>(),
            new RunStep<OrderState, SendConfirmation>(),
        ],
    };
}
```

The package includes the source generator. Version 4.0 uses property declarations for both typed plans and portable catalogs. See [typed step plans](../../docs/src/content/docs/guide/typed-step-plans.md) for branches, loops, parallel paths, human review and migration checks.

## Documentation

- **[Getting Started Guide](https://lvlup-sw.github.io/bifrost/guide/)** - Installation and first workflow
- **[Workflow API Reference](https://lvlup-sw.github.io/bifrost/reference/api/workflow)** - Complete API documentation
- **[Examples](https://lvlup-sw.github.io/bifrost/examples/)** - Real-world workflow patterns

## License

MIT

### Local schedule fault recovery

A local host can register a `LocalScheduleRestartPolicy` singleton for its compiled schedule delivery loop. The first fault within a window retries immediately. Later faults use the configured backoff. A zero backoff uses the normal polling interval after the first restart. When the restart budget is exhausted, the schedule loop stops and writes an error. The loaded schedule cursor and delivery receipts remain available for inspection in the journal.

A compiled local schedule host can opt in to `AddStrategosLocalScheduleRetention` for exact service, tenant and schedule scopes. The background sweep moves a bounded batch of confirmed deliveries out of the mutable dispatch index after their admission deadlines. It keeps the configured number of newest automatic records and honors a separate manual retention period. The immutable archive preserves occurrence IDs, work receipts and manual replay markers for the life of the process. Archive storage grows with retained evidence.
