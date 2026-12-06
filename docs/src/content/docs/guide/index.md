---
title: "Getting Started"
---

# Getting Started

Start with the declaration that matches the workflow you want to run.

| When the host runs | Declare | Guide |
| --- | --- | --- |
| A Wolverine saga whose steps implement `IWorkflowStep<TState>` | A static `StepPlan<TState>` property on a `[Workflow]` class | [Typed step plans](./typed-step-plans/) |
| A versioned service with Bifrost jobs, workers and approval gates | A `[Service]` catalog and named node properties connected in `Define` | [Portable workflow routes](./workflow-routes/) |

## A typed workflow

With the order state and its three step classes in scope, this is the complete declaration.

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

The generator supplies the `Definition` property and emits the Wolverine saga and messages. To build the typed definition from steps selected at runtime, construct a plan and call `plan.Compile("process-order")`. A generated saga requires a workflow topology known at build time.

## Guide Contents

The first-workflow tutorial introduces the property syntax. The branching, parallel, loop and approval tutorials also illustrate the fluent API for existing applications.

| Tutorial | Description |
|----------|-------------|
| [Installation](./installation) | Package setup and configuration |
| [First Workflow](./first-workflow) | Build an order processing workflow |
| [Branching](./branching) | Conditional routing with Branch DSL |
| [Parallel Execution](./parallel) | Fork/Join for concurrent execution |
| [Loops](./loops) | RepeatUntil for iterative refinement |
| [Approvals](./approvals) | Human-in-the-loop with AwaitApproval |
| [Agent Selection](./agents) | Thompson Sampling for agent routing |

## Next Steps

Ready to begin? Start with [Installation](./installation) to set up your development environment.

For conceptual background, see [Core Concepts](/learn/core-concepts) in the Learn section. For API details, consult the [Reference](/reference/) documentation.
