---
title: "Your First Workflow"
---

# Your First Workflow

:::caution[Written for the retired typed step plans]
This page shows typed step plans (`StepPlan<TState>`) or generated Wolverine sagas, which have been removed. Workflows are now `[Service]` catalogs compiled into service graphs that run on `LocalWorkflowRunner` or `DurableCoordinator`. See [workflow routes](/bifrost/guide/workflow-routes/) for the current declaration.
:::

In this tutorial, you will build a complete order processing workflow that validates orders, processes payments, fulfills shipments, and sends confirmations. This example demonstrates the core patterns you will use in every Bifrost application.

## What You Will Build

An e-commerce order processing workflow with four sequential steps:

1. **ValidateOrder** - Check order data and inventory
2. **ProcessPayment** - Charge the customer
3. **FulfillOrder** - Ship the items
4. **SendConfirmation** - Notify the customer

Each step receives the current state, performs work, and returns an updated state.

## Step 1: Define the State

Every workflow needs a state object that holds all data as the workflow progresses. State is immutable - steps create new state instances rather than modifying the original.

```csharp
using Bifrost.Abstractions;
using Bifrost.Attributes;

[WorkflowState]
public record OrderState : IWorkflowState
{
    public Guid WorkflowId { get; init; }
    public Order Order { get; init; } = null!;
    public bool IsValid { get; init; }
    public PaymentResult? Payment { get; init; }
    public ShipmentInfo? Shipment { get; init; }
    public OrderStatus Status { get; init; }
}

public record Order(
    string CustomerId,
    IReadOnlyList<OrderItem> Items,
    Address ShippingAddress);

public record OrderItem(string ProductId, int Quantity, decimal Price);

public record PaymentResult(string TransactionId, bool Success);

public record ShipmentInfo(string TrackingNumber, DateOnly EstimatedDelivery);

public enum OrderStatus { Pending, Validated, Paid, Shipped, Completed }
```

The `[WorkflowState]` attribute triggers source generation, creating reducer logic and serialization support automatically.

## Step 2: Define the Workflow

Put the steps in execution order in a static plan property. The generator adds the `Definition` property to the partial class.

```csharp
using Bifrost.Attributes;
using Bifrost.Steps.Declarations;

[Workflow("process-order")]
public static partial class ProcessOrderWorkflowDefinition
{
    public static StepPlan<OrderState> Plan => new()
    {
        Steps =
        [
            new RunStep<OrderState, ValidateOrder>(),
            new RunStep<OrderState, ProcessPayment>(),
            new RunStep<OrderState, FulfillOrder>(),
            new RunStep<OrderState, SendConfirmation>(),
        ],
    };
}
```

## Step 3: Implement the Steps

Each step implements `Bifrost.Abstractions.IWorkflowStep<TState>` and returns a `Bifrost.Steps.StepResult<TState>`. The application supplies the validator, payment service, fulfillment service and notification service used here.

### ValidateOrder

```csharp
public class ValidateOrder : IWorkflowStep<OrderState>
{
    private readonly IOrderValidator _validator;

    public ValidateOrder(IOrderValidator validator)
    {
        _validator = validator;
    }

    public async Task<StepResult<OrderState>> ExecuteAsync(
        OrderState state,
        StepContext context,
        CancellationToken ct)
    {
        var validationResult = await _validator.ValidateAsync(state.Order, ct);

        if (!validationResult.IsValid)
        {
            throw new InvalidOperationException(validationResult.ErrorMessage);
        }

        return StepResult<OrderState>.FromState(
            state with { IsValid = true, Status = OrderStatus.Validated });
    }
}
```

Notice several patterns:

- **Dependency injection** - Services are injected via constructor
- **Immutable state updates** - Use a record `with` expression to return updated state
- **Failed work** - The handler throws when it cannot complete the step
- **Cancellation support** - Always pass the `CancellationToken` to async operations

### ProcessPayment

```csharp
public class ProcessPayment : IWorkflowStep<OrderState>
{
    private readonly IPaymentService _paymentService;

    public ProcessPayment(IPaymentService paymentService)
    {
        _paymentService = paymentService;
    }

    public async Task<StepResult<OrderState>> ExecuteAsync(
        OrderState state,
        StepContext context,
        CancellationToken ct)
    {
        var amount = state.Order.Items.Sum(i => i.Price * i.Quantity);
        var payment = await _paymentService.ChargeAsync(
            state.Order.CustomerId,
            amount,
            ct);

        if (!payment.Success)
        {
            throw new InvalidOperationException("Payment processing failed.");
        }

        return StepResult<OrderState>.FromState(
            state with { Payment = payment, Status = OrderStatus.Paid });
    }
}
```

### FulfillOrder

```csharp
public class FulfillOrder : IWorkflowStep<OrderState>
{
    private readonly IFulfillmentService _fulfillment;

    public FulfillOrder(IFulfillmentService fulfillment)
    {
        _fulfillment = fulfillment;
    }

    public async Task<StepResult<OrderState>> ExecuteAsync(
        OrderState state,
        StepContext context,
        CancellationToken ct)
    {
        var shipment = await _fulfillment.ShipAsync(
            state.Order.Items,
            state.Order.ShippingAddress,
            ct);

        return StepResult<OrderState>.FromState(
            state with { Shipment = shipment, Status = OrderStatus.Shipped });
    }
}
```

### SendConfirmation

```csharp
public class SendConfirmation : IWorkflowStep<OrderState>
{
    private readonly INotificationService _notifications;

    public SendConfirmation(INotificationService notifications)
    {
        _notifications = notifications;
    }

    public async Task<StepResult<OrderState>> ExecuteAsync(
        OrderState state,
        StepContext context,
        CancellationToken ct)
    {
        await _notifications.SendOrderConfirmationAsync(
            state.Order.CustomerId,
            state.Shipment!.TrackingNumber,
            ct);

        return StepResult<OrderState>.FromState(state with { Status = OrderStatus.Completed });
    }
}
```

## Step 4: Register Services

Register the generated workflow and the application services it uses with the Wolverine host:

```csharp
services.AddProcessOrderWorkflow();
services.AddScoped<IOrderValidator, OrderValidator>();
services.AddScoped<IPaymentService, StripePaymentService>();
services.AddScoped<IFulfillmentService, WarehouseFulfillmentService>();
services.AddScoped<INotificationService, EmailNotificationService>();
```

## Step 5: Start the Workflow

In a configured Wolverine host, publish the generated start command through the message bus. Use the same workflow ID in the command and the initial state.

```csharp
var workflowId = Guid.NewGuid();
var state = new OrderState { WorkflowId = workflowId, Order = order };
await bus.PublishAsync(new StartProcessOrderCommand(workflowId, state));
```

The generated `ProcessOrderSaga` handles the command and dispatches the first step. The generated completion handlers fold each returned state into the saga and advance its phase. Configure Wolverine and Marten persistence in the host to resume work across restarts.

## Next Steps

For branching, parallel paths, loops and approvals in the current declaration form, see [workflow routes](../workflow-routes/). These tutorials show each control-flow pattern in context.

- [Branching](./branching) - Route to different paths based on conditions
- [Parallel Execution](./parallel) - Run independent steps concurrently
- [Loops](./loops) - Iterate until a condition is met
- [Approvals](./approvals) - Pause for human input
