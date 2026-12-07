using Bifrost.Services;
using Bifrost.Services.Routes;

namespace BifrostStarter.Catalog;

/// <summary>Order fulfillment workflow routing high-value orders through an operator approval gate.</summary>
[ServiceWorkflow(WorkflowId, 1, OrderFulfillmentCatalog.OrderStateSchema)]
public sealed class FulfillOrder : ServiceWorkflow<OrderFulfillmentState>
{
    public const string WorkflowId = "fulfill-order";

    private ServiceTerminalTarget<OrderFulfillmentState> Fulfilled { get; } = Finish("fulfilled");

    private ServiceTerminalTarget<OrderFulfillmentState> Rejected { get; } = Finish("rejected");

    public override ServicePlan<OrderFulfillmentState> Flow =>
    [
        Dispatch(
            "validate-and-price",
            OrderFulfillmentCatalog.ValidateAndPrice,
            SelectOrderRequest,
            SelectOperationKey,
            SelectDeadline,
            ApplyPricing),
        Switch(
            "route-by-value",
            [
                When(
                    "high-value",
                    RequiresExecutiveApproval,
                    [
                        Approve(
                            "approve-high-value",
                            OrderFulfillmentCatalog.HighValueGrant,
                            timeout: TimeSpan.FromHours(4),
                            onRejectedOrTimedOut: Rejected),
                    ]),
            ]),
        Fulfilled,
    ];

    [Binding("orders.select-request")]
    public static OrderRequest SelectOrderRequest(OrderFulfillmentState state) => state.Order;

    [Binding("orders.select-operation")]
    public static OperationKey SelectOperationKey(OrderFulfillmentState state) =>
        new("price-" + state.Order.OrderId);

    [Binding("orders.select-deadline")]
    public static DateTimeOffset SelectDeadline(OrderFulfillmentState state) => state.Deadline;

    [Binding("orders.apply-pricing")]
    public static OrderFulfillmentState ApplyPricing(OrderFulfillmentState state, PricedOrder priced) =>
        state with { Priced = priced };

    [Binding("orders.requires-executive-approval")]
    public static bool RequiresExecutiveApproval(OrderFulfillmentState state) =>
        state.Priced?.RequiresApproval == true;
}
