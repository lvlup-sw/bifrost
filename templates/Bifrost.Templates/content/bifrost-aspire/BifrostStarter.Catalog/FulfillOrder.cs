using Bifrost.Services;
using Bifrost.Services.Routes;

namespace BifrostStarter.Catalog;

/// <summary>Order fulfillment workflow routing high-value orders through an operator approval gate.</summary>
[Workflow(WorkflowId, 1, OrderFulfillmentCatalog.OrderStateSchema)]
public sealed class FulfillOrder : Workflow<OrderFulfillmentState>
{
    public const string WorkflowId = "fulfill-order";

    private WorkflowTerminalTarget<OrderFulfillmentState> Fulfilled { get; } = Finish("fulfilled");

    private WorkflowTerminalTarget<OrderFulfillmentState> Rejected { get; } = Finish("rejected");

    public override WorkflowPlan<OrderFulfillmentState> Flow =>
    [
        Dispatch(
            "validate-and-price",
            OrderFulfillmentCatalog.ValidateAndPrice,
            SelectOrderRequest,
            SelectOperationKey,
            SelectDeadline,
            ApplyPricing,
            onReviewRequired: AwaitReview),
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

    /// <summary>Records that pricing waits for an operator review, so the run state shows the stop.</summary>
    [Binding("orders.await-review")]
    public static OrderFulfillmentState AwaitReview(OrderFulfillmentState state, DispatchReviewRequired review) =>
        state with { PendingReview = review.Code };

    [Binding("orders.requires-executive-approval")]
    public static bool RequiresExecutiveApproval(OrderFulfillmentState state) =>
        state.Priced?.RequiresApproval == true;
}
