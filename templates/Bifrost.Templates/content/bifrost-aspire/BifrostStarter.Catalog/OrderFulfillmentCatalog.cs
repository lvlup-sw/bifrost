using Bifrost.Services;
using Bifrost.Services.Routes;

namespace BifrostStarter.Catalog;

/// <summary>Input contract for order pricing and validation.</summary>
public sealed record OrderRequest(string OrderId, string CustomerKey, decimal Subtotal, int ItemCount);

/// <summary>Result contract emitted by the pricing worker.</summary>
public sealed record PricedOrder(string OrderId, string CustomerKey, decimal Total, bool RequiresApproval);

/// <summary>Immutable workflow state carried across the FulfillOrder route.</summary>
public sealed record OrderFulfillmentState(
    OrderRequest Order,
    DateTimeOffset Deadline,
    PricedOrder? Priced = null,
    bool HighValueApproved = false,
    string? PendingReview = null);

/// <summary>Compiled order-fulfillment service catalog with a KeyedRelaxed pool.</summary>
[Service(ServiceId)]
[IncludesWorkflow<FulfillOrder>]
public static partial class OrderFulfillmentCatalog
{
    public const string ServiceId = "order-fulfillment";
    public const string FairnessRoute = "orders.customer-fairness-key";
    public const string OrderRequestSchema = "orders.request.v1";
    public const string PricedOrderSchema = "orders.priced.v1";
    public const string OrderStateSchema = "orders.fulfillment-state.v1";
    public const string HighValueGrant = "orders.approve-high-value";

    public static Pool KeyedRelaxed { get; } = new("keyed-relaxed")
    {
        Ordering = PoolOrdering.TenantRotationRelaxedPriority,
        PerTenantConcurrency = 2,
        PendingCapacity = new() { Default = 64, Minimum = 1, Maximum = 256 },
        FairnessKey = new PoolKeySelector<OrderRequest>(OrderRequestSchema, SelectCustomerKey),
    };

    public static Job<OrderRequest, PricedOrder> ValidateAndPrice { get; } =
        new("validate-and-price", 1)
        {
            InputSchema = OrderRequestSchema,
            ResultSchema = PricedOrderSchema,
            Pool = KeyedRelaxed,
            HandlerKey = "orders.validate-and-price",
            Recovery = JobRecovery.Idempotent,
        };

    [Binding(FairnessRoute)]
    public static string SelectCustomerKey(OrderRequest request) => request.CustomerKey;
}
