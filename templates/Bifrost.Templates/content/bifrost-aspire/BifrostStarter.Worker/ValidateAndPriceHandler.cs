using Bifrost.Execution;
using BifrostStarter.Catalog;
using Microsoft.Extensions.Logging;

namespace BifrostStarter.Worker;

/// <summary>Scoped IJobHandler validating line items and calculating order totals.</summary>
public sealed class ValidateAndPriceHandler(ILogger<ValidateAndPriceHandler> logger)
    : IJobHandler<OrderRequest, PricedOrder>
{
    public const decimal HighValueThreshold = 5_000m;

    public async ValueTask<PricedOrder> HandleAsync(
        OrderRequest request,
        JobAttemptContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);

        // Simulate heavier batch work when ItemCount > 10 so interactive tenant turns visibly leapfrog queued batches.
        int simulatedMs = request.ItemCount > 10 ? 35 : 5;
        await Task.Delay(simulatedMs, cancellationToken);

        decimal taxAndHandling = Math.Round(request.Subtotal * 0.0825m, 2, MidpointRounding.ToEven);
        decimal total = request.Subtotal + taxAndHandling;
        bool requiresApproval = total >= HighValueThreshold;

        logger.LogInformation(
            "Priced order {OrderId} for tenant {Tenant} (key {CustomerKey}): total={Total:C}, approval={RequiresApproval}",
            request.OrderId,
            context.Tenant,
            request.CustomerKey,
            total,
            requiresApproval);

        return new PricedOrder(request.OrderId, request.CustomerKey, total, requiresApproval);
    }
}
