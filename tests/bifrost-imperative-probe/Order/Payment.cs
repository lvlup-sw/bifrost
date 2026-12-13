using System;
using Bifrost.Experimental;
using Bifrost.Services;

namespace Bifrost.ImperativeProbe;

internal sealed class Pay : IWorkflow<Order>
{
    [DurableBody("pay", 1, "order.v1")]
    private static async WorkflowTask<Order> ExecuteAsync(WorkflowContext workflow, Order state)
    {
        await workflow.DispatchAsync("charge", OrderCatalog.Charge,
            OrderBindings.Id(state), OrderBindings.Deadline(state), maxAttempts: 3,
            onFailure: nameof(OrderBindings.Failed), onCancelled: nameof(OrderBindings.Cancelled),
            onSuperseded: nameof(OrderBindings.Superseded), onReviewRequired: nameof(OrderBindings.OperatorReview),
            success: nameof(OrderBindings.Charged), reducers: typeof(OrderBindings));
        switch (workflow.Route("decision", OrderBindings.Choose(state)))
        {
            case OrderBindings.Destination.Accept:
                workflow.Label("authorized");
                workflow.Step("approve", OrderBindings.Approved(state));
                return workflow.Finish("paid", state);
            case OrderBindings.Destination.Decline:
                workflow.Label("declined");
                workflow.Step("refuse", OrderBindings.Declined(state));
                return workflow.Finish("refused", state);
            case OrderBindings.Destination.Review:
                workflow.Label("requires-review");
                workflow.Step("refer", OrderBindings.Manual(state));
                if (await workflow.ApproveAsync("review", "billing.review", TimeSpan.FromDays(1)))
                {
                    workflow.Step("accept", OrderBindings.Approved(state));
                    return workflow.Finish("yes", state);
                }
                else
                {
                    workflow.Step("reject", OrderBindings.Rejected(state));
                    return workflow.Finish("no", state);
                }

            default:
                return workflow.Unreachable<Order>();
        }
    }
}
