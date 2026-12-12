using System;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.ImperativeProbe;

internal sealed record Authorization(string AuthorizationId);
internal sealed record Decline(string Reason);
internal sealed record Review(string ReviewId);

[JsonConverter(typeof(PaymentConverter))]
#if NET11_0_OR_GREATER
internal union Payment(Authorization, Decline, Review);
#else
internal readonly record struct Payment(object Value);
#endif

internal sealed class PaymentConverter() : WorkflowUnionConverter<Payment>(
    static payment => payment.Value,
    Define("authorized", "payment.authorized.v1", Metadata<Authorization>(),
        static value => new Payment(value), static value => !string.IsNullOrWhiteSpace(value.AuthorizationId)),
    Define("declined", "payment.declined.v1", Metadata<Decline>(),
        static value => new Payment(value), static value => !string.IsNullOrWhiteSpace(value.Reason)),
    Define("requires-review", "payment.requires-review.v1", Metadata<Review>(),
        static value => new Payment(value), static value => !string.IsNullOrWhiteSpace(value.ReviewId)))
{
    private static JsonTypeInfo<T> Metadata<T>()
    {
        var options = new JsonSerializerOptions(JsonSerializerDefaults.Web)
        {
            UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
            RespectRequiredConstructorParameters = true,
            RespectNullableAnnotations = true,
            NumberHandling = JsonNumberHandling.Strict,
            PropertyNameCaseInsensitive = false,
        };
        options.MakeReadOnly(populateMissingResolver: true);
        return (JsonTypeInfo<T>)options.GetTypeInfo(typeof(T));
    }
}

internal sealed record Order(int Id, DateTimeOffset Deadline, Payment Decision, string Status);

[Service("orders")]
[IncludesWorkflow<Pay>]
internal static partial class OrderCatalog
{
    public static Pool BillingPool { get; } = new("billing");

    public static Job<int, Payment> Charge { get; } = new("charge", 1)
    {
        InputSchema = "durable.value",
        ResultSchema = "payment.decision.v1",
        Pool = BillingPool,
        HandlerKey = "billing.charge",
        Recovery = JobRecovery.Idempotent,
    };
}

internal static class OrderBindings
{
    public enum Destination
    {
        Accept,
        Decline,
        Review,
    }

    [Binding("order.id")]
    public static int Id(Order state) => state.Id;

    [Binding("order.deadline")]
    public static DateTimeOffset Deadline(Order state) => state.Deadline;

    [Binding("order.charged")]
    public static Order Charged(Order state, Payment payment) => state with { Decision = payment };

    [Binding("order.failed")]
    public static Order Failed(Order state, DispatchFailure failure) => state with { Status = "failed" };

    [Binding("order.cancelled")]
    public static Order Cancelled(Order state, DispatchCancellation cancellation) => state with { Status = "cancelled" };

    [Binding("order.superseded")]
    public static Order Superseded(Order state, DispatchSupersession supersession) => state with { Status = "superseded" };

    [Binding("order.operator-review")]
    public static Order OperatorReview(Order state, DispatchReviewRequired review) => state with { Status = "operator-review" };

    [Binding("order.approved")]
    public static Order Approved(Order state) => state with { Status = "approved" };

    [Binding("order.declined")]
    public static Order Declined(Order state) => state with { Status = "declined" };

    [Binding("order.manual")]
    public static Order Manual(Order state) => state with { Status = "manual" };

    [Binding("order.rejected")]
    public static Order Rejected(Order state) => state with { Status = "rejected" };

    public static Destination Choose(Order state) =>
#if NET11_0_OR_GREATER
        state.Decision switch
#else
        state.Decision.Value switch
#endif
    {
        Authorization => Destination.Accept,
        Decline => Destination.Decline,
        Review => Destination.Review,
        _ => (Destination)(-1),
    };
}

#if !IMPERATIVE_BODY
[Workflow("pay", 1, "order.v1")]
internal sealed class Pay : Workflow<Order>
{
    public override WorkflowPlan<Order> Flow =>
    [
        Dispatch("charge", OrderCatalog.Charge, OrderBindings.Id, OrderBindings.Deadline, OrderBindings.Charged,
            onFailure: OrderBindings.Failed, onCancelled: OrderBindings.Cancelled,
            onSuperseded: OrderBindings.Superseded, onReviewRequired: OrderBindings.OperatorReview,
            policy: new(Retry: new RetryPolicy(3, TimeSpan.Zero))),
        Branch("decision", OrderBindings.Choose,
        [
            When(OrderBindings.Destination.Accept, "authorized", [Step("approve", OrderBindings.Approved), Finish("paid")]),
            When(OrderBindings.Destination.Decline, "declined", [Step("refuse", OrderBindings.Declined), Finish("refused")]),
            When(OrderBindings.Destination.Review, "requires-review",
            [
                Step("refer", OrderBindings.Manual),
                Approve("review", "billing.review", timeout: TimeSpan.FromDays(1),
                    onRejectedOrTimedOut: [Step("reject", OrderBindings.Rejected), Finish("no")]),
                Step("accept", OrderBindings.Approved),
                Finish("yes"),
            ]),
        ]),
    ];
}
#endif
