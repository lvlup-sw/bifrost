using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.Scenarios.GettingStarted;

#region invoice-authoring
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
#endregion
