using System;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.ImperativeProbe;

internal sealed record Invoice(int Balance, DateTimeOffset Deadline, string Status = "issued",
    [property: JsonPropertyName("receipt")] Receipt? Receipt = null, string? CollectionId = null);

[JsonUnmappedMemberHandling(JsonUnmappedMemberHandling.Disallow)]
internal sealed record Receipt([property: JsonRequired] string MessageId, [property: JsonRequired] int Version = 1);

[Service("billing")]
[IncludesWorkflow<Reminder>]
internal static partial class Billing
{
    public static Pool BillingPool { get; } = new("billing");

    public static Job<int, Receipt> Send { get; } = new("send", 1)
    {
        InputSchema = "durable.value",
        ResultSchema = "reminder.receipt.v1",
        Pool = BillingPool,
        HandlerKey = "billing.send",
        Recovery = JobRecovery.Idempotent,
    };

    public static WorkflowSignal<int> Payment { get; } = new("payment", new("durable.value", 1));
}

internal static class InvoiceBindings
{
    [Binding("invoice.balance")]
    public static int Balance(Invoice state) => state.Balance;

    [Binding("invoice.deadline")]
    public static DateTimeOffset Deadline(Invoice state) => state.Deadline;

    [Binding("invoice.sent")]
    public static Invoice Sent(Invoice state, Receipt receipt) => state with { Receipt = Validate(receipt), Status = "reminded" };

    [Binding("invoice.failed")]
    public static Invoice Failed(Invoice state, DispatchFailure failure) => state with { Status = "failed" };

    [Binding("invoice.cancelled")]
    public static Invoice Cancelled(Invoice state, DispatchCancellation cancellation) => state with { Status = "cancelled" };

    [Binding("invoice.superseded")]
    public static Invoice Superseded(Invoice state, DispatchSupersession supersession) => state with { Status = "superseded" };

    [Binding("invoice.review")]
    public static Invoice Review(Invoice state, DispatchReviewRequired review) => state with { Status = "review" };

    [Binding("invoice.paid")]
    public static Invoice Paid(Invoice state, int payment) =>
        state with { Balance = state.Balance - payment, Status = "paid", Receipt = null };

    [Binding("invoice.overdue")]
    public static Invoice Overdue(Invoice state) =>
        state with { Status = "overdue", CollectionId = Validate(state.Receipt).MessageId, Receipt = null };

    internal static Receipt Validate(Receipt? value) =>
        value is { Version: 1 } && !string.IsNullOrWhiteSpace(value.MessageId)
            ? value : throw new JsonException("Expected a version 1 reminder receipt with a message ID.");
}

#if !IMPERATIVE_BODY
[Workflow("reminder", 1, "invoice.receipt.v1")]
internal sealed class Reminder : Workflow<Invoice>
{
    public override WorkflowPlan<Invoice> Flow =>
    [
        Delay("grace", TimeSpan.FromDays(3)),
        Dispatch("send", Billing.Send, InvoiceBindings.Balance, InvoiceBindings.Deadline, InvoiceBindings.Sent,
            onFailure: InvoiceBindings.Failed, onCancelled: InvoiceBindings.Cancelled,
            onSuperseded: InvoiceBindings.Superseded, onReviewRequired: InvoiceBindings.Review,
            policy: new(Retry: new RetryPolicy(3, TimeSpan.Zero))),
        AwaitSignal("payment", Billing.Payment, InvoiceBindings.Paid,
            timeout: TimeSpan.FromDays(7), onTimedOut: InvoiceBindings.Overdue,
            ifTimedOut: [Finish("unpaid")]),
        Finish("settled"),
    ];
}
#endif
