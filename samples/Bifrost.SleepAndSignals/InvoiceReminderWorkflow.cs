using System.Text.Json.Serialization;

using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.SleepAndSignals;

internal sealed record InvoiceState(
    string InvoiceId,
    string Customer,
    decimal AmountDue,
    DateTimeOffset Deadline,
    string Status = "issued",
    string? ReminderMessageId = null,
    decimal AmountPaid = 0,
    string? PendingReview = null);

internal sealed record ReminderRequest(string InvoiceId, string Customer, decimal AmountDue);

internal sealed record ReminderReceipt(string MessageId, DateTimeOffset SentAt);

internal sealed record PaymentReceived(decimal Amount, string Reference);

[JsonSerializable(typeof(InvoiceState))]
[JsonSerializable(typeof(ReminderRequest))]
[JsonSerializable(typeof(ReminderReceipt))]
[JsonSerializable(typeof(PaymentReceived))]
[JsonSerializable(typeof(bool))]
[JsonSerializable(typeof(string))]
internal sealed partial class ReminderJson : JsonSerializerContext;

/// <summary>
/// Waits out a grace period, sends one reminder, then waits for the payment webhook. An unpaid invoice cools down for
/// a period chosen from its balance before it goes to collections. Every wait is a durable checkpoint, not a held thread.
/// </summary>
[Workflow("invoice-reminder", 1, ReminderCatalog.StateSchemaId)]
internal sealed class InvoiceReminderWorkflow : Workflow<InvoiceState>
{
    internal const int GraceDays = 3;
    internal const int PaymentWindowDays = 7;

    public override WorkflowPlan<InvoiceState> Flow =>
    [
        Delay("grace-period", TimeSpan.FromDays(GraceDays)),
        Dispatch(
            ReminderCatalog.SendReminder,
            request:
                [Binding("invoice.build-reminder")]
                static (s) => new ReminderRequest(s.InvoiceId, s.Customer, s.AmountDue),
            deadline:
                [Binding("invoice.deadline")]
                static (s) => s.Deadline,
            onSuccess:
                [Binding("invoice.apply-reminder")]
                static (s, receipt) =>
                    s with { Status = "reminded", ReminderMessageId = receipt.MessageId, PendingReview = null },
            onFailure:
                [Binding("invoice.reminder-failed")]
                static (s, _) =>
                    s with { Status = "reminder-failed", PendingReview = null },
            onCancelled:
                [Binding("invoice.reminder-cancelled")]
                static (s, _) =>
                    s with { Status = "reminder-cancelled", PendingReview = null },
            onReviewRequired: AwaitReview,
            retry: Retry.UpTo(3)),
        AwaitSignal(
            "await-payment",
            ReminderCatalog.PaymentReceived,
            [Binding("invoice.apply-payment")]
            static (s, payment) =>
                s with { Status = "paid", AmountPaid = s.AmountPaid + payment.Amount },
            timeout: TimeSpan.FromDays(PaymentWindowDays),
            onTimedOut:
                [Binding("invoice.mark-overdue")]
                static (s) => s with { Status = "overdue" },
            ifTimedOut:
            [
                Delay("collections-cooldown",
                    [Binding("invoice.select-cooldown")]
                    static (s) => TimeSpan.FromDays(s.AmountDue >= 1_000m ? 1 : 2)),
                Finish("sent-to-collections"),
            ]),
        Finish("paid"),
    ];

    [Binding("invoice.await-review")]
    private static InvoiceState AwaitReview(InvoiceState state, DispatchReviewRequired review) =>
        state with { Status = "awaiting-review", PendingReview = review.Code };
}

[Service("invoice-reminders")]
[IncludesWorkflow<InvoiceReminderWorkflow>]
internal static partial class ReminderCatalog
{
    internal const string StateSchemaId = "invoice.state.v1";
    internal const string ReminderInSchemaId = "invoice.reminder.request.v1";
    internal const string ReminderOutSchemaId = "invoice.reminder.receipt.v1";
    internal const string PaymentSchemaId = "billing.payment-received.v1";
    internal const string PaymentSignal = "billing.payment-received";

    public static ServiceOptions Options { get; } = new() { NormalizationVersion = 2 };

    public static Pool Billing { get; } = new("billing") { PerTenantConcurrency = 4 };

    public static MessageContract<PaymentReceived> PaymentContract { get; } = new(PaymentSchemaId, 1);

    public static WorkflowSignal<PaymentReceived> PaymentReceived { get; } = new(PaymentSignal, PaymentContract);

    /// <summary>Idempotent, so the runner may retry an attempt; the handler memoizes the e-mail it already sent.</summary>
    public static Job<ReminderRequest, ReminderReceipt> SendReminder { get; } =
        new("send-reminder", 1)
        {
            InputSchema = ReminderInSchemaId,
            ResultSchema = ReminderOutSchemaId,
            Pool = Billing,
            HandlerKey = "billing.send-reminder",
            Recovery = JobRecovery.Idempotent,
        };
}
