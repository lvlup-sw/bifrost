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
            "send-reminder",
            ReminderCatalog.SendReminder,
            InvoiceBindings.BuildReminder,
            InvoiceBindings.ReadDeadline,
            InvoiceBindings.ApplyReminder,
            onFailure: InvoiceBindings.MarkReminderFailed,
            onCancelled: InvoiceBindings.MarkReminderCancelled,
            onReviewRequired: InvoiceBindings.AwaitReview,
            policy: new(Retry: new RetryPolicy(3, TimeSpan.Zero))),
        AwaitSignal<PaymentReceived>(
            "await-payment",
            ReminderCatalog.PaymentSignal,
            ReminderCatalog.PaymentContract,
            InvoiceBindings.ApplyPayment,
            timeout: TimeSpan.FromDays(PaymentWindowDays),
            onTimedOut: InvoiceBindings.MarkOverdue,
            ifTimedOut:
            [
                Delay("collections-cooldown", InvoiceBindings.SelectCooldown),
                Finish("sent-to-collections"),
            ]),
        Finish("paid"),
    ];
}

internal static class InvoiceBindings
{
    [Binding("invoice.build-reminder")]
    public static ReminderRequest BuildReminder(InvoiceState state) => new(state.InvoiceId, state.Customer, state.AmountDue);

    [Binding("invoice.deadline")]
    public static DateTimeOffset ReadDeadline(InvoiceState state) => state.Deadline;

    [Binding("invoice.apply-reminder")]
    public static InvoiceState ApplyReminder(InvoiceState state, ReminderReceipt receipt) =>
        state with { Status = "reminded", ReminderMessageId = receipt.MessageId, PendingReview = null };

    /// <summary>Records why the reminder waits for an operator, so the run shows the review.</summary>
    [Binding("invoice.await-review")]
    public static InvoiceState AwaitReview(InvoiceState state, DispatchReviewRequired review) =>
        state with { Status = "awaiting-review", PendingReview = review.Code };

    /// <summary>Records that the reminder failed and clears any review code.</summary>
    [Binding("invoice.reminder-failed")]
    public static InvoiceState MarkReminderFailed(InvoiceState state, DispatchFailure failure) =>
        state with { Status = "reminder-failed", PendingReview = null };

    /// <summary>Records that the reminder was cancelled and clears any review code.</summary>
    [Binding("invoice.reminder-cancelled")]
    public static InvoiceState MarkReminderCancelled(InvoiceState state, DispatchCancellation cancellation) =>
        state with { Status = "reminder-cancelled", PendingReview = null };

    [Binding("invoice.apply-payment")]
    public static InvoiceState ApplyPayment(InvoiceState state, PaymentReceived payment) =>
        state with { Status = "paid", AmountPaid = state.AmountPaid + payment.Amount };

    [Binding("invoice.mark-overdue")]
    public static InvoiceState MarkOverdue(InvoiceState state) => state with { Status = "overdue" };

    /// <summary>Large balances go to collections after one day; small ones get two more days.</summary>
    [Binding("invoice.select-cooldown")]
    public static TimeSpan SelectCooldown(InvoiceState state) => TimeSpan.FromDays(state.AmountDue >= 1_000m ? 1 : 2);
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
