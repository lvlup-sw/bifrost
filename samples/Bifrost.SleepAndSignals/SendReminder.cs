using System.Collections.Concurrent;

using Bifrost.Execution;

namespace Bifrost.SleepAndSignals;

/// <summary>Typed handler of the reminder job. Each external call is a memoized sub-step of the attempt.</summary>
/// <remarks>A retried attempt reads the recorded e-mail receipt back instead of e-mailing the customer twice.</remarks>
internal sealed class SendReminder(Mailer mailer, Ledger ledger, TimeProvider clock) : IJobHandler<ReminderRequest, ReminderReceipt>
{
    internal const string EmailStepKey = "email.send";
    internal const string LedgerStepKey = "ledger.record";

    public async ValueTask<ReminderReceipt> HandleAsync(ReminderRequest request, JobAttemptContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);

        var receipt = await context.RunAsync(
            EmailStepKey,
            ReminderJson.Default.ReminderReceipt,
            _ => ValueTask.FromResult(new ReminderReceipt(mailer.Send(request.Customer, $"Invoice {request.InvoiceId}: {request.AmountDue:C} is due."), clock.GetUtcNow())),
            cancellationToken: cancellationToken);

        await context.RunAsync(
            LedgerStepKey,
            ReminderJson.Default.Boolean,
            _ => ValueTask.FromResult(ledger.Record(request.InvoiceId, receipt.MessageId)),
            cancellationToken: cancellationToken);
        return receipt;
    }
}

/// <summary>Counts the e-mails the sample sends.</summary>
internal sealed class Mailer
{
    private readonly ConcurrentQueue<string> sent = new();

    internal int SentTo(string customer) => this.sent.Count(recipient => recipient == customer);

    internal string Send(string customer, string body)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(body);
        this.sent.Enqueue(customer);
        return $"msg-{customer}-{this.sent.Count}";
    }
}

/// <summary>A ledger whose first write for an invoice fails, the way a flaky dependency does.</summary>
internal sealed class Ledger
{
    private readonly ConcurrentDictionary<string, int> writes = new();

    internal int WritesFor(string invoice) => this.writes.GetValueOrDefault(invoice);

    internal bool Record(string invoice, string messageId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        return this.writes.AddOrUpdate(invoice, 1, (_, count) => count + 1) == 1
            ? throw new InvalidOperationException($"The ledger timed out recording the reminder for {invoice}.")
            : true;
    }
}
