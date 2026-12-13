using System;
using Bifrost.Experimental;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.ImperativeProbe;

internal sealed class Reminder : IWorkflow<Invoice>
{
    [DurableBody("reminder", 1, "invoice.receipt.v1")]
    [PersistedResult(nameof(Invoice.Receipt), "reminder.receipt.v1", 1, Producer = "send")]
    private static async WorkflowTask<Invoice> ExecuteAsync(WorkflowContext workflow, Invoice state)
    {
        await workflow.DelayAsync("grace", TimeSpan.FromDays(3));
        var receipt = await workflow.DispatchAsync("send", Billing.Send,
            InvoiceBindings.Balance(state), InvoiceBindings.Deadline(state), maxAttempts: 3,
            onFailure: nameof(InvoiceBindings.Failed), onCancelled: nameof(InvoiceBindings.Cancelled),
            onSuperseded: nameof(InvoiceBindings.Superseded), onReviewRequired: nameof(InvoiceBindings.Review),
            success: nameof(InvoiceBindings.Sent), reducers: typeof(InvoiceBindings));

        var payment = await workflow.WaitForSignalAsync("payment", Billing.Payment, TimeSpan.FromDays(7));
        return payment.Received switch
        {
            true => workflow.Finish("settled", InvoiceBindings.Paid(state, payment.Value)),
            false => workflow.Finish("unpaid", InvoiceBindings.Overdue(state with { Receipt = receipt })),
        };
    }
}
