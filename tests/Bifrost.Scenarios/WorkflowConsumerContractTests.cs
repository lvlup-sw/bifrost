using System.Runtime.CompilerServices;
using Bifrost.Contracts;
using Bifrost.Execution;

namespace Bifrost.Scenarios;

public sealed class WorkflowConsumerContractTests
{
    private static readonly WorkflowHandle<Invoice> InvoiceReminder = new("billing", "reminder", 1, "invoice.v1");
    private static readonly WorkflowSignal<Payment> PaymentReceived = new("payment", new("payment.v1", 1));

    [Test]
    public async Task ConsumerInfersTheInvoiceAndPaymentTypes()
    {
        var invoice = new Invoice("INV-101");
        var payment = new Payment("pay-101");
        IWorkflowRunClient workflows = new InvoiceClient();
        var ct = CancellationToken.None;

        var result = await workflows.StartAsync(InvoiceReminder, invoice, deliveryKey: invoice.Id, cancellationToken: ct);
        if (result is not WorkflowStartResult<Invoice>.Accepted { Run: var run } accepted)
        {
            throw new InvalidOperationException("Invoice admission failed.");
        }

        await Assert.That(accepted.Receipt.FirstInvocation).IsNull();
        await Assert.That(accepted.Replayed).IsFalse();
        var connected = await workflows.GetRunAsync(InvoiceReminder, run.Id, cancellationToken: ct);
        await Assert.That(connected).IsNotNull();
        var delivery = await connected!.SignalAsync(PaymentReceived, payment, deliveryKey: payment.Reference, cancellationToken: ct);
        await Assert.That(delivery).IsEqualTo(WorkflowSignalDisposition.Consumed);
        var updates = new List<WorkflowUpdate>();
        await foreach (var update in connected.WatchAsync(cancellationToken: ct))
        {
            updates.Add(update);
        }

        await Assert.That(updates.Single().Cursor).IsEqualTo(new WorkflowCursor(run.Id, 1));
        var snapshot = await connected.GetSnapshotAsync(ct);
        await Assert.That(snapshot.State).IsEqualTo(invoice with { Paid = true });
        await Assert.That(snapshot.Completion).IsEqualTo(await connected.WaitForCompletionAsync(ct));
        var replay = await workflows.StartAsync(InvoiceReminder, invoice, invoice.Id, ct);
        await Assert.That(replay).IsEqualTo(accepted with { Replayed = true });
        var rejected = await workflows.StartAsync(InvoiceReminder, invoice, "denied", ct);
        await Assert.That(rejected).IsEqualTo(new WorkflowStartResult<Invoice>.Rejected(JobStartFailure.Forbidden));
    }

    private sealed record Invoice(string Id, bool Paid = false);

    private sealed record Payment(string Reference);

    private sealed class InvoiceClient : IWorkflowRunClient
    {
        private readonly WorkflowStartReceipt receipt = new("tenant", "invoice", 1, "billing", "reminder", 1, "graph", "activation");
        private InvoiceRun? run;

        public ValueTask<WorkflowStartResult<TState>> StartAsync<TState>(WorkflowHandle<TState> workflow, TState initialState,
            string deliveryKey, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!InvoiceReminder.Equals(workflow) || initialState is not Invoice invoice || deliveryKey != invoice.Id)
            {
                return ValueTask.FromResult<WorkflowStartResult<TState>>(new WorkflowStartResult<TState>.Rejected(JobStartFailure.Forbidden));
            }

            var replayed = this.run is not null;
            this.run ??= new InvoiceRun(invoice);
            return ValueTask.FromResult<WorkflowStartResult<TState>>(
                new WorkflowStartResult<TState>.Accepted((WorkflowRun<TState>)(object)this.run, this.receipt, replayed));
        }

        public ValueTask<WorkflowRun<TState>?> GetRunAsync<TState>(WorkflowHandle<TState> workflow, WorkflowRunId id,
            CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(InvoiceReminder.Equals(workflow) && this.run?.Id == id ? this.run as WorkflowRun<TState> : null);
    }

    private sealed class InvoiceRun(Invoice invoice) : WorkflowRun<Invoice>(new("opaque-id"))
    {
        private WorkflowCompletion<Invoice>? completion;

        public override ValueTask<WorkflowSignalDisposition> SignalAsync<TPayload>(WorkflowSignal<TPayload> signal, TPayload payload,
            string deliveryKey, CancellationToken cancellationToken = default)
        {
            if (!PaymentReceived.Equals(signal) || payload is not Payment payment || payment.Reference != deliveryKey)
            {
                throw new InvalidOperationException("Unexpected payment.");
            }

            this.completion = new WorkflowCompletion<Invoice>.Succeeded(invoice with { Paid = true });
            return ValueTask.FromResult(WorkflowSignalDisposition.Consumed);
        }

        public override async IAsyncEnumerable<WorkflowUpdate> WatchAsync(WorkflowCursor? after = null, int pageSize = 100,
            [EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.Yield();
            cancellationToken.ThrowIfCancellationRequested();
            if (this.completion is not null && after is null)
            {
                yield return new(new(this.Id, 1), "completed", "payment", DateTimeOffset.UnixEpoch);
            }
        }

        public override ValueTask<WorkflowSnapshot<Invoice>> GetSnapshotAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(new WorkflowSnapshot<Invoice>(this.completion?.State ?? invoice, this.completion));

        public override ValueTask<WorkflowCompletion<Invoice>> WaitForCompletionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(this.completion ?? throw new InvalidOperationException("Payment expected."));
    }
}
