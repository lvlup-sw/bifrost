using Bifrost.Contracts;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.SleepAndSignals;

using Microsoft.Extensions.DependencyInjection;

namespace Basileus.Smoke.Tests;

public sealed class WorkflowConsumptionTests
{
    [Test]
    public async Task GeneratedInvoiceHandlesReconnectBufferAndCancelAcrossScopes()
    {
        var services = new ServiceCollection();
        services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "contoso", ActorId = "billing" });
        services.AddSingleton<IJobStartPolicy, BillingAccess>();
        services.AddBifrost(ReminderCatalog.CompiledService, ReminderJson.Default)
            .UseLocalExecution()
            .AddLocalWorkflows<BillingAccess>(new ReminderCatalogContinuationBindings(ReminderJson.Default.Options))
            .Bind(ReminderCatalog.Jobs.SendReminderV1, static (_, _, _, _) =>
                ValueTask.FromResult(new ReminderReceipt("mail-1", DateTimeOffset.UnixEpoch)));
        await using var provider = services.BuildServiceProvider();
        var workflow = ReminderCatalog.Workflows.InvoiceReminderV1;
        var invoice = new InvoiceState("INV-1", "acme", 250m, DateTimeOffset.UnixEpoch.AddDays(30));
        WorkflowRunId id;
        await using (var first = provider.CreateAsyncScope())
        {
            var client = first.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var start = await client.StartAsync(workflow, invoice, deliveryKey: invoice.InvoiceId);
            id = ((WorkflowStartResult<InvoiceState>.Accepted)start).Run.Id;
        }

        await using var second = provider.CreateAsyncScope();
        var other = second.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
        var run = await other.GetRunAsync(workflow, id) ?? throw new InvalidOperationException("Missing invoice");
        var payment = new PaymentReceived(250m, "payment-1");
        var early = await run.SignalAsync(ReminderCatalog.PaymentReceived, payment, deliveryKey: payment.Reference);
        var duplicate = await run.SignalAsync(ReminderCatalog.PaymentReceived, payment, deliveryKey: payment.Reference);
        await Assert.That(early).IsEqualTo(WorkflowSignalDisposition.Buffered);
        await Assert.That(duplicate).IsEqualTo(WorkflowSignalDisposition.Duplicate);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        await run.RequestCancellationAsync(deadline.Token);
        var completion = await run.WaitForCompletionAsync(deadline.Token);
        await Assert.That(completion).IsTypeOf<WorkflowCompletion<InvoiceState>.Cancelled>();
        await Assert.That((await run.GetSnapshotAsync()).Completion).IsEqualTo(completion);
    }

    private sealed class BillingAccess : IWorkflowRunAccess, IJobStartPolicy
    {
        public ValueTask<bool> AuthorizeAsync(RemoteJobPrincipal principal, WorkflowRunIdentity run,
            WorkflowRunOperation operation, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.TenantId == run.Tenant && principal.ActorId == "billing");

        public ValueTask<JobStartAccess> AuthorizeAsync(RemoteJobPrincipal principal, JobKeyV1 job,
            JobStartOperation operation, CancellationToken cancellationToken) =>
            ValueTask.FromResult(JobStartAccess.Concealed);
    }
}
