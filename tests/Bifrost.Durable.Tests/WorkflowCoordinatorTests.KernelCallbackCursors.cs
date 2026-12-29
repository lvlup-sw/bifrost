using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    // A run that the PostgreSQL kernel owns has no coordinator record. The callback API must find its wait in the kernel tables.
    // The consumed result after the refused callback also proves that the refusal buffered nothing under that delivery key.
    [Test]
    public async Task KernelCallbackReachesOnlyTheOpenSignalWait()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = cts.Token;
        string prefix = "kcb" + Guid.NewGuid().ToString("N");
        string tenant = "tenant-kcb-" + Guid.NewGuid().ToString("N")[..8];
        string poolName = "cbwait-" + Guid.NewGuid().ToString("N")[..8];
        const string workflowKey = "fluent-active-signal";
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);

        using var host = BuildSignalApprovalHost(
            source,
            prefix,
            tenant,
            poolName,
            useWorkflowKernel: true,
            static (_, value, _, _) => ValueTask.FromResult(value + 5),
            static (_, value, _, _) => ValueTask.FromResult(value + 100));
        try
        {
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);
            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var inspection = scope.ServiceProvider.GetRequiredService<IWorkflowInspectionSource>();
            var coordinator = scope.ServiceProvider.GetRequiredService<DurableCoordinator>();
            var handle = new WorkflowHandle<KernelSignalApprovalOrder>(
                "kernel-signals-approvals-proof",
                workflowKey,
                1,
                "kernel.sigapp.order.v1");
            var started = (WorkflowStartResult<KernelSignalApprovalOrder>.Accepted)await runs.StartAsync(
                handle,
                new KernelSignalApprovalOrder(10, DateTimeOffset.UtcNow.AddMinutes(5)),
                "scope-kcb-1",
                ct);
            await WaitForRunWaitingNodeAsync(inspection, tenant, workflowKey, started.Receipt.Scope, "await-payment", ct);

            var row = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(source, tenant, workflowKey, 1, started.Receipt.Scope, ct);
            await Assert.That(row).IsNotNull().Because("the kernel owns this run");
            WorkflowRunIdentity run = EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(row!).Run;
            var payment = KernelSignalsApprovalsCatalog.PaymentStep;
            var signal = new WorkflowSignal { Name = payment.Name, PayloadSchema = payment.Contract.Schema, DeliveryKey = "callback-1" };
            var payload = JsonSerializer.SerializeToElement(40);
            const string actor = "payment-provider";

            var cursor = await coordinator.FindCallbackCursorAsync(run, payment.Name, ct);
            await Assert.That(cursor).IsNotNull();
            await Assert.That(await coordinator.FindCallbackCursorAsync(run, "another.signal", ct)).IsNull();

            var replaced = await coordinator.DeliverCallbackAsync(run, Guid.NewGuid(), signal, payload, actor, ct);
            await Assert.That(replaced.Status).IsEqualTo(DurableSignalDeliveryStatus.Ignored);
            await Assert.That(await coordinator.FindCallbackCursorAsync(run, payment.Name, ct)).IsEqualTo(cursor);

            var consumed = await coordinator.DeliverCallbackAsync(run, cursor!.Value, signal, payload, actor, ct);
            await Assert.That(consumed.Status).IsEqualTo(DurableSignalDeliveryStatus.Consumed);
            var repeated = await coordinator.DeliverCallbackAsync(run, cursor.Value, signal, payload, actor, ct);
            await Assert.That(repeated.Status).IsEqualTo(DurableSignalDeliveryStatus.Duplicate);
            var stranger = await coordinator.DeliverCallbackAsync(run, cursor.Value, signal, payload, "another-actor", ct);
            await Assert.That(stranger.Status).IsEqualTo(DurableSignalDeliveryStatus.Ignored);

            _ = await started.Run.WaitForCompletionAsync(ct);
            await Assert.That(await coordinator.FindCallbackCursorAsync(run, payment.Name, ct)).IsNull();
            await host.StopAsync(ct);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }
}
