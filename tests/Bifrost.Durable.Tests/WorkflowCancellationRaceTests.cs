using Microsoft.Extensions.DependencyInjection;

using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task TypedRunCompletionWinsOverLateCancellation(bool success)
    {
        var service = Compile(terminalFirst: true);
        await using var fixture = await Fixture.StartAsync(service: service, configureProducer: services => services.AddWorkflowHistory());
        await using var scope = fixture.OpenEffectScope();
        var client = RunClient(scope.ServiceProvider, Guid.NewGuid().ToString("N"));
        var accepted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(RunHandle(service), 1, "key");
        var intent = (await fixture.ReadVisitAsync(accepted.Receipt.FirstInvocation!.Value))!.Visit.Intent;
        var proof = await CompleteDispatchAsync(fixture, intent, success, 7);
        await Assert.That(await accepted.Run.RequestCancellationAsync()).IsTypeOf<WorkflowCancellationResult<int>.Refused>();
        await fixture.Coordinator.ResumeAsync(proof);
        var result = (WorkflowCancellationResult<int>.Completed)await accepted.Run.RequestCancellationAsync();
        await Assert.That(result.Completion).IsEqualTo(await accepted.Run.WaitForCompletionAsync());
        await Assert.That(result.Completion is WorkflowCompletion<int>.Succeeded).IsEqualTo(success);
        await Assert.That(result.Completion is WorkflowCompletion<int>.Failed).IsEqualTo(!success);

        var next = (WorkflowStartResult<int>.Accepted)await client.StartAsync(RunHandle(service), 2, "head-b");
        await Assert.That(next.Receipt.Generation).IsGreaterThan(accepted.Receipt.Generation);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var connected = RunClient(scope.ServiceProvider, accepted.Receipt.Tenant,
            observation: scope.ServiceProvider.GetRequiredService<IRunObservation>());
        var prior = (await connected.GetRunAsync(RunHandle(service), accepted.Run.Id))!;
        await Assert.That(await accepted.Run.WaitForCompletionAsync(timeout.Token)).IsEqualTo(result.Completion);
        await Assert.That((await prior.GetSnapshotAsync()).Completion).IsEqualTo(result.Completion);
        await Assert.That(await prior.RequestCancellationAsync()).IsEqualTo(result);
        var drained = await CollectUpdatesAsync(prior.WatchAsync(pageSize: 1, cancellationToken: timeout.Token));
        await Assert.That(drained.Count).IsGreaterThan(0);
        await Assert.That((await next.Run.GetSnapshotAsync()).Completion).IsNull();
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task TypedRunCancellationClosesSuspendedOrUnclaimedWorkOnce(bool suspended)
    {
        var service = Compile(approvalFirst: suspended);
        await using var fixture = await Fixture.StartAsync(service: service);
        await using var scope = fixture.OpenEffectScope();
        var client = RunClient(scope.ServiceProvider, Guid.NewGuid().ToString("N"));
        var accepted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(RunHandle(service), 1, "key");
        if (!suspended)
        {
            var visit = (await fixture.ReadVisitAsync(accepted.Receipt.FirstInvocation!.Value))!;
            await fixture.Dispatcher.AdmitAsync(new(visit.Visit.Intent.Address));
        }

        var results = await Task.WhenAll(accepted.Run.RequestCancellationAsync().AsTask(), accepted.Run.RequestCancellationAsync().AsTask());
        await Assert.That(results[0]).IsEqualTo(results[1]);
        await Assert.That(results[0]).IsEqualTo(new WorkflowCancellationResult<int>.Completed(new WorkflowCompletion<int>.Cancelled(1)));
        await Assert.That((await accepted.Run.GetSnapshotAsync()).Completion).IsTypeOf<WorkflowCompletion<int>.Cancelled>();
        await client.StartAsync(RunHandle(service), 2, "head-b");
        await Assert.That(await accepted.Run.RequestCancellationAsync()).IsEqualTo(results[0]);
    }

    [Test]
    public async Task TypedRunSupersessionFencesOldHandles()
    {
        var service = Compile();
        await using var fixture = await Fixture.StartAsync(service: service);
        await using var scope = fixture.OpenEffectScope();
        var client = RunClient(scope.ServiceProvider, Guid.NewGuid().ToString("N"));
        var handle = RunHandle(service);
        var first = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 1, "head-a");
        var second = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 2, "head-b");
        var stale = await client.GetRunAsync(handle, first.Run.Id);
        var result = (WorkflowCancellationResult<int>.Completed)await stale!.RequestCancellationAsync();
        await Assert.That(result.Completion).IsEqualTo(new WorkflowCompletion<int>.Superseded(1));
        await Assert.That(await stale.WaitForCompletionAsync()).IsEqualTo(result.Completion);
        await Assert.That((await second.Run.GetSnapshotAsync()).Completion).IsNull();
    }

    [Test]
    public async Task TypedRunWaitsForRecordedCompensationBeforeReportingCancellation()
    {
        var service = CompileThreeStepRollbackWorkflow();
        await using var fixture = await Fixture.StartAsync(service: service, customBindings: InvokeMultiVisitBindings);
        await using var scope = fixture.OpenEffectScope();
        bool granted = false;
        var client = RunClient(scope.ServiceProvider, Guid.NewGuid().ToString("N"),
            (_, _, operation, _) => ValueTask.FromResult(operation != RunOperation.Compensate || granted));
        var accepted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(RunHandle(service), 0, "key");
        var first = (await fixture.ReadVisitAsync(accepted.Receipt.FirstInvocation!.Value))!.Visit.Intent;
        var proof = await CompleteDispatchAsync(fixture, first, true, 10);
        fixture.ProveEffect(proof, "applied");
        await fixture.Coordinator.ResumeAsync(proof);
        await Assert.That(await accepted.Run.RequestCancellationAsync()).IsTypeOf<WorkflowCancellationResult<int>.Refused>();
        granted = true;
        await Assert.That(await accepted.Run.RequestCancellationAsync()).IsTypeOf<WorkflowCancellationResult<int>.Pending>();
        var pending = (await fixture.ReadRunAsync(first.Run))!;
        await Assert.That(await accepted.Run.RequestCancellationAsync()).IsTypeOf<WorkflowCancellationResult<int>.Pending>();
        await Assert.That((await accepted.Run.GetSnapshotAsync()).Completion).IsNull();
        var undo = (await fixture.ReadVisitAsync(pending.Rollback!.ActiveCompensationInvocationId!.Value))!.Visit.Intent;
        await fixture.Coordinator.ResumeAsync(await CompleteDispatchAsync(fixture, undo, true, 1));
        await Assert.That((await accepted.Run.GetSnapshotAsync()).Completion).IsTypeOf<WorkflowCompletion<int>.Cancelled>();
        await client.StartAsync(RunHandle(service), 2, "head-b");
        await Assert.That(await accepted.Run.WaitForCompletionAsync()).IsTypeOf<WorkflowCompletion<int>.Cancelled>();
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task TypedRunCancellationFencesBufferedAndSuspendedSignals(bool early)
    {
        var service = CompileDurableSleepAndSignalWorkflow(includeSignal: true);
        await using var fixture = await Fixture.StartAsync(service: service, customBindings: InvokeSleepAndSignalBindings);
        await using var scope = fixture.OpenEffectScope();
        var client = RunClient(scope.ServiceProvider, Guid.NewGuid().ToString("N"));
        var accepted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(RunHandle(service), 1, "key");
        var intent = (await fixture.ReadVisitAsync(accepted.Receipt.FirstInvocation!.Value))!.Visit.Intent;
        var signal = new WorkflowSignal { Name = "payment.captured", PayloadSchema = Schema, DeliveryKey = "early" };
        if (early)
        {
            var buffered = await fixture.Coordinator.DeliverSignalAsync(intent.Run, signal, Json(17));
            await Assert.That(buffered.Status).IsEqualTo(DurableSignalDeliveryStatus.Buffered);
        }
        else
        {
            await fixture.Coordinator.ResumeAsync(await CompleteDispatchAsync(fixture, intent, true, 2));
            await Assert.That((await fixture.ReadRunAsync(intent.Run))!.NextNode).IsEqualTo("await-capture");
        }

        var result = (WorkflowCancellationResult<int>.Completed)await accepted.Run.RequestCancellationAsync();
        await Assert.That(result.Completion).IsEqualTo(new WorkflowCompletion<int>.Cancelled(early ? 1 : 3));
        var late = await fixture.Coordinator.DeliverSignalAsync(intent.Run, signal with { DeliveryKey = "late" }, Json(9));
        await Assert.That(late.Status).IsEqualTo(DurableSignalDeliveryStatus.Ignored);
        await Assert.That((await accepted.Run.GetSnapshotAsync()).Completion).IsEqualTo(result.Completion);
    }
}
