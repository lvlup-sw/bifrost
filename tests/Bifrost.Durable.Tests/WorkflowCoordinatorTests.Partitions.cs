using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task PartitionedKernelDispatchCommitsOnlyOnceAndReleasesOwnership()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        await using var fixture = await Fixture.StartAsync(service: CompileThreeStepWorkflow(), useWorkflowKernel: true);
        var actor = new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "authenticated" };
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var winner = fixture.NewRun();
        var other = fixture.NewRun();
        Task<DispatchIntent?> Start(WorkflowRunIdentity run) =>
            fixture.Coordinator.StartPartitionedAsync(actor, "invoices", run, Json(5), inputs, ct);
        var step = (await Start(winner))!;
        await Assert.That((await Start(winner))!.InvocationId).IsEqualTo(step.InvocationId);
        await Assert.ThrowsAsync<WorkflowPartitionBusyException>(() => Start(other));
        for (int index = 1; index <= 3; index++)
        {
            await Assert.That(await fixture.ReadVisitAsync(step.InvocationId)).IsNull();
            var notice = await CompleteDispatchAsync(fixture, step, true, index);
            var resumed = await fixture.Coordinator.ResumeAsync(notice, cancellationToken: ct);
            await Assert.That(resumed.Disposition).IsEqualTo(ContinuationDisposition.Selected);
            var duplicate = await fixture.Coordinator.ResumeAsync(notice, cancellationToken: ct);
            await Assert.That(duplicate.Disposition).IsEqualTo(ContinuationDisposition.Ignored);
            if (index < 3)
            {
                step = resumed.Mutation!.NextIntent!;
                await Assert.ThrowsAsync<WorkflowPartitionBusyException>(() => Start(other));
            }
        }

        var settled = await WaitForSettledRunAsync(fixture, winner, useWorkflowKernel: true, ct);
        await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That((await Start(other))!.Run.Scope).IsEqualTo(other.Scope);
    }

    [Test]
    public async Task PartitionOwnerSurvivesParking()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        var schema = "p" + Guid.NewGuid().ToString("N");
        var service = CompileDurableSleepAndSignalWorkflow(includeSignal: true);
        Task<Fixture> OpenAsync() => Fixture.StartAsync(providerSchema: schema, service: service,
            allocationLimits: new() { Pool = 8, PerTenant = 8 }, customBindings: InvokeSleepAndSignalBindings);
        var actor = new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "authenticated" };
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        const string partition = "customer/invoices";
        try
        {
            WorkflowRunIdentity winner;
            WorkflowRunIdentity loser;
            await using (var left = await OpenAsync())
            await using (var right = await OpenAsync())
            {
                var candidates = Enumerable.Range(0, 12).Select(_ => left.NewRun()).ToArray();
                var starts = await Task.WhenAll(candidates.Select((run, i) => AttemptAsync(i % 2 == 0 ? left : right, run)));
                var started = starts.Single(x => x is not null)!;
                winner = started.Run;
                loser = candidates.First(run => run.Scope != winner.Scope);
                await Assert.That(await left.CountIntentsAsync(loser)).IsZero();
                await left.Coordinator.ResumeAsync(await CompleteDispatchAsync(left, started, true, 2), cancellationToken: ct);
                await Assert.That(await right.Coordinator.FindCallbackCursorAsync(winner, "payment.captured", ct)).IsNotNull();
                await Assert.That(await AttemptAsync(right, loser)).IsNull();
                await Assert.That((await AttemptAsync(right, winner))!.InvocationId).IsEqualTo(started.InvocationId);
            }

            await using var peer = await OpenAsync();
            await Assert.That(await AttemptAsync(peer, loser)).IsNull();
            var other = await peer.Coordinator.StartPartitionedAsync(actor, "other", peer.NewRun(), Json(1), inputs, ct);
            await peer.Coordinator.ResumeAsync(await CompleteDispatchAsync(peer, other!, true, 5), cancellationToken: ct);
            await Assert.That(await peer.Coordinator.FindCallbackCursorAsync(other!.Run, "payment.captured", ct)).IsNotNull();
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => peer.Coordinator.StartPartitionedAsync(
                actor, partition, peer.NewRun("foreign"), Json(1), inputs, ct));
            var cursor = (await peer.Coordinator.FindCallbackCursorAsync(winner, "payment.captured", ct))!.Value;
            var received = await peer.Coordinator.DeliverCallbackAsync(winner, cursor,
                new WorkflowSignal { Name = "payment.captured", DeliveryKey = "payment", PayloadSchema = Schema }, Json(3), "provider", ct);
            await Assert.That(await AttemptAsync(peer, loser)).IsNull();
            await peer.Coordinator.ResumeAsync(await CompleteDispatchAsync(peer, received.NextIntent!, true, 4), cancellationToken: ct);
            await Assert.That((await peer.ReadRunAsync(winner))!.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(await AttemptAsync(peer, loser)).IsNotNull();
            await Assert.That(await AttemptAsync(peer, winner)).IsNotNull();
            await Assert.That(await AttemptAsync(peer, peer.NewRun())).IsNull();
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }

        async Task<DispatchIntent?> AttemptAsync(Fixture host, WorkflowRunIdentity run)
        {
            try
            {
                return await host.Coordinator.StartPartitionedAsync(actor, partition, run, Json(1), inputs, ct);
            }
            catch (WorkflowPartitionBusyException)
            {
                return null;
            }
        }
    }
}
