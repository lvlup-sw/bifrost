using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Services;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task RunStatusSeparatesRecordedResultsFromGenerationAuthority()
    {
        var pending = new WorkflowRollbackState(Guid.NewGuid(), "undo", "operator", EdgeKind.Cancelled);
        foreach (var active in new long?[] { null, 0, 1, 2, 3 })
        {
            foreach (var outcome in new EdgeKind?[] { null, EdgeKind.Success, EdgeKind.Failure, EdgeKind.Cancelled, EdgeKind.TimedOut, EdgeKind.Superseded })
            {
                WorkflowRunStatus Read() => WorkflowRunStatus.Classify(2, active, null, null, outcome, null, false);
                if (active is null or < 2)
                {
                    await Assert.ThrowsAsync<UnauthorizedAccessException>(() => Task.FromResult(Read()));
                }
                else
                {
                    await Assert.That(Read()).IsEqualTo(new WorkflowRunStatus.Terminal(outcome ?? EdgeKind.Success));
                }
            }

            foreach (var phase in new WorkflowRunStatus[]
            {
                new WorkflowRunStatus.Open(), new WorkflowRunStatus.RollingBack(), new WorkflowRunStatus.Review(),
            })
            {
                WorkflowRunStatus Read() => WorkflowRunStatus.Classify(2, active, "node", Guid.NewGuid(), null,
                    phase is WorkflowRunStatus.RollingBack ? pending : null, phase is WorkflowRunStatus.Review);
                if (active is null or < 2)
                {
                    await Assert.ThrowsAsync<UnauthorizedAccessException>(() => Task.FromResult(Read()));
                }
                else
                {
                    await Assert.That(Read()).IsEqualTo(active == 2 ? phase : new WorkflowRunStatus.Terminal(EdgeKind.Superseded));
                }
            }
        }

        await Assert.That(WorkflowRunStatus.Classify(2, 2, null, null, EdgeKind.ReviewRequired, null, false))
            .IsTypeOf<WorkflowRunStatus.Review>();
        await Assert.That(WorkflowRunStatus.Classify(2, 3, null, null, EdgeKind.Failure, pending, false))
            .IsEqualTo(new WorkflowRunStatus.Terminal(EdgeKind.Failure));
        await Assert.ThrowsAsync<InvalidOperationException>(() => Task.FromResult(
            WorkflowRunStatus.Classify(2, 3, "node", Guid.NewGuid(), EdgeKind.Success, null, false)));
        await Assert.ThrowsAsync<InvalidOperationException>(() => Task.FromResult(
            WorkflowRunStatus.Classify(2, 2, null, null, EdgeKind.Success, pending with { Completed = true }, false)));
        await Assert.ThrowsAsync<InvalidOperationException>(() => Task.FromResult(
            WorkflowRunStatus.Classify(2, 2, null, null, EdgeKind.Iterate, null, false)));
    }

    [Test]
    public async Task RunStatusExplicitRollbackOpensANewRevisionAfterTheWatchDrains()
    {
        var service = CompileThreeStepRollbackWorkflow();
        await using var fixture = await Fixture.StartAsync(service: service, customBindings: InvokeMultiVisitBindings,
            configureProducer: services => services.AddWorkflowHistory());
        await using var scope = fixture.OpenEffectScope();
        var client = RunClient(scope.ServiceProvider, Guid.NewGuid().ToString("N"),
            observation: scope.ServiceProvider.GetRequiredService<IRunObservation>());
        var accepted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(RunHandle(service), 0, "key");
        var first = (await fixture.ReadVisitAsync(accepted.Receipt.FirstInvocation!.Value))!.Visit.Intent;
        var proof = await CompleteDispatchAsync(fixture, first, true, 10);
        fixture.ProveEffect(proof, "step1-applied");
        var second = (await fixture.Coordinator.ResumeAsync(proof)).Mutation!.NextIntent!;
        var third = (await fixture.Coordinator.ResumeAsync(await CompleteDispatchAsync(fixture, second, true, 20))).Mutation!.NextIntent!;
        await fixture.Coordinator.ResumeAsync(await CompleteDispatchAsync(fixture, third, true, 30));
        var before = (await fixture.ReadRunAsync(first.Run))!;
        await Assert.That(before.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var original = await CollectUpdatesAsync(accepted.Run.WatchAsync(pageSize: 1, cancellationToken: timeout.Token));
        var rollback = await fixture.Coordinator.RollbackWorkflowAsync(first.Run,
            new(Guid.NewGuid(), "operator", new HashSet<string> { DurableCoordinator.CompensationGrant }, "undo"));
        await Assert.That(rollback.Accepted).IsTrue();
        await Assert.That((await fixture.ReadRunAsync(first.Run))!.Revision).IsEqualTo(before.Revision + 1);
        await Assert.That((await accepted.Run.GetSnapshotAsync()).Completion).IsNull();
        await fixture.Coordinator.ResumeAsync(await CompleteDispatchAsync(fixture, rollback.NextCompensationIntent!, true, 1));
        var later = await CollectUpdatesAsync(accepted.Run.WatchAsync(original[^1].Cursor, 1, timeout.Token));
        await Assert.That(later.Count(update => update.Kind == "OperatorRollbackStarted")).IsEqualTo(1);
        await Assert.That(await accepted.Run.WaitForCompletionAsync(timeout.Token)).IsTypeOf<WorkflowCompletion<int>.Cancelled>();
    }
}
