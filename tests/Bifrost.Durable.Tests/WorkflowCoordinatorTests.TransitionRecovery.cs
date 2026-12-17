using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Wolverine.Runtime;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Property("Consumer", "113")]
    public async Task TransientTransitionRecovers()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var token = timeout.Token;
        await using var host = await Fixture.StartAsync(terminalFirst: true);
        foreach (var cut in new[] { TransactionMoment.BeforeCommit, TransactionMoment.AfterCommit })
        {
            var observer = new TransitionCut(cut);
            var services = host.Services;
            var transactions = new WorkflowTransactions(host.Database, host.Documents,
                services.GetRequiredService<IWolverineRuntime>(), NullLogger<WorkflowTransactions>.Instance, observer: observer);
            var writer = new DurableOutcomeWriter(transactions, services.GetRequiredService<PostgresAllocator>(),
                services.GetRequiredService<IDurableResultReader>());
            var run = host.NewRun();
            var intent = (await host.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), token))!;
            var work = (await host.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!.WorkId;
            var lease = (await host.ClaimAsync(run.Tenant, work))!;
            var outcome = await writer.CompleteWithRecoveryAsync(intent.Address, work, lease.LeaseId,
                new(AllocationOutcomeKind.Succeeded), new(Schema, Json(4)), token);
            await Assert.That(observer.Fired).IsTrue();
            await Assert.That(outcome.Status).IsEqualTo(cut == TransactionMoment.AfterCommit ? OutcomeStatus.Duplicate : OutcomeStatus.Applied);
            await Assert.That(outcome.Receipt!.Revision).IsEqualTo(1L);
            await Assert.That(await host.FindOutcomeAsync(run.Tenant, work, 2)).IsNull();
        }

        foreach (var reason in new[] { "Corrupt transition", "Unresolved external effect" })
        {
            var run = host.NewRun();
            var intent = (await host.Coordinator.StartAsync(run, Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), token))!;
            var work = (await host.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!.WorkId;
            var lease = (await host.ClaimAsync(run.Tenant, work))!;
            var hold = new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: reason);
            var result = await host.Writer.CompleteReconciledAsync(intent.Address, work, lease.LeaseId,
                reason == "Corrupt transition" ? WorkerEffectDecision.SafeToRetry : WorkerEffectDecision.Unknown,
                new(AllocationOutcomeKind.Succeeded), new(Schema, default), token);
            await Assert.That(result.Receipt!.Outcome).IsEqualTo(hold);
            await host.Coordinator.ResumeAsync(new(intent.Address, work, result.Receipt!.Revision), cancellationToken: token);
            await Assert.That(await host.ClaimAsync(run.Tenant, work)).IsNull();
            await Assert.That((await host.ReadVisitAsync(intent.InvocationId))!.Visit.Phase).IsEqualTo(DispatchPhase.AwaitingReview);
        }
    }

    private sealed class TransitionCut(TransactionMoment moment) : ITransactionObserver
    {
        internal bool Fired { get; private set; }

        public ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default)
        {
            if (!this.Fired && checkpoint.Transaction == ExecutionTransaction.Outcome && checkpoint.Moment == moment)
            {
                this.Fired = true;
                if (moment == TransactionMoment.BeforeCommit) throw new NpgsqlException("lost", new IOException());
                throw new WorkflowCommitUncertainException(ExecutionTransaction.Outcome, Guid.Parse(checkpoint.InvocationId), new IOException());
            }

            return ValueTask.CompletedTask;
        }
    }
}
