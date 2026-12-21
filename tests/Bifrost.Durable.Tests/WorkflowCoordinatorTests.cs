using System.Collections.Immutable;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Wolverine;
using Wolverine.Postgresql;

namespace Bifrost.Durable.Tests;

[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task ProjectedWorkflowVisitsCannotEnterTheStandaloneStore()
    {
        await using var fixture = await Fixture.StartAsync();
        var intent = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var carrier = (await fixture.ReadVisitAsync(intent.InvocationId))!;
        await using var session = fixture.Documents.LightweightSession();
        await Assert.That(() => session.Insert(carrier)).Throws<InvalidDataException>();
        await Assert.That(() => session.Store(carrier)).Throws<InvalidDataException>();
        await Assert.That(await session.Query<WorkflowVisitDocument>().CountAsync()).IsEqualTo(0);
        await Assert.That((await fixture.ReadVisitAsync(intent.InvocationId))!.Visit.Intent.InvocationId).IsEqualTo(intent.InvocationId);
    }

    /// <summary>Exercises eager admission and continuation, explicit opt-out and observer bypass with real carrier leases.</summary>
    /// <returns>The asynchronous test.</returns>
    [Test]
    [Arguments(true, false)]
    [Arguments(false, false)]
    [Arguments(true, true)]
    public async Task EagerCoLocatedFastPathFusesTransactionsRespectsOptionsAndBypassesObserverAndRecovery(bool eager, bool observed)
    {
        var observer = observed ? new NoopTransactionObserver() : null;
        await using var fixture = await Fixture.StartAsync(
            productionFastPath: !observed,
            transactionObserver: observer,
            configureProducer: services => services.AddSingleton(new DurableWorkflowOptions
            {
                EnableEagerAdmission = eager,
                EnableEagerOutcomeResume = eager,
            }));
        var run = fixture.NewRun();
        var first = (await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var visit = (await fixture.ReadVisitAsync(first.InvocationId))!.Visit;
        bool fused = eager && !observed;
        Guid work;
        if (fused)
        {
            await Assert.That(visit.WorkId).IsNotNull();
            await Assert.That(visit.Phase).IsEqualTo(DispatchPhase.AwaitingOutcome);
            work = visit.WorkId!.Value;
        }
        else
        {
            await Assert.That(visit.WorkId).IsNull();
            await Assert.That(visit.Phase).IsEqualTo(DispatchPhase.AwaitingAdmission);
            if (observer is not null)
            {
                await Assert.That(observer.CheckpointCount).IsGreaterThan(0);
            }

            var admitted = await fixture.Dispatcher.AdmitAsync(new(first.Address));
            await Assert.That(admitted.Status).IsEqualTo(AdmissionStatus.Accepted);
            work = admitted.Receipt!.WorkId;
        }

        var lease = (await fixture.ClaimAsync(run.Tenant, work))!;
        var outcome = await fixture.Writer.CompleteAsync(first.Address, work, lease.LeaseId,
            new AllocationOutcome(AllocationOutcomeKind.Succeeded), new DurableTypedResult(Schema, Json(17)));
        await Assert.That(outcome.Status).IsEqualTo(OutcomeStatus.Applied);
        var notice = new OutcomeNotification(first.Address, work, outcome.Receipt!.Revision);
        if (!fused)
        {
            await Assert.That((await fixture.ReadRunAsync(run))!.NextNode).IsEqualTo("first");
            await Assert.That((await fixture.Coordinator.ResumeAsync(notice)).Disposition).IsEqualTo(ContinuationDisposition.Selected);
        }

        var advanced = (await fixture.ReadRunAsync(run))!;
        await Assert.That(advanced.NextNode).IsEqualTo("second");
        await Assert.That(advanced.CurrentInvocation).IsNotNull();
        await Assert.That(advanced.CurrentInvocation).IsNotEqualTo(first.InvocationId);
        var second = (await fixture.ReadVisitAsync(advanced.CurrentInvocation!.Value))!.Visit;
        await Assert.That(second.WorkId.HasValue).IsEqualTo(fused);
        await Assert.That(second.Phase).IsEqualTo(fused ? DispatchPhase.AwaitingOutcome : DispatchPhase.AwaitingAdmission);
        await Assert.That((await fixture.Coordinator.ResumeAsync(notice)).Disposition).IsEqualTo(ContinuationDisposition.Ignored);
    }

    private const string Schema = "durable.value";
    private const string Pool = "durable-test-pool";

    [Test]
    public async Task EveryBoundaryRollsBackAndResumeStagesExactlyOneSuccessor()
    {
        await using var fixture = await Fixture.StartAsync();
        var run = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));

        fixture.Fault.Cut(ExecutionTransaction.Request);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.StartAsync(run, Json(0), inputs));
        await Assert.That(await fixture.ReadRunAsync(run)).IsNull();
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(0L);
        var intent = (await fixture.Coordinator.StartAsync(run, Json(0), inputs))!;
        var retried = await fixture.Coordinator.StartAsync(run, Json(0), inputs);
        await Assert.That(retried?.InvocationId).IsEqualTo(intent.InvocationId);

        fixture.Fault.Cut(ExecutionTransaction.Admit);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Dispatcher.AdmitAsync(new(intent.Address)));
        var unresolved = await fixture.ReadVisitAsync(intent.InvocationId);
        await Assert.That(unresolved!.Visit.WorkId).IsNull();
        await Assert.That(await fixture.FindReceiptAsync(intent)).IsNull();

        var receipt = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
        await Assert.That((await fixture.ReadVisitAsync(intent.InvocationId))!.Visit.WorkId).IsEqualTo(receipt.WorkId);
        var lease = (await fixture.ClaimAsync(run.Tenant, receipt.WorkId))!;
        var result = new DurableTypedResult(Schema, Json(17));
        var outcome = new AllocationOutcome(AllocationOutcomeKind.Succeeded);
        await Assert.ThrowsAsync<ArgumentException>(() => fixture.Writer.CompleteAsync(intent.Address, receipt.WorkId, lease.LeaseId, outcome));

        fixture.Fault.Cut(ExecutionTransaction.Outcome);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Writer.CompleteAsync(intent.Address, receipt.WorkId, lease.LeaseId, outcome, result));
        await Assert.That(await fixture.FindOutcomeAsync(run.Tenant, receipt.WorkId, 1)).IsNull();
        using (var documents = fixture.Documents.QuerySession())
        {
            await Assert.That(await documents.Query<WorkflowResultDocument>().CountAsync()).IsEqualTo(0);
        }

        var committed = await fixture.Writer.CompleteAsync(intent.Address, receipt.WorkId, lease.LeaseId, outcome, result);
        var notice = new OutcomeNotification(intent.Address, receipt.WorkId, committed.Receipt!.Revision);
        await Assert.That(committed.Status).IsEqualTo(OutcomeStatus.Applied);
        fixture.Fault.Cut(ExecutionTransaction.Resume);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.ResumeAsync(notice));
        await Assert.That((await fixture.ReadVisitAsync(intent.InvocationId))!.Visit.LastOutcomeRevision).IsEqualTo(0);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);

        var resumed = await fixture.Coordinator.ResumeAsync(notice);
        await Assert.That(resumed.Disposition).IsEqualTo(ContinuationDisposition.Selected);
        var next = resumed.Mutation!.NextIntent!;
        await Assert.That(next.InvocationId).IsNotEqualTo(intent.InvocationId);
        using var body = JsonDocument.Parse(next.InputBytes.AsMemory());
        await Assert.That(body.RootElement.GetInt32()).IsEqualTo(17);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(2L);
        await Assert.That((await fixture.Coordinator.ResumeAsync(notice)).Disposition).IsEqualTo(ContinuationDisposition.Ignored);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(2L);
    }

    [Test]
    public async Task DurableInboxRoutesAdmissionAndOutcomeToRegisteredHandlers()
    {
        await using var fixture = await Fixture.StartAsync(listen: true);
        var run = fixture.NewRun();
        var intent = (await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        Guid originalWork = await fixture.WaitForAsync("initial admission",
            async () => (await fixture.ReadVisitAsync(intent.InvocationId))?.Visit.WorkId);
        var lease = (await fixture.ClaimAsync(run.Tenant, originalWork))!;
        var update = await fixture.Writer.CompleteAsync(intent.Address, originalWork, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(41)));
        await Assert.That(update.Status).IsEqualTo(OutcomeStatus.Applied);

        Guid successor = await fixture.WaitForAsync("outcome continuation", async () => await fixture.CountIntentsAsync(run) == 2
            ? (await fixture.ReadRunAsync(run))?.CurrentInvocation : null);
        await Assert.That(successor).IsNotEqualTo(intent.InvocationId);
        await Assert.That((await fixture.ReadVisitAsync(intent.InvocationId))!.Visit.LastOutcomeRevision).IsEqualTo(1);
        var linked = await fixture.WaitForAsync("successor admission",
            async () => (await fixture.ReadVisitAsync(successor))?.Visit.WorkId);
        await Assert.That(linked).IsNotEqualTo(originalWork);
    }

    [Test]
    public async Task FullPoolDefersAndAnExpiredIntentOpensAVisitCase()
    {
        await using var fixture = await Fixture.StartAsync();
        var first = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(first.Address))).Status).IsEqualTo(AdmissionStatus.Accepted);

        var waiting = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(1), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(waiting.Address))).Status).IsEqualTo(AdmissionStatus.Full);
        var wakeAt = (await fixture.ReadVisitAsync(waiting.InvocationId))!.WakeAt;
        await Assert.That(wakeAt.HasValue).IsTrue();
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(waiting.Address))).Status).IsEqualTo(AdmissionStatus.Full);
        await Assert.That((await fixture.ReadVisitAsync(waiting.InvocationId))!.WakeAt).IsEqualTo(wakeAt);
        await Assert.That(await fixture.FindReceiptAsync(waiting)).IsNull();

        var expired = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(-10))))!;
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(expired.Address))).Status).IsEqualTo(AdmissionStatus.Expired);
        var visit = (await fixture.ReadVisitAsync(expired.InvocationId))!.Visit;
        await Assert.That(visit.Phase).IsEqualTo(DispatchPhase.AwaitingReview);
        await Assert.That(visit.WorkId).IsNull();
        var review = (await SqlSupervisorAndBatchStore.ListReconciliationCasesAsync(fixture.Documents)).Single();
        await Assert.That(review.Address).IsEqualTo(expired.Address);
        await Assert.That(review.Revision).IsEqualTo(0);
    }

    [Test]
    public async Task ReviewSuspendsWithoutSelectingItsCurrentCursorAndLaterSettlesTheSameVisit()
    {
        await using var fixture = await Fixture.StartAsync();
        var run = fixture.NewRun();
        var intent = (await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var receipt = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
        var lease = (await fixture.ClaimAsync(run.Tenant, receipt.WorkId))!;
        var review = await fixture.Writer.CompleteAsync(intent.Address, receipt.WorkId, lease.LeaseId,
            new(AllocationOutcomeKind.ReviewRequired, Reason: "operator confirmation required"));
        var suspended = await fixture.Coordinator.ResumeAsync(new(intent.Address, receipt.WorkId, review.Receipt!.Revision));
        await Assert.That(suspended.Mutation!.After.Phase).IsEqualTo(DispatchPhase.AwaitingReview);
        await Assert.That(suspended.Mutation.NextNode).IsNull();
        await Assert.That(suspended.Mutation.NextCursorId).IsNull();
        await Assert.That((await fixture.ReadRunAsync(run))!.CurrentInvocation).IsEqualTo(intent.InvocationId);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);

        var approved = await fixture.Writer.DecideAsync(intent.Address, receipt.WorkId,
            new(Guid.NewGuid(), review.Receipt.Revision, "operator", "reviewed", new(AllocationOutcomeKind.Succeeded)),
            new(Schema, Json(14)));
        await Assert.That(approved.Status).IsEqualTo(OutcomeStatus.Applied);

        var resumed = await fixture.Coordinator.ResumeAsync(new(intent.Address, receipt.WorkId, approved.Receipt!.Revision));
        await Assert.That(resumed.Mutation!.NextIntent!.InvocationId).IsNotEqualTo(intent.InvocationId);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(2L);
    }

    [Test]
    public async Task AllTerminalForkUsesDeclaredArmOrderAcrossReorderedOutcomes()
    {
        await using var fixture = await Fixture.StartAsync(fork: true);
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        var frame = await fixture.ReadForkAsync(run);

        await Assert.That(frame.Arms.Select(arm => arm.Label).ToArray()).IsEquivalentTo(new[] { "left", "right" });
        foreach (var arm in frame.Arms)
        {
            var intent = (await fixture.ReadVisitAsync(arm.Invocation!.Value))!.Visit.Intent;
            await Assert.That((await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Status).IsEqualTo(AdmissionStatus.Accepted);
        }

        var right = await Finish(frame.Arms[1], true);
        await Assert.That((await fixture.Coordinator.ResumeAsync(right)).Mutation!.NextIntent).IsNull();
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(2L);
        await Assert.That((await fixture.Coordinator.ResumeAsync(right)).Disposition).IsEqualTo(ContinuationDisposition.Ignored);

        var left = await Finish(frame.Arms[0], false);
        var joined = await fixture.Coordinator.ResumeAsync(left);
        var next = joined.Mutation!.NextIntent!;
        using var payload = JsonDocument.Parse(next.InputBytes.AsMemory());
        await Assert.That(payload.RootElement.GetInt32()).IsEqualTo(-197);
        await Assert.That((await fixture.Coordinator.ResumeAsync(left)).Disposition).IsEqualTo(ContinuationDisposition.Ignored);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(3L);

        async Task<OutcomeNotification> Finish(WorkflowForkArmState arm, bool success)
        {
            var intent = (await fixture.ReadVisitAsync(arm.Invocation!.Value))!.Visit.Intent;
            var receipt = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
            var lease = (await fixture.ClaimAsync(run.Tenant, receipt.WorkId))!;
            var settled = await fixture.Writer.CompleteAsync(intent.Address, receipt.WorkId, lease.LeaseId,
                success ? new(AllocationOutcomeKind.Succeeded) : new(AllocationOutcomeKind.Failed, Reason: "branch failure"),
                success ? new(Schema, Json(3)) : null);
            return new OutcomeNotification(intent.Address, receipt.WorkId, settled.Receipt!.Revision);
        }
    }

    [Test]
    public async Task ApprovalCommitsOneEligibleDecisionAndUsesTheOriginalTimeout()
    {
        await using var fixture = await Fixture.StartAsync(approvalTimeout: TestTiming.Deadline(TimeSpan.FromMilliseconds(900)));
        var timely = fixture.NewRun();
        await fixture.Coordinator.StartAsync(timely, Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        var first = (await fixture.ReadRunAsync(timely))!;
        var grant = new HashSet<string> { "review.accept" };
        var approved = new WorkflowApprovalDecision(Guid.NewGuid(), "reviewer", true, grant);
        fixture.Fault.Cut(ExecutionTransaction.Resume);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Coordinator.DecideApprovalAsync(first.Run, first.CursorId!.Value, approved));
        var winner = await fixture.Coordinator.DecideApprovalAsync(first.Run, first.CursorId!.Value, approved);
        await Assert.That(winner.Receipt!.Outcome).IsEqualTo(DurableApprovalOutcome.Approved);
        await Assert.That(winner.NextIntent!.Node).IsEqualTo("approved");
        var loser = await fixture.Coordinator.DecideApprovalAsync(first.Run, first.CursorId!.Value, approved with { Id = Guid.NewGuid(), Approved = false });
        await Assert.That(loser.Receipt!.DecisionId).IsEqualTo(approved.Id);
        await Assert.That(await fixture.CountIntentsAsync(timely)).IsEqualTo(1L);

        var delayed = fixture.NewRun();
        await fixture.Coordinator.StartAsync(delayed, Json(3), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        var second = (await fixture.ReadRunAsync(delayed))!;
        var approval = (await ReadApprovalAsync(fixture, second.CursorId!.Value))!;

        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => fixture.Coordinator.DecideApprovalAsync(second.Run, approval.Id,
            approved with { Id = Guid.NewGuid(), Grants = new HashSet<string>() }));
        var wait = approval.Deadline!.Value - DateTimeOffset.UtcNow + TimeSpan.FromMilliseconds(100);
        if (wait > TimeSpan.Zero)
        {
            await Task.Delay(wait);
        }

        var tooLate = await fixture.Coordinator.DecideApprovalAsync(second.Run, approval.Id, approved with { Id = Guid.NewGuid() });
        await Assert.That(tooLate.Receipt).IsNull();
        var timeout = await fixture.Coordinator.ExpireApprovalAsync(new(second.Run, approval.Id, approval.WakeToken!.Value));
        await Assert.That(timeout.Receipt!.Outcome).IsEqualTo(DurableApprovalOutcome.TimedOut);
        await Assert.That(timeout.NextIntent!.Node).IsEqualTo("rejected");
        var repeated = await fixture.Coordinator.ExpireApprovalAsync(new(second.Run, approval.Id, approval.WakeToken!.Value));
        await Assert.That(repeated.Receipt!.DecisionId).IsEqualTo(timeout.Receipt.DecisionId);
        await Assert.That(await fixture.CountIntentsAsync(delayed)).IsEqualTo(1L);
    }

    [Test]
    public async Task PendingCapacityKeepsTenantProgressDuringSaturation()
    {
        await using var fixture = await Fixture.StartAsync(pending: new WorkflowPendingLimits { Pool = 3, PerTenant = 1 });
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var first = (await fixture.Coordinator.StartAsync(fixture.NewRun("tenant-a"), Json(0), window))!;
        var receipt = (await fixture.Dispatcher.AdmitAsync(new(first.Address))).Receipt!;
        var waitA = (await fixture.Coordinator.StartAsync(fixture.NewRun("tenant-a"), Json(1), window))!;
        var rejected = (await fixture.Coordinator.StartAsync(fixture.NewRun("tenant-a"), Json(2), window))!;
        var waitB = (await fixture.Coordinator.StartAsync(fixture.NewRun("tenant-b"), Json(3), window))!;
        await Assert.That(await fixture.CountIntentsAsync(rejected.Run)).IsEqualTo(0L);
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(rejected.Address))).Status).IsEqualTo(AdmissionStatus.PendingOverloaded);
        await Assert.That(await fixture.FindReceiptAsync(rejected)).IsNull();

        var lease = (await fixture.ClaimAsync(first.Run.Tenant, receipt.WorkId))!;
        await fixture.Writer.CompleteAsync(first.Address, receipt.WorkId, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(13)));
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(waitA.Address))).Status).IsEqualTo(AdmissionStatus.Full);
        var admittedB = await fixture.Dispatcher.AdmitAsync(new(waitB.Address));
        await Assert.That(admittedB.Status).IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That(await fixture.FindReceiptAsync(waitA)).IsNull();
        await Assert.That(await fixture.CountIntentsAsync(waitB.Run)).IsEqualTo(1L);

        var grants = new HashSet<string> { DurableCoordinator.RecoverPendingGrant };
        await Assert.That(await fixture.Coordinator.RecoverPendingAdmissionAsync(rejected.Run, rejected.Address, "operator", grants))
            .IsEqualTo(DurablePendingRecovery.Full);
        var nextLease = (await fixture.ClaimAsync(waitB.Run.Tenant, admittedB.Receipt!.WorkId))!;
        await fixture.Writer.CompleteAsync(waitB.Address, admittedB.Receipt.WorkId, nextLease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(7)));
        var retry = (await fixture.ReadVisitAsync(waitA.InvocationId))!;
        var admittedA = await fixture.Dispatcher.AdmitAsync(new(waitA.Address, retry.WakeAt, retry.WakeToken));
        await Assert.That(admittedA.Status).IsEqualTo(AdmissionStatus.Accepted);

        await Assert.That(await fixture.Coordinator.RecoverPendingAdmissionAsync(rejected.Run, rejected.Address, "operator", grants))
            .IsEqualTo(DurablePendingRecovery.Queued);
        await Assert.That(await fixture.Coordinator.RecoverPendingAdmissionAsync(rejected.Run, rejected.Address, "operator", grants))
            .IsEqualTo(DurablePendingRecovery.AlreadyQueued);
        var recovered = (await fixture.ReadVisitAsync(rejected.InvocationId))!;
        await Assert.That(recovered.Visit.Intent.InvocationId).IsEqualTo(rejected.InvocationId);
        await Assert.That(recovered.Visit.Intent.AdmissionDeadline).IsEqualTo(rejected.AdmissionDeadline);
        await Assert.That(recovered.Visit.Intent.OperationKey).IsEqualTo(rejected.OperationKey);
        await Assert.That(recovered.WakeToken).IsNotNull();
        await Assert.That(await fixture.CountIntentsAsync(rejected.Run)).IsEqualTo(1L);
        await Assert.That(await fixture.FindReceiptAsync(rejected)).IsNull();
    }

    [Test]
    public async Task SupersedingOneSaturatedScopePreservesTheIndependentExport()
    {
        await using var fixture = await Fixture.StartAsync(pending: new WorkflowPendingLimits { Pool = 3, PerTenant = 2 });
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        const string tenant = "tenant-a";
        var active = (await fixture.Coordinator.StartAsync(fixture.NewRun(tenant), Json(0), window))!;
        var receipt = (await fixture.Dispatcher.AdmitAsync(new(active.Address))).Receipt!;
        var refresh = fixture.NewRun(tenant);
        var oldRefresh = (await fixture.Coordinator.StartAsync(refresh, Json(1), window))!;
        var independentExport = (await fixture.Coordinator.StartAsync(fixture.NewRun(tenant), Json(2), window))!;
        var newRefresh = (await fixture.Coordinator.StartAsync(refresh with { Generation = refresh.Generation + 1 }, Json(3), window))!;
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(oldRefresh.Address))).Status)
            .IsEqualTo(AdmissionStatus.Superseded);
        await Assert.That((await fixture.ReadVisitAsync(newRefresh.InvocationId))!.PendingReserved).IsTrue();

        var lease = (await fixture.ClaimAsync(tenant, receipt.WorkId))!;
        await fixture.Writer.CompleteAsync(active.Address, receipt.WorkId, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(13)));
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(independentExport.Address))).Status)
            .IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That(await fixture.FindReceiptAsync(oldRefresh)).IsNull();
        await Assert.That(await fixture.FindReceiptAsync(independentExport)).IsNotNull();
        await Assert.That(await fixture.FindReceiptAsync(newRefresh)).IsNull();
    }

    [Test]
    public async Task CancellationCompensatesTheExactVerifiedEffectOnlyOnce()
    {
        await using var fixture = await Fixture.StartAsync();
        var run = fixture.NewRun();
        var intent = (await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var active = (await fixture.ReadRunAsync(run))!;
        var receipt = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
        var lease = (await fixture.ClaimAsync(run.Tenant, receipt.WorkId))!;
        var success = await fixture.Writer.CompleteAsync(intent.Address, receipt.WorkId, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(9)));
        var proof = new OutcomeNotification(intent.Address, receipt.WorkId, success.Receipt!.Revision);
        var request = new DurableCompensationRequest(Guid.NewGuid(), "operator",
            new HashSet<string> { DurableCoordinator.CompensationGrant }, proof);
        await Assert.That((await fixture.Coordinator.CancelAndCompensateAsync(active.Run, request)).Receipt).IsNull();

        fixture.ProveEffect(proof);
        var done = await fixture.Coordinator.CancelAndCompensateAsync(active.Run, request);
        await Assert.That(done.Applied).IsTrue();
        await Assert.That(done.Receipt!.Id).IsNotEqualTo(request.DecisionId);
        await Assert.That(done.Receipt.Id).IsNotEqualTo(intent.InvocationId);
        await Assert.That(done.Receipt.Effect).IsEqualTo("fixture-effect");
        await Assert.That(done.Receipt.State.GetInt32()).IsEqualTo(-9);
        var replay = await fixture.Coordinator.CancelAndCompensateAsync(active.Run, request);
        await Assert.That(replay.Applied).IsFalse();
        await Assert.That(replay.Receipt!.Id).IsEqualTo(done.Receipt.Id);
        await Assert.That((await fixture.Coordinator.ResumeAsync(proof)).Disposition).IsEqualTo(ContinuationDisposition.Ignored);
        await Assert.That(await fixture.CountIntentsAsync(run)).IsEqualTo(1L);
    }

    private static WorkflowActivationInputs Inputs(DateTimeOffset deadline) =>
        WorkflowActivationInputs.Capture(DateTimeOffset.UtcNow, JsonSerializer.SerializeToElement(deadline));

    private static JsonElement Json(int input) => JsonSerializer.SerializeToElement(input);

    private static CompiledService Compile(bool fork = false, TimeSpan? approvalTimeout = null, bool supervisedRetry = false,
        bool terminalFirst = false, bool keyed = false, bool relaxed = false, bool approvalFirst = false, string jobName = "execute", TimeSpan? retryDelay = null, bool cancellationSuccessor = false,
        string? dependency = null, string[]? operations = null)
    {
        var definition = Service.Create("durable-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        if (relaxed)
        {
            pool.OrderBy(PoolOrdering.TenantRotationRelaxedPriority);
        }

        if (keyed)
        {
            pool.FairnessKey("durable.conversation", number, ConversationKey);
        }

        var job = definition.Job(jobName, 1, number, number).In(pool);
        if (supervisedRetry)
        {
            job.Recovery(JobRecovery.Idempotent);
        }

        if (dependency is not null)
        {
            job.RequiresDependency(dependency);
        }

        if (operations is not null) job.MeterOperations(operations);
        job.Handler("durable.execute");
        var flow = definition.Workflow("flow", 1, number);
        if (fork)
        {
            flow.Fork("split", "left", "right")
                .Dispatch("left", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                    .OnSuccess("durable.reduce", Reduce, "join").OnFailure("durable.failure", Fail))
                .Dispatch("right", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                    .OnSuccess("durable.reduce", Reduce, "join"))
                .JoinAll("join", "after", "durable.merge", Merge, "left", "right")
                .Dispatch("after", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                    .OnSuccess("durable.reduce", Reduce));
        }
        else if (approvalFirst || approvalTimeout.HasValue)
        {
            flow.Approval("approval", "review.accept", "approved", "rejected",
                approvalTimeout is { } delay ? policy => policy.Timeout(delay) : null)
                .Dispatch("approved", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                    .OnSuccess("durable.reduce", Reduce))
                .Dispatch("rejected", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                    .OnSuccess("durable.reduce", Reduce));
        }
        else
        {
            flow.Dispatch("first", job, dispatch =>
                {
                    dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                        .OnSuccess("durable.reduce", Reduce, terminalFirst ? null : "second");
                    if (cancellationSuccessor)
                    {
                        dispatch.OnCancelled("durable.cancel", Cancel, "second");
                    }
                },
                    policy =>
                    {
                        policy.Compensate("reverse-write", "durable.compensate", Compensate);
                        if (supervisedRetry)
                        {
                            policy.Retry(2, retryDelay ?? TimeSpan.Zero);
                        }
                    });

            if (!terminalFirst)
            {
                flow.Dispatch("second", job, dispatch => dispatch.Request("durable.request", Project).Deadline("durable.deadline", Deadline)
                        .OnSuccess("durable.reduce", Reduce, "done"))
                    .End("done");
            }
        }

        var compiler = ServiceCompiler.Compile(definition.Build());
        return compiler.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiler.Diagnostics));
    }

    private static int Project(int state) => state;

    private static DateTimeOffset Deadline(int _) => DateTimeOffset.UnixEpoch;

    private static int Reduce(int _, int result) => result;

    private static int Fail(int _, DispatchFailure unused) => -2;

    private static int Cancel(int _, DispatchCancellation unused) => -3;

    private static int Compensate(int state, CompensationContext _) => -state;

    private static int Merge(int _, ImmutableArray<JoinedWorkflowArm<int>> arms) => (arms[0].State * 100) + arms[1].State;

    private static string Digest(string name) => Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(name)));

    private sealed record ForkState(Guid Id, bool Joined, bool AdmissionParked, ImmutableArray<WorkflowForkArmState> Arms);

    private sealed record ChildLink(Guid Id, WorkflowRunIdentity Parent, WorkflowRunIdentity Child, string? ItemKey, string? Outcome);

    private sealed class Fixture(IHost host, AsyncServiceScope scope, NpgsqlDataSource inspector, string digest, string pool, FaultObserver fault, string documentSchema)
        : IAsyncDisposable
    {
        public DurableCoordinator Coordinator => scope.ServiceProvider.GetRequiredService<DurableCoordinator>();

        public DurableDispatcher Dispatcher => scope.ServiceProvider.GetRequiredService<DurableDispatcher>();

        public DurableOutcomeWriter Writer => scope.ServiceProvider.GetRequiredService<DurableOutcomeWriter>();

        public DurableInferenceCompletion Inference => scope.ServiceProvider.GetRequiredService<DurableInferenceCompletion>();

        public WorkflowEffectJournal Effects => scope.ServiceProvider.GetRequiredService<WorkflowEffectJournal>();

        public AsyncServiceScope OpenEffectScope() => host.Services.CreateAsyncScope();

        public string PhysicalPool => pool;

        public IRemoteJobWorkHistory WorkHistory => scope.ServiceProvider.GetRequiredService<IRemoteJobWorkHistory>();

        public IRemoteJobAdmission Remote => scope.ServiceProvider.GetRequiredService<IRemoteJobAdmission>();

        public IRemoteJobAdmission TypedAdmission(JobKeyV1 job) => scope.ServiceProvider.GetRequiredKeyedService<IRemoteJobAdmission>(job);

        public IPostgresRemoteJobAdmission CallerTransactionAdmission => scope.ServiceProvider.GetRequiredService<IPostgresRemoteJobAdmission>();

        public IPostgresRemoteJobAdmission TypedCallerTransactionAdmission(JobKeyV1 job) =>
            scope.ServiceProvider.GetRequiredKeyedService<IPostgresRemoteJobAdmission>(job);

        public NpgsqlDataSource Database => inspector;

        public IRemoteJobStatus RemoteStatus => scope.ServiceProvider.GetRequiredService<IRemoteJobStatus>();

        public IRemoteJobStatusByWorkId RemoteStatusByWorkId => scope.ServiceProvider.GetRequiredService<IRemoteJobStatusByWorkId>();

        public IRemoteJobOutcomeHistory RemoteOutcomeHistory => scope.ServiceProvider.GetRequiredService<IRemoteJobOutcomeHistory>();

        public IRemoteJobAttemptHistory RemoteAttemptHistory => scope.ServiceProvider.GetRequiredService<IRemoteJobAttemptHistory>();

        public IRemoteJobAttemptHistoryV2 RemoteAttemptHistoryV2 => scope.ServiceProvider.GetRequiredService<IRemoteJobAttemptHistoryV2>();

        public IRemoteJobEffectFreeRerun? EffectFreeReruns => scope.ServiceProvider.GetService<IRemoteJobEffectFreeRerun>();

        public IRemoteJobWorkStop? WorkStop => scope.ServiceProvider.GetService<IRemoteJobWorkStop>();

        public IRemoteJobWorkReviewResolution? ReviewResolution => scope.ServiceProvider.GetService<IRemoteJobWorkReviewResolution>();

        public IRemoteJobActionAudit? ActionAudit => scope.ServiceProvider.GetService<IRemoteJobActionAudit>();

        public IRemoteTenantCounts? TenantCounts => scope.ServiceProvider.GetService<IRemoteTenantCounts>();

        public FixtureEffectReviewAccess EffectReviewAccess => (FixtureEffectReviewAccess)scope.ServiceProvider.GetRequiredService<IWorkflowEffectReviewAccess>();

        public IRemoteEffectReview? RemoteEffectReview => scope.ServiceProvider.GetService<IRemoteEffectReview>();

        public IRemoteWorkflowWorkSearch? RemoteWorkSearch => scope.ServiceProvider.GetService<IRemoteWorkflowWorkSearch>();

        public IRemoteWorkflowPoolWorkSearch? RemotePoolWorkSearch => scope.ServiceProvider.GetService<IRemoteWorkflowPoolWorkSearch>();

        public IRemoteExternalWaitHistory? RemoteWaitHistory => scope.ServiceProvider.GetService<IRemoteExternalWaitHistory>();

        public IDurableExternalWaitHistory ExternalWaitHistory => scope.ServiceProvider.GetRequiredService<IDurableExternalWaitHistory>();

        public AttemptSupervisor Supervisor => scope.ServiceProvider.GetRequiredService<AttemptSupervisor>();

        public AttemptSupervisor NewRoutedSupervisor(SupervisorRunner runner, SupervisorLimits limits, IsolatedWorkerLaunchers launchers,
            IWorkerArtifactVerifier? verifier = null) =>
            new(null, scope.ServiceProvider.GetRequiredService<WorkflowTransactions>(),
                scope.ServiceProvider.GetRequiredService<PostgresAllocator>(), this.Documents, this.Writer, runner, verifier ?? runner,
                scope.ServiceProvider.GetRequiredService<IDurableResultReader>(), runner, limits, launchers: launchers);

        public AttemptSupervisor NewSupervisor(SupervisorRunner runner, SupervisorLimits limits) =>
            new(scope.ServiceProvider.GetRequiredService<WorkflowTransactions>(),
                scope.ServiceProvider.GetRequiredService<PostgresAllocator>(), this.Documents, this.Writer, runner, runner,
                scope.ServiceProvider.GetRequiredService<IDurableResultReader>(), runner, limits);

        public TrustedWorkerRunner NewTrustedRunner(NpgsqlDataSource runnerStore,
            IWorkerIsolationDeployments deployments, IWorkerIsolationBackend backend, RecoveryRuntimeSession? recovery = null) =>
            new(inspector, this.Documents, scope.ServiceProvider.GetRequiredService<PostgresAllocator>(),
                runnerStore, deployments, backend, recovery);

        public async Task MakeExternalRecheckDueAsync(SupervisedClaim claim)
        {
            await using var connection = await inspector.OpenConnectionAsync();
            await using var command = new NpgsqlCommand(
                "UPDATE bifrost_allocation.intent SET external_recheck_at = clock_timestamp() " +
                "WHERE tenant = $1 AND work_id = $2 AND external_recheck_at IS NOT NULL", connection);
            command.Parameters.AddWithValue(claim.Address.Tenant);
            command.Parameters.AddWithValue(claim.WorkId);
            await Assert.That(await command.ExecuteNonQueryAsync()).IsEqualTo(1);
        }

        public async Task ExpireLeaseAsync(SupervisedClaim claim)
        {
            await using var connection = await inspector.OpenConnectionAsync();
            await using var command = new NpgsqlCommand(
                "UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '1 second' " +
                "WHERE tenant = $1 AND work_id = $2 AND lease_id = $3", connection);
            command.Parameters.AddWithValue(claim.Address.Tenant);
            command.Parameters.AddWithValue(claim.WorkId);
            command.Parameters.AddWithValue(claim.LeaseId);
            await command.ExecuteNonQueryAsync();
        }

        public DurableRecordStore Documents => host.Services.GetRequiredService<DurableRecordStore>();

        public IServiceProvider Services => host.Services;

        public FaultObserver Fault { get; } = fault;

        public WorkflowRunIdentity NewRun(string tenant = "tenant-test") =>
            new(tenant, Guid.NewGuid().ToString("N"), 1, new("flow", 1), digest);

        public void ProveEffect(OutcomeNotification notice, string effectId = "fixture-effect") =>
            ((FixtureEvidence)scope.ServiceProvider.GetRequiredService<IDurableCompensationEvidence>()).AddProof(notice, effectId);

        public async Task<string?> ReadExactEffectAsync(OutcomeNotification proof)
        {
            await using var connection = await inspector.OpenConnectionAsync();
            await using var tx = await connection.BeginTransactionAsync();
            return await scope.ServiceProvider.GetRequiredService<IDurableCompensationEvidence>()
                .FindAppliedEffectAsync(tx, proof, CancellationToken.None);
        }

        public async Task<JsonElement> ReadSupervisorLaunchAsync(Guid launchId)
        {
            await using var connection = await inspector.OpenConnectionAsync();
            await using var query = new NpgsqlCommand(
                "SELECT payload::text FROM bifrost_allocation.supervisor_launch WHERE service_schema = $1 AND launch_id = $2",
                connection);
            query.Parameters.AddWithValue(documentSchema);
            query.Parameters.AddWithValue(launchId);
            using var document = JsonDocument.Parse((string)(await query.ExecuteScalarAsync())!);
            return document.RootElement.Clone();
        }

        public async Task<bool> RemoveSupervisorLaunchTimestampsAsync(Guid launchId) =>
            await this.ExecuteEffectFixtureSqlAsync(
                "UPDATE bifrost_allocation.supervisor_launch SET payload = payload - 'ReservedAt' - 'ClosedAt' WHERE service_schema = $1 AND launch_id = $2 RETURNING launch_id",
                documentSchema, launchId) is Guid;

        public async Task<bool> RemoveInheritedWaitDeadlineAsync(Guid launchId) =>
            await this.ExecuteEffectFixtureSqlAsync(
                "UPDATE bifrost_allocation.supervisor_launch SET payload = payload - 'InheritedWaitUntil' WHERE service_schema = $1 AND launch_id = $2 RETURNING launch_id",
                documentSchema, launchId) is Guid;

        public async Task<bool> RemoveSupervisorLaunchAsync(Guid launchId) =>
            await this.ExecuteEffectFixtureSqlAsync(
                "DELETE FROM bifrost_allocation.supervisor_launch WHERE service_schema = $1 AND launch_id = $2 RETURNING launch_id",
                documentSchema, launchId) is Guid;

        public async Task<WorkflowVisitDocument?> ReadStoredVisitAsync(Guid invocation)
        {
            using var documents = this.Documents.QuerySession();
            return await documents.LoadAsync<WorkflowVisitDocument>(invocation);
        }

        public async Task<WorkflowVisitDocument?> ReadVisitAsync(Guid invocation)
        {
            if (await this.ReadStoredVisitAsync(invocation) is { } standalone)
            {
                return standalone;
            }

            await using var command = inspector.CreateCommand(
                """
                SELECT r.tenant, h.recovered_at IS NULL AND h.invocation_id IS NOT NULL,
                       CASE WHEN p.invocation_id IS NOT NULL THEN coalesce((r.staged_dispatch->>'at')::uuid, h.wake_token) END,
                       p.invocation_id IS NOT NULL, i.fairness_key, i.is_continuation,
                       CASE WHEN p.invocation_id IS NOT NULL THEN r.staged_dispatch->>'aw' END,
                       p.invocation_id IS NOT NULL AND coalesce((r.staged_dispatch->>'ac')::boolean, false)
                FROM bifrost_server.workflow_run_generations AS r
                JOIN bifrost_server.workflow_checkpoint AS c ON c.run_id = r.run_id
                LEFT JOIN bifrost_server.workflow_admission_hold AS h ON h.tenant = r.tenant AND h.invocation_id = $2
                LEFT JOIN bifrost_allocation.workflow_pending AS p ON p.tenant = r.tenant AND p.invocation_id = $2
                LEFT JOIN bifrost_allocation.intent AS i ON i.tenant = r.tenant AND i.invocation_id = $2
                WHERE r.service_schema = $1 AND c.staged_dispatch->>'i' = $2::text
                """);
            command.Parameters.AddWithValue(documentSchema);
            command.Parameters.AddWithValue(invocation);
            await using var row = await command.ExecuteReaderAsync();
            if (!await row.ReadAsync())
            {
                return null;
            }

            var tenant = row.GetString(0);
            bool overloaded = row.GetBoolean(1);
            Guid? wake = row.IsDBNull(2) ? null : row.GetGuid(2);
            bool pending = row.GetBoolean(3);
            string? fairness = row.IsDBNull(4) ? null : row.GetString(4);
            bool continuation = !row.IsDBNull(5) && row.GetBoolean(5);
            DateTimeOffset? due = row.IsDBNull(6) ? null : DateTimeOffset.Parse(row.GetString(6), System.Globalization.CultureInfo.InvariantCulture);
            bool capacity = row.GetBoolean(7);
            var reader = this.Services.GetRequiredService<DurableWorkflowRunReader>();
            if (await reader.ReadDispatchAsync(tenant, invocation) is not { } visit)
            {
                return null;
            }

            var intent = visit.Intent;
            var routes = this.Services.GetRequiredService<DurableDispatchRoutes>();
            var route = routes.Find(intent.Run.GraphDigest, intent.Job)!;
            WorkflowForkArmAddress? arm = EmbeddedWorkflowKernelStore.TryParseForkArmScope(
                intent.Run.Scope, out _, out var fork, out int index) ? new(fork, index) : null;
            WorkflowVisitDocument? projected = null;
            if (await EmbeddedWorkflowKernelStore.TryResolveKernelWorkByInvocationIdAsync(
                inspector, documentSchema, tenant, invocation, default) is { } work)
            {
                projected = await EmbeddedWorkflowKernelStore.ReadCarrierViewAsync(this.Documents, routes, work, visit, null, default);
                if (work.RunRow.Origin?.WorkClass is { } workClass)
                {
                    route = route with { WorkClass = (WorkflowWorkClass)workClass };
                }
            }

            return (projected ?? new WorkflowVisitDocument(invocation, visit, route)) with
            {
                ForkArm = arm,
                WakeToken = wake,
                WakeAt = due,
                PendingReserved = pending,
                PendingOverloaded = overloaded,
                FairnessKey = fairness,
                CapacityRetry = capacity,
                IsContinuation = continuation,
            };
        }

        public async Task<IReadOnlyList<KernelRunSnapshot>> ReadRunsAsync()
        {
            var runs = new List<KernelRunSnapshot>();
            await using var query = inspector.CreateCommand(
                """
                SELECT tenant, scope, generation, workflow_name, workflow_version, graph_digest, deployment_id
                FROM bifrost_server.workflow_run_generations
                WHERE service_schema = $1 ORDER BY tenant, scope, generation
                """);
            query.Parameters.AddWithValue(documentSchema);
            var keys = new List<WorkflowRunIdentity>();
            await using (var reader = await query.ExecuteReaderAsync())
            {
                while (await reader.ReadAsync())
                {
                    keys.Add(new WorkflowRunIdentity(reader.GetString(0), reader.GetString(1), reader.GetInt64(2),
                        new(reader.GetString(3), reader.GetInt32(4)), reader.GetString(5)) { ActivationId = reader.GetString(6) });
                }
            }

            foreach (var key in keys)
            {
                runs.Add((await this.ReadRunAsync(key))!);
            }

            return runs;
        }

        public async Task<long> CountDispatchedStepsAsync() =>
            (long)(await this.ExecuteEffectFixtureSqlAsync(
                """
                SELECT count(*) FROM bifrost_server.workflow_checkpoint AS c
                JOIN bifrost_server.workflow_run_generations AS r ON r.run_id = c.run_id
                WHERE r.service_schema = $1 AND c.staged_dispatch ? 'i'
                """, documentSchema))!;

        public async Task<int> CountChildrenAsync(bool consumed = false)
        {
            await using var command = inspector.CreateCommand(
                """
                SELECT count(*)::integer FROM bifrost_server.workflow_child_link
                WHERE service_schema = $1 AND (NOT $2 OR consumed_by_wait_id IS NOT NULL)
                """);
            command.Parameters.AddWithValue(documentSchema);
            command.Parameters.AddWithValue(consumed);
            return (int)(await command.ExecuteScalarAsync())!;
        }

        public async Task<ChildLink> ReadChildAsync(WorkflowRunIdentity parent, Guid call)
        {
            await using var command = inspector.CreateCommand(
                """
                SELECT child_workflow_name, child_workflow_version, child_scope, child_generation, item_key, terminal_outcome
                FROM bifrost_server.workflow_child_link WHERE service_schema = $1 AND parent_run_id = $2 AND call_id = $3
                """);
            command.Parameters.AddWithValue(documentSchema);
            command.Parameters.AddWithValue(DurableWorkflowRunReader.Key(parent));
            command.Parameters.AddWithValue(call);
            await using var row = await command.ExecuteReaderAsync();
            await Assert.That(await row.ReadAsync()).IsTrue();
            var child = parent with { Workflow = new(row.GetString(0), row.GetInt32(1)), Scope = row.GetString(2), Generation = row.GetInt64(3) };
            return new(call, parent, child, row.IsDBNull(4) ? null : row.GetString(4), row.IsDBNull(5) ? null : row.GetString(5));
        }

        public async Task<int> CountBarriersAsync(WorkflowRunIdentity run)
        {
            await using var command = inspector.CreateCommand(
                "SELECT count(*)::int FROM bifrost_server.workflow_join_barrier WHERE service_schema = $1 AND parent_run_id = $2");
            command.Parameters.AddWithValue(documentSchema);
            command.Parameters.AddWithValue(DurableWorkflowRunReader.Key(run));
            return (int)(await command.ExecuteScalarAsync())!;
        }

        public async Task<ForkState> ReadForkAsync(WorkflowRunIdentity run, Guid? occurrence = null)
        {
            var parent = (await this.ReadRunAsync(run))!;
            await using var command = inspector.CreateCommand(
                """
                SELECT b.barrier_id, b.joined, b.fork_node, b.seed_state::text, b.opened_at, r.run_origin::text,
                       EXISTS (SELECT 1 FROM bifrost_server.workflow_admission_hold AS h
                               WHERE h.tenant = b.tenant AND h.recovered_at IS NULL
                               AND starts_with(h.scope, b.scope || chr(31) || 'fork:' || replace(b.barrier_id::text, '-', '') || ':'))
                FROM bifrost_server.workflow_join_barrier AS b
                JOIN bifrost_server.workflow_run_generations AS r ON r.run_id = b.parent_run_id
                WHERE b.service_schema = $1 AND b.parent_run_id = $2 AND ($3 = '00000000-0000-0000-0000-000000000000'::uuid OR b.barrier_id = $3)
                ORDER BY b.parent_revision DESC LIMIT 1
                """);
            command.Parameters.AddWithValue(documentSchema);
            command.Parameters.AddWithValue(parent.Id);
            command.Parameters.AddWithValue(occurrence ?? Guid.Empty);
            await using var row = await command.ExecuteReaderAsync();
            await Assert.That(await row.ReadAsync()).IsTrue();
            var id = row.GetGuid(0);
            bool joined = row.GetBoolean(1);
            string node = row.GetString(2);
            using var seed = JsonDocument.Parse(row.GetString(3));
            var execution = DurableCoordinator.CreateKernelExecutionStatic(
                this.Services.GetRequiredService<WorkflowActivationCatalog>(), parent.Run,
                row.IsDBNull(5) ? null : row.GetString(5), row.GetFieldValue<DateTimeOffset>(4))!;
            bool parked = row.GetBoolean(6);
            var fork = DurableCoordinator.FindCachedFork(execution.Table, node)!;
            var arms = ImmutableArray.CreateBuilder<WorkflowForkArmState>(fork.Arms.Length);
            for (int index = 0; index < fork.Arms.Length; ++index)
            {
                var spec = fork.Arms[index];
                string scope = FormattableString.Invariant($"{run.Scope}\u001ffork:{id:N}:{index}");
                var arm = await this.ReadRunAsync(parent.Run with { Scope = scope, Generation = 1 });
                if (arm is null)
                {
                    var entry = DurableCoordinator.ResolveKernelCursorStatic(execution, spec.Entry, seed.RootElement, parent.LoopIterations);
                    await Assert.That(entry.Node is null || entry.Node == fork.Join).IsTrue();
                    arms.Add(new(spec.Label, entry.State.Clone(), entry.Iterations, entry.Node, null, null, "succeeded", entry.End));
                }
                else
                {
                    arms.Add(new(spec.Label, arm.State, arm.LoopIterations, arm.NextNode, arm.CursorId, arm.CurrentInvocation,
                        arm.TerminalOutcome is { } terminal ? DurableCoordinator.OutcomeName(terminal) : null));
                }
            }

            return new(id, joined, parked, arms.MoveToImmutable());
        }

        public async Task<KernelRunSnapshot?> ReadRunAsync(WorkflowRunIdentity run)
        {
            var row = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
                inspector, run.Tenant, run.Workflow.Name, run.Workflow.Version, run.Scope, CancellationToken.None, run.Generation);
            if (row is null || row.ServiceSchema != documentSchema)
            {
                return null;
            }

            var snapshot = EmbeddedWorkflowKernelStore.ToRunSnapshot(row);
            await using var query = inspector.CreateCommand(
                """
                WITH RECURSIVE owners(run_id) AS (
                    SELECT $1::uuid
                    UNION
                    SELECT a.run_id FROM owners AS o
                    JOIN bifrost_server.workflow_join_barrier AS b ON b.parent_run_id = o.run_id
                    JOIN bifrost_server.workflow_arm_outcome AS a ON a.barrier_id = b.barrier_id
                )
                SELECT l.step_ord, l.node_key, l.invocation_id, l.work_id, l.outcome_revision, l.effect_id, l.fork_id, l.arm_index, l.rolled_back
                FROM owners AS o JOIN bifrost_server.workflow_compensation_ledger AS l ON l.run_id = o.run_id
                ORDER BY l.recorded_at, l.arm_index NULLS FIRST, l.step_ord
                """);
            query.Parameters.AddWithValue(row.RunId);
            var entries = ImmutableArray.CreateBuilder<CompletedVisitEntry>();
            await using var reader = await query.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                entries.Add(new(reader.GetInt64(0), reader.GetString(1), reader.GetGuid(2), reader.GetGuid(3), reader.GetInt64(4),
                    reader.GetString(5), reader.IsDBNull(6) ? null : reader.GetGuid(6), reader.IsDBNull(7) ? null : reader.GetInt32(7),
                    reader.GetBoolean(8)));
            }

            await using var connection = await inspector.OpenConnectionAsync();
            var recorded = await EmbeddedWorkflowKernelStore.TryReadKernelRollbackStateInTxAsync(connection, null, row.RunId, default);
            return snapshot with { CompletedVisits = entries.ToImmutable(), Rollback = recorded ?? snapshot.Rollback };
        }

        public Task<KernelRunSnapshot?> ReadRunOrKernelAsync(WorkflowRunIdentity run) => this.ReadRunAsync(run);

        public Task<long> CountTenantPendingAsync(string tenant) =>
            this.ReadAllocationAsync((owner, tx) => owner.ReadTenantPendingAsync(tx, pool, tenant));

        public async Task<AllocationReceipt?> FindReceiptAsync(DispatchIntent intent)
        {
            var route = this.Services.GetRequiredService<DurableDispatchRoutes>().Find(intent.Run.GraphDigest, intent.Job);
            string operation = await this.ReadStoredVisitAsync(intent.InvocationId) is null
                ? intent.OperationKey + ":" + intent.InvocationId.ToString("N")
                : intent.OperationKey;
            return await this.ReadAllocationAsync(
                (owner, tx) => owner.FindReceiptAsync(tx, intent.Run.Tenant, intent.Run.Scope, route?.Pool ?? pool, operation));
        }

        public Task<AllocationOutcomeReceipt?> FindOutcomeAsync(string tenant, Guid work, long revision) =>
            this.ReadAllocationAsync((owner, tx) => owner.FindOutcomeAsync(tx, tenant, work, revision));

        public async Task<bool> HasAttemptAsync(string tenant, Guid workId)
        {
            await using var connection = await inspector.OpenConnectionAsync();
            await using var query = new NpgsqlCommand("SELECT EXISTS (SELECT 1 FROM bifrost_allocation.attempt_event WHERE tenant = $1 AND work_id = $2)", connection);
            query.Parameters.AddWithValue(tenant);
            query.Parameters.AddWithValue(workId);
            return await query.ExecuteScalarAsync() is true;
        }

        public Task<AllocationLease?> ClaimAsync(string tenant, Guid work, TimeSpan? duration = null) =>
            this.ReadAllocationAsync((owner, tx) => owner.ClaimAsync(tx, tenant, work, duration ?? TimeSpan.FromMinutes(1)));

        public async Task<AllocationLease?> RollBackClaimAsync(string tenant, Guid work)
        {
            await using var connection = await inspector.OpenConnectionAsync();
            await using var transaction = await connection.BeginTransactionAsync();
            var lease = await new PostgresAllocator().ClaimAsync(transaction, tenant, work, TimeSpan.FromMinutes(1));
            await transaction.RollbackAsync();
            return lease;
        }

        public Task<bool> PruneReceiptAsync(string tenant, Guid work) =>
            this.ReadAllocationAsync((owner, tx) => owner.PruneReceiptAsync(tx, tenant, work));

        public async Task<long> CountIntentsAsync(WorkflowRunIdentity run)
        {
            await using var connection = await inspector.OpenConnectionAsync();
            await using var command = new NpgsqlCommand(
                """
                SELECT count(*) FROM bifrost_allocation.intent
                WHERE tenant = $1 AND (scope = $2 OR starts_with(scope, $2 || chr(31) || 'fork:'))
                """, connection);
            command.Parameters.AddWithValue(run.Tenant);
            command.Parameters.AddWithValue(run.Scope);
            return (long)(await command.ExecuteScalarAsync())!;
        }

        public async Task<Guid> WaitForAsync(string hop, Func<Task<Guid?>> load, CancellationToken token = default)
        {
            var limit = TestTiming.Deadline(TimeSpan.FromSeconds(15));
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
            timeout.CancelAfter(limit);
            try
            {
                while (true)
                {
                    if (await load().WaitAsync(timeout.Token) is { } id)
                    {
                        return id;
                    }

                    await Task.Delay(50, timeout.Token);
                }
            }
            catch (OperationCanceledException exception) when (timeout.IsCancellationRequested && !token.IsCancellationRequested)
            {
                throw new TimeoutException($"The durable fixture did not observe {hop} within {limit.TotalSeconds:N0} seconds.", exception);
            }
        }

        // The default coordinator has no role registration when its role schema is not version 2. Producer starts still
        // write delivery receipts to the workflow store, so the fixture registers that store for migration.
        public static async Task<Fixture> StartAsync(
            bool listen = false, bool fork = false, TimeSpan? approvalTimeout = null, WorkflowPendingLimits? pending = null,
            SupervisorRunner? supervisedRunner = null, SupervisorLimits? supervisedLimits = null, AllocationLimits? allocationLimits = null,
            bool effects = false, bool supervisedRetry = false, IWorkerEffectPlan? effectPlan = null, bool terminalFirst = false,
            bool exactEvidence = false, SupervisorPollingPolicy? polling = null, JsonElement? workerInference = null,
            RecoveryRuntimeSession? recovery = null, bool isolatedInference = false,
            PostgresRecoveryCatalog? recoveryCatalog = null, IWorkerRecoveryArtifactSource? recoveryArtifacts = null,
            InferenceArtifactAuthority? inferenceArtifacts = null, CompiledService? service = null,
            Func<IServiceProvider, AttemptSupervisor>? supervisorOverride = null, Func<int, string>? fairnessKey = null,
            IRemoteWorkflowVisitAccess? remoteAccess = null, ITransactionObserver? transactionObserver = null,
            IRemoteWorkflowSearchAccess? searchAccess = null, IWorkflowWorkRerunAccess? rerunAccess = null,
            IRemoteWorkflowPoolSearchAccess? poolSearchAccess = null, string? physicalPool = null, WorkflowWorkClass? workClass = null, IRemoteTenantCountAccess? countAccess = null, RemoteJobInput? typedInput = null, bool operatorParity = false,
            Action<IServiceCollection>? configureProducer = null, string? providerSchema = null,
            Func<int, Bifrost.Core.DispatchExternalWorkOptions?>? externalWork = null,
            Action<WolverineOptions>? configureHost = null, Action<DurableRecordStore>? configureDocuments = null, string? connectionString = null,
            string? coordinatorArtifact = null, WorkflowActivation? retained = null,
            Func<BindingReference, ImmutableArray<JsonElement>, WorkflowActivationContext, JsonElement>? customBindings = null,
            bool productionFastPath = false, Func<int, JobAttemptContext, CancellationToken, ValueTask<int>>? inProcessWorker = null,
            Func<DurableJobRoute, DurableJobRoute>? configureRoute = null, CompiledService? retainedService = null,
            bool validateScopes = false, string? operationPolicy = null,
            Action<DurableWorkerHandlerBuilder, JobHandle<int, int>, string>? remoteOperations = null,
            DurableSubmissionBinding? submission = null, bool bindEveryJob = false)
        {
            string connection = connectionString ?? Environment.GetEnvironmentVariable(ConnectionVariable)!;
            string schema = providerSchema ?? ("p" + Guid.NewGuid().ToString("N"));
            string pool = physicalPool ?? Pool + schema;
            var compiled = service ?? Compile(fork, approvalTimeout, supervisedRetry, terminalFirst,
                keyed: fairnessKey is not null, relaxed: allocationLimits?.RelaxedPriority is not null);
            var bindings = new FixtureBindings(compiled.Coordinator, coordinatorArtifact, customBindings);
            var worker = compiled.Worker.Jobs[0];
            var activation = ActivationManifest.Create(compiled.Coordinator, compiled.Worker, bindings.ArtifactDigest,
                bindings.Bindings, bindings.Readers,
                [.. compiled.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, Digest("worker"), Digest("handler"), Digest("input"), Digest(Schema)))],
                workerInference ?? JsonSerializer.SerializeToElement(new { }));
            var catalog = new WorkflowActivationCatalog(new WorkflowActivation(activation, compiled, bindings), retained is null ? [] : [retained]);
            var fault = new FaultObserver();
            var hostBuilder = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders());
            if (validateScopes)
            {
                hostBuilder = hostBuilder.UseDefaultServiceProvider(o => o.ValidateScopes = true);
            }

            var host = hostBuilder.UseWolverine(options =>
            {
                configureProducer?.Invoke(options.Services);
                if (!productionFastPath)
                {
                    options.Services.AddSingleton(transactionObserver ?? fault);
                }

                options.Services.AddSingleton<IDurableResultReader>(bindings);
                if (!exactEvidence)
                {
                    options.Services.AddSingleton<IDurableCompensationEvidence, FixtureEvidence>();
                }

                options.Services.AddSingleton(catalog);
                if (recovery is not null)
                {
                    options.Services.AddSingleton(recovery);
                }

                if (recoveryCatalog is not null)
                {
                    options.Services.AddBifrostRecoveryWorkerArtifacts(recoveryCatalog, recoveryArtifacts!);
                }

                if (inferenceArtifacts is not null)
                {
                    options.Services.AddBifrostIsolatedInference(inferenceArtifacts, inferenceArtifacts);
                }
                else if (isolatedInference)
                {
                    options.Services.AddSingleton<IIsolatedInferenceArtifactStore>(supervisedRunner!);
                    options.Services.AddBifrostIsolatedInference<SupervisorRunner>();
                }
                else if (workerInference.HasValue)
                {
                    options.Services.AddBifrostDurableInference<FixtureInferenceAuthority>();
                }

                options.Services.AddSingleton<IRemoteWorkflowVisitAccess>(remoteAccess ?? new RemoteVisitAccess());
                if (remoteAccess is IRemoteWorkflowActionAuditAccess audit) options.Services.AddSingleton(audit);
                options.Services.AddBifrostDurableRemoteJobAdmission();
                if (searchAccess is not null)
                {
                    options.Services.AddSingleton(searchAccess);
                    options.Services.AddBifrostDurableWorkSearch<FixtureWorkAccess>();
                }

                if (operatorParity)
                {
                    options.Services.AddBifrostDurableRemoteCancelledWorkReruns<ParityAuthority>();
                    options.Services.AddBifrostDurableWorkStop<ParityAuthority>();
                    options.Services.AddBifrostDurableWorkReviewResolution<ParityAuthority>();
                    options.Services.AddBifrostDurableWorkActionAudit<ParityAuthority>();
                }

                if (typedInput is not null)
                {
                    options.Services.AddBifrostTypedJobAdmission(typedInput);
                }

                if (countAccess is not null)
                {
                    options.Services.AddSingleton(countAccess);
                    options.Services.AddBifrostDurableTenantCounts<FixtureCountAccess>();
                }

                if (poolSearchAccess is not null)
                {
                    options.Services.AddSingleton(poolSearchAccess);
                    options.Services.AddBifrostDurablePoolWorkSearch<FixturePoolSearchAccess>();
                }

                if (effects)
                {
                    options.Services.AddBifrostEffectReview<FixtureEffectReviewAccess>();
                    options.Services.AddBifrostWorkflowEffects(
                        [new("tenant-test", EffectDestination, TimeSpan.FromMinutes(10), new FixtureEffectVerifier())]);
                }

                if (rerunAccess is not null)
                {
                    options.Services.AddSingleton(rerunAccess);
                    options.Services.AddBifrostDurableRemoteExternalReruns<FixtureRerunAccess>();
                    options.Services.AddBifrostDurableRemoteEffectFreeReruns<FixtureRerunAccess>();
                }

                CompiledService[] graphs = retainedService is null ? [compiled] : [compiled, retainedService];
                options.Services.AddSingleton(new DurableDispatchRoutes(
                    [.. graphs.Select(DurableDispatchRoutes.ManifestOf)],
                    [.. graphs.SelectMany(graph => graph.Worker.Jobs.Select(job => (configureRoute ?? (route => route))(new DurableJobRoute(graph.Digest, job.Key, pool, allocationLimits ?? (fork ? new() { Pool = 2, PerTenant = 2 } : new() { Pool = 1, PerTenant = 1 })) { Pending = pending ?? new() { Pool = 64, PerTenant = 16 }, WorkClass = workClass })))],
                    fairnessKey is null ? [] :
                        [DurableFairnessBinding.Create(compiled.Digest, "logical", "durable.conversation",
                            new Schema<int>(Schema), FixtureFairnessJson.Default.Int32, fairnessKey)],
                    externalWork is null ? [] : [DurableExternalWorkBinding.Create(compiled.Digest,
                        new JobHandle<int, int>(new(compiled.Dispatcher.Header.ServiceKey, worker.Key.Name, worker.Key.Version), Schema, Schema),
                        FixtureFairnessJson.Default.Int32, externalWork)], [], submission is null ? [] : [submission]));
                if (supervisedRunner is not null || inProcessWorker is not null || remoteOperations is not null)
                {
                    if (inProcessWorker is not null || remoteOperations is not null)
                    {
                        var handle = new JobHandle<int, int>(new(compiled.Worker.Header.ServiceKey, worker.Key.Name, worker.Key.Version), Schema, Schema);
                        var workers = options.Services.AddBifrostDurableWorker(compiled.Worker, activation, activation.Workers, FixtureFairnessJson.Default.Options);
                        if (retainedService is not null)
                        {
                            workers.Retain(retainedService.Worker, retained!.Manifest, retained.Manifest.Workers);
                        }

                        if (remoteOperations is not null)
                        {
                            workers.WithCapabilities(new HashSet<string> { OperationDependency.Capability });
                            remoteOperations(workers, handle, activation.Identity);
                        }
                        else if (operationPolicy is null)
                        {
                            foreach (var job in bindEveryJob ? compiled.Worker.Jobs.ToArray() : new[] { worker })
                            {
                                workers.Bind(
                                    new JobHandle<int, int>(new(compiled.Worker.Header.ServiceKey, job.Key.Name, job.Key.Version), Schema, Schema),
                                    (_, input, attempt, ct) => inProcessWorker!(input, attempt, ct));
                            }
                        }
                        else
                        {
                            workers.WithCapabilities(new HashSet<string> { OperationDependency.Capability })
                                .BindResumable(handle, operationPolicy, (_, input, attempt, ct) => inProcessWorker!(input, attempt, ct),
                                    (_, input, attempt, ct) => inProcessWorker!(input, attempt, ct));
                        }

                        options.Services.AddBifrostInProcessWorker();
                    }
                    else
                    {
                        options.Services.AddSingleton<IIsolatedWorkerLauncher>(supervisedRunner!);
                        options.Services.AddSingleton<IWorkerArtifactVerifier>(supervisedRunner!);
                    }

                    if (effectPlan is null)
                    {
                        options.Services.AddSingleton<IWorkerEffectReconciler>(supervisedRunner!);
                    }
                    else
                    {
                        options.Services.AddSingleton(effectPlan);
                        options.Services.AddBifrostJournalWorkerEffectReconciliation();
                    }

                    options.Services.AddBifrostDurableWorkerLaunchHistory();
                    options.Services.AddSingleton(supervisedLimits!);
                    if (supervisorOverride is not null)
                    {
                        options.Services.AddScoped(supervisorOverride);
                    }

                    HostActivationCheck[] hosted = inProcessWorker is null && remoteOperations is null
                        ? [Check(RoleArtifacts.Requirements(compiled.Coordinator)), Check(RoleArtifacts.Requirements(DurableDispatchRoutes.ManifestOf(compiled)))]
                        : [Check(RoleArtifacts.Requirements(compiled.Coordinator)), Check(RoleArtifacts.Requirements(DurableDispatchRoutes.ManifestOf(compiled))),
                            Check(RoleArtifacts.Requirements(compiled.Worker))];
                    if (retainedService is not null)
                    {
                        hosted = [.. hosted, Check(RoleArtifacts.Requirements(retainedService.Dispatcher)), Check(RoleArtifacts.Requirements(retainedService.Worker))];
                    }

                    options.UseBifrostDurableWorkflow(
                        connection,
                        new DurableWorkflowSchemas { Documents = schema + "doc", Messages = schema + "msg", Queues = schema + "queue" },
                        static _ => { },
                        hosted);

                    if (polling is null)
                    {
                        options.UseBifrostWorkflowSupervisor();
                    }
                    else
                    {
                        options.UseBifrostWorkflowSupervisor(polling);
                    }
                }
                else if (listen)
                {
                    options.UseBifrostDurableWorkflow(
                        connection, new DurableWorkflowSchemas { Documents = schema + "doc", Messages = schema + "msg", Queues = schema + "queue" },
                        static _ => { },
                        Check(RoleArtifacts.Requirements(compiled.Coordinator)),
                        Check(RoleArtifacts.Requirements(compiled.Dispatcher)),
                        Check(RoleArtifacts.Requirements(compiled.Worker)));
                }
                else
                {
                    options.UseBifrostWorkflowPostgresql(
                        connection,
                        new DurableWorkflowSchemas { Documents = schema + "doc", Messages = schema + "msg", Queues = schema + "queue" },
                        configureDocuments);
                    options.Services.AddBifrostDurableWorkflowCore(
                        null,
                        [Check(RoleArtifacts.Requirements(compiled.Coordinator)),
                         Check(RoleArtifacts.Requirements(DurableDispatchRoutes.ManifestOf(compiled)))],
                        static _ => { });

                    options.Services.AddScoped<DurableCoordinator>();
                    options.Services.AddScoped<DurableDispatcher>();
                    options.Services.AddScoped<DurableOutcomeWriter>();
                    options.Discovery.DisableConventionalDiscovery();
                    options.PublishMessage<DurableAdmissionMessage>().ToPostgresqlQueue("admit").UseDurableOutbox();
                    options.PublishMessage<DurableOutcomeMessage>().ToPostgresqlQueue("outcome").UseDurableOutbox();
                    options.PublishMessage<DurableChildOutcomeMessage>().ToPostgresqlQueue("outcome").UseDurableOutbox();
                    options.PublishMessage<DurableApprovalTimeout>().ToPostgresqlQueue("outcome").UseDurableOutbox();
                    options.PublishMessage<DurableSleepWake>().ToPostgresqlQueue("outcome").UseDurableOutbox();
                    options.PublishMessage<DurableSignalTimeout>().ToPostgresqlQueue("outcome").UseDurableOutbox();
                }

                configureHost?.Invoke(options);
            }).Build();

            try
            {
                await host.Services.MigrateBifrostWorkflowStorageAsync();
                if (effects)
                {
                    await host.Services.MigrateBifrostWorkflowEffectsAsync();
                }

                if (!listen && !productionFastPath && supervisedRunner is null && host.Services.GetService<EmbeddedWorkflowKernelService>() is { } manual)
                {
                    manual.ExplicitWaitDelivery = true;
                }

                await host.StartAsync();

                return new Fixture(host, host.Services.CreateAsyncScope(), NpgsqlDataSource.Create(connection), compiled.Digest, pool, fault, schema + "doc")
                {
                    OwnedSchema = providerSchema is null ? schema : null,
                };
            }
            catch
            {
                host.Dispose();
                throw;
            }
        }

        internal static HostActivationCheck Check(RoleRequirements requirements) =>
            new(requirements, new HostRegistration(HostExecutionMode.Durable, requirements.Bindings, requirements.SchemaIds,
                requirements.Header.RequiredCapabilities, requirements.Resources), requirements.Header.Role,
                requirements.Header.GraphDigest, HostConfigurationSource.CSharp("WorkflowCoordinatorTests.cs", 1), requirements.Header.RoleSchemaVersion);

        public async Task<object?> ExecuteEffectFixtureSqlAsync(string sql, params object[] parameters)
        {
            await using var connection = await inspector.OpenConnectionAsync();
            await using var command = new NpgsqlCommand(sql, connection);
            foreach (var parameter in parameters)
            {
                command.Parameters.AddWithValue(parameter);
            }

            return await command.ExecuteScalarAsync();
        }

        /// <summary>Gets the schema prefix that this fixture generated and drops on dispose, or null when a test shares its schema.</summary>
        /// <remarks>
        /// Each fixture creates three schemas. Left behind, they grow the catalog by hundreds of schemas a run,
        /// and every later run on the same database migrates and queries more slowly.
        /// </remarks>
        public string? OwnedSchema { get; init; }

        public async ValueTask DisposeAsync()
        {
            await scope.DisposeAsync();
            await host.StopAsync();
            host.Dispose();
            if (this.OwnedSchema is { } owned)
            {
                await using var drop = inspector.CreateCommand(
                    $"DROP SCHEMA IF EXISTS \"{owned}doc\", \"{owned}msg\", \"{owned}queue\" CASCADE");
                await drop.ExecuteNonQueryAsync();
            }

            await inspector.DisposeAsync();
        }

        private async Task<T> ReadAllocationAsync<T>(Func<PostgresAllocator, NpgsqlTransaction, Task<T>> action)
        {
            await using var connection = await inspector.OpenConnectionAsync();
            await using var tx = await connection.BeginTransactionAsync();
            var data = await action(new PostgresAllocator(), tx);
            await tx.CommitAsync();
            return data;
        }
    }

    private sealed class FixtureBindings(
        CoordinatorManifest coordinator,
        string? coordinatorArtifact = null,
        Func<BindingReference, ImmutableArray<JsonElement>, WorkflowActivationContext, JsonElement>? customInvoke = null)
        : IActivatedContinuationBindings, IDurableResultReader
    {
        public string ArtifactDigest { get; } = coordinatorArtifact ?? Digest("coordinator");

        public ImmutableArray<ActivationComponent> Bindings { get; } =
            [.. RoleArtifacts.Requirements(coordinator).Bindings.Select(binding => new ActivationComponent(binding.Id, Digest(binding.Id)))];

        public ImmutableArray<ActivationComponent> Readers { get; } =
            [.. RoleArtifacts.Requirements(coordinator).SchemaIds.Select(schema => new ActivationComponent(schema, Digest(schema)))];

        public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> args, WorkflowActivationContext context)
        {
            if (customInvoke is not null)
            {
                return customInvoke(binding, args, context);
            }

            return binding.Id switch
            {
                "probe.authorize" => JsonSerializer.SerializeToElement(TerminalEmissionProbe.Authorize(args[0].GetString()!,
                    args[1].Deserialize<CompletionReceipt>(JsonSerializerOptions.Web)!)),
                "probe.close" => JsonSerializer.SerializeToElement(TerminalEmissionProbe.Close(args[0].GetString()!,
                    args[1].Deserialize<CompletionReceipt>(JsonSerializerOptions.Web)!)),
                "probe.assess" => JsonSerializer.SerializeToElement(Assess(args[0].GetInt32(), args[1].Deserialize<CompletionReceipt>(JsonSerializerOptions.Web)!)),
                "durable.request" => args[0],
                "durable.positive" => JsonSerializer.SerializeToElement(IsPositive(args[0].GetInt32())),
                "durable.child.input" => Json(ChildInput(args[0].GetInt32())),
                "durable.child.completion" => Json(ChildCompletion(args[0].GetInt32(), args[1].GetInt32())),
                "durable.reduce" => args[1],
                "durable.failure" => Json(-2),
                "durable.cancel" => Json(-3),
                "durable.compensate" => Json(-args[0].GetInt32()),
                "durable.fork.z" => Json(ForkZ(args[0].GetInt32())),
                "durable.fork.a" => Json(ForkA(args[0].GetInt32())),
                "durable.merge" => Json(Merge(args[0].GetInt32(),
                    args[1].Deserialize<ImmutableArray<JoinedWorkflowArm<int>>>(JsonSerializerOptions.Web))),
                "durable.deadline" => context.Facts,
                _ => throw new InvalidOperationException($"Unknown fixture binding {binding.Id}."),
            };
        }

        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            schema == Schema && readerDigest == Digest(Schema) && result.TryGetInt32(out int value) && value != UnfitResult;
    }

    private sealed class FixtureEvidence : IDurableCompensationEvidence
    {
        private readonly Dictionary<OutcomeNotification, string> proofs = new();

        public void AddProof(OutcomeNotification proof, string effectId) =>
            this.proofs[proof] = effectId;

        public ValueTask<string?> FindAppliedEffectAsync(
            NpgsqlTransaction transaction, OutcomeNotification proof, CancellationToken cancellationToken) =>
            ValueTask.FromResult(this.proofs.TryGetValue(proof, out var effectId) ? effectId : null);
    }

    private sealed class NoopTransactionObserver : ITransactionObserver
    {
        private int count;

        public int CheckpointCount => Volatile.Read(ref this.count);

        public ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref this.count);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class FaultObserver : ITransactionObserver
    {
        private ExecutionTransaction? cut;
        private string? write;
        private ExecutionTransaction? holdTransaction;
        private string? holdWrite;
        private TaskCompletionSource? reached;
        private TaskCompletionSource? release;

        public void Cut(ExecutionTransaction transaction, string? afterWrite = null)
        {
            this.cut = transaction;
            this.write = afterWrite;
        }

        public (Task Reached, Action Release) Hold(ExecutionTransaction transaction, string afterWrite)
        {
            this.reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
            this.release = new(TaskCreationOptions.RunContinuationsAsynchronously);
            this.holdTransaction = transaction;
            this.holdWrite = afterWrite;
            return (this.reached.Task, () => this.release.TrySetResult());
        }

        public async ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default)
        {
            bool matchingPoint = this.write is null
                ? checkpoint.Moment == TransactionMoment.BeforeCommit
                : checkpoint.Moment == TransactionMoment.AfterWrite && checkpoint.Write == this.write;
            if (checkpoint.Transaction == this.cut && matchingPoint)
            {
                this.cut = null;
                this.write = null;
                throw new FixtureFault();
            }

            if (checkpoint.Transaction == this.holdTransaction &&
                checkpoint.Moment == TransactionMoment.AfterWrite &&
                checkpoint.Write == this.holdWrite)
            {
                var reachedTcs = this.reached!;
                var releaseTcs = this.release!;
                this.holdTransaction = null;
                this.holdWrite = null;
                reachedTcs.TrySetResult();
                await releaseTcs.Task.WaitAsync(cancellationToken);
            }
        }
    }

    private sealed class FixtureFault : InvalidOperationException;
}
