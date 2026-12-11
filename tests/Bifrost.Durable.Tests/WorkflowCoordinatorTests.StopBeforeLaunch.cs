using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    // A stop between the supervisor's claim and its first launch cancels the work: the stop clears the lease under the scope
    // generation lock, so the claim holder's reservation loses its lease and launches nothing, and the run takes its cancel edge.
    [Test]
    public async Task StopBeforeTheFirstSupervisorLaunchCancelsAndTheClaimLaunchesNothing()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = timeout.Token;
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(
            supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), terminalFirst: true, operatorParity: true,
            allocationLimits: new AllocationLimits { Pool = 4, PerTenant = 4 });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var actor = new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "producer" };

        var live = await StartSupervisedAsync(fixture);
        var job = ToWire((await fixture.ReadVisitAsync(live.Address.InvocationId))!.Visit.Intent).Job;
        var stopped = await fixture.WorkStop!.RequestStopAsync(actor, job, live.WorkId, Guid.NewGuid(), "Withdraw the claimed step.", ct);
        await Assert.That(stopped.Audit!.Outcome).IsEqualTo(OutcomeKindV1.Cancelled);
        await Assert.That((await supervisor.AdvanceAsync(live, ct)).Disposition).IsEqualTo(SupervisorDisposition.LeaseLost);
        await Assert.That(runner.StartCount).IsEqualTo(0);
        await Assert.That(await fixture.ClaimAsync(live.Address.Tenant, live.WorkId)).IsNull();

        var rerun = await fixture.EffectFreeReruns!.IssueEffectFreeRerunAsync(
            actor,
            new EffectFreeRerunTarget { Job = job, WorkId = live.WorkId, DecisionId = Guid.NewGuid() },
            new(stopped.Audit.CommittedRevision, "Run the withdrawn step again."),
            ct);
        await Assert.That(rerun.Status).IsEqualTo(RemoteJobEffectFreeRerunStatus.Recorded);

        var lapsed = await StartSupervisedAsync(fixture);
        await fixture.ExpireLeaseAsync(lapsed);
        var lapsedStop = await fixture.WorkStop.RequestStopAsync(actor, job, lapsed.WorkId, Guid.NewGuid(), "Withdraw the lapsed claim.", ct);
        await Assert.That(lapsedStop.Audit!.Outcome).IsEqualTo(OutcomeKindV1.Cancelled);
        await fixture.Coordinator.ResumeAsync(new(lapsed.Address, lapsed.WorkId, lapsedStop.Audit.CommittedRevision), cancellationToken: ct);
        var lapsedVisit = (await fixture.ReadVisitAsync(lapsed.Address.InvocationId))!;
        await Assert.That((await fixture.ReadRunAsync(lapsedVisit.Visit.Intent.Run))!.TerminalOutcome).IsEqualTo(EdgeKind.Cancelled);
    }

    // The supervisor's batch grant is a supervisor claim too: a stop before the batch-claimed work launches cancels it.
    [Test]
    public async Task StopBeforeTheFirstLaunchOfABatchClaimCancels()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = timeout.Token;
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(
            supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), terminalFirst: true, operatorParity: true,
            allocationLimits: new AllocationLimits { Pool = 4, PerTenant = 4 }, pending: new() { Pool = 64, PerTenant = 64 },
            configureProducer: services => services.AddSingleton(new DurableWorkflowOptions { BatchDispatch = true }));
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var actor = new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "producer" };
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), inputs);
        await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), inputs);

        var claims = (await fixture.Dispatcher.GrantBatchAndClaimAsync(fixture.PhysicalPool,
            [Fixture.Check(RoleArtifacts.Requirements(Compile(terminalFirst: true).Dispatcher))], BatchLease, 4, ct))!;
        await Assert.That(claims.Count).IsEqualTo(2);
        var job = ToWire((await fixture.ReadVisitAsync(claims[0].Address.InvocationId))!.Visit.Intent).Job;

        var stopped = await fixture.WorkStop!.RequestStopAsync(actor, job, claims[0].WorkId, Guid.NewGuid(), "Withdraw the batch claim.", ct);
        await Assert.That(stopped.Audit!.Outcome).IsEqualTo(OutcomeKindV1.Cancelled);
        await Assert.That((await supervisor.AdvanceAsync(claims[0], ct)).Disposition).IsEqualTo(SupervisorDisposition.LeaseLost);
        await Assert.That(runner.StartCount).IsEqualTo(0);

        await Assert.That((await supervisor.AdvanceAsync(claims[1], ct)).LaunchId).IsNotNull();
        var launchedStop = await fixture.WorkStop.RequestStopAsync(actor, job, claims[1].WorkId, Guid.NewGuid(), "The batch claim launched.", ct);
        await Assert.That(launchedStop.Audit!.Outcome).IsEqualTo(OutcomeKindV1.ReviewRequired);
    }

    // Only the supervisor records launches, so a lease from any other claimer keeps the stop in review.
    [Test]
    public async Task StopAfterAnyNonSupervisorLeaseStillRequiresReview()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = timeout.Token;
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(
            supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), terminalFirst: true, operatorParity: true,
            allocationLimits: new AllocationLimits { Pool = 4, PerTenant = 4 });
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var actor = new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "producer" };

        var raw = await StartSupervisedAsync(fixture);
        var job = ToWire((await fixture.ReadVisitAsync(raw.Address.InvocationId))!.Visit.Intent).Job;
        await fixture.ExpireLeaseAsync(raw);
        await Assert.That(await fixture.ClaimAsync(raw.Address.Tenant, raw.WorkId)).IsNotNull();
        var rawStop = await fixture.WorkStop!.RequestStopAsync(actor, job, raw.WorkId, Guid.NewGuid(), "Another claimer held it.", ct);
        await Assert.That(rawStop.Audit!.Outcome).IsEqualTo(OutcomeKindV1.ReviewRequired);

        await fixture.Coordinator.ResumeAsync(new(raw.Address, raw.WorkId, rawStop.Audit.CommittedRevision), cancellationToken: ct);
        var resolved = await fixture.ReviewResolution!.ResolveReviewAsync(actor, job, raw.WorkId, Guid.NewGuid(),
            rawStop.Audit.CommittedRevision, RemoteJobReviewOutcome.Failed, "Nothing ran under the other claim.", ct);
        await Assert.That(resolved.Status).IsEqualTo(RemoteJobWorkReviewResolutionStatus.Recorded);

        var reclaimed = await StartSupervisedAsync(fixture);
        await fixture.ExpireLeaseAsync(reclaimed);
        var foreign = (await fixture.ClaimAsync(reclaimed.Address.Tenant, reclaimed.WorkId))!;
        await fixture.ExpireLeaseAsync(reclaimed with { LeaseId = foreign.LeaseId });
        await Assert.That(await fixture.Supervisor.ClaimAsync(reclaimed.Address, reclaimed.WorkId, ct)).IsNotNull();
        var reclaimedStop = await fixture.WorkStop.RequestStopAsync(actor, job, reclaimed.WorkId, Guid.NewGuid(), "A supervisor claim does not clear the mark.", ct);
        await Assert.That(reclaimedStop.Audit!.Outcome).IsEqualTo(OutcomeKindV1.ReviewRequired);

        var launched = await StartSupervisedAsync(fixture);
        await Assert.That((await fixture.Supervisor.AdvanceAsync(launched, ct)).LaunchId).IsNotNull();
        var launchedStop = await fixture.WorkStop.RequestStopAsync(actor, job, launched.WorkId, Guid.NewGuid(), "A launch exists.", ct);
        await Assert.That(launchedStop.Audit!.Outcome).IsEqualTo(OutcomeKindV1.ReviewRequired);
    }
}
