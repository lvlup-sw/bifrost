using System.Net;
using System.Net.Http.Headers;

using Bifrost.AspNetCore;
using Bifrost.Client;
using Bifrost.Contracts;

using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Effects;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task AuthorizedEffectFreeRerunIssuesExactChildAndKeepsRootAcrossReviews()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        var runner = new SupervisorRunner { LoseResponse = false };
        var policy = new FixtureRerunAccess();
        var plan = new FixtureRerunEffectPlan();
        await using var fixture = await Fixture.StartAsync(
            supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), terminalFirst: true,
            effects: true, effectPlan: plan, rerunAccess: policy, externalWork: _ => new(TimeSpan.FromMinutes(2)));
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var first = await StartSupervisedAsync(fixture);
        var originalEffect = await SendToReview(first);
        var original = (await fixture.ReadVisitAsync(first.Address.InvocationId))!.Visit.Intent;
        var principal = new RemoteJobPrincipal(first.Address.Tenant, "operator");
        var action = new WorkflowWorkRerun(first.Address, first.WorkId, Guid.NewGuid(), 1, "Retry verified effect-free work.");

        await using var operatorScope = fixture.OpenEffectScope();
        var reruns = operatorScope.ServiceProvider.GetRequiredService<DurableWorkReruns>();
        await Assert.That((await reruns.IssueAsync(principal with { ActorId = "other" }, action, ct)).Status)
            .IsEqualTo(WorkflowWorkRerunStatus.NotFound);
        await Assert.That((await reruns.IssueAsync(principal with { TenantId = "other" }, action, ct)).Status)
            .IsEqualTo(WorkflowWorkRerunStatus.NotFound);
        await Assert.That((await reruns.IssueAsync(principal, action with { ExpectedWorkRevision = 2 }, ct)).Status)
            .IsEqualTo(WorkflowWorkRerunStatus.Conflict);
        await Assert.That(await fixture.CountIntentsAsync(original.Run)).IsEqualTo(1L);

        plan.AllowEffectFree = false;
        await Assert.That((await reruns.IssueAsync(principal, action, ct)).Status).IsEqualTo(WorkflowWorkRerunStatus.Ineligible);
        plan.AllowEffectFree = true;

        var occupying = await StartSupervisedAsync(fixture);
        await Assert.That((await reruns.IssueAsync(principal, action, ct)).Status).IsEqualTo(WorkflowWorkRerunStatus.Full);
        await Assert.That(await fixture.CountIntentsAsync(original.Run)).IsEqualTo(1L);
        await Assert.That(await fixture.FindOutcomeAsync(first.Address.Tenant, first.WorkId, 2)).IsNull();
        var occupyingLaunch = await supervisor.AdvanceAsync(occupying, ct);
        runner.Succeed(occupyingLaunch.LaunchId!.Value, 27);
        await Assert.That((await supervisor.AdvanceAsync(occupying, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);

        fixture.Fault.Cut(ExecutionTransaction.Outcome, "workflow-rerun-issued");
        await Assert.ThrowsAsync<FixtureFault>(() => reruns.IssueAsync(principal, action, ct));
        await Assert.That(await fixture.CountIntentsAsync(original.Run)).IsEqualTo(1L);
        await Assert.That(await fixture.FindOutcomeAsync(first.Address.Tenant, first.WorkId, 2)).IsNull();

        var racingAction = action with { DecisionId = Guid.NewGuid() };
        var dispositions = await Task.WhenAll(reruns.IssueAsync(principal, action, ct), reruns.IssueAsync(principal, racingAction, ct));
        var issuedIndex = dispositions[0].Status == WorkflowWorkRerunStatus.Issued ? 0 : 1;
        var savedAction = issuedIndex == 0 ? action : racingAction;
        await Assert.That(dispositions[issuedIndex].Status).IsEqualTo(WorkflowWorkRerunStatus.Issued);
        await Assert.That(dispositions[1 - issuedIndex].Status).IsEqualTo(WorkflowWorkRerunStatus.Conflict);
        var child = dispositions[issuedIndex].Receipt!;
        await Assert.That(child.Lineage).IsEqualTo(new WorkflowWorkLineage(first.WorkId, first.WorkId));
        await Assert.That(child.ParentRevision).IsEqualTo(2L);
        await Assert.That(child.Allocation.WorkId).IsNotEqualTo(first.WorkId);
        var childVisit = (await fixture.ReadVisitAsync(child.Child.InvocationId))!;
        await Assert.That(childVisit.RerunLineage).IsEqualTo(child.Lineage);
        await Assert.That(childVisit.ExternalDeadline).IsEqualTo(child.Allocation.AdmittedAt.AddMinutes(2));
        await Assert.That(childVisit.Visit.Intent.InputBytes.AsSpan().SequenceEqual(original.InputBytes.AsSpan())).IsTrue();
        await Assert.That(childVisit.Visit.Intent.Executable).IsEqualTo(original.Executable);
        await Assert.That(childVisit.Visit.Intent.AdmissionDeadline).IsEqualTo(original.AdmissionDeadline);
        await Assert.That(childVisit.Visit.Intent.OperationKey).IsNotEqualTo(original.OperationKey);

        await using var restartedScope = fixture.OpenEffectScope();
        var restarted = restartedScope.ServiceProvider.GetRequiredService<DurableWorkReruns>();
        var replay = await restarted.IssueAsync(principal, savedAction, ct);
        await Assert.That(replay.Status).IsEqualTo(WorkflowWorkRerunStatus.Existing);
        await Assert.That(replay.Receipt).IsEqualTo(child);
        await Assert.That(await fixture.CountIntentsAsync(original.Run)).IsEqualTo(2L);

        var second = (await supervisor.ClaimAsync(child.Child, child.Allocation.WorkId, ct))!;
        await Assert.That(await SendToReview(second)).IsEqualTo(originalEffect);
        var repeated = new WorkflowWorkRerun(child.Child, child.Allocation.WorkId, Guid.NewGuid(), 1, "Retry second reviewed visit.");
        var grandchild = (await restarted.IssueAsync(principal, repeated, ct)).Receipt!;
        await Assert.That(grandchild.Lineage).IsEqualTo(new WorkflowWorkLineage(child.Allocation.WorkId, first.WorkId));
        await Assert.That((await fixture.ReadVisitAsync(grandchild.Child.InvocationId))!.RerunLineage).IsEqualTo(grandchild.Lineage);
        var third = (await supervisor.ClaimAsync(grandchild.Child, grandchild.Allocation.WorkId, ct))!;
        var launch = await supervisor.AdvanceAsync(third, ct);
        await Assert.That(runner.EffectIdFor(launch.LaunchId!.Value)).IsEqualTo(originalEffect);
        runner.Succeed(launch.LaunchId.Value, 27);
        await Assert.That((await supervisor.AdvanceAsync(third, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await fixture.Coordinator.ResumeAsync(new(third.Address, third.WorkId, 1), cancellationToken: ct);
        await Assert.That((await fixture.ReadVisitAsync(third.Address.InvocationId))!.Visit.Phase).IsEqualTo(DispatchPhase.Completed);

        async Task<Guid> SendToReview(SupervisedClaim claim)
        {
            var launch = await supervisor.AdvanceAsync(claim, ct);
            runner.Succeed(launch.LaunchId!.Value, 13);
            await Assert.That((await supervisor.AdvanceAsync(claim, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
            await Assert.That((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1))!.Outcome.Kind)
                .IsEqualTo(AllocationOutcomeKind.ReviewRequired);
            await fixture.Coordinator.ResumeAsync(new(claim.Address, claim.WorkId, 1), cancellationToken: ct);
            return runner.EffectIdFor(launch.LaunchId.Value);
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RerunRequiresHistoricalAndCurrentEffectFreeEvidence(bool recordPriorSendGrant)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var runner = new SupervisorRunner { LoseResponse = false };
        var plan = new FixtureRerunEffectPlan { AllowEffectFree = recordPriorSendGrant };
        await using var fixture = await Fixture.StartAsync(
            supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            effects: true, effectPlan: plan, rerunAccess: new FixtureRerunAccess());
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var started = await supervisor.AdvanceAsync(claim, ct);
        if (recordPriorSendGrant)
        {
            var exact = new WorkflowEffectClaim(claim.Address, claim.WorkId, claim.LeaseId);
            var effect = SupervisorEffectPlan.Create(runner.EffectIdFor(started.LaunchId!.Value), "undeclared");
            var grant = await fixture.Effects.AuthorizeExternalAsync(exact, effect, ct);
            await Assert.That(grant.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
        }

        runner.Succeed(started.LaunchId!.Value, 13);
        await Assert.That((await supervisor.AdvanceAsync(claim, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await fixture.Coordinator.ResumeAsync(new(claim.Address, claim.WorkId, 1), cancellationToken: ct);

        plan.AllowEffectFree = true;
        await using var scope = fixture.OpenEffectScope();
        var reruns = scope.ServiceProvider.GetRequiredService<DurableWorkReruns>();
        var action = new WorkflowWorkRerun(claim.Address, claim.WorkId, Guid.NewGuid(), 1, "An empty current plan is insufficient.");
        await Assert.That((await reruns.IssueAsync(new(claim.Address.Tenant, "operator"), action, ct)).Status)
            .IsEqualTo(WorkflowWorkRerunStatus.Ineligible);
        var visit = (await fixture.ReadVisitAsync(claim.Address.InvocationId))!;
        await Assert.That(await fixture.CountIntentsAsync(visit.Visit.Intent.Run)).IsEqualTo(1L);
        await Assert.That(visit.IssuedRerun).IsNull();
    }

    [Test]
    public async Task ReviewedExternalRerunRetainsCaseAndRejectsASecondSendWithoutFreshProof()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        var runner = new SupervisorRunner { LoseResponse = false };
        var compiled = Compile(terminalFirst: true);
        await using var fixture = await Fixture.StartAsync(service: compiled, supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            effects: true, effectPlan: new SingleEffectPlan(), rerunAccess: new FixtureRerunAccess(), remoteAccess: new FixtureLineageAccess(),
            externalWork: _ => new(TimeSpan.FromMinutes(2)));
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var parent = await StartSupervisedAsync(fixture);
        var launch = await supervisor.AdvanceAsync(parent, ct);
        var occurrence = runner.EffectIdFor(launch.LaunchId!.Value);
        var intent = SupervisorEffectPlan.Create(occurrence, "invoice");
        var original = (await fixture.Effects.AuthorizeExternalAsync(new(parent.Address, parent.WorkId, parent.LeaseId), intent, ct)).Case!;
        runner.Succeed(launch.LaunchId.Value, 13);
        await supervisor.AdvanceAsync(parent, ct);
        await fixture.Coordinator.ResumeAsync(new(parent.Address, parent.WorkId, 1), cancellationToken: ct);

        await using var scope = fixture.OpenEffectScope();
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("producer-fixture")
            .AddScheme<AuthenticationSchemeOptions, ProducerAuthentication>("producer-fixture", _ => { });
        builder.Services.AddSingleton(fixture.Remote.GetType(), fixture.Remote);
        builder.Services.AddSingleton(scope.ServiceProvider.GetRequiredService<IRemoteJobExternalRerun>());
        builder.Services.AddBifrostJobHttp().UseBifrostRemoteJobAdmission()
            .AddBifrostHttpJob(compiled.Dispatcher, compiled.Dispatcher.Jobs.Single().Key, FixtureFairnessJson.Default.Int32, (_, _) => true);
        await using var app = builder.Build();
        app.MapBifrostJobHttp();
        app.MapBifrostExternalReruns();
        await app.StartAsync(ct);
        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "operator-fixture");
        var client = new BifrostClient(http);
        var visit = (await fixture.ReadVisitAsync(parent.Address.InvocationId))!;
        var job = ToWire(visit.Visit.Intent).Job;
        var decisionId = Guid.NewGuid();
        var request = new JobEffectFreeRerunRequestV1(1, "Original send excluded.");
        Task<RemoteJobEffectFreeRerun> IssueAsync(long revision) =>
            client.IssueExternalRerunAsync(job, parent.WorkId, decisionId, original.Id, revision, request, ct);

        await Assert.That((await IssueAsync(original.Revision)).Status).IsEqualTo(RemoteJobEffectFreeRerunStatus.Ineligible);
        var proof = await fixture.Effects.DecideAsync(parent.Address, original.Id, Decision(original, Exclude(original)), cancellationToken: ct);
        var issued = await IssueAsync(proof.CaseRevision!.Value);
        await Assert.That(issued.Status).IsEqualTo(RemoteJobEffectFreeRerunStatus.Recorded);
        await Assert.That(await IssueAsync(proof.CaseRevision.Value)).IsEqualTo(issued);
        var child = (await fixture.ReadVisitAsync(parent.Address.InvocationId))!.IssuedRerun!.Receipt;
        await Assert.That(issued.Receipt!.ChildWorkId).IsEqualTo(child.Allocation.WorkId);
        await Assert.That(visit.ExternalDeadline).IsNotNull();
        await Assert.That((await fixture.ReadVisitAsync(child.Child.InvocationId))!.ExternalDeadline).IsEqualTo(visit.ExternalDeadline);
        var claimed = (await supervisor.ClaimAsync(child.Child, child.Allocation.WorkId, ct))!;
        var replacement = await supervisor.AdvanceAsync(claimed, ct);
        await Assert.That(runner.EffectIdFor(replacement.LaunchId!.Value)).IsEqualTo(occurrence);
        var authority = new WorkflowEffectClaim(child.Child, claimed.WorkId, claimed.LeaseId);
        await Assert.That((await fixture.Effects.AuthorizeExternalAsync(authority, SupervisorEffectPlan.Create(occurrence, "other"), ct)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Ineligible);
        var send = await fixture.Effects.AuthorizeExternalAsync(authority, intent, ct);
        await Assert.That(send.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
        await Assert.That(send.Case!.Id).IsEqualTo(original.Id);
        await Assert.That(send.Case.ReplayUntil).IsEqualTo(original.ReplayUntil);
        await Assert.That((await fixture.Effects.AuthorizeExternalAsync(authority, intent, ct)).Disposition).IsEqualTo(WorkflowEffectDisposition.Existing);
        await Assert.That((await fixture.Effects.ObserveAsync(authority, original.Id, send.Case.Revision, Applied(send.Case), ct)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Recorded);
    }

    private sealed class SingleEffectPlan : IWorkerEffectPlan
    {
        public IReadOnlyCollection<WorkflowEffectIntent> Describe(IsolatedWorkerRequest request) =>
            [SupervisorEffectPlan.Create(request.EffectId, "invoice")];
    }

    private sealed class FixtureRerunAccess : IExternalWorkRerunAccess
    {
        public ValueTask<bool> AllowsAsync(
            RemoteJobPrincipal principal, DispatchIntent intent, WorkflowWorkRerun rerun, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.ActorId == "operator" && principal.TenantId == intent.Run.Tenant);
    }

    private sealed class FixtureRerunEffectPlan : IWorkerEffectPlan
    {
        public bool AllowEffectFree { get; set; } = true;

        public IReadOnlyCollection<WorkflowEffectIntent>? Describe(IsolatedWorkerRequest request) => this.AllowEffectFree ? [] : null;
    }
}
