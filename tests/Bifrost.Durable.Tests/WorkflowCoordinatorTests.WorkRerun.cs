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

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task AuthorizedEffectFreeRerunIssuesExactChildAndKeepsRootAcrossReviews()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(40)));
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
        var principal = new RemoteJobPrincipal { TenantId = first.Address.Tenant, ActorId = "operator" };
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
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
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
        await Assert.That((await reruns.IssueAsync(new() { TenantId = claim.Address.Tenant, ActorId = "operator" }, action, ct)).Status)
            .IsEqualTo(WorkflowWorkRerunStatus.Ineligible);
        var visit = (await fixture.ReadVisitAsync(claim.Address.InvocationId))!;
        await Assert.That(await fixture.CountIntentsAsync(visit.Visit.Intent.Run)).IsEqualTo(1L);
        await Assert.That(visit.IssuedRerun).IsNull();
    }

    [Test]
    public async Task StoppedRunningEffectFreeStepCanBeRerunOnceItsStopIsConfirmed()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(40)));
        var ct = timeout.Token;
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(
            supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true,
            effectPlan: new FixtureRerunEffectPlan(), rerunAccess: new FixtureRerunAccess(), operatorParity: true);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var launched = await supervisor.AdvanceAsync(claim, ct);
        var job = ToWire((await fixture.ReadVisitAsync(claim.Address.InvocationId))!.Visit.Intent).Job;
        var stop = await fixture.WorkStop!.RequestStopAsync(
            new() { TenantId = claim.Address.Tenant, ActorId = "producer" }, job, claim.WorkId, Guid.NewGuid(), "Stop the running step.", ct);
        await Assert.That(stop.Audit!.Outcome).IsEqualTo(OutcomeKindV1.ReviewRequired);
        await fixture.Coordinator.ResumeAsync(new(claim.Address, claim.WorkId, 1), cancellationToken: ct);
        await Assert.That((await fixture.ReadVisitAsync(claim.Address.InvocationId))!.Visit.Phase).IsEqualTo(DispatchPhase.AwaitingReview);

        await using var scope = fixture.OpenEffectScope();
        var reruns = scope.ServiceProvider.GetRequiredService<DurableWorkReruns>();
        var principal = new RemoteJobPrincipal { TenantId = claim.Address.Tenant, ActorId = "operator" };
        var action = new WorkflowWorkRerun(claim.Address, claim.WorkId, Guid.NewGuid(), 1, "Run the stopped step again.");
        await Assert.That((await reruns.IssueAsync(principal, action, ct)).Status).IsEqualTo(WorkflowWorkRerunStatus.Ineligible);

        await Assert.That(await supervisor.VerifyRetirementAuthorityAsync(launched.LaunchId!.Value, ct)).IsTrue();
        await Assert.That(await supervisor.SweepRetiredAsync(1, ct)).IsEqualTo(1);
        var issued = await reruns.IssueAsync(principal, action, ct);
        await Assert.That(issued.Status).IsEqualTo(WorkflowWorkRerunStatus.Issued);
        var child = issued.Receipt!;
        await Assert.That(child.Lineage).IsEqualTo(new WorkflowWorkLineage(claim.WorkId, claim.WorkId));
        await Assert.That((await fixture.ReadVisitAsync(claim.Address.InvocationId))!.Visit.Phase).IsEqualTo(DispatchPhase.Completed);

        var replacement = (await supervisor.ClaimAsync(child.Child, child.Allocation.WorkId, ct))!;
        var relaunch = await supervisor.AdvanceAsync(replacement, ct);
        runner.Succeed(relaunch.LaunchId!.Value, 27);
        await Assert.That((await supervisor.AdvanceAsync(replacement, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await fixture.Coordinator.ResumeAsync(new(replacement.Address, replacement.WorkId, 1), cancellationToken: ct);
        await Assert.That((await fixture.ReadVisitAsync(replacement.Address.InvocationId))!.Visit.Phase).IsEqualTo(DispatchPhase.Completed);
    }

    [Test]
    public async Task ReviewedForkArmRerunReplacesTheArmAndReachesTheJoin()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(
            supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), fork: true, effects: true,
            effectPlan: new FixtureRerunEffectPlan(), rerunAccess: new FixtureRerunAccess());
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var run = fixture.NewRun();
        await fixture.Coordinator.StartAsync(run, Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)));
        var frame = await ReadFrameAsync();
        var left = await ClaimArmAsync(frame.Arms[0]);
        var launch = await supervisor.AdvanceAsync(left, ct);
        runner.Succeed(launch.LaunchId!.Value, 13);
        await Assert.That((await supervisor.AdvanceAsync(left, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await fixture.Coordinator.ResumeAsync(new(left.Address, left.WorkId, 1), cancellationToken: ct);
        await Assert.That((await fixture.ReadVisitAsync(left.Address.InvocationId))!.Visit.Phase).IsEqualTo(DispatchPhase.AwaitingReview);

        await using var scope = fixture.OpenEffectScope();
        var reruns = scope.ServiceProvider.GetRequiredService<DurableWorkReruns>();
        var principal = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "operator" };
        var issued = await reruns.IssueAsync(principal, new(left.Address, left.WorkId, Guid.NewGuid(), 1, "Rerun the reviewed arm."), ct);
        await Assert.That(issued.Status).IsEqualTo(WorkflowWorkRerunStatus.Issued);
        var child = issued.Receipt!;
        var replacedArm = (await ReadFrameAsync()).Arms[0];
        await Assert.That(replacedArm.Invocation).IsEqualTo(child.Child.InvocationId);
        await Assert.That((await fixture.ReadVisitAsync(child.Child.InvocationId))!.ForkArm).IsEqualTo(new WorkflowForkArmAddress(frame.Id, 0));

        var replacement = (await supervisor.ClaimAsync(child.Child, child.Allocation.WorkId, ct))!;
        var relaunch = await supervisor.AdvanceAsync(replacement, ct);
        runner.Succeed(relaunch.LaunchId!.Value, 27);
        await Assert.That((await supervisor.AdvanceAsync(replacement, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await fixture.Coordinator.ResumeAsync(new(replacement.Address, replacement.WorkId, 1), cancellationToken: ct);

        var right = await ClaimArmAsync(frame.Arms[1]);
        var rightLaunch = await supervisor.AdvanceAsync(right, ct);
        runner.Succeed(rightLaunch.LaunchId!.Value, 27);
        await Assert.That((await supervisor.AdvanceAsync(right, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await fixture.Coordinator.ResumeAsync(new(right.Address, right.WorkId, 1), cancellationToken: ct);

        await Assert.That((await ReadFrameAsync()).Joined).IsTrue();
        var stale = await reruns.IssueAsync(principal, new(left.Address, left.WorkId, Guid.NewGuid(), 1, "The arm moved on."), ct);
        await Assert.That(stale.Status).IsNotEqualTo(WorkflowWorkRerunStatus.Issued);

        async Task<WorkflowForkDocument> ReadFrameAsync()
        {
            await using var documents = fixture.Documents.QuerySession();
            return await Marten.QueryableExtensions.SingleAsync(documents.Query<WorkflowForkDocument>(), ct);
        }

        async Task<SupervisedClaim> ClaimArmAsync(WorkflowForkArmState arm)
        {
            var intent = (await fixture.ReadVisitAsync(arm.Invocation!.Value))!.Visit.Intent;
            var work = await fixture.WaitForAsync("fork arm admission", async () => (await fixture.ReadVisitAsync(intent.InvocationId))?.Visit.WorkId);
            return (await supervisor.ClaimAsync(intent.Address, work, ct))!;
        }
    }

    [Test]
    [Property("Consumer", "277")]
    public async Task ReviewedResetReusesOriginalKey()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(40)));
        var ct = timeout.Token;
        await using var provider = await EffectReceiver.StartAsync(ct);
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
        await provider.SendAsync(original.Id, ct, "reject");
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
            client.IssueExternalRerunAsync(
                new EffectReviewTarget { Job = job, WorkId = parent.WorkId, CaseId = original.Id, DecisionId = decisionId }, revision, request, ct);

        await Assert.That((await IssueAsync(original.Revision)).Status).IsEqualTo(RemoteJobEffectFreeRerunStatus.Ineligible);
        var exclusion = Decision(original, Exclude(original));
        var proof = await fixture.Effects.DecideAsync(parent.Address, original.Id, exclusion, cancellationToken: ct);
        var audit = await fixture.Effects.FindDecisionAuditAsync(parent.Address, original.Id, exclusion.DecisionId, ct);
        await Assert.That(audit!.Observation).IsEqualTo(exclusion.Observation);
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "producer-fixture");
        await Assert.That((await IssueAsync(proof.CaseRevision!.Value)).Status).IsEqualTo(RemoteJobEffectFreeRerunStatus.NotFound);
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "operator-fixture");
        await Assert.That((await IssueAsync(original.Revision)).Status).IsNotEqualTo(RemoteJobEffectFreeRerunStatus.Recorded);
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
        var accepted = await provider.SendAsync(send.Case.Id, ct);
        await Assert.That((await fixture.Effects.ObserveAsync(authority, original.Id, send.Case.Revision,
            new WorkflowEffectObservation.Applied(accepted), ct)).Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
        await Assert.That(provider.Requests.SequenceEqual(new[] { original.Id, original.Id })).IsTrue();
        await Assert.That(await provider.CountAsync(ct)).IsEqualTo(1L);
        await Assert.That(await fixture.Effects.FindDecisionAuditAsync(parent.Address, original.Id, exclusion.DecisionId, ct)).IsEqualTo(audit);
    }

    private sealed class SingleEffectPlan : IWorkerEffectPlan
    {
        public IReadOnlyCollection<WorkflowEffectIntent> Describe(IsolatedWorkerRequest request) =>
            [SupervisorEffectPlan.Create(request.EffectId, "invoice")];
    }

    // The registration a host chose decides eligibility, not which other services it happens to register. Under the cancelled-only
    // registration a closed effect-free launch is never replaced, even with an effect plan and journal registered; adding the
    // effect-free registration, before or after, makes the same visit replaceable. The directly constructed effect-free issuer proves
    // the refused visit is otherwise eligible.
    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(true, true)]
    public async Task RegisteredRerunPolicyDecidesWhetherAClosedEffectFreeLaunchIsReplaced(bool remote, bool effectFree)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(40)));
        var ct = timeout.Token;
        var runner = new SupervisorRunner { LoseResponse = false };
        var policy = new FixtureRerunAccess();
        var plan = new FixtureRerunEffectPlan();
        await using var fixture = await Fixture.StartAsync(
            supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true, effectPlan: plan,
            remoteAccess: new OperatorVisitAccess(), configureProducer: services =>
            {
                services.AddSingleton<IWorkflowWorkRerunAccess>(policy);
                services.AddBifrostDurableRemoteCancelledWorkReruns<FixtureRerunAccess>();
                if (effectFree)
                {
                    services.AddBifrostDurableRemoteEffectFreeReruns<FixtureRerunAccess>();
                }
            });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var launch = await supervisor.AdvanceAsync(claim, ct);
        runner.Succeed(launch.LaunchId!.Value, 13);
        await Assert.That((await supervisor.AdvanceAsync(claim, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await fixture.Coordinator.ResumeAsync(new(claim.Address, claim.WorkId, 1), cancellationToken: ct);
        var original = (await fixture.ReadVisitAsync(claim.Address.InvocationId))!.Visit.Intent;
        var principal = new RemoteJobPrincipal { TenantId = claim.Address.Tenant, ActorId = "operator" };
        var action = new WorkflowWorkRerun(claim.Address, claim.WorkId, Guid.NewGuid(), 1, "Replace closed effect-free work.");

        await using var scope = fixture.OpenEffectScope();
        if (remote)
        {
            var reruns = scope.ServiceProvider.GetRequiredService<IRemoteJobEffectFreeRerun>();
            var result = await reruns.IssueEffectFreeRerunAsync(
                principal,
                new EffectFreeRerunTarget { Job = ToWire(original).Job, WorkId = claim.WorkId, DecisionId = action.DecisionId },
                new(1, action.Reason),
                ct);
            await Assert.That(result.Status)
                .IsEqualTo(effectFree ? RemoteJobEffectFreeRerunStatus.Recorded : RemoteJobEffectFreeRerunStatus.Ineligible);
        }
        else
        {
            var reruns = scope.ServiceProvider.GetRequiredService<DurableWorkReruns>();
            await Assert.That((await reruns.IssueAsync(principal, action, ct)).Status)
                .IsEqualTo(effectFree ? WorkflowWorkRerunStatus.Issued : WorkflowWorkRerunStatus.Ineligible);
        }

        await Assert.That(await fixture.CountIntentsAsync(original.Run)).IsEqualTo(effectFree ? 2L : 1L);
        if (!effectFree)
        {
            var chosen = new DurableWorkReruns(
                fixture.Coordinator, policy, plan, scope.ServiceProvider.GetRequiredService<WorkflowEffectJournal>());
            await Assert.That((await chosen.IssueAsync(principal, action, ct)).Status).IsEqualTo(WorkflowWorkRerunStatus.Issued);
        }
    }

    private sealed class OperatorVisitAccess : IRemoteWorkflowVisitAccess
    {
        public ValueTask<bool> AllowsAsync(
            RemoteJobPrincipal principal, DispatchIntent intent, bool submit, CancellationToken cancellationToken) =>
            ValueTask.FromResult(!submit && principal.ActorId == "operator" && principal.TenantId == intent.Run.Tenant);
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
