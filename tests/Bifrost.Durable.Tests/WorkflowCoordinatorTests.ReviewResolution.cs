using System.Net;
using System.Net.Http.Headers;
using System.Text;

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
using Bifrost.Services;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    // Reviewed work with no effect case can be failed or cancelled at its review revision once its launch is closed. The run takes
    // the dispatch's failure or cancel edge and ends, and the decision replays exactly or conflicts.
    [Test]
    public async Task OperatorEndsReviewedWorkWithoutAnEffectCaseThroughItsFailureOrCancelEdge()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(
            supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true, operatorParity: true,
            allocationLimits: new AllocationLimits { Pool = 4, PerTenant = 4 });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var actor = new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "producer" };
        var resolution = fixture.ReviewResolution!;

        var failed = await StopLaunchedAsync();
        var job = failed.Job;
        const string reason = "The step cannot be rerun; end the run.";
        var decision = Guid.NewGuid();
        await Assert.That((await resolution.ResolveReviewAsync(actor, job, failed.Claim.WorkId, decision, 1,
            RemoteJobReviewOutcome.Failed, reason, ct)).Status).IsEqualTo(RemoteJobWorkReviewResolutionStatus.Conflict);
        await RetireAsync(failed.LaunchId);
        await Assert.That((await resolution.ResolveReviewAsync(actor, job, failed.Claim.WorkId, decision, 2,
            RemoteJobReviewOutcome.Failed, reason, ct)).Status).IsEqualTo(RemoteJobWorkReviewResolutionStatus.Conflict);
        await Assert.That((await resolution.ResolveReviewAsync(new() { TenantId = actor.TenantId, ActorId = "stranger" }, job, failed.Claim.WorkId, decision, 1,
            RemoteJobReviewOutcome.Failed, reason, ct)).Status).IsEqualTo(RemoteJobWorkReviewResolutionStatus.NotFound);
        var recorded = await resolution.ResolveReviewAsync(actor, job, failed.Claim.WorkId, decision, 1, RemoteJobReviewOutcome.Failed, reason, ct);
        await Assert.That(recorded.Status).IsEqualTo(RemoteJobWorkReviewResolutionStatus.Recorded);
        await Assert.That(recorded.Audit!.Outcome).IsEqualTo(OutcomeKindV1.Failed);
        await Assert.That(recorded.Audit.ExpectedRevision).IsEqualTo(1L);
        await Assert.That(recorded.Audit.CommittedRevision).IsEqualTo(2L);
        await Assert.That(await resolution.ResolveReviewAsync(actor, job, failed.Claim.WorkId, decision, 1, RemoteJobReviewOutcome.Failed, reason, ct))
            .IsEqualTo(recorded);
        await Assert.That((await resolution.ResolveReviewAsync(actor, job, failed.Claim.WorkId, decision, 1, RemoteJobReviewOutcome.Cancelled,
            reason, ct)).Status).IsEqualTo(RemoteJobWorkReviewResolutionStatus.Conflict);
        await Assert.That((await resolution.ResolveReviewAsync(actor, job, failed.Claim.WorkId, decision, 1, RemoteJobReviewOutcome.Failed,
            "Another reason.", ct)).Status).IsEqualTo(RemoteJobWorkReviewResolutionStatus.Conflict);
        await Assert.That((await resolution.ResolveReviewAsync(actor, job, failed.Claim.WorkId, Guid.NewGuid(), 2, RemoteJobReviewOutcome.Failed,
            reason, ct)).Status).IsEqualTo(RemoteJobWorkReviewResolutionStatus.Ineligible);
        await Assert.That(await fixture.ActionAudit!.FindActionAuditAsync(actor, job, failed.Claim.WorkId, decision, ct)).IsEqualTo(recorded.Audit);
        await Assert.That(await TerminalAsync(failed.Claim)).IsEqualTo(EdgeKind.Failure);

        var cancelled = await StopLaunchedAsync();
        await RetireAsync(cancelled.LaunchId);
        var cancel = await resolution.ResolveReviewAsync(actor, job, cancelled.Claim.WorkId, Guid.NewGuid(), 1,
            RemoteJobReviewOutcome.Cancelled, reason, ct);
        await Assert.That(cancel.Audit!.Outcome).IsEqualTo(OutcomeKindV1.Cancelled);
        await Assert.That(await TerminalAsync(cancelled.Claim)).IsEqualTo(EdgeKind.Cancelled);

        var effectful = await StartSupervisedAsync(fixture);
        var effectLaunch = await supervisor.AdvanceAsync(effectful, ct);
        var claim = new WorkflowEffectClaim(effectful.Address, effectful.WorkId, effectful.LeaseId);
        await Assert.That((await fixture.Effects.AuthorizeExternalAsync(claim, NewEffect("review-resolution"), ct)).Case).IsNotNull();
        await fixture.WorkStop!.RequestStopAsync(actor, job, effectful.WorkId, Guid.NewGuid(), "Stop the effectful step.", ct);
        await RetireAsync(effectLaunch.LaunchId!.Value);
        await Assert.That((await resolution.ResolveReviewAsync(actor, job, effectful.WorkId, Guid.NewGuid(), 1,
            RemoteJobReviewOutcome.Failed, reason, ct)).Status).IsEqualTo(RemoteJobWorkReviewResolutionStatus.Ineligible);
        await Assert.That((await fixture.ReadVisitAsync(effectful.Address.InvocationId))!.Visit.Phase).IsNotEqualTo(DispatchPhase.Completed);

        async Task<(SupervisedClaim Claim, Guid LaunchId, JobKeyV1 Job)> StopLaunchedAsync()
        {
            var started = await StartSupervisedAsync(fixture);
            var launch = await supervisor.AdvanceAsync(started, ct);
            var key = ToWire((await fixture.ReadVisitAsync(started.Address.InvocationId))!.Visit.Intent).Job;
            var stop = await fixture.WorkStop!.RequestStopAsync(actor, key, started.WorkId, Guid.NewGuid(), "Stop the running step.", ct);
            await Assert.That(stop.Audit!.Outcome).IsEqualTo(OutcomeKindV1.ReviewRequired);
            await fixture.Coordinator.ResumeAsync(new(started.Address, started.WorkId, 1), cancellationToken: ct);
            await Assert.That((await fixture.ReadVisitAsync(started.Address.InvocationId))!.Visit.Phase).IsEqualTo(DispatchPhase.AwaitingReview);
            return (started, launch.LaunchId!.Value, key);
        }

        async Task RetireAsync(Guid launchId)
        {
            await Assert.That(await supervisor.VerifyRetirementAuthorityAsync(launchId, ct)).IsTrue();
            await Assert.That(await supervisor.SweepRetiredAsync(1, ct)).IsEqualTo(1);
        }

        async Task<EdgeKind?> TerminalAsync(SupervisedClaim work)
        {
            await fixture.Coordinator.ResumeAsync(new(work.Address, work.WorkId, 2), cancellationToken: ct);
            var visit = (await fixture.ReadVisitAsync(work.Address.InvocationId))!;
            await Assert.That(visit.Visit.Phase).IsEqualTo(DispatchPhase.Completed);
            return (await fixture.ReadRunAsync(visit.Visit.Intent.Run))!.TerminalOutcome;
        }
    }

    // The HTTP routes and the typed client map each disposition and verify the receipt they return.
    [Test]
    public async Task ReviewResolutionRoutesMapEachDisposition()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        var runner = new SupervisorRunner { LoseResponse = false };
        var compiled = Compile(terminalFirst: true);
        await using var fixture = await Fixture.StartAsync(service: compiled,
            supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), effects: true, operatorParity: true,
            allocationLimits: new AllocationLimits { Pool = 4, PerTenant = 4 });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var actor = new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "producer" };

        var started = await StartSupervisedAsync(fixture);
        var launch = await supervisor.AdvanceAsync(started, ct);
        var job = ToWire((await fixture.ReadVisitAsync(started.Address.InvocationId))!.Visit.Intent).Job;
        await fixture.WorkStop!.RequestStopAsync(actor, job, started.WorkId, Guid.NewGuid(), "Stop the running step.", ct);
        await fixture.Coordinator.ResumeAsync(new(started.Address, started.WorkId, 1), cancellationToken: ct);

        await using var scope = fixture.OpenEffectScope();
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("producer-fixture")
            .AddScheme<AuthenticationSchemeOptions, ProducerAuthentication>("producer-fixture", _ => { });
        builder.Services.AddScoped(_ => scope.ServiceProvider.GetRequiredService<IRemoteJobWorkReviewResolution>());
        builder.Services.AddBifrostJobHttp().UseBifrostRemoteJobAdmission()
            .AddBifrostHttpJob(compiled.Dispatcher, compiled.Dispatcher.Jobs.Single().Key, FixtureFairnessJson.Default.Int32, (_, _) => true);
        builder.Services.AddSingleton(fixture.Remote.GetType(), fixture.Remote);
        await using var app = builder.Build();
        app.MapBifrostWorkReviewResolution();
        await app.StartAsync(ct);
        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "producer-fixture");
        var client = new BifrostClient(http).Operations.ReviewResolutions;
        const string reason = "End the reviewed run.";

        var decision = Guid.NewGuid();
        var target = new WorkDecisionTarget { Job = job, WorkId = started.WorkId, DecisionId = decision };
        await Assert.That((await client.ResolveReviewAsync(target, 1, RemoteJobReviewOutcome.Failed, reason, ct)).Status)
            .IsEqualTo(RemoteJobWorkReviewResolutionStatus.Conflict);
        await Assert.That((await client.ResolveReviewAsync(new WorkDecisionTarget { Job = job, WorkId = Guid.NewGuid(), DecisionId = decision }, 1, RemoteJobReviewOutcome.Failed, reason, ct)).Status)
            .IsEqualTo(RemoteJobWorkReviewResolutionStatus.NotFound);
        await Assert.That(await supervisor.VerifyRetirementAuthorityAsync(launch.LaunchId!.Value, ct)).IsTrue();
        await Assert.That(await supervisor.SweepRetiredAsync(1, ct)).IsEqualTo(1);
        using (var body = new StringContent("{\"reason\":\"wrong shape\"}", Encoding.UTF8, "application/json"))
        using (var refused = await http.PostAsync(
            AuditPath(job, started.WorkId, decision) + "/revisions/1/fail", body, ct))
        {
            await Assert.That(refused.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        }

        var recorded = await client.ResolveReviewAsync(target, 1, RemoteJobReviewOutcome.Failed, reason, ct);
        await Assert.That(recorded.Status).IsEqualTo(RemoteJobWorkReviewResolutionStatus.Recorded);
        await Assert.That(recorded.Audit!.Outcome).IsEqualTo(OutcomeKindV1.Failed);
        await Assert.That(await client.ResolveReviewAsync(target, 1, RemoteJobReviewOutcome.Failed, reason, ct))
            .IsEqualTo(recorded);
        await Assert.That((await client.ResolveReviewAsync(new WorkDecisionTarget { Job = job, WorkId = started.WorkId, DecisionId = Guid.NewGuid() }, 2, RemoteJobReviewOutcome.Cancelled, reason, ct))
            .Status).IsEqualTo(RemoteJobWorkReviewResolutionStatus.Ineligible);
    }
}
