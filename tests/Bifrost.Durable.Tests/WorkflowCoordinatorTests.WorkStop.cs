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

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task AuthorizedOperatorStopDistinguishesUnclaimedWorkFromAnAppliedEffect()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(45)));
        var ct = timeout.Token;
        var compiled = Compile(terminalFirst: true);
        var visits = new FixtureAuditAccess();
        var stopPolicy = new FixtureStopAccess();
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(service: compiled, effects: true,
            supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), remoteAccess: visits,
            allocationLimits: new AllocationLimits { Pool = 2, PerTenant = 2, ReceiptRetention = TimeSpan.FromMicroseconds(1) });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;

        var run = fixture.NewRun();
        var pendingVisit = (await fixture.StageDispatchAsync(run, Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        var request = ToWire(pendingVisit);
        var job = request.Job;

        await using var bridge = fixture.OpenEffectScope();
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("producer-fixture")
            .AddScheme<AuthenticationSchemeOptions, ProducerAuthentication>("producer-fixture", _ => { });
        builder.Services.AddSingleton(fixture.Remote.GetType(), fixture.Remote);
        builder.Services.AddSingleton(bridge.ServiceProvider.GetRequiredService<WorkflowTransactions>());
        builder.Services.AddSingleton<IRemoteWorkflowActionAuditAccess>(visits);
        builder.Services.AddSingleton<IRemoteWorkflowWorkStopAccess>(stopPolicy);
        builder.Services.AddBifrostDurableWorkActionAudit<FixtureAuditAccess>();
        builder.Services.AddBifrostDurableWorkStop<FixtureStopAccess>();
        builder.Services.AddBifrostJobHttp().UseBifrostRemoteJobAdmission()
            .AddBifrostHttpJob(compiled.Dispatcher, compiled.Dispatcher.Jobs.Single().Key,
                FixtureFairnessJson.Default.Int32, (_, _) => true);
        await using var app = builder.Build();
        app.MapBifrostJobHttp();
        app.MapBifrostWorkActionAudit();
        app.MapBifrostWorkStop();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app, ct);

        using var producerHttp = Authenticated("producer-fixture");
        using var operatorHttp = Authenticated("other-actor-fixture");
        using var foreignHttp = Authenticated("other-tenant-fixture");
        var producer = new BifrostClient(producerHttp);
        var op = new BifrostWorkStopClient(operatorHttp);
        var audit = new BifrostWorkActionAuditClient(operatorHttp);
        var receipt = await producer.SubmitAsync(request, ct);
        var pending = Guid.ParseExact(receipt.WorkId, "N");
        var pendingDecision = Guid.NewGuid();
        const string reason = "Withdraw this exact work item.";
        await RefusedAsync(producerHttp, pending, pendingDecision);
        await RefusedAsync(foreignHttp, pending, pendingDecision);
        await RefusedAsync(operatorHttp, Guid.NewGuid(), pendingDecision);
        stopPolicy.DeniedDecision = pendingDecision;
        await RefusedAsync(operatorHttp, pending, pendingDecision);
        stopPolicy.DeniedDecision = null;
        using (var malformed = new StringContent("{\"reason\":\"invalid shape\"}", Encoding.UTF8, "application/json"))
        using (var refused = await operatorHttp.PostAsync(AuditPath(job, pending, pendingDecision) + "/stop", malformed, ct))
        {
            await Assert.That(refused.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
            await Assert.That(refused.Headers.CacheControl?.NoStore).IsTrue();
        }

        var pendingTarget = new WorkDecisionTarget { Job = job, WorkId = pending, DecisionId = pendingDecision };
        var duplicatePair = await Task.WhenAll(op.RequestStopAsync(pendingTarget, reason, ct),
            op.RequestStopAsync(pendingTarget, reason, ct));
        var cancelled = duplicatePair[0];
        await Assert.That(duplicatePair[1]).IsEqualTo(cancelled);
        await Assert.That(cancelled.Status).IsEqualTo(RemoteJobWorkStopStatus.Recorded);
        await Assert.That((cancelled.Audit ?? throw new InvalidOperationException("Expected non-null value.")).Receipt).IsEqualTo(receipt);
        await Assert.That(cancelled.Audit.Outcome).IsEqualTo(OutcomeKindV1.Cancelled);
        await Assert.That(((await producer.FindStatusByWorkIdAsync(job, pending, ct)) ?? throw new InvalidOperationException("Expected non-null value.")).State).IsEqualTo(JobStateV1.Cancelled);
        await Assert.That(await fixture.ClaimAsync(run.Tenant, pending)).IsNull();
        await Assert.That(await op.RequestStopAsync(pendingTarget, reason, ct)).IsEqualTo(cancelled);
        await Assert.That((await op.RequestStopAsync(pendingTarget, "Different reason.", ct)).Status)
            .IsEqualTo(RemoteJobWorkStopStatus.Conflict);
        await Assert.That(await audit.GetActionAuditAsync(pendingTarget, ct)).IsEqualTo(cancelled.Audit);

        var active = await StartSupervisedAsync(fixture);
        var launched = await supervisor.AdvanceAsync(active, ct);
        var claim = new WorkflowEffectClaim(active.Address, active.WorkId, active.LeaseId);
        var effect = (await fixture.Effects.AuthorizeExternalAsync(claim, NewEffect("operator-stop"), ct)).Case ?? throw new InvalidOperationException("Expected non-null value.");
        var applied = await fixture.Effects.ObserveAsync(claim, effect.Id, effect.Revision, Applied(effect), ct);
        await Assert.That(applied.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
        var activeDecision = Guid.NewGuid();

        var activeTarget = new WorkDecisionTarget { Job = job, WorkId = active.WorkId, DecisionId = activeDecision };
        fixture.Fault.Cut(ExecutionTransaction.Outcome, "work-stop");
        await Assert.ThrowsAsync<HttpRequestException>(() => op.RequestStopAsync(activeTarget, reason, ct));
        await Assert.That(((await producer.FindStatusByWorkIdAsync(job, active.WorkId, ct)) ?? throw new InvalidOperationException("Expected non-null value.")).State).IsEqualTo(JobStateV1.Running);
        await Assert.That(await audit.GetActionAuditAsync(activeTarget, ct)).IsNull();
        var stopped = await op.RequestStopAsync(activeTarget, reason, ct);
        await Assert.That(stopped.Status).IsEqualTo(RemoteJobWorkStopStatus.Recorded);
        await Assert.That(TestValue.Required(stopped.Audit).Outcome).IsEqualTo(OutcomeKindV1.ReviewRequired);
        await Assert.That(TestValue.Required(await producer.FindStatusByWorkIdAsync(job, active.WorkId, ct)).State).IsEqualTo(JobStateV1.ReviewRequired);
        await Assert.That(await audit.GetActionAuditAsync(activeTarget, ct)).IsEqualTo(stopped.Audit);
        await Assert.That(await fixture.ClaimAsync(active.Address.Tenant, active.WorkId)).IsNull();
        var late = await fixture.Writer.CompleteAsync(active.Address, active.WorkId, active.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(27)), ct);
        await Assert.That(late.Status).IsEqualTo(OutcomeStatus.Stale);
        await Assert.That((await fixture.Effects.AuthorizeExternalAsync(claim, NewEffect("after-stop"), ct)).Disposition)
            .IsEqualTo(WorkflowEffectDisposition.Ineligible);
        await Assert.That(await supervisor.VerifyRetirementAuthorityAsync(launched.LaunchId ?? throw new InvalidOperationException("Expected non-null value."), ct)).IsTrue();
        await Assert.That(await supervisor.SweepRetiredAsync(1, ct)).IsEqualTo(1);
        await Assert.That(await supervisor.SweepRetiredAsync(1, ct)).IsEqualTo(0);
        var retained = (await fixture.Effects.FindAsync(active.Address, effect.Id, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(retained.Observation).IsEqualTo(Applied(effect));
        await Assert.That(retained.ReplayUntil).IsEqualTo(effect.ReplayUntil);
        await Assert.That(((await fixture.ReadVisitAsync(active.Address.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.")).StopDecisionId).IsEqualTo(activeDecision);
        await Assert.That(await op.RequestStopAsync(activeTarget, reason, ct)).IsEqualTo(stopped);

        var expired = await StartSupervisedAsync(fixture);
        await fixture.ExpireLeaseAsync(expired);
        var unlaunched = await op.RequestStopAsync(new WorkDecisionTarget { Job = job, WorkId = expired.WorkId, DecisionId = Guid.NewGuid() }, reason, ct);
        await Assert.That(TestValue.Required(unlaunched.Audit).Outcome).IsEqualTo(OutcomeKindV1.Cancelled);
        await Assert.That(await fixture.ClaimAsync(expired.Address.Tenant, expired.WorkId)).IsNull();

        var succeeded = await StartSupervisedAsync(fixture);
        var succeeding = await supervisor.AdvanceAsync(succeeded, ct);
        runner.Succeed(TestValue.Required(succeeding.LaunchId), 27);
        await Assert.That((await supervisor.AdvanceAsync(succeeded, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That((await op.RequestStopAsync(new WorkDecisionTarget { Job = job, WorkId = succeeded.WorkId, DecisionId = Guid.NewGuid() }, reason, ct)).Status)
            .IsEqualTo(RemoteJobWorkStopStatus.Conflict);
        await Assert.That(((await producer.FindStatusByWorkIdAsync(job, succeeded.WorkId, ct)) ?? throw new InvalidOperationException("Expected non-null value.")).State).IsEqualTo(JobStateV1.Succeeded);
        var otherVisit = (await fixture.StageDispatchAsync(fixture.NewRun(), Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        var other = await producer.SubmitAsync(ToWire(otherVisit), ct);
        var otherWork = Guid.ParseExact(other.WorkId, "N");
        var plainCancellation = new AllocationDecision(Guid.NewGuid(), 0, "different-actor", "An ordinary allocator decision.",
            new(AllocationOutcomeKind.Cancelled, Reason: "Cancelled outside the stop operation."));
        await Assert.That((await fixture.Writer.DecideAsync(otherVisit.Address, otherWork, plainCancellation,
            cancellationToken: ct)).Status).IsEqualTo(OutcomeStatus.Applied);
        await Assert.That(await audit.GetActionAuditAsync(new WorkDecisionTarget { Job = job, WorkId = otherWork, DecisionId = plainCancellation.DecisionId }, ct)).IsNotNull();

        await Assert.That(await fixture.PruneReceiptAsync(run.Tenant, pending)).IsTrue();
        await RefusedAsync(operatorHttp, pending, pendingDecision);

        HttpClient Authenticated(string token)
        {
            var http = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
            return http;
        }

        async Task RefusedAsync(HttpClient http, Guid work, Guid decision)
        {
            using var body = new StringContent("\"Refused stop.\"", Encoding.UTF8, "application/json");
            using var response = await http.PostAsync(AuditPath(job, work, decision) + "/stop", body, ct);
            await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.NotFound);
            await Assert.That(response.Headers.CacheControl?.NoStore).IsTrue();
            await Assert.That(await response.Content.ReadAsStringAsync(ct)).IsEmpty();
        }
    }

    private sealed class FixtureStopAccess : IRemoteWorkflowWorkStopAccess
    {
        public Guid? DeniedDecision { get; set; }

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, Guid decisionId,
            string reason, CancellationToken ct) =>
            ValueTask.FromResult(this.DeniedDecision != decisionId && principal.ActorId == "different-actor" && principal.TenantId == intent.Run.Tenant);
    }
}
