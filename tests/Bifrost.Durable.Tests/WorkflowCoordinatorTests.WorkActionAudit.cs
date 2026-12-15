using System.Net;
using System.Net.Http.Headers;
using System.Text.Json;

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
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task WorkActionAuditRequiresCurrentOperatorAuthorityAndExactCommittedDecision()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(25)));
        var ct = timeout.Token;
        var operatorAccess = new FixtureAuditAccess();
        var compiled = Compile();
        await using var fixture = await Fixture.StartAsync(service: compiled, remoteAccess: operatorAccess,
            configureProducer: services => services.AddBifrostDurableWorkHistory(),
            allocationLimits: new AllocationLimits { Pool = 4, PerTenant = 4, ReceiptRetention = TimeSpan.FromMicroseconds(1) });

        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("producer-fixture")
            .AddScheme<AuthenticationSchemeOptions, ProducerAuthentication>("producer-fixture", _ => { });
        builder.Services.AddSingleton(fixture.Remote.GetType(), fixture.Remote);
        builder.Services.AddSingleton(fixture.WorkHistory);
        builder.Services.AddSingleton<IRemoteWorkflowActionAuditAccess>(operatorAccess);
        builder.Services.AddBifrostDurableWorkActionAudit<FixtureAuditAccess>();
        builder.Services.AddBifrostJobHttp().UseBifrostRemoteJobAdmission()
            .AddBifrostHttpJob(compiled.Dispatcher, compiled.Dispatcher.Jobs.Single().Key,
                FixtureFairnessJson.Default.Int32, (_, _) => true);
        await using var app = builder.Build();
        app.MapBifrostJobHttp();
        app.MapBifrostWorkActionAudit();
        await app.StartAsync(ct);

        var run = fixture.NewRun();
        var visit = (await fixture.Coordinator.StartAsync(run, Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var request = ToWire(visit);
        using var writer = Authenticated("producer-fixture");
        using var authorized = Authenticated("other-actor-fixture");
        using var foreign = Authenticated("other-tenant-fixture");
        var authorizedClient = new BifrostWorkActionAuditClient(authorized);
        var producer = new BifrostClient(writer);
        var receipt = await producer.SubmitAsync(request, ct);
        var workId = Guid.ParseExact(receipt.WorkId, "N");
        var lease = (await fixture.ClaimAsync(run.Tenant, workId))!;
        var review = await fixture.Writer.CompleteAsync(visit.Address, workId, lease.LeaseId,
            new(AllocationOutcomeKind.ReviewRequired, Reason: "private worker evidence"), cancellationToken: ct);
        await fixture.Coordinator.ResumeAsync(new(visit.Address, workId, review.Receipt!.Revision), cancellationToken: ct);

        var decision = new AllocationDecision(Guid.NewGuid(), review.Receipt.Revision, "original-operator", "Observed receipt.",
            new(AllocationOutcomeKind.Succeeded));
        var typed = new DurableTypedResult(Schema, Json(17));
        fixture.Fault.Cut(ExecutionTransaction.Outcome, "outcome");
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Writer.DecideAsync(visit.Address, workId, decision, typed, ct));
        await RefusedAsync(authorized, request.Job, workId, decision.DecisionId);
        var inspector = new BifrostClient(authorized).Inspection;
        var retained = (await inspector.FindWorkHistoryAsync(run.Tenant, request.Job, workId, cancellationToken: ct))!;
        await Assert.That(retained.RecordedFromAdmission).IsTrue();
        await Assert.That(retained.Entries.Select(e => e.Kind)).IsEquivalentTo(["admitted", "lease-granted", "outcome"]);
        await Assert.That(retained.Entries[^1].State).IsEqualTo("review-required");
        var applied = await fixture.Writer.DecideAsync(visit.Address, workId, decision, typed, ct);
        await Assert.That(applied.Status).IsEqualTo(OutcomeStatus.Applied);
        await Assert.That((await fixture.Writer.DecideAsync(visit.Address, workId, decision, typed, ct)).Status)
            .IsEqualTo(OutcomeStatus.Duplicate);
        await Assert.That((await fixture.Writer.DecideAsync(visit.Address, workId, decision with { Reason = "Changed" }, typed, ct)).Status)
            .IsEqualTo(OutcomeStatus.Conflict);

        var committed = (await inspector.FindWorkHistoryAsync(run.Tenant, request.Job, workId, after: retained.Entries[^1].Revision,
            cancellationToken: ct))!.Entries.Single();
        await Assert.That(committed.State).IsEqualTo("succeeded");
        await Assert.That(committed.Revision).IsEqualTo(retained.Entries[^1].Revision + 1);
        await Assert.That(committed.DecisionId).IsEqualTo(decision.DecisionId.ToString("D"));
        await Assert.That(committed.ReconciledBy).IsEqualTo(decision.Actor);
        await Assert.That(committed.Evidence).IsEqualTo(decision.Reason);
        var redacted = (await producer.Inspection.FindWorkHistoryAsync(run.Tenant, request.Job, workId,
            after: retained.Entries[^1].Revision, cancellationToken: ct))!.Entries.Single();
        await Assert.That(redacted).IsEqualTo(committed with { DecisionId = null, ReconciledBy = null, Evidence = null });

        var failedVisit = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(3), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var failedRequest = ToWire(failedVisit);
        var failedReceipt = await producer.SubmitAsync(failedRequest, ct);
        var failedWork = Guid.Parse(failedReceipt.WorkId);
        var failedLease = (await fixture.ClaimAsync(run.Tenant, failedWork))!;
        var failure = new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "private unsupervised failure");
        await fixture.Writer.CompleteAsync(failedVisit.Address, failedWork, failedLease.LeaseId, failure, cancellationToken: ct);
        await fixture.Writer.CompleteAsync(failedVisit.Address, failedWork, failedLease.LeaseId, failure, cancellationToken: ct);
        var failedHistory = (await inspector.FindWorkHistoryAsync(run.Tenant, failedRequest.Job, failedWork, cancellationToken: ct))!;
        await Assert.That(failedHistory.Entries.Single(e => e.Kind == "outcome").FailureCount).IsEqualTo(1L);
        await Assert.That(failedHistory.Entries[^1].FailureCode).IsEqualTo("ExecutionFailed");

        var result = await authorizedClient.GetActionAuditAsync(new WorkDecisionTarget { Job = request.Job, WorkId = workId, DecisionId = decision.DecisionId }, ct);
        await Assert.That(result).IsEqualTo(new JobActionAuditV1(1, receipt, decision.DecisionId.ToString("N"), decision.Actor,
            decision.ExpectedRevision, applied.Receipt!.Revision, OutcomeKindV1.Succeeded, applied.Receipt.RecordedAt, decision.Reason));
        await Assert.That((await producer.FindStatusByWorkIdAsync(request.Job, workId, ct))!.State).IsEqualTo(JobStateV1.Succeeded);

        using (var response = await authorized.GetAsync(AuditPath(request.Job, workId, decision.DecisionId), ct))
        {
            response.EnsureSuccessStatusCode();
            await Assert.That(response.Headers.CacheControl?.NoStore).IsTrue();
            using var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync(ct));
            await Assert.That(json.RootElement.EnumerateObject().Select(property => property.Name).Order(StringComparer.Ordinal)
                .SequenceEqual(["actor", "committedRevision", "decisionId", "decisionReason", "expectedRevision", "outcome", "receipt",
                    "recordedAt", "schemaVersion"])).IsTrue();
        }

        await RefusedAsync(writer, request.Job, workId, decision.DecisionId);
        await RefusedAsync(foreign, request.Job, workId, decision.DecisionId);
        await RefusedAsync(authorized, request.Job with { Version = request.Job.Version + 1 }, workId, decision.DecisionId);
        await RefusedAsync(authorized, request.Job, workId, lease.LeaseId);
        await RefusedAsync(authorized, request.Job, workId, Guid.NewGuid());
        operatorAccess.DeniedDecision = decision.DecisionId;
        await RefusedAsync(authorized, request.Job, workId, decision.DecisionId);
        operatorAccess.DeniedDecision = null;
        operatorAccess.VisitReadAllowed = false;
        await RefusedAsync(authorized, request.Job, workId, decision.DecisionId);
        operatorAccess.VisitReadAllowed = true;

        var other = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(4), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var otherReceipt = await producer.SubmitAsync(ToWire(other), ct);
        var otherWorkId = Guid.ParseExact(otherReceipt.WorkId, "N");
        await RefusedAsync(authorized, request.Job, otherWorkId, decision.DecisionId);
        var cancel = new AllocationDecision(Guid.NewGuid(), 0, decision.Actor, new string('λ', 513),
            new(AllocationOutcomeKind.Cancelled, Reason: "private outcome classification"));
        await Assert.That((await fixture.Writer.DecideAsync(other.Address, otherWorkId, cancel, cancellationToken: ct)).Status)
            .IsEqualTo(OutcomeStatus.Applied);
        var cancelled = (await authorizedClient.GetActionAuditAsync(new WorkDecisionTarget { Job = request.Job, WorkId = otherWorkId, DecisionId = cancel.DecisionId }, ct))!;
        await Assert.That(cancelled.Outcome).IsEqualTo(OutcomeKindV1.Cancelled);
        await Assert.That(cancelled.DecisionReason).IsNull();
        await Assert.That(cancelled.CommittedRevision).IsEqualTo(1L);
        await RefusedAsync(authorized, request.Job, workId, cancel.DecisionId);

        await Assert.That(await fixture.PruneReceiptAsync(run.Tenant, workId)).IsTrue();
        await RefusedAsync(authorized, request.Job, workId, decision.DecisionId);

        HttpClient Authenticated(string token)
        {
            var http = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
            return http;
        }

        async Task RefusedAsync(HttpClient http, JobKeyV1 job, Guid work, Guid action)
        {
            using var response = await http.GetAsync(AuditPath(job, work, action), ct);
            await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.NotFound);
            await Assert.That(response.Headers.CacheControl?.NoStore).IsTrue();
            await Assert.That(await response.Content.ReadAsStringAsync(ct)).IsEmpty();
        }
    }

    private static string AuditPath(JobKeyV1 job, Guid work, Guid decision) =>
        $"bifrost/v1/jobs/by-work/{job.Service}/{job.Job}/{job.Version}/{work:N}/actions/{decision:N}";

    private sealed class FixtureAuditAccess : IRemoteWorkflowVisitAccess, IRemoteWorkflowActionAuditAccess
    {
        public bool VisitReadAllowed { get; set; } = true;

        public Guid? DeniedDecision { get; set; }

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, bool submit, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.ActorId == "producer" || (!submit && this.VisitReadAllowed && principal.ActorId == "different-actor"));

        public ValueTask<bool> AllowsAsync(
            RemoteJobPrincipal principal, DispatchIntent intent, Guid decisionId, CancellationToken cancellationToken) =>
            ValueTask.FromResult(this.DeniedDecision != decisionId && principal.ActorId == "different-actor" && principal.TenantId == intent.Run.Tenant);
    }
}
