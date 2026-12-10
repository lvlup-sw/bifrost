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
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task RerunLineageRequiresCurrentVisibilityOfTheChildParentAndRoot()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(55)));
        var ct = timeout.Token;
        var rights = new FixtureLineageAccess();
        var auditRights = new FixtureAuditAccess();
        var rerunRights = new FixtureHttpRerunAccess();
        var runner = new SupervisorRunner { LoseResponse = false };
        var compiled = Compile(terminalFirst: true);
        await using var fixture = await Fixture.StartAsync(service: compiled, supervisedRunner: runner,
            supervisedLimits: NewSupervisorLimits(), effects: true, effectPlan: new FixtureRerunEffectPlan(),
            rerunAccess: rerunRights, remoteAccess: rights,
            allocationLimits: new AllocationLimits { Pool = 4, PerTenant = 4, ReceiptRetention = TimeSpan.FromMicroseconds(1) });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        await using var actions = fixture.OpenEffectScope();
        var reruns = actions.ServiceProvider.GetRequiredService<DurableWorkReruns>();
        var original = await StartSupervisedAsync(fixture);
        var child = await RerunAsync(original);
        var childClaim = (await supervisor.ClaimAsync(child.Child, child.Allocation.WorkId, ct))!;
        await MarkForRerunAsync(childClaim);

        var originalVisit = (await fixture.ReadVisitAsync(original.Address.InvocationId))!;
        var job = ToWire(originalVisit.Visit.Intent).Job;
        var aliases = new FixtureLegacyStatusAliases(job, originalVisit.Route.Pool);

        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("producer-fixture")
            .AddScheme<AuthenticationSchemeOptions, ProducerAuthentication>("producer-fixture", _ => { });
        builder.Services.AddSingleton(fixture.Remote.GetType(), fixture.Remote);
        builder.Services.AddSingleton(actions.ServiceProvider.GetRequiredService<IRemoteJobEffectFreeRerun>());
        builder.Services.AddSingleton(actions.ServiceProvider.GetRequiredService<IRemoteJobExternalRerun>());
        builder.Services.AddSingleton<IRemoteWorkflowRerunLineageAccess>(rights);
        builder.Services.AddBifrostDurableRerunLineage<FixtureLineageAccess>();
        builder.Services.AddSingleton<ILegacyWorkStatusAliasResolver>(aliases);
        builder.Services.AddBifrostDurableLegacyWorkStatus();
        builder.Services.AddSingleton<IRemoteWorkflowActionAuditAccess>(auditRights);
        builder.Services.AddBifrostDurableLegacyWorkRerunAudit<FixtureAuditAccess>();
        builder.Services.AddBifrostDurableLegacyWorkStopAudit<FixtureAuditAccess>();
        builder.Services.AddSingleton(actions.ServiceProvider.GetRequiredService<WorkflowTransactions>());
        builder.Services.AddBifrostDurableWorkStop<FixtureStopAccess>();
        builder.Services.AddBifrostJobHttp().UseBifrostRemoteJobAdmission()
            .AddBifrostHttpJob(compiled.Dispatcher, compiled.Dispatcher.Jobs.Single().Key,
                FixtureFairnessJson.Default.Int32, (_, _) => true);
        await using var app = builder.Build();
        app.MapBifrostJobHttp();
        app.MapBifrostWorkRerunLineage();
        app.MapBifrostEffectFreeReruns();
        app.MapBifrostExternalReruns();
        app.MapBifrostLegacyWorkStatus();
        app.MapBifrostLegacyWorkAudit();
        await app.StartAsync(ct);

        using var operatorHttp = Authenticated("other-actor-fixture");
        using var producerHttp = Authenticated("producer-fixture");
        using var foreignHttp = Authenticated("other-tenant-fixture");
        var lineageClient = new BifrostWorkRerunLineageClient(operatorHttp);
        var decision = Guid.NewGuid();
        var reviewed = new JobEffectFreeRerunRequestV1(1, "Retry exact reviewed effect-free work.");
        var rerunClient = new BifrostEffectFreeRerunClient(operatorHttp);
        await Assert.That((await new BifrostEffectFreeRerunClient(producerHttp)
            .IssueAsync(new EffectFreeRerunTarget { Job = job, WorkId = childClaim.WorkId, DecisionId = decision }, reviewed, ct)).Status).IsEqualTo(RemoteJobEffectFreeRerunStatus.NotFound);
        await Assert.That((await new BifrostEffectFreeRerunClient(foreignHttp)
            .IssueAsync(new EffectFreeRerunTarget { Job = job, WorkId = childClaim.WorkId, DecisionId = decision }, reviewed, ct)).Status).IsEqualTo(RemoteJobEffectFreeRerunStatus.NotFound);
        rights.DeniedInvocation = childClaim.Address.InvocationId;
        await Assert.That((await rerunClient.IssueAsync(new EffectFreeRerunTarget { Job = job, WorkId = childClaim.WorkId, DecisionId = decision }, reviewed, ct)).Status)
            .IsEqualTo(RemoteJobEffectFreeRerunStatus.NotFound);
        rights.DeniedInvocation = null;
        await Assert.That((await rerunClient.IssueAsync(new EffectFreeRerunTarget { Job = job, WorkId = childClaim.WorkId, DecisionId = decision }, reviewed with { ExpectedRevision = 2 }, ct)).Status)
            .IsEqualTo(RemoteJobEffectFreeRerunStatus.Conflict);

        string rerunPath = $"bifrost/v1/jobs/by-work/{job.Service}/{job.Job}/{job.Version}/{childClaim.WorkId:N}/effect-free-reruns/{decision:N}";
        var deniedTransfer = await new BifrostClient(producerHttp).IssueExternalRerunAsync(
            new EffectReviewTarget { Job = job, WorkId = childClaim.WorkId, CaseId = Guid.NewGuid(), DecisionId = decision },
            1,
            new(1, "Scoped external transfer"),
            ct);
        await Assert.That(deniedTransfer.Status).IsEqualTo(RemoteJobEffectFreeRerunStatus.NotFound);

        foreach (string invalid in new[]
        {
            """{"expectedRevision":9007199254740991,"reason":"Replay"}""",
            """{"expectedRevision":1,"reason":"Replay","actor":"untrusted"}""",
            """{"expectedRevision":1,"reason":"Replay","reason":"duplicate"}""",
        })
        {
            using var body = new StringContent(invalid, System.Text.Encoding.UTF8, "application/json");
            using var response = await operatorHttp.PostAsync(rerunPath, body, ct);
            await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        }

        await RefuseRerunAuditAsync(operatorHttp, "invoice-v2", childClaim.WorkId, decision);
        var issued = await rerunClient.IssueAsync(new EffectFreeRerunTarget { Job = job, WorkId = childClaim.WorkId, DecisionId = decision }, reviewed, ct);
        await Assert.That(issued.Status).IsEqualTo(RemoteJobEffectFreeRerunStatus.Recorded);
        await Assert.That(await rerunClient.IssueAsync(new EffectFreeRerunTarget { Job = job, WorkId = childClaim.WorkId, DecisionId = decision }, reviewed, ct)).IsEqualTo(issued);
        await Assert.That((await rerunClient.IssueAsync(new EffectFreeRerunTarget { Job = job, WorkId = childClaim.WorkId, DecisionId = decision }, reviewed with { Reason = "Changed reason" }, ct)).Status)
            .IsEqualTo(RemoteJobEffectFreeRerunStatus.Conflict);
        var replacement = (await fixture.ReadVisitAsync(childClaim.Address.InvocationId))!.IssuedRerun!.Receipt;
        var workId = replacement.Allocation.WorkId;
        await Assert.That(issued.Receipt).IsEqualTo(new JobEffectFreeRerunReceiptV1(1, job, childClaim.WorkId, workId, decision, 2));

        using (var response = await operatorHttp.GetAsync($"pools/invoice-v2/work/{childClaim.WorkId:D}/actions/{decision:D}", ct))
        {
            response.EnsureSuccessStatusCode();
            await Assert.That(response.Headers.CacheControl?.NoStore).IsTrue();
            var audited = WireJson.Deserialize<LegacyWorkRerunAudit>(await response.Content.ReadAsByteArrayAsync(ct));
            await Assert.That(audited).IsEqualTo(new LegacyWorkRerunAudit("different-actor",
                new(decision.ToString("D"), "Rerun", reviewed.Reason, reviewed.ExpectedRevision), new("Applied", 2, "Failed", workId.ToString("D"))));
        }

        await RefuseRerunAuditAsync(producerHttp, "invoice-v2", childClaim.WorkId, decision);
        await RefuseRerunAuditAsync(foreignHttp, "invoice-v2", childClaim.WorkId, decision);
        await RefuseRerunAuditAsync(operatorHttp, "incorrect-pool", childClaim.WorkId, decision);
        await RefuseRerunAuditAsync(operatorHttp, "unbound", childClaim.WorkId, decision);
        await RefuseRerunAuditAsync(operatorHttp, "invoice-v2", original.WorkId, decision);
        auditRights.DeniedDecision = decision;
        await RefuseRerunAuditAsync(operatorHttp, "invoice-v2", childClaim.WorkId, decision);
        auditRights.DeniedDecision = null;
        rights.LineageAllowed = false;
        await RefuseRerunAuditAsync(operatorHttp, "invoice-v2", childClaim.WorkId, decision);
        rights.LineageAllowed = true;
        rights.DeniedInvocation = replacement.Child.InvocationId;
        await RefuseRerunAuditAsync(operatorHttp, "invoice-v2", childClaim.WorkId, decision);
        rights.DeniedInvocation = null;
        using (var body = new StringContent("""{"expectedRevision":1,"reason":"Retry exact reviewed effect-free work."}""",
            System.Text.Encoding.UTF8, "application/json"))
        using (var response = await operatorHttp.PostAsync(rerunPath, body, ct))
        {
            response.EnsureSuccessStatusCode();
            var payload = WireJson.Deserialize<JobEffectFreeRerunReceiptWireV1>(await response.Content.ReadAsByteArrayAsync(ct));
            await Assert.That(payload.ParentWorkId).IsEqualTo(childClaim.WorkId.ToString("D"));
            await Assert.That(payload.ChildWorkId).IsEqualTo(workId.ToString("D"));
            await Assert.That(payload.DecisionId).IsEqualTo(decision.ToString("D"));
        }

        var legacy = await ReadLegacyAsync(operatorHttp, workId);
        await Assert.That(legacy.WorkId).IsEqualTo(workId.ToString("D"));
        await Assert.That(legacy.State).IsEqualTo(LegacyWorkState.Pending);
        await Assert.That(legacy.Attempts).IsEqualTo(0);
        await Assert.That(legacy.Revision).IsEqualTo(0);
        await Assert.That(legacy.ParentWorkId).IsEqualTo(child.Allocation.WorkId.ToString("D"));
        await Assert.That(legacy.RootWorkId).IsEqualTo(original.WorkId.ToString("D"));
        var reviewedParent = await ReadLegacyAsync(operatorHttp, child.Allocation.WorkId);
        await Assert.That(reviewedParent.State).IsEqualTo(LegacyWorkState.Failed);
        await Assert.That(reviewedParent.Attempts).IsEqualTo(1);
        await Assert.That(reviewedParent.Revision).IsEqualTo(2);
        await Assert.That(reviewedParent.CancellationRequested).IsFalse();

        await RefuseLegacyAsync(foreignHttp, "invoice-v2", workId);
        await RefuseLegacyAsync(operatorHttp, "incorrect-pool", workId);
        await RefuseLegacyAsync(operatorHttp, "incorrect-job", workId);
        await RefuseLegacyAsync(operatorHttp, "unbound", workId);
        await RefuseLegacyAsync(operatorHttp, "invoice-v2", Guid.NewGuid());
        aliases.Allowed = false;
        await RefuseLegacyAsync(operatorHttp, "invoice-v2", workId);
        aliases.Allowed = true;
        rights.DeniedInvocation = replacement.Child.InvocationId;
        await RefuseLegacyAsync(operatorHttp, "invoice-v2", workId);
        rights.DeniedInvocation = null;
        await Assert.That((await ReadLegacyAsync(producerHttp, workId)).RootWorkId).IsNull();

        rerunRights.RemoteAllowed = false;
        await Assert.That((await rerunClient.IssueAsync(new EffectFreeRerunTarget { Job = job, WorkId = childClaim.WorkId, DecisionId = decision }, reviewed, ct)).Status)
            .IsEqualTo(RemoteJobEffectFreeRerunStatus.NotFound);

        await Assert.That(await lineageClient.FindRerunLineageAsync(job, child.Allocation.WorkId, ct))
            .IsEqualTo(new JobRerunLineageV1(1, job, child.Allocation.WorkId, original.WorkId, original.WorkId));
        await Assert.That(await lineageClient.FindRerunLineageAsync(job, workId, ct))
            .IsEqualTo(new JobRerunLineageV1(1, job, workId, child.Allocation.WorkId, original.WorkId));

        using (var response = await operatorHttp.GetAsync(Path(job, workId), ct))
        {
            response.EnsureSuccessStatusCode();
            await Assert.That(response.Headers.CacheControl?.NoStore).IsTrue();
            var bytes = await response.Content.ReadAsByteArrayAsync(ct);
            var payload = WireJson.Deserialize<JobRerunLineageWireV1>(bytes);
            await Assert.That(payload.WorkId).IsEqualTo(workId.ToString("D"));
            await Assert.That(payload.ParentWorkId).IsEqualTo(child.Allocation.WorkId.ToString("D"));
            await Assert.That(payload.RootWorkId).IsEqualTo(original.WorkId.ToString("D"));
            using var json = JsonDocument.Parse(bytes);
            await Assert.That(json.RootElement.EnumerateObject().Select(property => property.Name).Order(StringComparer.Ordinal)
                .SequenceEqual(["job", "parentWorkId", "rootWorkId", "schemaVersion", "workId"])).IsTrue();
        }

        await RefusedAsync(producerHttp, job, workId);
        await RefusedAsync(foreignHttp, job, workId);
        await RefusedAsync(operatorHttp, job with { Version = job.Version + 1 }, workId);
        await RefusedAsync(operatorHttp, job, original.WorkId);
        await RefusedAsync(operatorHttp, job, Guid.NewGuid());

        rights.LineageAllowed = false;
        await RefusedAsync(operatorHttp, job, workId);
        rights.LineageAllowed = true;

        foreach (Guid forbidden in new[] { replacement.Child.InvocationId, child.Child.InvocationId, original.Address.InvocationId })
        {
            rights.DeniedInvocation = forbidden;
            await RefusedAsync(operatorHttp, job, workId);
        }

        rights.DeniedInvocation = null;
        var legacyReadOpened = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var continueLegacyRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        rights.BeforeVisitAccess = async (intent, token) =>
        {
            if (intent.Address == replacement.Child)
            {
                legacyReadOpened.TrySetResult();
                await continueLegacyRead.Task.WaitAsync(token);
            }
        };
        var stopDecision = Guid.NewGuid();
        var inFlight = ReadLegacyAsync(operatorHttp, workId);
        try
        {
            await legacyReadOpened.Task.WaitAsync(ct);
            rights.BeforeVisitAccess = null;
            await using var stopScope = app.Services.CreateAsyncScope();
            var stop = stopScope.ServiceProvider.GetRequiredService<IRemoteJobWorkStop>();
            var stopped = await stop.RequestStopAsync(new() { TenantId = original.Address.Tenant, ActorId = "different-actor" }, job, workId,
                stopDecision, "Stop while a historical status read is in progress.", ct);
            await Assert.That(stopped.Status).IsEqualTo(RemoteJobWorkStopStatus.Recorded);
        }
        finally
        {
            rights.BeforeVisitAccess = null;
            continueLegacyRead.TrySetResult();
        }

        var beforeStop = await inFlight;
        await Assert.That(beforeStop.State).IsEqualTo(LegacyWorkState.Pending);
        await Assert.That(beforeStop.Revision).IsEqualTo(0);
        await Assert.That(beforeStop.CancellationRequested).IsFalse();
        var afterStop = await ReadLegacyAsync(operatorHttp, workId);
        await Assert.That(afterStop.State).IsEqualTo(LegacyWorkState.Cancelled);
        await Assert.That(afterStop.Revision).IsEqualTo(1);
        await Assert.That(afterStop.CancellationRequested).IsTrue();

        using (var response = await operatorHttp.GetAsync($"pools/invoice-v2/work/{workId:D}/actions/{stopDecision:D}", ct))
        {
            response.EnsureSuccessStatusCode();
            var audited = WireJson.Deserialize<LegacyWorkStopAudit>(await response.Content.ReadAsByteArrayAsync(ct));
            await Assert.That(audited.Action.ActionId).IsEqualTo(stopDecision.ToString("D"));
        }

        await Assert.That(await fixture.PruneReceiptAsync(original.Address.Tenant, original.WorkId)).IsTrue();
        await RefusedAsync(operatorHttp, job, workId);
        await RefuseLegacyAsync(operatorHttp, "invoice-v2", original.WorkId);
        await RefuseRerunAuditAsync(operatorHttp, "invoice-v2", childClaim.WorkId, decision);
        await Assert.That((await ReadLegacyAsync(operatorHttp, workId)).RootWorkId).IsNull();

        async Task RefuseRerunAuditAsync(HttpClient http, string alias, Guid work, Guid action)
        {
            using var response = await http.GetAsync($"pools/{alias}/work/{work:D}/actions/{action:D}", ct);
            await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.NotFound);
            await Assert.That(response.Headers.CacheControl?.NoStore).IsTrue();
            await Assert.That(await response.Content.ReadAsStringAsync(ct)).IsEmpty();
        }

        async Task<LegacyWorkStatusV2> ReadLegacyAsync(HttpClient http, Guid work)
        {
            using var response = await http.GetAsync($"pools/invoice-v2/work/{work:D}/status/v2", ct);
            response.EnsureSuccessStatusCode();
            await Assert.That(response.Headers.CacheControl?.NoStore).IsTrue();
            return WireJson.Deserialize<LegacyWorkStatusV2>(await response.Content.ReadAsByteArrayAsync(ct));
        }

        async Task RefuseLegacyAsync(HttpClient http, string alias, Guid work)
        {
            using var response = await http.GetAsync($"pools/{alias}/work/{work:D}/status/v2", ct);
            await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.NotFound);
            await Assert.That(response.Headers.CacheControl?.NoStore).IsTrue();
            await Assert.That(await response.Content.ReadAsStringAsync(ct)).IsEmpty();
        }

        async Task<WorkflowWorkRerunReceipt> RerunAsync(SupervisedClaim claim)
        {
            await MarkForRerunAsync(claim);
            var result = await reruns.IssueAsync(new() { TenantId = claim.Address.Tenant, ActorId = "operator" },
                new(claim.Address, claim.WorkId, Guid.NewGuid(), 1, "Retry verified effect-free work."), ct);
            await Assert.That(result.Status).IsEqualTo(WorkflowWorkRerunStatus.Issued);
            return result.Receipt!;
        }

        async Task MarkForRerunAsync(SupervisedClaim claim)
        {
            var launch = await supervisor.AdvanceAsync(claim, ct);
            runner.Succeed(launch.LaunchId!.Value, 13);
            await Assert.That((await supervisor.AdvanceAsync(claim, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
            await fixture.Coordinator.ResumeAsync(new(claim.Address, claim.WorkId, 1), cancellationToken: ct);
        }

        HttpClient Authenticated(string token)
        {
            var http = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
            return http;
        }

        async Task RefusedAsync(HttpClient http, JobKeyV1 key, Guid work)
        {
            using var response = await http.GetAsync(Path(key, work), ct);
            await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.NotFound);
            await Assert.That(response.Headers.CacheControl?.NoStore).IsTrue();
            await Assert.That(await response.Content.ReadAsStringAsync(ct)).IsEmpty();
        }

        static string Path(JobKeyV1 key, Guid work) =>
            $"bifrost/v1/jobs/by-work/{key.Service}/{key.Job}/{key.Version}/{work:N}/rerun-lineage";
    }

    private sealed class FixtureLegacyStatusAliases(JobKeyV1 job, string pool) : ILegacyWorkStatusAliasResolver
    {
        public bool Allowed { get; set; } = true;

        public ValueTask<LegacyWorkStatusTarget?> ResolveAsync(JobHttpPrincipal principal, string alias, CancellationToken cancellationToken) =>
            ValueTask.FromResult<LegacyWorkStatusTarget?>(this.Allowed ? alias switch
            {
                "invoice-v2" => new(job, pool),
                "incorrect-pool" => new(job, "unrelated-pool"),
                "incorrect-job" => new(job with { Version = job.Version + 1 }, pool),
                _ => null,
            } : null);
    }

    private sealed class FixtureHttpRerunAccess : IWorkflowWorkRerunAccess
    {
        internal bool RemoteAllowed { get; set; } = true;

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, WorkflowWorkRerun rerun,
            CancellationToken cancellationToken) => ValueTask.FromResult(principal.TenantId == intent.Run.Tenant &&
                (principal.ActorId == "operator" || (principal.ActorId == "different-actor" && this.RemoteAllowed)));
    }

    private sealed class FixtureLineageAccess : IRemoteWorkflowVisitAccess, IRemoteWorkflowRerunLineageAccess
    {
        public Guid? DeniedInvocation { get; set; }

        public bool LineageAllowed { get; set; } = true;

        public Func<DispatchIntent, CancellationToken, Task>? BeforeVisitAccess { get; set; }

        public async ValueTask<bool> AllowsAsync(
            RemoteJobPrincipal principal, DispatchIntent intent, bool submit, CancellationToken cancellationToken)
        {
            if (this.BeforeVisitAccess is { } checkpoint)
            {
                await checkpoint(intent, cancellationToken);
            }

            return !submit && principal.TenantId == intent.Run.Tenant && intent.InvocationId != this.DeniedInvocation;
        }

        public ValueTask<bool> AllowsAsync(
            RemoteJobPrincipal principal, DispatchIntent replacement, CancellationToken cancellationToken) =>
            ValueTask.FromResult(this.LineageAllowed && principal.ActorId == "different-actor" && principal.TenantId == replacement.Run.Tenant);
    }
}
