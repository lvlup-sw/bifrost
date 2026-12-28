using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using Bifrost.AspNetCore;
using Bifrost.Client;
using Bifrost.Postgres;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging;
using System.Text;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Bifrost.Builders;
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
    [Test]
    [HistoricalOperatorDatabase]
    public async Task ImportedStopChecksBothIdentitiesAndFencesCompetingCompletion()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(45)));
        var ct = timeout.Token;
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable("BIFROST_TEST_HISTORICAL_WORK_CONN"))
            { Options = "-c default_transaction_read_only=on" };
        await using var archive = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
        var historical = new List<HistoricalWorkIdentity>();
        await using (var read = archive.CreateCommand("""
            SELECT work_id, request_id, job_type, schema_version, revision, payload_text FROM bifrost_durable.work
            WHERE tenant='tenant-test' AND pool='operator-import' ORDER BY request_id
            """))
        await using (var rows = await read.ExecuteReaderAsync(ct))
        {
            while (await rows.ReadAsync(ct))
            {
                historical.Add(new("tenant-test", new("bifrost_durable", "operator-import", rows.GetGuid(0)), rows.GetInt64(4),
                    rows.GetString(2), rows.GetInt32(3), rows.GetString(1), null, null,
                    Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(rows.GetString(5))))));
            }
        }

        await Assert.That(historical.Count).IsEqualTo(3);

        var service = Service.Create("import-invoices");
        var schema = new Schema<int>(Schema);
        service.Job("invoice", 1, schema, schema).In(service.Pool("logical")).Handler("durable.execute");
        var compiled = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var job = compiled.Worker.Jobs.Single();
        var key = new JobKeyV1(compiled.Worker.Header.ServiceKey, job.Key.Name, job.Key.Version);
        var runner = new SupervisorRunner { LoseResponse = false };
        var approvals = new ImportedStopPolicy();
        var visits = new FixtureAuditAccess();
        var bindings = new List<ImportedWorkHandoff>();
        await using var fixture = await Fixture.StartAsync(service: compiled, allocationLimits: new() { Pool = 4, PerTenant = 4 }, remoteAccess: visits,
            supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), configureProducer: services =>
            {
                services.AddSingleton<IJobStartPolicy>(new ProducerPolicy());
                services.AddSingleton(RemoteJobInput.Create(key, job.InputSchema, FixtureFairnessJson.Default.Int32));
                services.AddDurableJobStarts(compiled.JobsFor(ServiceRole.Worker));
                services.AddBifrostRetainedBifrostJournal<ImportedStopPolicy>(archive, "bifrost_durable");
                services.AddBifrostDurableWorkStop<FixtureStopAccess>();
                services.AddSingleton<IImportedWorkStopAccess>(approvals);
                services.AddDurableImportedWorkStop<ImportedStopPolicy>(_ => bindings);
            });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        await using var scope = fixture.OpenEffectScope();
        var store = scope.ServiceProvider.GetRequiredService<IStandaloneJobStore>();
        var actor = new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "different-actor" };
        SupervisedClaim? active = null;
        Guid? activeLaunch = null;
        foreach (var original in historical)
        {
            var admission = (JobStartResult.Accepted)await store.StartAsync(new() { TenantId = "tenant-test", ActorId = "importer" },
                new(1, key, "import-" + original.Work.WorkId.ToString("N"), job.InputSchema, Json(2)), ct);
            var id = Guid.Parse(admission.Receipt.InvocationId);
            var work = Guid.Parse(admission.Receipt.WorkId);
            var issued = (await fixture.ReadVisitAsync(id)) ?? throw new InvalidOperationException("Expected non-null value.");
            var intent = issued.Visit.Intent;
            Guid? effect = null;
            if (original == historical[1])
            {
                active = (await supervisor.ClaimAsync(intent.Address, work, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
                activeLaunch = (await supervisor.AdvanceAsync(active, ct)).LaunchId;
                effect = runner.EffectIdFor(TestValue.Required(activeLaunch));
            }

            bindings.Add(new(original, key, intent.Address, work, intent.Run.GraphDigest, intent.Run.ActivationId ?? throw new InvalidOperationException("Expected non-null value."),
                intent.Executable ?? throw new InvalidOperationException("Expected non-null value."), intent.InputSchema, intent.ResultSchema, intent.AdmissionDeadline, issued.Route.Pool,
                original == historical[2] ? Guid.NewGuid() : effect));
        }

        await using var originalApi = await StartHandoffApiAsync(scope.ServiceProvider.GetRequiredService<IImportedWorkStop>());
        using var originalHttp = new HttpClient { BaseAddress = new Uri(originalApi.Urls.Single()) };
        var http = originalHttp;
        var client = new BifrostClient(http);
        await using var disabled = await StartHandoffApiAsync(null);
        using var disabledHttp = new HttpClient { BaseAddress = new Uri(disabled.Urls.Single()) };
        disabledHttp.DefaultRequestHeaders.Authorization = new("Bearer", "other-actor-fixture");
        var missingPort = await new BifrostClient(disabledHttp).Operations.StopImportedWorkAsync(
            "tenant-test",
            new ImportedWorkStop { Work = historical[0].Work, SourceRevision = 1, NativeRevision = 0, Decision = Guid.NewGuid(), Reason = "Disabled." },
            ct);
        await Assert.That(missingPort.Status).IsEqualTo(RemoteJobWorkStopStatus.NotFound);
        var decision = Guid.NewGuid();
        const string reason = "Stop transferred invoice.";
        Task<RemoteJobWorkStop> Stop(int index, RemoteJobPrincipal who, long sourceRevision = 1, long nativeRevision = 0)
        {
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer",
                who.TenantId == actor.TenantId ? "other-actor-fixture" : "other-tenant-fixture");
            return client.Operations.StopImportedWorkAsync(
                historical[index].Tenant,
                new ImportedWorkStop { Work = historical[index].Work, SourceRevision = sourceRevision, NativeRevision = nativeRevision, Decision = decision, Reason = reason },
                ct);
        }

        await Assert.That((await Stop(0, actor with { TenantId = "other" })).Status).IsEqualTo(RemoteJobWorkStopStatus.NotFound);
        approvals.Granted = false;
        await Assert.That((await Stop(0, actor)).Status).IsEqualTo(RemoteJobWorkStopStatus.NotFound);
        approvals.Granted = true;
        visits.VisitReadAllowed = false;
        await Assert.That((await Stop(0, actor)).Status).IsEqualTo(RemoteJobWorkStopStatus.NotFound);
        visits.VisitReadAllowed = true;
        await Assert.That((await Stop(0, actor, sourceRevision: 2)).Status).IsEqualTo(RemoteJobWorkStopStatus.Conflict);
        await Assert.That((await Stop(0, actor, nativeRevision: 1)).Status).IsEqualTo(RemoteJobWorkStopStatus.Conflict);
        await Assert.That((await Stop(2, actor)).Status).IsEqualTo(RemoteJobWorkStopStatus.Conflict);
        var stopped = await Stop(0, actor);
        await Assert.That(stopped.Status).IsEqualTo(RemoteJobWorkStopStatus.Recorded);
        await originalApi.StopAsync(ct);
        await using var restartedScope = fixture.OpenEffectScope();
        await using var restartedApi = await StartHandoffApiAsync(restartedScope.ServiceProvider.GetRequiredService<IImportedWorkStop>());
        using var restartedHttp = new HttpClient { BaseAddress = new Uri(restartedApi.Urls.Single()) };
        http = restartedHttp;
        client = new BifrostClient(http);
        await Assert.That((await Stop(0, actor)).Audit).IsEqualTo(stopped.Audit);
        runner.Succeed(TestValue.Required(activeLaunch), 27);
        var completion = supervisor.AdvanceAsync(TestValue.Required(active), ct);
        var competing = await Stop(1, actor);
        await completion;
        await Assert.That(competing.Status is RemoteJobWorkStopStatus.Recorded or RemoteJobWorkStopStatus.Conflict).IsTrue();
        var terminal = (await fixture.FindOutcomeAsync("tenant-test", bindings[1].WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(terminal.Outcome.Kind).IsEqualTo(competing.Status == RemoteJobWorkStopStatus.Recorded
            ? AllocationOutcomeKind.ReviewRequired : AllocationOutcomeKind.Succeeded);
        await Assert.That(await fixture.FindOutcomeAsync("tenant-test", bindings[1].WorkId, 2)).IsNull();
        await using var preserved = archive.CreateCommand("SELECT count(*) FROM bifrost_durable.work WHERE pool='operator-import' AND revision=1 AND state=0");
        await Assert.That(await preserved.ExecuteScalarAsync(ct)).IsEqualTo(3L);
    }

    private static async Task<WebApplication> StartHandoffApiAsync(IImportedWorkStop? stop)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("fixture").AddScheme<AuthenticationSchemeOptions, ProducerAuthentication>("fixture", _ => { });
        builder.Services.AddBifrostJobHttp();
        if (stop is not null) builder.Services.AddSingleton(stop);
        var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostImportedWorkStop();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        return app;
    }

    private sealed class ImportedStopPolicy : IRetainedBifrostJournalAccess, IImportedWorkStopAccess
    {
        public bool Granted { get; set; } = true;

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, RetainedBifrostWork work, bool actionAudit, CancellationToken ct) =>
            ValueTask.FromResult(principal == new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "different-actor" });

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, ImportedWorkHandoff handoff, Guid decision, string reason, CancellationToken ct) =>
            ValueTask.FromResult(this.Granted && principal == new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "different-actor" });
    }

    internal sealed class HistoricalOperatorDatabaseAttribute() : SkipAttribute("Requires a frozen database populated by the historical 0.7.3 writer.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("BIFROST_TEST_HISTORICAL_WORK_CONN")));
    }
}
