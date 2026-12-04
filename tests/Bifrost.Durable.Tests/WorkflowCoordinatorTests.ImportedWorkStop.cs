using System.Security.Cryptography;
using System.Text;
using Bifrost.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Strategos.Builders;
using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Execution;
using Strategos.Execution.Continuation;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [HistoricalOperatorDatabase]
    public async Task ImportedStopChecksBothIdentitiesAndFencesCompetingCompletion()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = timeout.Token;
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable("BIFROST_TEST_HISTORICAL_WORK_CONN"))
            { Options = "-c default_transaction_read_only=on" };
        await using var archive = NpgsqlDataSource.Create(settings.ConnectionString);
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
        var compiled = ServiceCompiler.Compile(service.Build()).Service!;
        var job = compiled.Worker.Jobs.Single();
        var key = new JobKeyV1(compiled.Worker.Header.ServiceKey, job.Key.Name, job.Key.Version);
        var runner = new SupervisorRunner { LoseResponse = false };
        var approvals = new ImportedStopPolicy();
        var visits = new FixtureAuditAccess();
        var bindings = new List<ImportedWorkHandoff>();
        await using var fixture = await Fixture.StartAsync(service: compiled, allocationLimits: new(4, 4), remoteAccess: visits,
            supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), configureProducer: services =>
            {
                services.AddSingleton<IJobStartPolicy>(new ProducerPolicy());
                services.AddSingleton(RemoteJobInput.Create(key, job.InputSchema, FixtureFairnessJson.Default.Int32));
                services.AddDurableJobStarts(compiled.JobsFor(ServiceRole.Worker));
                services.AddStrategosRetainedBifrostJournal<ImportedStopPolicy>(archive, "bifrost_durable");
                services.AddStrategosDurableWorkStop<FixtureStopAccess>();
                services.AddSingleton<IImportedWorkStopAccess>(approvals);
                services.AddDurableImportedWorkStop<ImportedStopPolicy>(_ => bindings);
            });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        await using var scope = fixture.OpenEffectScope();
        var store = scope.ServiceProvider.GetRequiredService<IStandaloneJobStore>();
        var actor = new RemoteJobPrincipal("tenant-test", "different-actor");
        SupervisedClaim? active = null;
        Guid? activeLaunch = null;
        foreach (var original in historical)
        {
            var admission = (JobStartResult.Accepted)await store.StartAsync(new("tenant-test", "importer"),
                new(1, key, "import-" + original.Work.WorkId.ToString("N"), job.InputSchema, Json(2)), ct);
            var id = Guid.Parse(admission.Receipt.InvocationId);
            var work = Guid.Parse(admission.Receipt.WorkId);
            var issued = (await fixture.ReadVisitAsync(id))!;
            var intent = issued.Visit.Intent;
            Guid? effect = null;
            if (original == historical[1])
            {
                active = (await supervisor.ClaimAsync(intent.Address, work, ct))!;
                activeLaunch = (await supervisor.AdvanceAsync(active, ct)).LaunchId;
                effect = runner.EffectIdFor(activeLaunch!.Value);
            }

            bindings.Add(new(original, key, intent.Address, work, intent.Run.GraphDigest, intent.Run.ActivationId!,
                intent.Executable!, intent.InputSchema, intent.ResultSchema, intent.AdmissionDeadline, issued.Route.Pool,
                original == historical[2] ? Guid.NewGuid() : effect));
        }

        var stops = scope.ServiceProvider.GetRequiredService<DurableImportedWorkStop>();
        var decision = Guid.NewGuid();
        const string reason = "Stop transferred invoice.";
        ValueTask<RemoteJobWorkStop> Stop(int index, RemoteJobPrincipal who, long sourceRevision = 1, long nativeRevision = 0) =>
            stops.RequestStopAsync(who, historical[index].Work, sourceRevision, nativeRevision, decision, reason, ct);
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
        await Assert.That((await Stop(0, actor)).Audit).IsEqualTo(stopped.Audit);
        runner.Succeed(activeLaunch!.Value, 27);
        var completion = supervisor.AdvanceAsync(active!, ct);
        var competing = await Stop(1, actor);
        await completion;
        await Assert.That(competing.Status is RemoteJobWorkStopStatus.Recorded or RemoteJobWorkStopStatus.Conflict).IsTrue();
        var terminal = (await fixture.FindOutcomeAsync("tenant-test", bindings[1].WorkId, 1))!;
        await Assert.That(terminal.Outcome.Kind).IsEqualTo(competing.Status == RemoteJobWorkStopStatus.Recorded
            ? AllocationOutcomeKind.ReviewRequired : AllocationOutcomeKind.Succeeded);
        await Assert.That(await fixture.FindOutcomeAsync("tenant-test", bindings[1].WorkId, 2)).IsNull();
        await using var preserved = archive.CreateCommand("SELECT count(*) FROM bifrost_durable.work WHERE pool='operator-import' AND revision=1 AND state=0");
        await Assert.That(await preserved.ExecuteScalarAsync(ct)).IsEqualTo(3L);
    }

    private sealed class ImportedStopPolicy : IRetainedBifrostJournalAccess, IImportedWorkStopAccess
    {
        public bool Granted { get; set; } = true;

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, RetainedBifrostWork work, bool actionAudit, CancellationToken ct) =>
            ValueTask.FromResult(principal == new RemoteJobPrincipal("tenant-test", "different-actor"));

        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, ImportedWorkHandoff handoff, Guid decision, string reason, CancellationToken ct) =>
            ValueTask.FromResult(this.Granted && principal == new RemoteJobPrincipal("tenant-test", "different-actor"));
    }

    internal sealed class HistoricalOperatorDatabaseAttribute() : SkipAttribute("Requires a frozen database populated by the historical 0.7.3 writer.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("BIFROST_TEST_HISTORICAL_WORK_CONN")));
    }
}
