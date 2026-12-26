using System.Net;

using Bifrost.AspNetCore;
using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Testing;

using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Transport.Tests;

public sealed partial class TransportTests
{
    /// <summary>Uses the installed operator protocol against process-local dispatch and its bounded journal.</summary>
    [Test]
    public async Task LocalOperatorRoutesRetainIdentityAndApplyLiveGrantsToReadsAndActions()
    {
        var definition = Service.Create("local-proof");
        var schema = new Schema<ExportInput>("local.export");
        var job = definition.Job("export", 1, schema, schema).In(definition.Pool("shared")).Handler("local.copy");
        var compiled = ServiceCompiler.Compile(definition.Build()).Service!;
        var typed = TypedJob<ExportInput, ExportInput>.From(job);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(typed, "local.copy", (_, value, _) => value.Count < 0 ? throw new InvalidOperationException("external outcome unknown") : ValueTask.FromResult(value)).Build();
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("fixture").AddScheme<AuthenticationSchemeOptions, FixtureAuthentication>("fixture", _ => { });
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        builder.Services.AddBifrostLocalExecution(compiled, worker, new Dictionary<string, LocalPoolLimits>
        {
            ["shared"] = new() { Pending = 20, PendingPerTenant = 10, Concurrency = 1, TerminalHistoryCapacity = 8 },
        });
        var access = new LocalAccess();
        builder.Services.AddSingleton<ILocalWorkManagementAccess>(access);
        builder.Services.AddBifrostJobHttp().AddBifrostHttpJob(compiled.Dispatcher, job.Key, TransportTestJsonContext.Default.ExportInput, (_, _) => true)
            .AddBifrostLocalWorkManagement<LocalAccess>().UseBifrostPoolWorkSearch().UseBifrostScopedWorkSearch();
        await using var app = builder.Build();
        app.MapBifrostJobHttp();
        app.MapBifrostWorkStop();
        app.MapBifrostWorkActionAudit();
        app.MapBifrostEffectFreeReruns();
        app.MapBifrostWorkRerunLineage();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        var local = app.Services.GetRequiredService<LocalDispatcher>();
        local.SetPoolConcurrencyTarget("shared", 0);
        var start = DateTimeOffset.UtcNow.AddSeconds(-1);
        var first = CreateWork("tenant-a", "first");
        var last = CreateWork("tenant-a", "last");
        var foreign = CreateWork("tenant-b", "foreign");
        using var http = Http(app, "tenant-a");
        using var viewer = Http(app, "lookup-only");
        var jobKey = new JobKeyV1("local-proof", "export", 1);
        var client = new BifrostClient(http);
        var deniedStop = await new BifrostClient(viewer).Operations.Stops.RequestStopAsync(new WorkDecisionTarget { Job = jobKey, WorkId = first.WorkId, DecisionId = Guid.NewGuid() }, "ungranted");
        await Assert.That(deniedStop.Status).IsEqualTo(RemoteJobWorkStopStatus.NotFound);
        var initial = (await client.FindStatusByWorkIdAsync(jobKey, first.WorkId))!;
        await Assert.That(initial.Receipt.InvocationId).IsEqualTo(first.InvocationId.ToString("N"));
        await Assert.That(initial.Receipt.Generation).IsEqualTo(3L);
        await Assert.That(await client.FindStatusByWorkIdAsync(jobKey, foreign.WorkId)).IsNull();
        var counts = await client.ReadTenantCountsAsync(jobKey, "tenant-a", "shared");
        await Assert.That(counts!.ReservedPending).IsEqualTo(2L);
        var query = new JobPoolSearchV1(1, jobKey, "tenant-a", "shared", start, start.AddMinutes(1), 1);
        var page = (await client.SearchPoolAsync(query))!;
        await Assert.That(async () => await client.SearchPoolAsync(query with { AllVersions = true })).Throws<HttpRequestException>();
        await Assert.That(page.Items.Single().Receipt.WorkId).IsEqualTo(last.WorkId.ToString("N"));
        var next = (await client.SearchPoolAsync(query with { Cursor = page.Cursor }))!;
        await Assert.That(next.Items.Single().Receipt.WorkId).IsEqualTo(first.WorkId.ToString("N"));
        var scoped = await client.SearchScopeAsync(new(1, jobKey, "tenant-a", "original", 3, start, start.AddMinutes(1), 10));
        await Assert.That(scoped!.Items.Length).IsEqualTo(2);
        var decision = Guid.NewGuid();
        await BifrostOperatorParity.CheckAsync(http, viewer, jobKey, "tenant-a", "shared", start, first.WorkId, last.WorkId, decision, 2);
        await Assert.That(await new BifrostClient(viewer).Inspection.ActionAudit.GetActionAuditAsync(new WorkDecisionTarget { Job = jobKey, WorkId = first.WorkId, DecisionId = decision })).IsNull();
        var issue = client.Operations.Reruns;
        var childId = await BifrostOperatorParity.ReplaceUnstartedAsync(http, jobKey, first.WorkId);
        await Assert.That(local.FindWork("shared", "tenant-a", childId)!.EffectId).IsEqualTo(first.InvocationId);
        var lineage = (await client.Inspection.RerunLineage.FindRerunLineageAsync(jobKey, childId))!;
        await Assert.That(lineage.RootWorkId).IsEqualTo(first.WorkId);
        var firstPage = (await client.FindOutcomeHistoryByWorkIdAsync(jobKey, first.WorkId, 0, 1))!;
        await Assert.That(firstPage.NextAfter).IsEqualTo(1L);
        var finalPage = (await client.FindOutcomeHistoryByWorkIdAsync(jobKey, first.WorkId, firstPage.NextAfter!.Value, 1))!;
        await Assert.That(finalPage.Entries.Single().Revision).IsEqualTo(2L);
        access.Read = false;
        await Assert.That(await client.FindStatusByWorkIdAsync(jobKey, childId)).IsNull();
        await Assert.That((await client.SearchPoolAsync(query))!.Items.Length).IsEqualTo(0);
        local.SetPoolConcurrencyTarget("shared", 1);

        access.Read = true;
        var uncertain = new LocalDispatchRequest<ExportInput>("tenant-a", Guid.NewGuid(), new("uncertain"), start.AddMinutes(5), new("unknown", -1));
        var failed = local.TryDispatchRetained(typed, uncertain, TransportTestJsonContext.Default.ExportInput).Ticket!;
        await Assert.ThrowsAsync<InvalidOperationException>(() => failed.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
        await Assert.That((await client.FindStatusByWorkIdAsync(jobKey, failed.WorkId))!.State).IsEqualTo(JobStateV1.Failed);
        var deniedRerun = await issue.IssueAsync(new EffectFreeRerunTarget { Job = jobKey, WorkId = failed.WorkId, DecisionId = Guid.NewGuid() }, new(1, "absence unproven"));
        await Assert.That(deniedRerun.Status).IsEqualTo(RemoteJobEffectFreeRerunStatus.Ineligible);

        local.SetPoolConcurrencyTarget("shared", 0);
        var bounded = CreateWork("tenant-a", "decision-bounds");
        var cancelId = Guid.NewGuid();
        var maximum = new string('é', 512);
        var stop = client.Operations.Stops;
        foreach (var invalid in new[] { maximum + "a", "embedded\0nul" })
        {
            Assert.Throws<ArgumentException>(() => local.StopQueuedWork("shared", "tenant-a", bounded.WorkId, new(cancelId, 1, "producer", invalid)));
            await Assert.ThrowsAsync<ArgumentException>(() => stop.RequestStopAsync(new WorkDecisionTarget { Job = jobKey, WorkId = bounded.WorkId, DecisionId = cancelId }, invalid));
        }

        foreach (var actor in new[] { new string('é', 257), "actor\0name" })
        {
            Assert.Throws<ArgumentException>(() => local.StopQueuedWork("shared", "tenant-a", bounded.WorkId, new(cancelId, 1, actor, "reason")));
        }

        await Assert.That(local.StopQueuedWork("shared", "tenant-a", bounded.WorkId, new(cancelId, 1, "producer", maximum))!.Decision!.ActionId)
            .IsEqualTo(cancelId);
        await Assert.That((await stop.RequestStopAsync(new WorkDecisionTarget { Job = jobKey, WorkId = bounded.WorkId, DecisionId = cancelId }, maximum)).Audit!.DecisionReason).IsEqualTo(maximum);
        var rerunId = Guid.NewGuid();
        Assert.Throws<ArgumentException>(() => local.TryRerunStoppedWork("shared", "tenant-a", bounded.WorkId, new(rerunId, 2, "producer", maximum + "a")));
        await Assert.That((await issue.IssueAsync(new EffectFreeRerunTarget { Job = jobKey, WorkId = bounded.WorkId, DecisionId = rerunId }, new(1, maximum))).Status).IsEqualTo(RemoteJobEffectFreeRerunStatus.Recorded);

        var abandoned = CreateWork("tenant-a", "host-abort");
        var beforeAbort = (await client.ReadTenantCountsAsync(jobKey, "tenant-a", "shared"))!;
        await local.AbortAsync();
        await Assert.That((await client.FindStatusByWorkIdAsync(jobKey, abandoned.WorkId))!.State).IsEqualTo(JobStateV1.Cancelled);
        var cancelled = (await client.SearchPoolAsync(query with { State = JobStateV1.Cancelled, Limit = 100, Cursor = null }))!;
        await Assert.That(cancelled.Items.Any(item => Guid.Parse(item.Receipt.WorkId) == abandoned.WorkId)).IsTrue();
        await Assert.That((await client.ReadTenantCountsAsync(jobKey, "tenant-a", "shared"))!.Cancelled)
            .IsGreaterThan(beforeAbort.Cancelled);
        await Assert.That((await issue.IssueAsync(new EffectFreeRerunTarget { Job = jobKey, WorkId = abandoned.WorkId, DecisionId = Guid.NewGuid() }, new(1, "no operator decision"))).Status)
            .IsEqualTo(RemoteJobEffectFreeRerunStatus.Ineligible);

        (Guid WorkId, Guid InvocationId) CreateWork(string tenant, string key)
        {
            var request = new LocalDispatchRequest<ExportInput>(tenant, Guid.NewGuid(), new(key), start.AddMinutes(5), new(key, 1))
            {
                Scope = "original",
                Generation = 3,
            };
            var result = local.TryDispatchRetained(typed, request, TransportTestJsonContext.Default.ExportInput);
            return (result.Ticket!.WorkId, request.InvocationId);
        }
    }

    private sealed class LocalAccess : ILocalWorkManagementAccess
    {
        public bool Read { get; set; } = true;

        public bool Allows(RemoteJobPrincipal principal, JobKeyV1 job, string pool, LocalManagementOperation operation, string? scope,
            LocalWorkSnapshot? work) =>
            principal.ActorId == "producer" && (operation != LocalManagementOperation.Read || this.Read);
    }
}
