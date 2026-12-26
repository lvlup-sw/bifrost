using System.Net;
using System.Text;

using Bifrost.AspNetCore;
using Bifrost.Builders;
using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Bifrost.Transport.Tests;

public sealed partial class TransportTests
{
    private static readonly JobKeyV1 VersionOne = new("versioned-proof", "export", 1);
    private static readonly JobKeyV1 VersionTwo = VersionOne with { Version = 2 };
    private static readonly JobKeyV1 VersionThree = VersionOne with { Version = 3 };

    /// <summary>Carries the version-spanning flag to the store and keeps only the versions the host declares.</summary>
    [Test]
    public async Task VersionSpanningScopeSearchReturnsDeclaredVersionsOnly()
    {
        var search = new VersionedSearch();
        await using var app = await StartVersionedAsync(services =>
        {
            services.AddSingleton<IRemoteWorkflowWorkSearch>(search);
            services.UseBifrostScopedWorkSearch();
        });
        using var http = Http(app, "tenant-a");
        var client = new BifrostClient(http);
        var query = new JobScopeSearchV1(1, VersionTwo, "tenant-a", "orders", 4, Now.AddMinutes(-5), Now.AddMinutes(5), 10);

        var exact = (await client.SearchScopeAsync(query))!;
        await Assert.That(search.LastQuery!.AllVersions).IsFalse();
        await Assert.That(exact.Items.Select(item => item.Receipt.Job.Version).ToArray()).IsEquivalentTo([2L]);

        var spanning = (await client.SearchScopeAsync(query with { AllVersions = true }))!;
        await Assert.That(search.LastQuery!.AllVersions).IsTrue();
        await Assert.That(string.Join(",", spanning.Items.Select(item => item.Receipt.Job.Version))).IsEqualTo("1,2");
        await Assert.That(spanning.Items.Select(item => item.Receipt.Job.Version)).DoesNotContain(3L);

        await Assert.That(Encoding.UTF8.GetString(WireJson.Serialize(query))).DoesNotContain("allVersions");
        await Assert.That(Encoding.UTF8.GetString(WireJson.Serialize(query with { AllVersions = true }))).Contains("\"allVersions\":true");
    }

    private static async Task<WebApplication> StartVersionedAsync(Action<IServiceCollection> configure)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("fixture").AddScheme<AuthenticationSchemeOptions, FixtureAuthentication>("fixture", _ => { });
        builder.Services.AddSingleton<IRemoteJobAdmission>(new ReceiptStore(Now));
        var service = Service.Create(VersionOne.Service);
        var pool = service.Pool("exports");
        var input = new Schema<ExportInput>(InputSchema);
        var output = new Schema<string>("exports.output.v1");
        var older = service.Job(VersionOne.Job, 1, input, output).In(pool).Handler("exports.v1");
        var newer = service.Job(VersionOne.Job, 2, input, output).In(pool).Handler("exports.v2");
        var dispatcher = (ServiceCompiler.Compile(service.Build()).Service
            ?? throw new InvalidOperationException("Expected compiled service.")).Dispatcher;
        builder.Services.AddBifrostJobHttp().UseBifrostRemoteJobAdmission()
            .AddBifrostHttpJob(dispatcher, older.Key, TransportTestJsonContext.Default.ExportInput, (principal, _) => principal.ActorId == "producer")
            .AddBifrostHttpJob(dispatcher, newer.Key, TransportTestJsonContext.Default.ExportInput, (principal, _) => principal.ActorId == "producer");
        configure(builder.Services);
        var app = builder.Build();
        app.UseAuthentication();
        app.UseAuthorization();
        app.MapBifrostJobHttp();
        try
        {
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
            return app;
        }
        catch
        {
            await app.DisposeAsync();
            throw;
        }
    }

    private sealed class VersionedSearch : IRemoteWorkflowWorkSearch
    {
        public WorkflowWorkSearchQuery? LastQuery { get; private set; }

        public ValueTask<WorkflowWorkSearchPage?> SearchAsync(
            RemoteJobPrincipal principal, WorkflowWorkSearchQuery query, CancellationToken cancellationToken = default)
        {
            this.LastQuery = query;
            JobKeyV1[] versions = query.AllVersions ? [VersionOne, VersionTwo, VersionThree] : [query.Job];
            var items = versions.Select((job, index) => new JobStatusV1(1,
                new ReceiptV1(1, job, principal.TenantId, Guid.NewGuid().ToString("N"), "operation-" + index,
                    new Guid(index + 1, 0, 0, new byte[8]).ToString("N"), query.Generation, Now.AddSeconds(index), Now.AddMinutes(10)),
                JobStateV1.Pending, 0)).ToArray();
            return ValueTask.FromResult<WorkflowWorkSearchPage?>(new(items, null));
        }
    }
}
