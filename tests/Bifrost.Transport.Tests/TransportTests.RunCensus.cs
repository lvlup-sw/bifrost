using System.Net;

using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Execution;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Transport.Tests;

public sealed partial class TransportTests
{
    private static readonly string CensusActivation = new('a', 64);

    /// <summary>Serves the run census and the pool-only tenant counts, and refuses an actor without a grant.</summary>
    [Test]
    public async Task RunCensusAndPoolCountsRoundTripAndRefuseWithoutAGrant()
    {
        var census = new StubCensus();
        await using var app = await StartVersionedAsync(services =>
        {
            services.AddSingleton<IWorkflowRunCensus>(census);
            services.AddSingleton<IRemotePoolTenantCounts>(new StubPoolCounts());
        });
        using var http = Http(app, "tenant-a");
        using var viewer = Http(app, "lookup-only");
        var client = new BifrostClient(http);

        var all = (await client.ReadRunCensusAsync("versioned-proof"))!;
        await Assert.That(all.Entries.Single().Unfinished).IsEqualTo(3L);
        await Assert.That(census.LastTenant).IsNull();
        var narrowed = (await client.ReadRunCensusAsync("versioned-proof", "tenant-a", CensusActivation))!;
        await Assert.That(narrowed.TenantId).IsEqualTo("tenant-a");
        await Assert.That(narrowed.ActivationId).IsEqualTo(CensusActivation);
        await Assert.That(census.LastActivation).IsEqualTo(CensusActivation);

        var counts = (await client.ReadPoolTenantCountsAsync("versioned-proof", "tenant-a", "exports"))!;
        await Assert.That(counts.Running).IsEqualTo(2L);
        await Assert.That(counts.PhysicalPool).IsEqualTo("exports");

        await StatusAsync(viewer, "bifrost/v1/workflows/run-census/versioned-proof", HttpStatusCode.Forbidden);
        await StatusAsync(viewer, "bifrost/v1/jobs/tenant-counts/versioned-proof/exports", HttpStatusCode.Forbidden);
        await StatusAsync(http, "bifrost/v1/workflows/run-census/versioned-proof?activation=NOT-A-DIGEST", HttpStatusCode.BadRequest);
        await StatusAsync(http, "bifrost/v1/workflows/run-census/versioned-proof?tenant=a&tenant=b", HttpStatusCode.BadRequest);
        await Assert.That(async () => await client.ReadRunCensusAsync("versioned-proof", activationId: "short")).Throws<ArgumentException>();
        census.WrongTenant = true;
        using (var mismatched = await http.GetAsync("bifrost/v1/workflows/run-census/versioned-proof?tenant=tenant-a"))
        {
            await Assert.That(mismatched.StatusCode).IsEqualTo(HttpStatusCode.InternalServerError);
        }

        await Assert.That(async () => await client.ReadRunCensusAsync("versioned-proof", "tenant-a")).Throws<HttpRequestException>();

        static async Task StatusAsync(HttpClient http, string path, HttpStatusCode expected)
        {
            using var response = await http.GetAsync(path);
            await Assert.That(response.StatusCode).IsEqualTo(expected);
            await Assert.That(response.Headers.CacheControl?.NoStore).IsTrue();
        }
    }

    private sealed class StubCensus : IWorkflowRunCensus
    {
        public string? LastTenant { get; private set; } = "unset";

        public string? LastActivation { get; private set; }

        public bool WrongTenant { get; set; }

        public ValueTask<WorkflowRunCensusV1?> ReadAsync(RemoteJobPrincipal principal, string service, string? tenant, string? activationId,
            CancellationToken cancellationToken = default)
        {
            this.LastTenant = tenant;
            this.LastActivation = activationId;
            if (principal.ActorId != "producer")
            {
                return ValueTask.FromResult<WorkflowRunCensusV1?>(null);
            }

            var entry = new WorkflowRunCensusEntryV1(new string('b', 64), "flow", 1, WorkflowActivationStandingV1.Retained, 3, 1, 1, 0,
                CensusActivation);
            return ValueTask.FromResult<WorkflowRunCensusV1?>(new(1, service, [entry], this.WrongTenant ? "tenant-b" : tenant, activationId));
        }
    }

    private sealed class StubPoolCounts : IRemotePoolTenantCounts
    {
        public ValueTask<PoolTenantCountsV1?> ReadAsync(RemoteJobPrincipal principal, string service, string physicalPool,
            CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(principal.ActorId == "producer"
                ? new PoolTenantCountsV1(1, service, principal.TenantId, physicalPool, 0, 1, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0)
                : null);
    }
}
