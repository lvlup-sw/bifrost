using System.Net;
using System.Net.Http.Headers;
using System.Text;

using Bifrost.Client;
using Bifrost.Contracts;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task PoolSearchHttpRequiresOptInAndProtectsTheExactCallerAndContinuation()
    {
        const string poolPath = "bifrost/v1/jobs/search/pool";
        const string scopePath = "bifrost/v1/jobs/search";
        var compiled = Compile();
        var poolAccess = new FixturePoolSearchAccess { Discovery = true };
        var scopeAccess = new FixtureWorkAccess();
        await using var fixture = await Fixture.StartAsync(service: compiled, remoteAccess: poolAccess, poolSearchAccess: poolAccess,
            searchAccess: scopeAccess, allocationLimits: new AllocationLimits { Pool = 6, PerTenant = 6 }, workClass: WorkflowWorkClass.Interactive);
        var firstRun = fixture.NewRun();
        var recentRun = fixture.NewRun();
        var now = DateTimeOffset.UtcNow;
        var inputs = Inputs(now.AddMinutes(5));
        var first = (await fixture.StageDispatchAsync(firstRun, Json(1), inputs)) ?? throw new InvalidOperationException("Expected non-null value.");
        var firstReceipt = (await fixture.Dispatcher.AdmitAsync(new(first.Address))).Receipt ?? throw new InvalidOperationException("Expected non-null value.");
        var recent = (await fixture.StageDispatchAsync(recentRun, Json(2), inputs)) ?? throw new InvalidOperationException("Expected non-null value.");
        var recentReceipt = (await fixture.Dispatcher.AdmitAsync(new(recent.Address))).Receipt ?? throw new InvalidOperationException("Expected non-null value.");
        poolAccess.PhysicalPool = ((await fixture.ReadVisitAsync(recent.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.")).Route.Pool;
        scopeAccess.AllowedScope = firstRun.Scope;
        var job = ToWire(recent).Job;
        var query = new JobPoolSearchV1(1, job, firstRun.Tenant, poolAccess.PhysicalPool, now.AddMinutes(-1), now.AddMinutes(1), 1);

        await using (var disabled = await StartProducerAdmissionAsync(compiled, fixture, CancellationToken.None, enablePoolSearch: false))
        {
            using var http = Authenticated(new Uri(disabled.Urls.Single()), "producer-fixture");
            await Assert.That(await new BifrostClient(http).SearchPoolAsync(query)).IsNull();
            var exact = new JobScopeSearchV1(1, job, firstRun.Tenant, firstRun.Scope, firstRun.Generation,
                query.AdmittedFrom, query.AdmittedBefore, 1);
            await Assert.That(((await new BifrostClient(http).SearchScopeAsync(exact)) ?? throw new InvalidOperationException("Expected non-null value.")).Items.Single().Receipt.WorkId)
                .IsEqualTo(firstReceipt.WorkId.ToString("N"));
        }

        await using var app = await StartProducerAdmissionAsync(compiled, fixture, CancellationToken.None);
        var address = new Uri(app.Urls.Single());
        using var producer = Authenticated(address, "producer-fixture");
        using var anotherActor = Authenticated(address, "other-actor-fixture");
        using var foreign = Authenticated(address, "other-tenant-fixture");
        using var submitOnly = Authenticated(address, "submit-only-fixture");
        await RefusedAsync(submitOnly, poolPath, query, HttpStatusCode.Forbidden);
        using var historyDenied = await submitOnly.GetAsync($"bifrost/v1/jobs/by-work/{job.Service}/{job.Job}/{job.Version}/{recentReceipt.WorkId:N}/history");
        await Assert.That(historyDenied.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        var client = new BifrostClient(producer);
        var firstPage = (await client.SearchPoolAsync(query)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(firstPage.PhysicalPool).IsEqualTo(query.PhysicalPool);
        await Assert.That(firstPage.Items.Single().Receipt.WorkId).IsEqualTo(recentReceipt.WorkId.ToString("N"));
        await Assert.That(firstPage.Cursor).IsNotNull();
        await Assert.That(firstPage.Cursor!.Contains(recentReceipt.WorkId.ToString("N"), StringComparison.Ordinal)).IsFalse();

        var interactive = (await client.SearchPoolByClassAsync(query, WorkflowWorkClass.Interactive)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(interactive.Items.Single()).IsEqualTo(firstPage.Items.Single());
        await Assert.That(((await client.SearchPoolByClassAsync(query, WorkflowWorkClass.Batch)) ?? throw new InvalidOperationException("Expected non-null value.")).Items).IsEmpty();
        var interactiveContinuation = query with { Cursor = interactive.Cursor };
        await Assert.That(((await client.SearchPoolByClassAsync(interactiveContinuation, WorkflowWorkClass.Interactive)) ?? throw new InvalidOperationException("Expected non-null value.")).Items.Single().Receipt.WorkId)
            .IsEqualTo(firstReceipt.WorkId.ToString("N"));
        await RefusedAsync(producer, poolPath + "/batch", interactiveContinuation, HttpStatusCode.BadRequest);
        await RefusedAsync(producer, poolPath, interactiveContinuation, HttpStatusCode.BadRequest);
        await RefusedAsync(foreign, poolPath + "/interactive", query, HttpStatusCode.NotFound);

        var continuation = query with { Cursor = firstPage.Cursor };
        var nextPage = (await client.SearchPoolAsync(continuation)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(nextPage.Items.Single().Receipt.WorkId).IsEqualTo(firstReceipt.WorkId.ToString("N"));
        await Assert.That(nextPage.Cursor).IsNull();
        await Assert.That(((await new BifrostClient(anotherActor).SearchPoolAsync(query)) ?? throw new InvalidOperationException("Expected non-null value.")).Items.Single()).IsEqualTo(firstPage.Items.Single());
        await RefusedAsync(anotherActor, poolPath, continuation, HttpStatusCode.BadRequest);
        await RefusedAsync(producer, poolPath, continuation with { PhysicalPool = "another-pool" }, HttpStatusCode.BadRequest);
        await RefusedAsync(producer, poolPath, continuation with { Limit = 2 }, HttpStatusCode.BadRequest);
        await RefusedAsync(producer, poolPath, continuation with { State = JobStateV1.Pending }, HttpStatusCode.BadRequest);
        await RefusedAsync(producer, poolPath, continuation with { AdmittedFrom = query.AdmittedFrom.AddSeconds(1) }, HttpStatusCode.BadRequest);
        await RefusedAsync(producer, poolPath, continuation with { Cursor = "tampered" }, HttpStatusCode.BadRequest);
        await RefusedAsync(producer, poolPath, query with { AdmittedBefore = now.AddDays(32) }, HttpStatusCode.BadRequest);
        var month = query with { AdmittedBefore = query.AdmittedFrom.AddDays(30) };
        await Assert.That(((await client.SearchPoolAsync(month)) ?? throw new InvalidOperationException("Expected non-null value.")).Items.Single()).IsEqualTo(firstPage.Items.Single());
        var monthScope = new JobScopeSearchV1(1, job, firstRun.Tenant, firstRun.Scope, firstRun.Generation,
            month.AdmittedFrom, month.AdmittedBefore, 1);
        await Assert.That(((await client.SearchScopeAsync(monthScope)) ?? throw new InvalidOperationException("Expected non-null value.")).Items.Single().Receipt.WorkId)
            .IsEqualTo(firstReceipt.WorkId.ToString("N"));
        await RefusedAsync(producer, poolPath, query with { Job = job with { Version = job.Version + 1 } }, HttpStatusCode.NotFound);
        await RefusedAsync(foreign, poolPath, query, HttpStatusCode.NotFound);
        await RefusedAsync(foreign, poolPath, continuation with { TenantId = "tenant-other" }, HttpStatusCode.BadRequest);
        await RefusedAsync(producer, scopePath,
            new JobScopeSearchV1(1, job, firstRun.Tenant, firstRun.Scope, firstRun.Generation, query.AdmittedFrom,
                query.AdmittedBefore, 1, Cursor: firstPage.Cursor), HttpStatusCode.BadRequest);

        using (var oversized = new StringContent(new string('x', 4097), Encoding.UTF8, "application/json"))
        using (var rejected = await producer.PostAsync(poolPath, oversized))
        {
            await Assert.That(rejected.StatusCode).IsEqualTo(HttpStatusCode.RequestEntityTooLarge);
            await Assert.That(rejected.Headers.CacheControl?.NoStore).IsTrue();
        }

        poolAccess.Hidden = recent.InvocationId;
        await RefusedAsync(producer, poolPath, continuation, HttpStatusCode.NotFound);
        poolAccess.Hidden = null;
        poolAccess.Discovery = false;
        await RefusedAsync(producer, poolPath, query, HttpStatusCode.NotFound);

        poolAccess.Discovery = true;
        await Assert.That(await SeedUnlinkedPoolSearchReceiptsAsync(fixture, firstRun, query.PhysicalPool,
            query.AdmittedFrom.AddSeconds(1))).IsEqualTo(513L);
        await RefusedAsync(producer, poolPath, query with { Limit = 3 }, HttpStatusCode.UnprocessableEntity);

        static HttpClient Authenticated(Uri address, string token)
        {
            var http = new HttpClient { BaseAddress = address };
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
            return http;
        }

        static async Task RefusedAsync<T>(HttpClient http, string path, T request, HttpStatusCode status)
            where T : class
        {
            using var body = new ByteArrayContent(WireJson.Serialize(request));
            body.Headers.ContentType = new MediaTypeHeaderValue("application/json");
            using var response = await http.PostAsync(path, body);
            await Assert.That(response.StatusCode).IsEqualTo(status);
            await Assert.That(response.Headers.CacheControl?.NoStore).IsTrue();
            await Assert.That(await response.Content.ReadAsStringAsync()).IsEmpty();
        }
    }
}
