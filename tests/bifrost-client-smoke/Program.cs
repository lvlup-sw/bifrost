using System;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Threading;
using System.Threading.Tasks;

using Bifrost.Client;
using Bifrost.Contracts;

var handler = new SearchTransport();
using var http = new HttpClient(handler) { BaseAddress = new Uri("https://fixture.invalid/") };
var client = new BifrostClient(http);
var job = new JobKeyV1("fixture", "work", 1);
var from = new DateTimeOffset(2028, 11, 15, 12, 0, 0, TimeSpan.Zero);
var query = new JobScopeSearchV1(1, job, "fixture-tenant", "fixture-scope", 1, from, from.AddHours(1), 1);
var page = await client.SearchScopeAsync(query);
if (page?.Items is not [var item] || item.Receipt.TenantId != query.TenantId || page.Cursor != "fixture_cursor")
{
    throw new InvalidOperationException("The archived client did not read the scoped search result.");
}

var next = await client.SearchScopeAsync(query with { Cursor = page.Cursor });
if (next?.Items is not [] || next.Cursor is not null || handler.CallCount != 2)
{
    throw new InvalidOperationException("The archived client did not preserve the opaque continuation.");
}

var poolQuery = new JobPoolSearchV1(1, job, "fixture-tenant", "fixture-pool", from, from.AddHours(1), 1);
var pool = await client.SearchPoolAsync(poolQuery);
if (pool is not { PhysicalPool: "fixture-pool", Cursor: "pool_cursor", Items: [var poolItem] } ||
    poolItem.Receipt.Job != poolQuery.Job)
{
    throw new InvalidOperationException("The archived client did not read the pool search result.");
}

var poolNext = await client.SearchPoolAsync(poolQuery with { Cursor = pool.Cursor });
if (poolNext?.Items is not [] || poolNext.Cursor is not null || handler.PoolCallCount != 2)
{
    throw new InvalidOperationException("The archived client did not preserve the opaque pool continuation.");
}

using var outbound = new HttpClient(new RetryAfterHandler(TimeSpan.FromSeconds(1)) { InnerHandler = new ThrottledUpstream() });
using var throttled = await outbound.GetAsync(new Uri("https://fixture.invalid/external-job"));
if (throttled.StatusCode != HttpStatusCode.TooManyRequests || throttled.Headers.RetryAfter?.Delta != TimeSpan.FromMinutes(2))
{
    throw new InvalidOperationException("The archived client lost the upstream retry schedule.");
}

Console.WriteLine("Installed Bifrost scope and pool search passed.");
Console.WriteLine("Installed outbound Retry-After handoff passed.");

internal sealed class ThrottledUpstream : HttpMessageHandler
{
    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        var response = new HttpResponseMessage(HttpStatusCode.TooManyRequests);
        response.Headers.RetryAfter = new RetryConditionHeaderValue(TimeSpan.FromMinutes(2));
        return Task.FromResult(response);
    }
}

internal sealed class SearchTransport : HttpMessageHandler
{
    public int CallCount { get; private set; }

    public int PoolCallCount { get; private set; }

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        if (request.Method != HttpMethod.Post || request.Content is not { } content ||
            content.Headers.ContentType?.MediaType != "application/json")
        {
            throw new InvalidOperationException("The archived client used an unexpected search request.");
        }

        byte[] body = await content.ReadAsByteArrayAsync(cancellationToken);
        return request.RequestUri?.AbsolutePath switch
        {
            "/bifrost/v1/jobs/search" => this.ScopePage(body),
            "/bifrost/v1/jobs/search/pool" => this.PoolPage(body),
            _ => throw new InvalidOperationException("The archived client used an unexpected search route."),
        };
    }

    private HttpResponseMessage ScopePage(byte[] body)
    {
        var query = WireJson.Deserialize<JobScopeSearchV1>(body);
        this.CallCount++;
        if (query.Scope != "fixture-scope" || query.Generation != 1 ||
            query.Cursor != (this.CallCount == 1 ? null : "fixture_cursor"))
        {
            throw new InvalidOperationException("The archived client sent different scope or cursor data.");
        }

        var receipt = Receipt(query.Job, query.TenantId, query.Generation, query.AdmittedFrom, query.AdmittedBefore);
        JobScopeSearchPageV1 page = this.CallCount == 1
            ? new(1, [new(1, receipt, JobStateV1.Pending, 0)], "fixture_cursor")
            : new(1, []);
        return Json(WireJson.Serialize(page));
    }

    private HttpResponseMessage PoolPage(byte[] body)
    {
        var query = WireJson.Deserialize<JobPoolSearchV1>(body);
        this.PoolCallCount++;
        if (query.PhysicalPool != "fixture-pool" || query.TenantId != "fixture-tenant" ||
            query.Cursor != (this.PoolCallCount == 1 ? null : "pool_cursor"))
        {
            throw new InvalidOperationException("The archived client sent different pool or cursor data.");
        }

        var receipt = Receipt(query.Job, query.TenantId, 1, query.AdmittedFrom, query.AdmittedBefore);
        JobPoolSearchPageV1 page = this.PoolCallCount == 1
            ? new(1, query.PhysicalPool, [new(1, receipt, JobStateV1.Pending, 0)], "pool_cursor")
            : new(1, query.PhysicalPool, []);
        return Json(WireJson.Serialize(page));
    }

    private static ReceiptV1 Receipt(JobKeyV1 job, string tenant, long generation, DateTimeOffset from, DateTimeOffset before) =>
        new(1, job, tenant, "visit", "operation", "95d6aa8ba4844d62a05583ec7a676af9", generation, from, before);

    private static HttpResponseMessage Json(byte[] bytes)
    {
        var response = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent(bytes) };
        response.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        return response;
    }
}
