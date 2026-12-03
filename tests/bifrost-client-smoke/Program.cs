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

internal sealed class SearchTransport : HttpMessageHandler
{
    public int CallCount { get; private set; }

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        if (request.Method != HttpMethod.Post || request.RequestUri?.AbsolutePath != "/bifrost/v1/jobs/search" ||
            request.Content?.Headers.ContentType?.MediaType != "application/json")
        {
            throw new InvalidOperationException("The archived client used an unexpected search route.");
        }

        var query = WireJson.Deserialize<JobScopeSearchV1>(await request.Content.ReadAsByteArrayAsync(cancellationToken));
        this.CallCount++;
        if (query.Scope != "fixture-scope" || query.Generation != 1 ||
            query.Cursor != (this.CallCount == 1 ? null : "fixture_cursor"))
        {
            throw new InvalidOperationException("The archived client sent different scope or cursor data.");
        }

        var receipt = new ReceiptV1(1, query.Job, query.TenantId, "visit", "operation",
            "95d6aa8ba4844d62a05583ec7a676af9", query.Generation, query.AdmittedFrom, query.AdmittedBefore);
        JobScopeSearchPageV1 page = this.CallCount == 1
            ? new(1, [new(1, receipt, JobStateV1.Pending, 0)], "fixture_cursor")
            : new(1, []);
        var response = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent(WireJson.Serialize(page)) };
        response.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        return response;
    }
}
