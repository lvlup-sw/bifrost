using System.Net;
using System.Text;
using System.Text.Json;

using Bifrost.Client;

namespace Bifrost.Transport.Tests;

public sealed class OperationsClientTests
{
    [Test]
    public async Task OperationsPreserveUnknownMeasurementsAndAuthorizationErrors()
    {
        using var http = new HttpClient(new Handler()) { BaseAddress = new Uri("https://example.test/prefix/") };
        var client = new BifrostClient(http);
        var data = await client.ObserveAsync(new() { View = "Capacity", Pool = "supplier" });
        await Assert.That(data.Active).IsEqualTo(0);
        await Assert.That(data.Pending).IsNull();
        await Assert.That(data.EligibleAt).IsNull();
        var error = await Assert.ThrowsAsync<HttpRequestException>(() => client.SearchRunsAsync(new() { Limit = 50 }));
        await Assert.That(error!.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
    }

    private sealed class Handler : HttpMessageHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var content = request.Content ?? throw new InvalidOperationException("Expected request content.");
            using var json = JsonDocument.Parse(await content.ReadAsByteArrayAsync(cancellationToken));
            if ((request.RequestUri ?? throw new InvalidOperationException("Expected non-null value.")).AbsolutePath == "/prefix/bifrost/v1/operations/runs" && json.RootElement.GetProperty("limit").GetInt32() == 50)
            {
                return new(HttpStatusCode.Forbidden);
            }

            await Assert.That(request.RequestUri.AbsolutePath).IsEqualTo("/prefix/bifrost/v1/operations/observe");
            await Assert.That(json.RootElement.GetProperty("pool").GetString()).IsEqualTo("supplier");
            return new(HttpStatusCode.OK)
            {
                Content = new StringContent("""{"observedAt":"2026-12-15T09:00:00Z","status":"Known","active":0}""", Encoding.UTF8, "application/json"),
            };
        }
    }
}
