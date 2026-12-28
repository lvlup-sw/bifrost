using System.Net;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Bifrost.Ontology.Embeddings.Tests;

public sealed class BoundedEmbeddingResponseTests
{
    [Test]
    public async Task BoundedResponsePreservesTheDeclaredCharset()
    {
        const string document = """{"data":[{"index":0,"embedding":[0.5]}]}""";
        using var client = new HttpClient(new MockHttpMessageHandler(static _ =>
            Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent(document, Encoding.Unicode, "application/json"),
            })));

        var vector = await Provider(client).EmbedAsync("hello");

        await Assert.That(vector).IsEquivalentTo(new[] { 0.5f });
    }

    [Test]
    [Arguments(HttpStatusCode.OK)]
    [Arguments(HttpStatusCode.TooManyRequests)]
    public async Task OversizedResponseRespectsClientLimitAndPreservesFailureStatus(HttpStatusCode status)
    {
        using var client = new HttpClient(new MockHttpMessageHandler(_ =>
            Task.FromResult(new HttpResponseMessage(status)
            {
                Content = new StringContent(new string('X', 33)),
            })))
        {
            MaxResponseContentBufferSize = 32,
        };

        var error = await Assert.That(() => Provider(client).EmbedAsync("hello")).Throws<HttpRequestException>();
        HttpStatusCode? expected = status == HttpStatusCode.OK ? null : status;
        await Assert.That(error!.StatusCode).IsEqualTo(expected);
    }

    [Test]
    public async Task TimeoutIncludesBodyAfterResponseHeadersArrive()
    {
        using var client = new HttpClient(new MockHttpMessageHandler(static _ =>
            Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new PendingContent(),
            })))
        {
            Timeout = TestTiming.Deadline(TimeSpan.FromMilliseconds(250)),
        };

        await Assert.That(() => Provider(client).EmbedAsync("hello")).Throws<TimeoutException>();
    }

    private static OpenAiCompatibleEmbeddingProvider Provider(HttpClient client) =>
        new(
            client,
            Options.Create(new OpenAiEmbeddingOptions { Endpoint = "https://example.test/v1", ApiKey = "test-key" }),
            NullLogger<OpenAiCompatibleEmbeddingProvider>.Instance);

    private sealed class PendingContent : HttpContent
    {
        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context) =>
            throw new InvalidOperationException("The body must receive a cancellation token.");

        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context, CancellationToken cancellationToken) =>
            Task.Delay(TestTiming.Deadline(TimeSpan.FromSeconds(5)), TimeProvider.System, cancellationToken);

        protected override bool TryComputeLength(out long length)
        {
            length = 0;
            return false;
        }
    }
}
