using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Strategos.Ontology.Embeddings.Tests;

/// <summary>
/// Spec for the uncapped embedding input. <see cref="OpenAiCompatibleEmbeddingProvider"/>
/// must reject a text whose <see cref="string.Length"/> is greater than
/// <see cref="MaxCharacters"/> before it builds or sends an HTTP request.
/// A text of exactly <see cref="MaxCharacters"/> is still embedded, in one request body.
/// The same per-text limit applies to <see cref="OpenAiCompatibleEmbeddingProvider.EmbedBatchAsync"/>:
/// an oversized text anywhere in the batch must fail the call before any request is sent,
/// including texts that would have been posted in an earlier batch.
/// </summary>
public sealed class EmbeddingInputLimitTests
{
    /// <summary>
    /// Maximum accepted embedding input length, in UTF-16 code units (<see cref="string.Length"/>).
    /// Shared with the ontology query, pgvector, in-memory, and ingestion limit tests.
    /// </summary>
    public const int MaxCharacters = 4096;

    [Test]
    public async Task EmbedAsync_TextAtLimit_SendsThatTextInOneRequestBody()
    {
        await using var server = LoopbackEmbeddingServer.Start();
        var provider = CreateProvider(server.Endpoint);
        var text = new string('a', MaxCharacters);

        var vector = await provider.EmbedAsync(text);

        await Assert.That(server.RequestCount).IsEqualTo(1);
        await Assert.That(server.Bodies[0]).Contains(text);
        await Assert.That(vector).IsEquivalentTo(new[] { 1.0f, 0.0f });
    }

    [Test]
    public async Task EmbedAsync_TextAboveLimit_ThrowsBeforeAnyHttpRequest()
    {
        await using var server = LoopbackEmbeddingServer.Start();
        var provider = CreateProvider(server.Endpoint);
        var text = new string('a', MaxCharacters + 1);

        var thrown = await InvokeAsync(() => provider.EmbedAsync(text));

        await Assert.That(server.RequestCount).IsEqualTo(0);
        await Assert.That(thrown).IsNotNull();
        await Assert.That(thrown!).IsAssignableTo<ArgumentException>();
    }

    [Test]
    public async Task EmbedBatchAsync_OversizedTextAfterAShortOne_SendsNothing()
    {
        await using var server = LoopbackEmbeddingServer.Start();
        var provider = CreateProvider(server.Endpoint, batchSize: 1);
        var texts = new[] { "short", new string('b', MaxCharacters + 1) };

        var thrown = await InvokeAsync(() => provider.EmbedBatchAsync(texts));

        await Assert.That(server.RequestCount).IsEqualTo(0);
        await Assert.That(thrown).IsNotNull();
        await Assert.That(thrown!).IsAssignableTo<ArgumentException>();
    }

    [Test]
    public async Task EmbedBatchAsync_TwoTextsAtTheLimit_SendsBothInOneRequest()
    {
        await using var server = LoopbackEmbeddingServer.Start();
        var provider = CreateProvider(server.Endpoint, batchSize: 100);
        var first = new string('a', MaxCharacters);
        var second = new string('b', MaxCharacters);

        var vectors = await provider.EmbedBatchAsync([first, second]);

        await Assert.That(server.RequestCount).IsEqualTo(1);
        await Assert.That(server.Bodies[0]).Contains(first);
        await Assert.That(server.Bodies[0]).Contains(second);
        await Assert.That(vectors.Count).IsEqualTo(2);
    }

    private static OpenAiCompatibleEmbeddingProvider CreateProvider(string endpoint, int batchSize = 100)
    {
        var http = new HttpClient { Timeout = TimeSpan.FromSeconds(5) };
        var options = Options.Create(new OpenAiEmbeddingOptions
        {
            Endpoint = endpoint,
            ApiKey = "placeholder",
            Model = "text-embedding-3-small",
            Dimensions = 2,
            BatchSize = batchSize,
            Timeout = TimeSpan.FromSeconds(5),
        });
        return new OpenAiCompatibleEmbeddingProvider(http, options, NullLogger<OpenAiCompatibleEmbeddingProvider>.Instance);
    }

    private static async Task<Exception?> InvokeAsync(Func<Task> call)
    {
        try
        {
            await call();
            return null;
        }
        catch (Exception ex)
        {
            return ex;
        }
    }
}
