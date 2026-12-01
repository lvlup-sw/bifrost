using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

using Npgsql;

using Strategos.Ontology.Embeddings;
using Strategos.Ontology.Embeddings.Tests;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.Npgsql.Tests;

/// <summary>
/// <see cref="PgVectorObjectSetProvider.ExecuteSimilarityAsync{T}"/> embeds
/// <see cref="SimilarityExpression.QueryText"/> through the configured provider.
/// Text longer than <see cref="MaxCharacters"/> must be rejected before any
/// embedding HTTP request. Text of exactly that length is still posted, in full,
/// as one embedding request body.
/// </summary>
public sealed class PgVectorSimilarityQueryLimitTests
{
    /// <summary>Maximum accepted query length. Must match the embedding input limit.</summary>
    public const int MaxCharacters = 4096;

    [Test]
    public async Task ExecuteSimilarityAsync_QueryAtLimit_PostsTheFullText()
    {
        await using var server = LoopbackEmbeddingServer.Start();
        await using var dataSource = NpgsqlDataSource.Create(
            "Host=127.0.0.1;Port=1;Username=placeholder;Database=placeholder;Timeout=1");
        var provider = new PgVectorObjectSetProvider(
            dataSource,
            Embedding(server.Endpoint),
            Options.Create(new PgVectorOptions()),
            NullLogger<PgVectorObjectSetProvider>.Instance);
        var text = new string('a', MaxCharacters);

        var thrown = await InvokeAsync(() => provider.ExecuteSimilarityAsync<object>(Expression(text)));

        await Assert.That(server.RequestCount).IsEqualTo(1);
        await Assert.That(server.Bodies[0]).Contains(text);
        await Assert.That(thrown is ArgumentException).IsFalse();
    }

    [Test]
    public async Task ExecuteSimilarityAsync_QueryAboveLimit_DoesNotPost()
    {
        await using var server = LoopbackEmbeddingServer.Start();
        await using var dataSource = NpgsqlDataSource.Create(
            "Host=127.0.0.1;Port=1;Username=placeholder;Database=placeholder;Timeout=1");
        var provider = new PgVectorObjectSetProvider(
            dataSource,
            Embedding(server.Endpoint),
            Options.Create(new PgVectorOptions()),
            NullLogger<PgVectorObjectSetProvider>.Instance);
        var text = new string('a', MaxCharacters + 1);

        var thrown = await InvokeAsync(() => provider.ExecuteSimilarityAsync<object>(Expression(text)));

        await Assert.That(server.RequestCount).IsEqualTo(0);
        await Assert.That(thrown).IsNotNull();
        await Assert.That(thrown!).IsAssignableTo<ArgumentException>();
    }

    private static SimilarityExpression Expression(string text) =>
        new(new RootExpression(typeof(object), "Widget"), text, topK: 5, minRelevance: 0.7);

    private static OpenAiCompatibleEmbeddingProvider Embedding(string endpoint)
    {
        var http = new HttpClient { Timeout = TimeSpan.FromSeconds(5) };
        return new OpenAiCompatibleEmbeddingProvider(
            http,
            Options.Create(new OpenAiEmbeddingOptions
            {
                Endpoint = endpoint,
                ApiKey = "placeholder",
                Model = "text-embedding-3-small",
                Dimensions = 2,
                Timeout = TimeSpan.FromSeconds(5),
            }),
            NullLogger<OpenAiCompatibleEmbeddingProvider>.Instance);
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
