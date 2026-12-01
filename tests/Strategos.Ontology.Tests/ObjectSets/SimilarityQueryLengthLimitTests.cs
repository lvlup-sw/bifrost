using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

using Strategos.Ontology.Actions;
using Strategos.Ontology.Chunking;
using Strategos.Ontology.Descriptors;
using Strategos.Ontology.Embeddings;
using Strategos.Ontology.Embeddings.Tests;
using Strategos.Ontology.Events;
using Strategos.Ontology.Ingestion;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.Tests.ObjectSets;

/// <summary>
/// Callers other than the MCP query tool that embed a caller-supplied string.
/// Each must refuse text longer than <see cref="MaxCharacters"/> before the
/// embedding HTTP request: the in-memory cosine path, <see cref="ObjectSet{T}.SimilarTo"/>,
/// and <see cref="IngestionPipeline{T}"/> when the chunker emits the whole text
/// (a single word longer than the limit is one chunk).
/// </summary>
public sealed class SimilarityQueryLengthLimitTests
{
    /// <summary>Maximum accepted text length. Must match the embedding input limit.</summary>
    public const int MaxCharacters = 4096;

    [Test]
    public async Task InMemoryCosine_QueryAboveLimit_DoesNotEmbed()
    {
        await using var server = LoopbackEmbeddingServer.Start();
        var objects = Seeded(server.Endpoint);
        var text = new string('a', MaxCharacters + 1);

        var thrown = await InvokeAsync(() => objects.ExecuteSimilarityAsync<EmbeddedDoc>(Expression(text)));

        await Assert.That(server.RequestCount).IsEqualTo(0);
        await Assert.That(thrown).IsNotNull();
        await Assert.That(thrown!).IsAssignableTo<ArgumentException>();
    }

    [Test]
    public async Task InMemoryCosine_QueryAtLimit_EmbedsTheFullText()
    {
        await using var server = LoopbackEmbeddingServer.Start();
        var objects = Seeded(server.Endpoint);
        var text = new string('a', MaxCharacters);

        var result = await objects.ExecuteSimilarityAsync<EmbeddedDoc>(Expression(text));

        await Assert.That(server.RequestCount).IsEqualTo(1);
        await Assert.That(server.Bodies[0]).Contains(text);
        await Assert.That(result.Items.Count).IsEqualTo(1);
    }

    [Test]
    public async Task SimilarTo_QueryAboveLimit_DoesNotEmbed()
    {
        await using var server = LoopbackEmbeddingServer.Start();
        var objects = Seeded(server.Endpoint);
        var set = new ObjectSet<EmbeddedDoc>(
            new ActionSubject("notes", nameof(EmbeddedDoc)),
            objects,
            Substitute.For<IActionDispatcher>(),
            Substitute.For<IEventStreamProvider>());
        var text = new string('b', MaxCharacters + 1);

        var thrown = await InvokeAsync(() => set.SimilarTo(text).ExecuteAsync());

        await Assert.That(server.RequestCount).IsEqualTo(0);
        await Assert.That(thrown).IsNotNull();
        await Assert.That(thrown!).IsAssignableTo<ArgumentException>();
    }

    [Test]
    public async Task Ingestion_SingleWordAboveLimit_DoesNotEmbed()
    {
        await using var server = LoopbackEmbeddingServer.Start();
        var embedder = Embedding(server.Endpoint);
        var pipeline = IngestionPipeline<EmbeddedDoc>.Create()
            .Chunk(new FixedSizeChunker())
            .Embed(embedder)
            .Map((chunk, vector) => new EmbeddedDoc(chunk.Content, vector))
            .WriteTo(new InMemoryObjectSetProvider())
            .Build();
        var text = new string('c', MaxCharacters + 1);

        var thrown = await InvokeAsync(() => pipeline.ExecuteAsync([text]));

        await Assert.That(server.RequestCount).IsEqualTo(0);
        await Assert.That(thrown).IsNotNull();
        await Assert.That(thrown!).IsAssignableTo<ArgumentException>();
    }

    private static InMemoryObjectSetProvider Seeded(string endpoint)
    {
        var objects = new InMemoryObjectSetProvider(Embedding(endpoint));
        objects.Seed(new EmbeddedDoc("seed", [1f, 0f]), "seed", nameof(EmbeddedDoc));
        return objects;
    }

    private static SimilarityExpression Expression(string text) =>
        new(new RootExpression(typeof(EmbeddedDoc), nameof(EmbeddedDoc)), text, topK: 5, minRelevance: 0.0);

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

    private sealed class EmbeddedDoc : ISearchable
    {
        public EmbeddedDoc(string id, float[] embedding)
        {
            Id = id;
            Embedding = embedding;
        }

        public string Id { get; }

        public float[] Embedding { get; }
    }
}
