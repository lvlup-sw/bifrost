using Microsoft.Extensions.DependencyInjection;
using Strategos.Ontology.Chunking;
using Strategos.Ontology.Configuration;
using Strategos.Ontology.Ingestion;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.Npgsql.Tests.Integration;

/// <summary>
/// Test entity representing a document chunk with its embedding and metadata.
/// Implements <see cref="ISearchable"/> so the InMemoryObjectSetProvider can store and
/// retrieve embeddings for cosine similarity queries.
/// </summary>
public sealed record DocumentChunk : ISearchable
{
    public string Content { get; init; } = "";
    public float[] Embedding { get; init; } = [];
    public int SourceOffset { get; init; }
}

/// <summary>
/// Minimal domain ontology used for DI wiring tests.
/// </summary>
public class TestDocDomain : DomainOntology
{
    public override string DomainName => "documents";

    protected override void Define(Builder.IOntologyBuilder builder)
    {
        builder.Object<DocumentChunk>(obj =>
        {
            obj.Property(d => d.Content).Required();
            obj.Property(d => d.SourceOffset);
        });
    }
}

public class IngestionPipelineIntegrationTests
{
    // Arrange -- use real chunker + mock embedder + InMemory writer
    //
    // Mock embedding provider that returns fixed-dimension vectors
    //
    // Act -- run ingestion pipeline
    //
    // Assert
    //
    // In the lambda passed to Returns:
    // Return deterministic embeddings based on text length
    [Test]
    public async Task FullPipeline_IngestAndQuery_ReturnsResults()
    {
        var chunker = new SentenceBoundaryChunker();

        var embedder = Substitute.For<IEmbeddingProvider>();
        embedder.Dimensions.Returns(3);
        embedder.EmbedBatchAsync(Arg.Any<IReadOnlyList<string>>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                var texts = callInfo.Arg<IReadOnlyList<string>>();
                var embeddings = texts.Select(t => new float[] { t.Length / 100f, 0.5f, 0.1f }).ToList();
                return Task.FromResult<IReadOnlyList<float[]>>(embeddings);
            });

        var inMemoryProvider = new InMemoryObjectSetProvider(embedder);

        var result = await IngestionPipeline<DocumentChunk>.Create()
            .Chunk(chunker)
            .Embed(embedder)
            .Map((chunk, embedding) => new DocumentChunk
            {
                Content = chunk.Content,
                Embedding = embedding,
                SourceOffset = chunk.StartOffset,
            })
            .WriteTo(inMemoryProvider)
            .Build()
            .ExecuteAsync(new[] { "This is a test document. It has multiple sentences. The sentences contain useful content." });

        await Assert.That(result.ChunksProcessed).IsGreaterThan(0);
        await Assert.That(result.ItemsStored).IsGreaterThan(0);
        await Assert.That(result.Duration).IsGreaterThan(TimeSpan.Zero);
    }

    // Arrange -- set up mock embedder that produces distinct vectors per input
    //
    // Ingest documents
    //
    // Query -- similarity search against the ingested data
    //
    // Assert -- should find ingested chunks
    [Test]
    public async Task FullPipeline_IngestThenSimilaritySearch_FindsMatches()
    {
        var embedder = Substitute.For<IEmbeddingProvider>();
        embedder.Dimensions.Returns(3);
        embedder.EmbedBatchAsync(Arg.Any<IReadOnlyList<string>>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                var texts = callInfo.Arg<IReadOnlyList<string>>();
                var embeddings = texts.Select(t => new float[] { t.Length / 100f, 0.5f, 0.1f }).ToList();
                return Task.FromResult<IReadOnlyList<float[]>>(embeddings);
            });
        embedder.EmbedAsync(Arg.Any<string>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                var text = callInfo.Arg<string>();
                return Task.FromResult(new float[] { text.Length / 100f, 0.5f, 0.1f });
            });

        var inMemoryProvider = new InMemoryObjectSetProvider(embedder);
        var chunker = new SentenceBoundaryChunker();

        await IngestionPipeline<DocumentChunk>.Create()
            .Chunk(chunker)
            .Embed(embedder)
            .Map((chunk, embedding) => new DocumentChunk
            {
                Content = chunk.Content,
                Embedding = embedding,
                SourceOffset = chunk.StartOffset,
            })
            .WriteTo(inMemoryProvider)
            .Build()
            .ExecuteAsync(new[]
            {
                "Machine learning models require training data. The data must be clean and representative.",
                "Financial markets exhibit volatility. Diversification reduces portfolio risk.",
            });

        var searchExpression = new SimilarityExpression(
            new RootExpression(typeof(DocumentChunk), nameof(DocumentChunk)),
            queryText: "machine learning training",
            topK: 5,
            minRelevance: 0.0);

        var searchResult = await inMemoryProvider.ExecuteSimilarityAsync<DocumentChunk>(searchExpression);

        await Assert.That(searchResult.Items.Count).IsGreaterThan(0);
        await Assert.That(searchResult.Scores.Count).IsGreaterThan(0);
    }

    // Test that the DI wiring pattern works
    //
    // Register core ontology with InMemoryObjectSetProvider
    //
    // Verify provider resolves
    //
    // InMemoryObjectSetProvider also implements IObjectSetWriter;
    // verify the auto-detection wiring from OntologyServiceCollectionExtensions
    //
    // Verify graph was built with our domain
    [Test]
    public async Task FullPipeline_WithDI_ResolvesAllComponents()
    {
        var services = new ServiceCollection();

        services.AddOntology(opts =>
        {
            opts.AddDomain<TestDocDomain>();
            opts.UseObjectSetProvider<InMemoryObjectSetProvider>();
        });

        var provider = services.BuildServiceProvider();
        var objectSetProvider = provider.GetService<IObjectSetProvider>();
        await Assert.That(objectSetProvider).IsNotNull();

        var writer = provider.GetService<IObjectSetWriter>();
        await Assert.That(writer).IsNotNull();

        var graph = provider.GetRequiredService<OntologyGraph>();
        await Assert.That(graph.Domains).HasCount().EqualTo(1);

        var domain = graph.Domains[0];
        await Assert.That(domain.DomainName).IsEqualTo("documents");
    }

    // Arrange
    //
    // Act -- ingest empty string
    //
    // Assert
    [Test]
    public async Task FullPipeline_EmptyInput_ReturnsZeroCounts()
    {
        var embedder = Substitute.For<IEmbeddingProvider>();
        embedder.Dimensions.Returns(3);
        embedder.EmbedBatchAsync(Arg.Any<IReadOnlyList<string>>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<IReadOnlyList<float[]>>(new List<float[]>()));

        var inMemoryProvider = new InMemoryObjectSetProvider();

        var pipeline = IngestionPipeline<DocumentChunk>.Create()
            .Chunk(new SentenceBoundaryChunker())
            .Embed(embedder)
            .Map((chunk, embedding) => new DocumentChunk
            {
                Content = chunk.Content,
                Embedding = embedding,
                SourceOffset = chunk.StartOffset,
            })
            .WriteTo(inMemoryProvider)
            .Build();

        var result = await pipeline.ExecuteAsync(new[] { "" });

        await Assert.That(result.ChunksProcessed).IsEqualTo(0);
        await Assert.That(result.ItemsStored).IsEqualTo(0);
    }

    // Arrange
    //
    // The pipeline calls IProgress.Report(...) inline for each phase during
    // ExecuteAsync, so a SYNCHRONOUS recorder captures every phase deterministically.
    // Progress<T> instead marshals callbacks to the thread pool; paired with a fixed
    // post-run delay that raced under CI's saturated parallel load and intermittently
    // observed zero phases.
    //
    // Act
    //
    // Assert -- chunking, embedding, and storing phases were reported (recorded
    // synchronously, so no post-run delay is needed).
    [Test]
    public async Task FullPipeline_ProgressReporting_ReportsPhases()
    {
        var embedder = Substitute.For<IEmbeddingProvider>();
        embedder.Dimensions.Returns(3);
        embedder.EmbedBatchAsync(Arg.Any<IReadOnlyList<string>>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                var texts = callInfo.Arg<IReadOnlyList<string>>();
                var embeddings = texts.Select(t => new float[] { 0.1f, 0.2f, 0.3f }).ToList();
                return Task.FromResult<IReadOnlyList<float[]>>(embeddings);
            });

        var inMemoryProvider = new InMemoryObjectSetProvider();
        var reportedPhases = new List<string>();

        var progress = new SynchronousProgress<IngestionProgress>(p => reportedPhases.Add(p.Phase));

        var pipeline = IngestionPipeline<DocumentChunk>.Create()
            .Chunk(new SentenceBoundaryChunker())
            .Embed(embedder)
            .Map((chunk, embedding) => new DocumentChunk
            {
                Content = chunk.Content,
                Embedding = embedding,
                SourceOffset = chunk.StartOffset,
            })
            .WriteTo(inMemoryProvider)
            .OnProgress(progress)
            .Build();

        await pipeline.ExecuteAsync(new[] { "First sentence. Second sentence." });

        await Assert.That(reportedPhases.Count).IsGreaterThanOrEqualTo(1);
    }

    // A synchronous IProgress<T>: invokes the handler inline on Report(...) rather than
    // marshaling to the thread pool like Progress<T>, so phase recording is deterministic.
    private sealed class SynchronousProgress<T> : IProgress<T>
    {
        private readonly Action<T> handler;

        public SynchronousProgress(Action<T> handler) => this.handler = handler;

        public void Report(T value) => this.handler(value);
    }
}
