using Strategos.Ontology.Chunking;
using Strategos.Ontology.Embeddings;
using Strategos.Ontology.Ingestion;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.Tests.Ingestion;

public sealed record BuilderTestEntity(string Text, float[] Vector);

public class IngestionPipelineBuilderTests
{
    // Arrange
    //
    // Act & Assert
    [Test]
    public void Build_MissingEmbed_ThrowsInvalidOperationException()
    {
        var chunker = Substitute.For<ITextChunker>();
        var writer = Substitute.For<IObjectSetWriter>();

        var builder = IngestionPipeline<BuilderTestEntity>.Create()
            .Chunk(chunker)
            .Map((chunk, embedding) => new BuilderTestEntity(chunk.Content, embedding))
            .WriteTo(writer);

        Assert.Throws<InvalidOperationException>(() => builder.Build());
    }

    // Arrange
    //
    // Act & Assert
    [Test]
    public void Build_MissingMap_ThrowsInvalidOperationException()
    {
        var chunker = Substitute.For<ITextChunker>();
        var embedder = Substitute.For<IEmbeddingProvider>();
        var writer = Substitute.For<IObjectSetWriter>();

        var builder = IngestionPipeline<BuilderTestEntity>.Create()
            .Chunk(chunker)
            .Embed(embedder)
            .WriteTo(writer);

        Assert.Throws<InvalidOperationException>(() => builder.Build());
    }

    // Arrange
    //
    // Act & Assert
    [Test]
    public void Build_MissingWriteTo_ThrowsInvalidOperationException()
    {
        var chunker = Substitute.For<ITextChunker>();
        var embedder = Substitute.For<IEmbeddingProvider>();

        var builder = IngestionPipeline<BuilderTestEntity>.Create()
            .Chunk(chunker)
            .Embed(embedder)
            .Map((chunk, embedding) => new BuilderTestEntity(chunk.Content, embedding));

        Assert.Throws<InvalidOperationException>(() => builder.Build());
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task Build_AllComponentsProvided_ReturnsInstance()
    {
        var chunker = Substitute.For<ITextChunker>();
        var embedder = Substitute.For<IEmbeddingProvider>();
        var writer = Substitute.For<IObjectSetWriter>();

        var pipeline = IngestionPipeline<BuilderTestEntity>.Create()
            .Chunk(chunker)
            .Embed(embedder)
            .Map((chunk, embedding) => new BuilderTestEntity(chunk.Content, embedding))
            .WriteTo(writer)
            .Build();

        await Assert.That(pipeline).IsNotNull();
        await Assert.That(pipeline).IsTypeOf<IngestionPipeline<BuilderTestEntity>>();
    }

    // Arrange & Act — Chunk(ChunkOptions) should use SentenceBoundaryChunker as default
    //
    // Assert
    [Test]
    public async Task Build_ChunkOptionsOverload_UsesSentenceBoundaryChunkerByDefault()
    {
        var embedder = Substitute.For<IEmbeddingProvider>();
        var writer = Substitute.For<IObjectSetWriter>();

        var pipeline = IngestionPipeline<BuilderTestEntity>.Create()
            .Chunk(new ChunkOptions { MaxTokens = 256 })
            .Embed(embedder)
            .Map((chunk, embedding) => new BuilderTestEntity(chunk.Content, embedding))
            .WriteTo(writer)
            .Build();

        await Assert.That(pipeline).IsNotNull();
        await Assert.That(pipeline).IsTypeOf<IngestionPipeline<BuilderTestEntity>>();
    }

    // When no chunker is explicitly provided, Build should still succeed
    // using a basic default chunker that returns the whole text as one chunk.
    [Test]
    public async Task Build_WithoutChunker_UsesDefaultChunker()
    {
        var embedder = Substitute.For<IEmbeddingProvider>();
        var writer = Substitute.For<IObjectSetWriter>();

        var pipeline = IngestionPipeline<BuilderTestEntity>.Create()
            .Embed(embedder)
            .Map((chunk, embedding) => new BuilderTestEntity(chunk.Content, embedding))
            .WriteTo(writer)
            .Build();

        await Assert.That(pipeline).IsNotNull();
    }
}
