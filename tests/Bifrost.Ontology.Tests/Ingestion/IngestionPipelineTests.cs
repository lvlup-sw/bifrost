using System.Threading.Channels;
using Bifrost.Ontology.Chunking;
using Bifrost.Ontology.Embeddings;
using Bifrost.Ontology.Ingestion;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Ontology.Tests.Ingestion;

public sealed record PipelineTestEntity(string Text, float[] Vector);

public class IngestionPipelineTests
{
    private static ITextChunker CreateMockChunker(params TextChunk[] chunks)
    {
        var chunker = Substitute.For<ITextChunker>();
        chunker.Chunk(Arg.Any<string>(), Arg.Any<ChunkOptions?>())
            .Returns(new List<TextChunk>(chunks));
        return chunker;
    }

    private static IEmbeddingProvider CreateMockEmbedder(params float[][] embeddings)
    {
        var embedder = Substitute.For<IEmbeddingProvider>();
        embedder.EmbedBatchAsync(Arg.Any<IReadOnlyList<string>>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<IReadOnlyList<float[]>>(embeddings));
        return embedder;
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task ExecuteAsync_SingleText_ChunksEmbedsMapAndStores()
    {
        var chunker = CreateMockChunker(new TextChunk("hello world", 0, 0, 11));
        var embedder = CreateMockEmbedder([1f, 2f]);
        var writer = Substitute.For<IObjectSetWriter>();

        PipelineTestEntity? captured = null;
        writer.StoreBatchAsync(Arg.Any<IReadOnlyList<PipelineTestEntity>>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                var items = callInfo.Arg<IReadOnlyList<PipelineTestEntity>>();
                if (items.Count > 0)
                {
                    captured = items[0];
                }

                return Task.CompletedTask;
            });

        var pipeline = IngestionPipeline<PipelineTestEntity>.Create()
            .Chunk(chunker)
            .Embed(embedder)
            .Map((chunk, embedding) => new PipelineTestEntity(chunk.Content, embedding))
            .WriteTo(writer)
            .Build();

        var result = await pipeline.ExecuteAsync(["hello world"]);

        await Assert.That(result.ChunksProcessed).IsEqualTo(1);
        await Assert.That(result.ItemsStored).IsEqualTo(1);
        chunker.Received(1).Chunk(Arg.Any<string>(), Arg.Any<ChunkOptions?>());
        await embedder.Received(1).EmbedBatchAsync(Arg.Any<IReadOnlyList<string>>(), Arg.Any<CancellationToken>());
        await writer.Received(1).StoreBatchAsync(Arg.Any<IReadOnlyList<PipelineTestEntity>>(), Arg.Any<CancellationToken>());
        await Assert.That(captured).IsNotNull();
        await Assert.That(captured!.Text).IsEqualTo("hello world");
    }

    // Arrange — each text produces 1 chunk
    //
    // Act
    //
    // Assert
    [Test]
    public async Task ExecuteAsync_MultipleTexts_ProcessesAll()
    {
        var chunker = Substitute.For<ITextChunker>();
        chunker.Chunk("text1", Arg.Any<ChunkOptions?>())
            .Returns(new List<TextChunk> { new("text1", 0, 0, 5) });
        chunker.Chunk("text2", Arg.Any<ChunkOptions?>())
            .Returns(new List<TextChunk> { new("text2", 0, 0, 5) });

        var embedder = Substitute.For<IEmbeddingProvider>();
        embedder.EmbedBatchAsync(Arg.Any<IReadOnlyList<string>>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<IReadOnlyList<float[]>>(new[] { new float[] { 1f }, new float[] { 2f } }));

        var writer = Substitute.For<IObjectSetWriter>();

        var pipeline = IngestionPipeline<PipelineTestEntity>.Create()
            .Chunk(chunker)
            .Embed(embedder)
            .Map((chunk, embedding) => new PipelineTestEntity(chunk.Content, embedding))
            .WriteTo(writer)
            .Build();

        var result = await pipeline.ExecuteAsync(["text1", "text2"]);

        await Assert.That(result.ChunksProcessed).IsEqualTo(2);
        await Assert.That(result.ItemsStored).IsEqualTo(2);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task ExecuteAsync_EmptyInput_ReturnsZeroCounts()
    {
        var chunker = Substitute.For<ITextChunker>();
        var embedder = Substitute.For<IEmbeddingProvider>();
        var writer = Substitute.For<IObjectSetWriter>();

        var pipeline = IngestionPipeline<PipelineTestEntity>.Create()
            .Chunk(chunker)
            .Embed(embedder)
            .Map((chunk, embedding) => new PipelineTestEntity(chunk.Content, embedding))
            .WriteTo(writer)
            .Build();

        var result = await pipeline.ExecuteAsync([]);

        await Assert.That(result.ChunksProcessed).IsEqualTo(0);
        await Assert.That(result.ItemsStored).IsEqualTo(0);
        await Assert.That(result.Duration).IsGreaterThanOrEqualTo(TimeSpan.Zero);
    }

    // Arrange — 2 chunks from 1 text, verify batch call not individual
    //
    // Act
    //
    // Assert — EmbedBatchAsync called, not individual EmbedAsync
    [Test]
    public async Task ExecuteAsync_BatchesEmbeddings_CallsEmbedBatchAsync()
    {
        var chunker = Substitute.For<ITextChunker>();
        chunker.Chunk(Arg.Any<string>(), Arg.Any<ChunkOptions?>())
            .Returns(new List<TextChunk>
            {
                new("chunk1", 0, 0, 6),
                new("chunk2", 1, 7, 13),
            });

        var embedder = Substitute.For<IEmbeddingProvider>();
        embedder.EmbedBatchAsync(Arg.Any<IReadOnlyList<string>>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<IReadOnlyList<float[]>>(new[] { new float[] { 1f }, new float[] { 2f } }));

        var writer = Substitute.For<IObjectSetWriter>();

        var pipeline = IngestionPipeline<PipelineTestEntity>.Create()
            .Chunk(chunker)
            .Embed(embedder)
            .Map((chunk, embedding) => new PipelineTestEntity(chunk.Content, embedding))
            .WriteTo(writer)
            .Build();

        await pipeline.ExecuteAsync(["some long text"]);

        await embedder.Received(1).EmbedBatchAsync(Arg.Any<IReadOnlyList<string>>(), Arg.Any<CancellationToken>());
        await embedder.DidNotReceive().EmbedAsync(Arg.Any<string>(), Arg.Any<CancellationToken>());
    }

    // Arrange
    //
    // Act
    //
    // Assert — at least one progress report should have been made
    [Test]
    public async Task ExecuteAsync_ReportsProgress_WhenProgressProvided()
    {
        var chunker = CreateMockChunker(new TextChunk("chunk1", 0, 0, 6));
        var embedder = CreateMockEmbedder([1f, 2f]);
        var writer = Substitute.For<IObjectSetWriter>();

        var reports = new List<IngestionProgress>();
        var progress = Substitute.For<IProgress<IngestionProgress>>();
        progress.When(p => p.Report(Arg.Any<IngestionProgress>()))
            .Do(callInfo => reports.Add(callInfo.Arg<IngestionProgress>()));

        var pipeline = IngestionPipeline<PipelineTestEntity>.Create()
            .Chunk(chunker)
            .Embed(embedder)
            .Map((chunk, embedding) => new PipelineTestEntity(chunk.Content, embedding))
            .WriteTo(writer)
            .OnProgress(progress)
            .Build();

        await pipeline.ExecuteAsync(["hello"]);

        await Assert.That(reports.Count).IsGreaterThanOrEqualTo(1);
    }

    // Arrange — 1 text with 3 chunks
    //
    // Act
    //
    // Assert
    [Test]
    public async Task ExecuteAsync_ReturnsCorrectResult_ChunksAndItemCounts()
    {
        var chunker = Substitute.For<ITextChunker>();
        chunker.Chunk(Arg.Any<string>(), Arg.Any<ChunkOptions?>())
            .Returns(new List<TextChunk>
            {
                new("a", 0, 0, 1),
                new("b", 1, 2, 3),
                new("c", 2, 4, 5),
            });

        var embedder = Substitute.For<IEmbeddingProvider>();
        embedder.EmbedBatchAsync(Arg.Any<IReadOnlyList<string>>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult<IReadOnlyList<float[]>>(new[] { new float[] { 1f }, new float[] { 2f }, new float[] { 3f } }));

        var writer = Substitute.For<IObjectSetWriter>();

        var pipeline = IngestionPipeline<PipelineTestEntity>.Create()
            .Chunk(chunker)
            .Embed(embedder)
            .Map((chunk, embedding) => new PipelineTestEntity(chunk.Content, embedding))
            .WriteTo(writer)
            .Build();

        var result = await pipeline.ExecuteAsync(["some text"]);

        await Assert.That(result.ChunksProcessed).IsEqualTo(3);
        await Assert.That(result.ItemsStored).IsEqualTo(3);
        await Assert.That(result.Duration).IsGreaterThanOrEqualTo(TimeSpan.Zero);
    }

    // Arrange — F6: when WriteTo(writer, descriptorName) is used, the pipeline
    // must dispatch through the explicit-name StoreBatchAsync overload so that
    // multi-registered domain types land in the correct descriptor partition.
    //
    // Act
    //
    // Assert — explicit-name overload invoked with "trading_documents", default overload NOT invoked
    [Test]
    public async Task IngestionPipeline_WriteToWithDescriptorName_CallsExplicitStoreBatchAsync()
    {
        var chunker = CreateMockChunker(new TextChunk("hello world", 0, 0, 11));
        var embedder = CreateMockEmbedder([1f, 2f]);
        var writer = Substitute.For<IObjectSetWriter>();

        var pipeline = IngestionPipeline<PipelineTestEntity>.Create()
            .Chunk(chunker)
            .Embed(embedder)
            .Map((chunk, embedding) => new PipelineTestEntity(chunk.Content, embedding))
            .WriteTo(writer, "trading_documents")
            .Build();

        await pipeline.ExecuteAsync(["hello world"]);

        await writer.Received(1).StoreBatchAsync(
            "trading_documents",
            Arg.Any<IReadOnlyList<PipelineTestEntity>>(),
            Arg.Any<CancellationToken>());
        await writer.DidNotReceive().StoreBatchAsync(
            Arg.Any<IReadOnlyList<PipelineTestEntity>>(),
            Arg.Any<CancellationToken>());
    }

    // Arrange — regression guard: when WriteTo(writer) (no descriptor name) is
    // used, the pipeline must continue to dispatch through the default
    // StoreBatchAsync overload (conventional descriptor resolution).
    //
    // Act
    //
    // Assert — default overload invoked, explicit-name overload NOT invoked
    [Test]
    public async Task IngestionPipeline_WriteToWithoutDescriptorName_CallsDefaultStoreBatchAsync()
    {
        var chunker = CreateMockChunker(new TextChunk("hello world", 0, 0, 11));
        var embedder = CreateMockEmbedder([1f, 2f]);
        var writer = Substitute.For<IObjectSetWriter>();

        var pipeline = IngestionPipeline<PipelineTestEntity>.Create()
            .Chunk(chunker)
            .Embed(embedder)
            .Map((chunk, embedding) => new PipelineTestEntity(chunk.Content, embedding))
            .WriteTo(writer)
            .Build();

        await pipeline.ExecuteAsync(["hello world"]);

        await writer.Received(1).StoreBatchAsync(
            Arg.Any<IReadOnlyList<PipelineTestEntity>>(),
            Arg.Any<CancellationToken>());
        await writer.DidNotReceive().StoreBatchAsync(
            Arg.Any<string>(),
            Arg.Any<IReadOnlyList<PipelineTestEntity>>(),
            Arg.Any<CancellationToken>());
    }

    [Test]
    public async Task ExecuteAsync_SuspendingSourceUnderSynchronizationContext_DoesNotResumeOnIt()
    {
        var source = Channel.CreateUnbounded<string>();
        var pipeline = IngestionPipeline<PipelineTestEntity>.Create()
            .Chunk(CreateMockChunker(new TextChunk("hello", 0, 0, 5)))
            .Embed(CreateMockEmbedder([1f]))
            .Map((chunk, embedding) => new PipelineTestEntity(chunk.Content, embedding))
            .WriteTo(Substitute.For<IObjectSetWriter>())
            .Build();
        var context = new PostCountingContext();
        var previous = SynchronizationContext.Current;
        SynchronizationContext.SetSynchronizationContext(context);
        var run = pipeline.ExecuteAsync(source.Reader.ReadAllAsync());
        SynchronizationContext.SetSynchronizationContext(previous);
        await Assert.That(source.Writer.TryWrite("hello")).IsTrue();
        source.Writer.Complete();

        var result = await run;

        await Assert.That(result.ChunksProcessed).IsEqualTo(1);
        await Assert.That(context.Posts).IsEqualTo(0);
    }

    private sealed class PostCountingContext : SynchronizationContext
    {
        private int _posts;

        public int Posts => Volatile.Read(ref _posts);

        public override void Post(SendOrPostCallback d, object? state)
        {
            Interlocked.Increment(ref _posts);
            ThreadPool.QueueUserWorkItem(_ => d(state));
        }
    }
}
