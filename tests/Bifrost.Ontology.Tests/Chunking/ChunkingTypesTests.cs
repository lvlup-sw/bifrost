using Strategos.Ontology.Chunking;

namespace Strategos.Ontology.Tests.Chunking;

public class StubTextChunker : ITextChunker
{
    // Simple stub: return a single chunk containing all the text
    public IReadOnlyList<TextChunk> Chunk(string text, ChunkOptions? options = null)
    {
        var opts = options ?? new ChunkOptions();
        return [new TextChunk(text, 0, 0, text.Length)];
    }
}

public class ChunkingTypesTests
{
    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task TextChunk_Constructor_SetsAllProperties()
    {
        var chunk = new TextChunk("hello world", 2, 10, 21);

        await Assert.That(chunk.Content).IsEqualTo("hello world");
        await Assert.That(chunk.Index).IsEqualTo(2);
        await Assert.That(chunk.StartOffset).IsEqualTo(10);
        await Assert.That(chunk.EndOffset).IsEqualTo(21);
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task ChunkOptions_Defaults_MaxTokens512OverlapTokens64()
    {
        var options = new ChunkOptions();

        await Assert.That(options.MaxTokens).IsEqualTo(512);
        await Assert.That(options.OverlapTokens).IsEqualTo(64);
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task ChunkOptions_CustomValues_OverridesDefaults()
    {
        var options = new ChunkOptions { MaxTokens = 1024, OverlapTokens = 128 };

        await Assert.That(options.MaxTokens).IsEqualTo(1024);
        await Assert.That(options.OverlapTokens).IsEqualTo(128);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task ITextChunker_Chunk_ReturnsReadOnlyList()
    {
        var chunker = new StubTextChunker();
        var text = "This is some text to chunk.";

        var result = chunker.Chunk(text);

        await Assert.That(result).IsNotNull();
        await Assert.That(result).HasCount().EqualTo(1);
        await Assert.That(result[0].Content).IsEqualTo(text);
        await Assert.That(result[0].Index).IsEqualTo(0);
        await Assert.That(result[0].StartOffset).IsEqualTo(0);
        await Assert.That(result[0].EndOffset).IsEqualTo(text.Length);
    }
}
