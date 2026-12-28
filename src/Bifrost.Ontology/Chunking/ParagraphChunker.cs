using static Bifrost.Ontology.Chunking.ChunkingUtilities;

namespace Bifrost.Ontology.Chunking;

/// <summary>
/// Splits text into chunks at paragraph boundaries (double newlines).
/// Delegates to <see cref="SentenceBoundaryChunker"/> for paragraphs that exceed MaxTokens.
/// </summary>
public sealed class ParagraphChunker : ITextChunker
{
    private readonly SentenceBoundaryChunker _sentenceChunker;

    /// <summary>
    /// Initializes a new instance of the <see cref="ParagraphChunker"/> class.
    /// </summary>
    /// <param name="sentenceChunker">
    /// Optional sentence boundary chunker for fallback splitting.
    /// If null, a new instance is created internally.
    /// </param>
    public ParagraphChunker(SentenceBoundaryChunker? sentenceChunker = null)
    {
        _sentenceChunker = sentenceChunker ?? new SentenceBoundaryChunker();
    }

    // If total word count fits in a single chunk, return as-is
    //
    // Accumulate paragraphs until adding the next would exceed maxWords
    //
    // If a single paragraph exceeds maxWords, delegate to sentence chunker

    /// <inheritdoc />
    public IReadOnlyList<TextChunk> Chunk(string text, ChunkOptions? options = null)
    {
        if (string.IsNullOrEmpty(text))
        {
            return [];
        }

        options ??= new ChunkOptions();

        var maxWords = TokensToMaxWords(options.MaxTokens);

        var paragraphs = SplitParagraphs(text, out var totalWords);

        if (paragraphs.Count == 0)
        {
            return [];
        }

        if (totalWords <= maxWords)
        {
            return [new TextChunk(text, 0, 0, text.Length)];
        }

        var chunks = new List<TextChunk>();
        var paragraphIndex = 0;
        var chunkIndex = 0;

        while (paragraphIndex < paragraphs.Count)
        {
            var currentWords = 0;
            var startParagraphIndex = paragraphIndex;

            while (paragraphIndex < paragraphs.Count)
            {
                var paraWordCount = paragraphs[paragraphIndex].WordCount;

                if (currentWords > 0 && currentWords + paraWordCount > maxWords)
                {
                    break;
                }

                currentWords += paraWordCount;
                paragraphIndex++;
            }

            if (paragraphIndex == startParagraphIndex + 1 && currentWords > maxWords)
            {
                AppendOversizedParagraphChunks(text, paragraphs[startParagraphIndex], options, chunks, ref chunkIndex);
            }
            else
            {
                var startOffset = paragraphs[startParagraphIndex].Offset;
                var lastPara = paragraphs[paragraphIndex - 1];
                var endOffset = lastPara.Offset + lastPara.Length;
                var content = text[startOffset..endOffset];

                chunks.Add(new TextChunk(content, chunkIndex, startOffset, endOffset));
                chunkIndex++;
            }
        }

        return chunks;
    }

    private void AppendOversizedParagraphChunks(
        string text,
        ParagraphSpan para,
        ChunkOptions options,
        List<TextChunk> chunks,
        ref int chunkIndex)
    {
        var paraContent = text.Substring(para.Offset, para.Length);
        var subChunks = _sentenceChunker.Chunk(paraContent, options);

        foreach (var subChunk in subChunks)
        {
            chunks.Add(new TextChunk(
                subChunk.Content,
                chunkIndex,
                para.Offset + subChunk.StartOffset,
                para.Offset + subChunk.EndOffset));
            chunkIndex++;
        }
    }

    // Find the start of the paragraph (skip leading paragraph separators)
    //
    // Find the end of this paragraph (look for \n\n or \r\n\r\n)
    //
    // Skip past the paragraph separator
    private static List<ParagraphSpan> SplitParagraphs(string text, out int totalWords)
    {
        var paragraphs = new List<ParagraphSpan>();
        var span = text.AsSpan();
        var sumWords = 0;
        var i = 0;

        while (i < text.Length)
        {
            var paragraphStart = i;
            var paragraphEnd = FindParagraphEnd(text, i);

            if (paragraphEnd > paragraphStart)
            {
                var length = paragraphEnd - paragraphStart;
                var words = CountWords(span.Slice(paragraphStart, length));
                sumWords += words;
                paragraphs.Add(new ParagraphSpan(paragraphStart, length, words));
            }

            i = SkipParagraphSeparator(text, paragraphEnd);
        }

        totalWords = sumWords;
        return paragraphs;
    }

    private static int FindParagraphEnd(string text, int start)
    {
        var i = start;

        while (i < text.Length)
        {
            if (text[i] == '\n' && i + 1 < text.Length && text[i + 1] == '\n')
            {
                return i;
            }

            if (text[i] == '\r' && i + 1 < text.Length && text[i + 1] == '\n' &&
                i + 2 < text.Length && text[i + 2] == '\r' && i + 3 < text.Length && text[i + 3] == '\n')
            {
                return i;
            }

            i++;
        }

        return text.Length;
    }

    // Skip \r\n\r\n
    //
    // Skip \n\n
    private static int SkipParagraphSeparator(string text, int i)
    {
        if (i >= text.Length)
        {
            return i;
        }

        if (i + 3 < text.Length && text[i] == '\r' && text[i + 1] == '\n' &&
            text[i + 2] == '\r' && text[i + 3] == '\n')
        {
            return i + 4;
        }

        if (i + 1 < text.Length && text[i] == '\n' && text[i + 1] == '\n')
        {
            return i + 2;
        }

        return i;
    }

    private readonly record struct ParagraphSpan(int Offset, int Length, int WordCount);
}
