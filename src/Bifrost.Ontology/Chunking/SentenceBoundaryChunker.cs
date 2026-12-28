using static Bifrost.Ontology.Chunking.ChunkingUtilities;

namespace Bifrost.Ontology.Chunking;

/// <summary>
/// Splits text into chunks at sentence boundaries (., !, ? followed by whitespace or end of text).
/// Falls back to word-boundary splitting for single sentences that exceed MaxTokens.
/// </summary>
public sealed class SentenceBoundaryChunker : ITextChunker
{
    // If total word count fits in a single chunk, return as-is
    //
    // Accumulate sentences until adding the next would exceed maxWords
    //
    // If we only got one sentence and it exceeds maxWords, fall back to word splitting
    //
    // Apply overlap: move sentenceIndex back to include trailing sentences

    /// <inheritdoc />
    public IReadOnlyList<TextChunk> Chunk(string text, ChunkOptions? options = null)
    {
        if (string.IsNullOrEmpty(text))
        {
            return [];
        }

        options ??= new ChunkOptions();

        var maxWords = TokensToMaxWords(options.MaxTokens);
        var overlapWords = (int)(options.OverlapTokens / TokensPerWord);

        var sentences = SplitSentenceRanges(text, out var totalWords);

        if (sentences.Count == 0)
        {
            return [];
        }

        if (totalWords <= maxWords)
        {
            return [new TextChunk(text, 0, 0, text.Length)];
        }

        var chunks = new List<TextChunk>();
        var sentenceIndex = 0;
        var chunkIndex = 0;

        while (sentenceIndex < sentences.Count)
        {
            var currentWords = 0;
            var startSentenceIndex = sentenceIndex;

            while (sentenceIndex < sentences.Count)
            {
                var sentenceWordCount = sentences[sentenceIndex].WordCount;

                if (currentWords > 0 && currentWords + sentenceWordCount > maxWords)
                {
                    break;
                }

                currentWords += sentenceWordCount;
                sentenceIndex++;
            }

            if (sentenceIndex == startSentenceIndex + 1 && currentWords > maxWords)
            {
                var sentence = sentences[startSentenceIndex];
                var sentenceContent = text.Substring(sentence.Offset, sentence.Length);
                var wordChunks = SplitByWords(sentenceContent, sentence.Offset, maxWords, chunkIndex);
                chunks.AddRange(wordChunks);
                chunkIndex += wordChunks.Count;
            }
            else
            {
                var startOffset = sentences[startSentenceIndex].Offset;
                var lastSentence = sentences[sentenceIndex - 1];
                var endOffset = lastSentence.Offset + lastSentence.Length;
                var content = text[startOffset..endOffset];

                chunks.Add(new TextChunk(content, chunkIndex, startOffset, endOffset));
                chunkIndex++;
            }

            if (overlapWords <= 0 || sentenceIndex >= sentences.Count)
            {
                continue;
            }

            sentenceIndex = RewindSentenceIndexForOverlap(sentences, startSentenceIndex, sentenceIndex, overlapWords);
        }

        return chunks;
    }

    private static int RewindSentenceIndexForOverlap(
        List<SentenceRange> sentences,
        int startSentenceIndex,
        int sentenceIndex,
        int overlapWords)
    {
        var overlapWordCount = 0;
        var overlapSentenceIndex = sentenceIndex - 1;

        while (overlapSentenceIndex >= startSentenceIndex)
        {
            overlapWordCount += sentences[overlapSentenceIndex].WordCount;

            if (overlapWordCount >= overlapWords)
            {
                break;
            }

            overlapSentenceIndex--;
        }

        return overlapSentenceIndex > startSentenceIndex ? overlapSentenceIndex : sentenceIndex;
    }

    private static List<SentenceRange> SplitSentenceRanges(string text, out int totalWords)
    {
        var ranges = new List<SentenceRange>();
        var span = text.AsSpan();
        var sumWords = 0;
        var start = SkipWhitespace(text, 0);

        for (var i = start; i < text.Length; i++)
        {
            if (!IsSentenceTerminator(text[i]) || (i + 1 < text.Length && !char.IsWhiteSpace(text[i + 1])))
            {
                continue;
            }

            var length = i + 1 - start;
            var words = CountWords(span.Slice(start, length));
            sumWords += words;
            ranges.Add(new SentenceRange(start, length, words));

            start = SkipWhitespace(text, i + 1);
            i = start - 1;
        }

        if (start < text.Length)
        {
            var length = text.Length - start;
            var words = CountWords(span.Slice(start, length));
            sumWords += words;
            ranges.Add(new SentenceRange(start, length, words));
        }

        totalWords = sumWords;
        return ranges;
    }

    private static int SkipWhitespace(string text, int index)
    {
        while (index < text.Length && char.IsWhiteSpace(text[index]))
        {
            index++;
        }

        return index;
    }

    // Skip leading whitespace
    //
    // Move past the sentence and any trailing whitespace
    //
    // If there's remaining text without a sentence terminator, include it
    internal static List<SentenceSpan> SplitSentences(string text)
    {
        ArgumentNullException.ThrowIfNull(text);
        var ranges = SplitSentenceRanges(text, out _);
        var sentences = new List<SentenceSpan>(ranges.Count);
        for (var i = 0; i < ranges.Count; i++)
        {
            var range = ranges[i];
            sentences.Add(new SentenceSpan(text.Substring(range.Offset, range.Length), range.Offset));
        }

        return sentences;
    }

    private readonly record struct SentenceRange(int Offset, int Length, int WordCount);

    private static bool IsSentenceTerminator(char c) =>
        c is '.' or '!' or '?';

    private static List<TextChunk> SplitByWords(
        string text,
        int baseOffset,
        int maxWords,
        int startChunkIndex)
    {
        var chunks = new List<TextChunk>();
        var words = SplitWordSpans(text);

        var wordIndex = 0;
        var chunkIndex = startChunkIndex;

        while (wordIndex < words.Count)
        {
            var endWordIndex = Math.Min(wordIndex + maxWords, words.Count);

            var startOff = words[wordIndex].Offset;
            var lastWord = words[endWordIndex - 1];
            var endOff = lastWord.Offset + lastWord.Length;

            var content = text[startOff..endOff];
            chunks.Add(new TextChunk(content, chunkIndex, baseOffset + startOff, baseOffset + endOff));

            chunkIndex++;
            wordIndex = endWordIndex;
        }

        return chunks;
    }

    internal readonly record struct SentenceSpan(string Content, int Offset);
}
