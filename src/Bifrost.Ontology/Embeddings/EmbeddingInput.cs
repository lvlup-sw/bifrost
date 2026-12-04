using System.Runtime.CompilerServices;

namespace Strategos.Ontology.Embeddings;

/// <summary>
/// The limit on a single text handed to an <see cref="IEmbeddingProvider"/>.
/// </summary>
public static class EmbeddingInput
{
    /// <summary>
    /// The maximum length of one embedding input, in UTF-16 code units (<see cref="string.Length"/>).
    /// Similarity query text, the MCP <c>semanticQuery</c> argument and every text sent by the
    /// OpenAI-compatible provider are refused above this length.
    /// </summary>
    public const int MaxCharacters = 4096;

    /// <summary>
    /// Throws when <paramref name="text"/> is <c>null</c> or longer than <see cref="MaxCharacters"/>.
    /// </summary>
    /// <param name="text">The text to embed.</param>
    /// <param name="paramName">The caller's parameter name, reported on the exception.</param>
    /// <exception cref="ArgumentNullException"><paramref name="text"/> is <c>null</c>.</exception>
    /// <exception cref="ArgumentException"><paramref name="text"/> is longer than <see cref="MaxCharacters"/>.</exception>
    public static void ThrowIfTooLong(string text, [CallerArgumentExpression(nameof(text))] string? paramName = null)
    {
        ArgumentNullException.ThrowIfNull(text, paramName);

        if (text.Length > MaxCharacters)
        {
            throw new ArgumentException(
                $"Embedding input is {text.Length} characters; the maximum is {MaxCharacters}.",
                paramName);
        }
    }
}
