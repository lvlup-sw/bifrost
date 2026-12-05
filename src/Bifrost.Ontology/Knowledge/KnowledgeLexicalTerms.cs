namespace Strategos.Ontology.Knowledge;

internal static class KnowledgeLexicalTerms
{
    internal static IEnumerable<string> Read(string? text)
    {
        if (string.IsNullOrEmpty(text))
        {
            yield break;
        }

        var start = 0;
        for (var index = 0; index < text.Length; index++)
        {
            if (char.IsLetterOrDigit(text[index]))
            {
                continue;
            }

            if (index > start)
            {
                yield return text[start..index];
            }

            start = index + 1;
        }

        if (text.Length > start)
        {
            yield return text[start..];
        }
    }
}
