using System.Text;

namespace Bifrost.Ontology.Npgsql.Internal;

/// <summary>
/// Maps CLR type names to PostgreSQL-friendly snake_case identifiers.
/// </summary>
internal static class TypeMapper
{
    // Insert underscore before an uppercase letter that is preceded by a lowercase letter,
    // or that starts a new word after an acronym (e.g., "HTTPClient" -> "http_client").

    /// <summary>
    /// Converts a PascalCase type name to snake_case.
    /// Examples: "DocumentChunk" -> "document_chunk", "HTTPClient" -> "http_client".
    /// </summary>
    internal static string ToSnakeCase(string typeName)
    {
        if (string.IsNullOrEmpty(typeName))
        {
            return typeName;
        }

        var sb = new StringBuilder();
        for (var i = 0; i < typeName.Length; i++)
        {
            var c = typeName[i];
            if (!char.IsUpper(c))
            {
                sb.Append(c);
                continue;
            }

            if (RequiresLeadingUnderscore(typeName, i))
            {
                sb.Append('_');
            }

            sb.Append(char.ToLowerInvariant(c));
        }

        return sb.ToString();
    }

    private static bool RequiresLeadingUnderscore(string typeName, int index)
    {
        if (index <= 0)
        {
            return false;
        }

        if (char.IsLower(typeName[index - 1]))
        {
            return true;
        }

        return char.IsUpper(typeName[index - 1])
            && index + 1 < typeName.Length
            && char.IsLower(typeName[index + 1]);
    }
}
