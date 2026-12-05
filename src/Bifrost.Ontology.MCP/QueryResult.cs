using System.Text.Json.Serialization;

namespace Strategos.Ontology.MCP;

/// <summary>
/// Result of an ontology query operation.
/// </summary>
public record QueryResult(
    string ObjectType,
    IReadOnlyList<object> Items,
    [property: JsonPropertyName("_meta")] ResponseMeta Meta) : QueryResultUnion
{
    public string? Filter { get; init; }
    public string? TraverseLink { get; init; }
    public string? InterfaceName { get; init; }
    public string? Include { get; init; }

    /// <summary>The ordered exact direct links requested for a scoped structural query.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public IReadOnlyList<string>? LinkPath { get; init; }

    /// <summary>The optional second named direct link used by the scoped structural query.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? ThenTraverseLink { get; init; }

    /// <summary>The scoped structural predicate on the selected direct link target.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? TargetFilter { get; init; }

    /// <summary>One bounded direct link from the single selected source, when requested.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public LinkedObjectPage? LinkedObjects { get; init; }

    /// <summary>
    /// <c>true</c> when the query matched more items than one page
    /// (<see cref="OntologyQueryTool.MaxPageSize"/>) holds.
    /// </summary>
    [JsonPropertyName("truncated")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public bool Truncated { get; init; }

    /// <summary>
    /// Opaque continuation cursor for the next page when <see cref="Truncated"/> is
    /// <c>true</c>; pass it back as the query's <c>cursor</c>. <c>null</c> on the last page,
    /// and on page <see cref="OntologyQueryTool.MaxPageCount"/>, past which a query is
    /// narrowed rather than paged.
    /// </summary>
    [JsonPropertyName("nextCursor")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? NextCursor { get; init; }
}
