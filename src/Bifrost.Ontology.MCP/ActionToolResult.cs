using System.Text.Json.Serialization;

using Bifrost.Ontology.Actions;

namespace Bifrost.Ontology.MCP;

/// <summary>
/// Result of an ontology action execution.
/// </summary>
public sealed record ActionToolResult(
    IReadOnlyList<ActionResult> Results,
    [property: JsonPropertyName("_meta")] ResponseMeta Meta);
