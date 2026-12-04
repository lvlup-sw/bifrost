namespace Strategos.Ontology.MCP;

/// <summary>One bounded page of visible objects reached through a declared direct link.</summary>
public sealed record LinkedObjectPage(
    string Domain, string ObjectType, IReadOnlyList<object> Items, bool Truncated);
