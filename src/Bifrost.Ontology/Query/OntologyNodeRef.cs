namespace Bifrost.Ontology.Query;

/// <summary>
/// Domain-qualified reference to an ontology node. <see cref="Domain"/> and
/// <see cref="ObjectTypeName"/> together identify the object type. The
/// optional <see cref="Key"/> narrows the reference to one instance.
/// </summary>
public sealed record OntologyNodeRef
{
    /// <summary>Domain that owns the object type.</summary>
    public required string Domain { get; init; }

    /// <summary>Simple object type name within the domain.</summary>
    public required string ObjectTypeName { get; init; }

    /// <summary>Optional instance key.</summary>
    public string? Key { get; init; }
}
