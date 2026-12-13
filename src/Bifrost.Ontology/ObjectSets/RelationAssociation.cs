namespace Bifrost.Ontology.ObjectSets;

/// <summary>
/// Names the association object that backs an attributed relation.
/// </summary>
/// <remarks>
/// <see cref="IObjectSetWriter.UnrelateAsync(RelateRequest, RelationAssociation, System.Threading.CancellationToken)"/>
/// removes the relation row whose association id is <see cref="Id"/> and the association object stored
/// under <see cref="Descriptor"/>.
/// </remarks>
public sealed record RelationAssociation
{
    /// <summary>Descriptor name of the association object type.</summary>
    public required string Descriptor { get; init; }

    /// <summary>Projected id of the association object.</summary>
    public required string Id { get; init; }
}
