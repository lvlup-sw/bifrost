using Bifrost.Ontology.Descriptors;

namespace Bifrost.Ontology;

public sealed record LinkTraversalResult(
    ObjectTypeDescriptor ObjectType,
    string LinkName,
    int Depth,
    string? Description = null);
