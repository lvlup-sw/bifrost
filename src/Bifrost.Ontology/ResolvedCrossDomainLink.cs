using Bifrost.Ontology.Descriptors;

namespace Bifrost.Ontology;

public sealed record ResolvedCrossDomainLink(
    string Name,
    string SourceDomain,
    ObjectTypeDescriptor SourceObjectType,
    string TargetDomain,
    ObjectTypeDescriptor TargetObjectType,
    LinkCardinality Cardinality,
    string? Description = null);
