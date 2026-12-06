using Bifrost.Ontology.Descriptors;

namespace Bifrost.Ontology;

public sealed record WorkflowChain(
    string WorkflowName,
    ObjectTypeDescriptor ConsumedType,
    ObjectTypeDescriptor ProducedType);
