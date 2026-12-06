using Bifrost.Ontology.Descriptors;

namespace Bifrost.Ontology.Query;

public sealed record PostconditionTrace(
    string ActionName,
    ActionPostcondition Postcondition,
    string? AffectedObjectType = null);
