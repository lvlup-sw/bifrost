// Copyright (c) Levelup Software. All rights reserved.

using Bifrost.Ontology.Actions;
using Bifrost.Ontology.Descriptors;

namespace Bifrost.Ontology.Query;

public sealed record ActionConstraintReport(
    ActionDescriptor Action,
    ActionAvailability Availability,
    IReadOnlyList<ConstraintEvaluation> Constraints)
{
    /// <summary>Gets whether every hard constraint is known to be satisfied.</summary>
    public bool IsAvailable => Availability == ActionAvailability.Available;
}
