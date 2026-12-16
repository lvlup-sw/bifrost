using Bifrost.Contracts;

namespace Bifrost.Client;

/// <summary>Identifies one retained work item and one operator decision on it.</summary>
public sealed record WorkDecisionTarget
{
    /// <summary>Gets the versioned job key that owns the work item.</summary>
    public required JobKeyV1 Job { get; init; }

    /// <summary>Gets the allocated work identifier.</summary>
    public required Guid WorkId { get; init; }

    /// <summary>Gets the operator decision identifier that makes retries idempotent.</summary>
    public required Guid DecisionId { get; init; }
}
