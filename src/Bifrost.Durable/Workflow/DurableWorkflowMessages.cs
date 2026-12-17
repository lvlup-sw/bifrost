using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

/// <summary>A persisted wake for an existing immutable admission intent.</summary>
public sealed record DurableAdmissionMessage(DispatchAddress Address, DateTimeOffset? WakeAt = null, Guid? WakeToken = null)
{
    /// <summary>The committed work whose released capacity permits a new fair selection.</summary>
    public Guid? ReleasedWorkId { get; init; }
}

/// <summary>Identifies a committed outcome revision for the coordinator.</summary>
public sealed record DurableOutcomeMessage(OutcomeNotification Notification);
