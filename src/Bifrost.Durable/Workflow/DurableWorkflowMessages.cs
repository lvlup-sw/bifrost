using Bifrost.Execution.Continuation;

using Wolverine;

namespace Bifrost.Durable.Workflow;

/// <summary>A persisted wake for an existing immutable admission intent.</summary>
public sealed record DurableAdmissionMessage(DispatchAddress Address, DateTimeOffset? WakeAt = null, Guid? WakeToken = null)
{
    /// <summary>The committed work whose released capacity permits a new fair selection.</summary>
    public Guid? ReleasedWorkId { get; init; }
}

/// <summary>Identifies a committed outcome revision for the coordinator.</summary>
public sealed record DurableOutcomeMessage(OutcomeNotification Notification);

/// <summary>Receives one durable admission wake.</summary>
public static class DurableAdmissionHandler
{
    /// <summary>Runs one dispatcher transaction.</summary>
    public static Task Handle(
        DurableAdmissionMessage message, DurableDispatcher dispatcher, IMessageContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(dispatcher);
        return dispatcher.DispatchNextAsync(message, context.Envelope, cancellationToken);
    }
}

/// <summary>Receives a committed outcome notice.</summary>
public static class DurableOutcomeHandler
{
    /// <summary>Runs one coordinator continuation transaction.</summary>
    public static Task Handle(
        DurableOutcomeMessage message, DurableCoordinator coordinator, IMessageContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(coordinator);
        return coordinator.ResumeAsync(message.Notification, context.Envelope, cancellationToken);
    }
}
