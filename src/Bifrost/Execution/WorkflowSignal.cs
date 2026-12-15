namespace Bifrost.Execution;

/// <summary>Names one external signal delivery to a workflow run, on the local or the durable runtime.</summary>
/// <remarks>The runtime checks the values when it delivers the signal.</remarks>
public sealed record WorkflowSignal
{
    /// <summary>Gets the signal name that the workflow declares.</summary>
    public required string Name { get; init; }

    /// <summary>Gets the payload schema that the workflow declares for the signal.</summary>
    public required string PayloadSchema { get; init; }

    /// <summary>Gets the caller key that makes a repeated delivery a duplicate.</summary>
    public required string DeliveryKey { get; init; }
}

/// <summary>One versioned payload contract shared by a workflow wait and every sender.</summary>
public sealed class WorkflowSignal<TPayload>
{
    /// <summary>Binds the external signal name to its portable schema and positive wire version.</summary>
    public WorkflowSignal(string name, Services.Routes.MessageContract<TPayload> contract)
    {
        ArgumentNullException.ThrowIfNull(contract);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(contract.Version, nameof(contract));
        this.Name = Services.PortableIdentity.RequireIdentifier(name);
        _ = Services.PortableIdentity.RequireIdentifier(contract.Schema);
        this.Contract = contract;
    }

    /// <summary>Gets the stable external signal name.</summary>
    public string Name { get; }

    /// <summary>Gets the payload schema and wire version declared by the catalog.</summary>
    public Services.Routes.MessageContract<TPayload> Contract { get; }
}

/// <summary>How the runtime handled a signal delivery.</summary>
public enum WorkflowSignalDisposition
{
    /// <summary>The payload was retained for a future wait.</summary>
    Buffered,

    /// <summary>The active wait consumed this payload.</summary>
    Consumed,

    /// <summary>The same delivery and payload were already recorded.</summary>
    Duplicate,

    /// <summary>The run can no longer accept the signal.</summary>
    Ignored,

    /// <summary>The delivery conflicts with an existing payload or the declared schema.</summary>
    Conflict,
}
