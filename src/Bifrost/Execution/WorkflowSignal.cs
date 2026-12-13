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
