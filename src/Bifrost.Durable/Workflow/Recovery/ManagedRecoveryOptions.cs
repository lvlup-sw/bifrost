namespace Bifrost.Durable.Workflow.Recovery;

/// <summary>How the managed provider acknowledges a commit relative to its failover target.</summary>
public enum ManagedCommitAcknowledgment
{
    /// <summary>The provider does not state when a commit reaches the failover target.</summary>
    Unknown,

    /// <summary>A commit returns only after the failover target holds it.</summary>
    Synchronous,

    /// <summary>A commit can return before the failover target holds it. A failover can lose acknowledged commits.</summary>
    Asynchronous,
}

/// <summary>The guarantees that a managed PostgreSQL provider states, and the host settings of the managed recovery profile.</summary>
public sealed class ManagedRecoveryOptions
{
    /// <summary>Gets or sets the installation identity that every host of this workload shares.</summary>
    public string Installation { get; set; } = string.Empty;

    /// <summary>Gets or sets the commit acknowledgment that the provider states.</summary>
    public ManagedCommitAcknowledgment Acknowledgment { get; set; }

    /// <summary>Gets or sets a value indicating whether the provider promotes a replica without an operator.</summary>
    public bool AutomaticFailover { get; set; }

    /// <summary>Gets or sets the point-in-time recovery window that the provider states, if any.</summary>
    public TimeSpan? RecoveryWindow { get; set; }

    /// <summary>Gets or sets a value indicating whether startup refuses a provider that can lose acknowledged commits on failover.</summary>
    public bool RequireLosslessFailover { get; set; }

    /// <summary>Gets or sets how long an epoch renewal waits for permits in flight. A permit that finishes later is refused at its commit.</summary>
    public TimeSpan DrainTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>Gets or sets an optional source of the provider endpoint generation, which joins the server identity.</summary>
    public Func<CancellationToken, ValueTask<string?>>? EndpointGeneration { get; set; }

    /// <summary>Gets or sets the independent high-water mark store. Null keeps the default file store under <see cref="HighWaterDirectory"/>.</summary>
    public IManagedRecoveryHighWater? HighWater { get; set; }

    /// <summary>Gets or sets whether an existing installation needs a shared high-water mark at least as high as the recorded epoch.</summary>
    /// <remarks>
    /// Enable this for a store shared across all host generations. A new installation may start with both stores empty.
    /// A missing or regressed mark for a known installation requires independent operator evidence before another join.
    /// </remarks>
    public bool RequireSharedHighWater { get; set; }

    /// <summary>Gets or sets the directory of the default file high-water store. Null uses the application base directory.</summary>
    public string? HighWaterDirectory { get; set; }

    /// <summary>Gets or sets the observer that reports the state of an effect at its destination after a restore.</summary>
    public IEffectDestinationObserver? Observer { get; set; }

    internal ManagedRecoveryOptions Copy() => (ManagedRecoveryOptions)this.MemberwiseClone();
}

/// <summary>Reads the state of an effect at its destination, by the effect's stable case identity.</summary>
/// <remarks>The managed profile asks it before an external send after a restore. Return <c>Unknown</c> when the lookup is incomplete.</remarks>
public interface IEffectDestinationObserver
{
    /// <summary>Reports whether the destination applied the effect with this case identity.</summary>
    ValueTask<Effects.WorkflowEffectObservation> ObserveAsync(Effects.WorkflowEffectCase effect, CancellationToken cancellationToken);
}
