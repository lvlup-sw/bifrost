namespace Strategos.Durable.Workflow;

/// <summary>Configures co-located fast-path execution and pool wake options for durable workflow hosts.</summary>
public sealed record DurableWorkflowOptions
{
    /// <summary>Attempts workflow admission inside the same PostgreSQL transaction when a co-located dispatcher role is active and no transaction observer or recovery session is attached.</summary>
    public bool EnableEagerAdmission { get; init; } = true;

    /// <summary>Triggers an immediate post-commit in-process coordinator resume alongside durable outbox persistence when a co-located coordinator role is active and no transaction observer or recovery session is attached.</summary>
    public bool EnableEagerOutcomeResume { get; init; } = true;

    /// <summary>Emits coalesced PostgreSQL <c>pg_notify</c> wakes after committing pending pool reservations for cross-process <see cref="Allocation.PostgresWorkDispatcher"/> consumers.</summary>
    public bool EnableRemotePoolNotify { get; init; }
}
