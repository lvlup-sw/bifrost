namespace Bifrost.Durable.Workflow;

/// <summary>Configures co-located fast-path execution and pool wake options for durable workflow hosts.</summary>
public sealed record DurableWorkflowOptions
{
    /// <summary>Emits coalesced PostgreSQL <c>pg_notify</c> wakes after committing pending pool reservations for cross-process <see cref="Allocation.PostgresWorkDispatcher"/> consumers. Defaults to <see langword="true"/>.</summary>
    public bool EnableRemotePoolNotify { get; set; } = true;

    /// <summary>
    /// Grants this host's pools in set-based batches instead of one visit per transaction. When unset, a host that polls as
    /// the workflow supervisor uses batches and any other host keeps the per-visit path; <see langword="false"/> turns
    /// batches off on a supervisor host.
    /// </summary>
    /// <remarks>
    /// The supervisor grants and links up to a batch of visits in one workflow transaction, through the same prepared
    /// SQL as <see cref="Allocation.PostgresWorkDispatcher"/>. An outcome no longer grants its successor in its own
    /// transaction, and a recorded visit no longer sends an immediate admission message: both pulse the pool instead,
    /// and each pending visit keeps one timer at its admission deadline. Pools whose routes disagree on limits or bind
    /// external work, and hosts with a recovery session, keep the per-visit path, including its immediate admission and
    /// refill. A pool that the batch serves needs a supervisor that polls it. A recorded visit on such a pool skips eager
    /// admission, and the pending cap can be exceeded by the number of visits recorded at the same moment.
    /// </remarks>
    public bool? BatchDispatch { get; set; }
}
