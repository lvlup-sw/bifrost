namespace Bifrost.Durable.Workflow;

/// <summary>Configures co-located fast-path execution and pool wake options for durable workflow hosts.</summary>
public sealed record DurableWorkflowOptions
{
    /// <summary>Attempts workflow admission inside the same PostgreSQL transaction when a co-located dispatcher role is active and no transaction observer or recovery session is attached.</summary>
    public bool EnableEagerAdmission { get; set; } = true;

    /// <summary>Triggers an immediate post-commit in-process coordinator resume alongside durable outbox persistence when a co-located coordinator role is active and no transaction observer or recovery session is attached.</summary>
    public bool EnableEagerOutcomeResume { get; set; } = true;

    /// <summary>Advances the co-located workflow continuation inside the same PostgreSQL transaction as the step outcome, omitting the redundant outcome outbox message.</summary>
    public bool FuseContinuationInOutcomeTransaction { get; set; } = true;

    internal bool AllowObserverOnFusedContinuation { get; set; }

    private bool useWorkflowKernel = true;

    internal bool ExplicitUseWorkflowKernel { get; private set; }

    /// <summary>
    /// Runs qualifying sequential dispatch workflows on the shared PostgreSQL workflow kernel instead of writing Marten
    /// run, visit, result, and delivery documents. Defaults to <see langword="true"/>.
    /// </summary>
    public bool UseWorkflowKernel
    {
        get => this.useWorkflowKernel;
        set
        {
            this.useWorkflowKernel = value;
            this.ExplicitUseWorkflowKernel = value;
        }
    }

    /// <summary>Emits coalesced PostgreSQL <c>pg_notify</c> wakes after committing pending pool reservations for cross-process <see cref="Allocation.PostgresWorkDispatcher"/> consumers.</summary>
    public bool EnableRemotePoolNotify { get; set; }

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
