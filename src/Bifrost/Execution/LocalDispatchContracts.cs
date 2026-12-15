using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Execution;

/// <summary>Deployment supplies bounded pending and active capacity for one declared pool.</summary>
public sealed record LocalPoolLimits
{
    /// <summary>Gets the maximum jobs waiting across all tenants.</summary>
    public required int Pending { get; init; }

    /// <summary>Gets the maximum waiting jobs for one tenant.</summary>
    public required int PendingPerTenant { get; init; }

    /// <summary>Gets the number of handlers that may run in parallel.</summary>
    public required int Concurrency { get; init; }

    /// <summary>Gets the optional tenant and key guarantees for exact tenant rotation.</summary>
    public TenantCapacityPolicy? Capacity { get; init; }

    /// <summary>Gets how far to advance an interactive admission within its tenant's ranking. Zero, the default, gives no boost.</summary>
    public TimeSpan InteractiveBoost { get; init; }

    /// <summary>Opt-in settings for bounded local event delivery and dead-letter capture.</summary>
    public LocalPoolObservationOptions? Observation { get; init; }

    /// <summary>Enables local operator history and bounds retained completed work per pool. Zero disables tracking.</summary>
    public int TerminalHistoryCapacity { get; init; }

    /// <summary>Delays the virtual rank of batch work in a priority pool. Zero preserves admission-time ranking.</summary>
    public TimeSpan BatchPenalty { get; init; }

    /// <summary>Optional lower ceiling on total queued work for a tenant when admitting batch work.</summary>
    public int? BatchPendingPerTenant { get; init; }

    /// <summary>Uses immediate priority admission with pool-wide class watermarks on an explicitly ranked pool.</summary>
    public LocalPriorityAdmissionPolicy? PriorityAdmission { get; init; }

    /// <summary>The deployment's limits for an individual fairness key within a tenant.</summary>
    public LocalFairnessKeyLimits? FairnessKey { get; init; }

    /// <summary>Positive concurrent handler limits for compiled named dependencies used by this pool.
    /// Pools sharing a dependency within the dispatcher must declare the same limit.</summary>
    public IReadOnlyDictionary<string, int>? DependencyLimits { get; init; }

    /// <summary>Gets the shared rate and concurrency budgets for this pool's declared operation dependencies.</summary>
    public IReadOnlyDictionary<string, LocalOperationQuota>? OperationQuotas { get; init; }

    /// <summary>Overrides the automatic stripe count for a pool declaring relaxed priority.</summary>
    public int? RelaxedStripeCount { get; init; }

    /// <summary>Opt-in hosted policy for the pool's active slots.</summary>
    public LocalAutoscalingPolicy? Autoscaling { get; init; }
}

/// <summary>Rejects a class at or above its fraction of total pending pool capacity.</summary>
public sealed record LocalPriorityAdmissionPolicy
{
    /// <summary>Gets the fraction available to batch work. The default is 0.90.</summary>
    public double Batch { get; init; } = 0.90;

    /// <summary>Gets the fraction available to ordinary work. The default is 0.95.</summary>
    public double Default { get; init; } = 0.95;

    /// <summary>Gets the fraction available to interactive work. The default is 1.0.</summary>
    public double Interactive { get; init; } = 1.0;

    internal void Validate()
    {
        if (!(this.Batch > 0 && this.Batch <= this.Default && this.Default <= this.Interactive && this.Interactive <= 1))
        {
            throw new ArgumentException("Priority watermarks must increase from batch to interactive within (0, 1].");
        }
    }
}

/// <summary>Configures backlog-based scaling for a compiled local pool.</summary>
public sealed record LocalAutoscalingPolicy
{
    /// <summary>Gets the initial target and the floor for automatic scale-down.</summary>
    public required int MinimumConcurrency { get; init; }

    /// <summary>Gets the ratio of total pending work to capacity below which the pool scales down. The default is 0.3.</summary>
    public double LowWatermark { get; init; } = 0.3;

    /// <summary>Gets the ratio of eligible pending work to capacity above which the pool scales up. The default is 0.8.</summary>
    public double HighWatermark { get; init; } = 0.8;

    /// <summary>Gets the maximum slot increase in one evaluation. The default is 2.</summary>
    public int ScaleUpStep { get; init; } = 2;

    /// <summary>Gets the maximum slot reduction in one evaluation. The default is 1.</summary>
    public int ScaleDownStep { get; init; } = 1;

    /// <summary>How often the running host checks this pool.</summary>
    public TimeSpan CheckInterval { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>The minimum elapsed time between target changes.</summary>
    public TimeSpan Cooldown { get; init; } = TimeSpan.FromSeconds(30);

    internal void Validate(int ceiling)
    {
        if (this.MinimumConcurrency <= 0 || this.MinimumConcurrency > ceiling ||
            this.LowWatermark is not (>= 0 and < 1) || this.HighWatermark is not (> 0 and <= 1) ||
            this.LowWatermark >= this.HighWatermark || this.ScaleUpStep <= 0 || this.ScaleDownStep <= 0 ||
            this.CheckInterval < TimeSpan.FromMilliseconds(1) ||
            this.CheckInterval > TimeSpan.FromMilliseconds(uint.MaxValue - 1) || this.Cooldown < TimeSpan.Zero)
        {
            throw new ArgumentException("Local autoscaling requires ordered watermarks, a positive floor within the ceiling and valid step and timer limits.");
        }
    }
}

/// <summary>A snapshot of one local pool's active worker slots.</summary>
/// <param name="Target">The requested maximum concurrent attempts while accepting work.</param>
/// <param name="Active">The slots already assigned to attempts, including attempts draining after a reduction.</param>
/// <param name="Ceiling">The configured upper bound on the target.</param>
public readonly record struct LocalPoolConcurrency(int Target, int Active, int Ceiling);

/// <summary>One coherent observation of local pool availability and aggregate load.</summary>
/// <param name="Accepting">Whether the pool still admits work.</param>
/// <param name="Pending">The number of queued attempts across tenants.</param>
/// <param name="PendingCapacity">The configured limit for queued attempts.</param>
/// <param name="Concurrency">The current active slot observation.</param>
public readonly record struct LocalPoolHealthSnapshot(bool Accepting, int Pending, int PendingCapacity, LocalPoolConcurrency Concurrency)
{
    /// <summary>The lower bound configured for automatic concurrency management, when enabled.</summary>
    public int? AutoscalingMinimum { get; init; }
}

/// <summary>Limits waiting and running work for one fairness key within a tenant.</summary>
public sealed record LocalFairnessKeyLimits
{
    /// <summary>Gets the maximum jobs waiting for one key.</summary>
    public required int Pending { get; init; }

    /// <summary>Gets the maximum concurrent handlers for one key.</summary>
    public required int Concurrency { get; init; }
}

/// <summary>Submits one trusted, typed workflow or producer request to the local dispatcher.</summary>
/// <param name="Tenant">The authenticated tenant, enforced independently of job input.</param>
/// <param name="InvocationId">The invocation selected by the caller.</param>
/// <param name="Operation">The original operation key for effect reconciliation.</param>
/// <param name="Deadline">The exclusive upper bound on admission time.</param>
/// <param name="Input">The job's typed request.</param>
/// <param name="Class">The batch or interactive class.</param>
/// <param name="EffectId">An optional effect identity. Otherwise the invocation supplies it.</param>
public sealed record LocalDispatchRequest<TRequest>(
    string Tenant, Guid InvocationId, OperationKey Operation, DateTimeOffset Deadline,
    TRequest Input, PoolWorkClass Class = PoolWorkClass.Batch, Guid? EffectId = null)
{
    internal LocalResultSnapshot? ResultSnapshot { get; init; }

    internal LocalHandlerRetry? HandlerRetry { get; init; }

    /// <summary>An optional cooperative limit that starts when the local handler begins.</summary>
    public TimeSpan? AttemptTimeout { get; init; }

    /// <summary>The workflow scope and positive generation, if this caller originates workflow work.</summary>
    public string? Scope { get; init; }

    /// <summary>The originating generation. Standalone local work begins at generation one.</summary>
    public long Generation { get; init; } = 1;

    /// <summary>The executable activation selected for this request.</summary>
    public string? ActivationId { get; init; }

    /// <summary>The exact worker implementation and reader digests for this request.</summary>
    public ActivatedJobExecutable? Executable { get; init; }
}

/// <summary>The disposition of a local admission attempt.</summary>
public enum LocalAdmissionOutcome
{
    /// <summary>The request entered the in-memory queue.</summary>
    Accepted,

    /// <summary>The pool has no pending capacity.</summary>
    PoolFull,

    /// <summary>The tenant has no pending capacity.</summary>
    TenantFull,

    /// <summary>The admission deadline has elapsed.</summary>
    DeadlineElapsed,

    /// <summary>The caller cancelled before admission.</summary>
    Cancelled,

    /// <summary>The pool stopped accepting new requests.</summary>
    Stopped,

    /// <summary>The selected fairness key has no pending capacity within the tenant.</summary>
    FairnessKeyFull,

    /// <summary>The pending pool reached the admission ceiling for this class.</summary>
    WatermarkExceeded,
}

/// <summary>The local admission result and typed execution ticket when accepted.</summary>
/// <param name="Outcome">The dispatch disposition.</param>
/// <param name="Ticket">The admitted attempt ticket, when available.</param>
public readonly record struct LocalAdmission<TResult>(LocalAdmissionOutcome Outcome, LocalDispatchTicket<TResult>? Ticket = null);

/// <summary>A locally accepted work identity and its successful, faulted, or cancelled result.</summary>
/// <param name="WorkId">The ephemeral allocation identity.</param>
/// <param name="Completion">The typed handler result task. A configured attempt limit faults it with <see cref="TimeoutException"/>.</param>
public sealed record LocalDispatchTicket<TResult>(Guid WorkId, Task<TResult> Completion);

/// <summary>A locally accepted work identity and its single-consumption pooled or immediate result.</summary>
/// <param name="WorkId">The ephemeral allocation identity.</param>
/// <param name="Completion">The typed handler result value task. Consume at most once.</param>
public readonly record struct LocalValueTicket<TResult>(Guid WorkId, ValueTask<TResult> Completion);

/// <summary>The local admission result and typed value-task execution ticket when accepted.</summary>
/// <param name="Outcome">The dispatch disposition.</param>
/// <param name="Ticket">The admitted attempt value ticket, when available.</param>
public readonly record struct LocalValueAdmission<TResult>(LocalAdmissionOutcome Outcome, LocalValueTicket<TResult> Ticket = default)
{
    /// <summary>Gets a value indicating whether the request was accepted.</summary>
    public bool Accepted => this.Outcome == LocalAdmissionOutcome.Accepted && this.Ticket.WorkId != Guid.Empty;
}
