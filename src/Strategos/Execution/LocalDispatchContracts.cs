using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Execution;

/// <summary>Deployment supplies bounded pending and active capacity for one declared pool.</summary>
/// <param name="Pending">The maximum jobs waiting across all tenants.</param>
/// <param name="PendingPerTenant">The maximum waiting jobs for one tenant.</param>
/// <param name="Concurrency">The number of handlers that may run in parallel.</param>
/// <param name="InteractiveBoost">How far to advance an interactive admission within its tenant's ranking.</param>
public sealed record LocalPoolLimits(int Pending, int PendingPerTenant, int Concurrency, TimeSpan InteractiveBoost)
{
    /// <summary>The deployment's limits for an individual fairness key within a tenant.</summary>
    public LocalFairnessKeyLimits? FairnessKey { get; init; }

    /// <summary>Overrides the automatic stripe count for a pool declaring relaxed priority.</summary>
    public int? RelaxedStripeCount { get; init; }
}

/// <summary>A snapshot of one local pool's active worker slots.</summary>
/// <param name="Target">The requested maximum concurrent attempts while accepting work.</param>
/// <param name="Active">The slots already assigned to attempts, including attempts draining after a reduction.</param>
/// <param name="Ceiling">The configured upper bound on the target.</param>
public readonly record struct LocalPoolConcurrency(int Target, int Active, int Ceiling);

/// <summary>Limits waiting and running work for one fairness key within a tenant.</summary>
/// <param name="Pending">The maximum jobs waiting for one key.</param>
/// <param name="Concurrency">The maximum concurrent handlers for one key.</param>
public sealed record LocalFairnessKeyLimits(int Pending, int Concurrency);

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
    /// <summary>An optional cooperative limit that starts when the local handler begins.</summary>
    public TimeSpan? AttemptTimeout { get; init; }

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
}

/// <summary>The local admission result and typed execution ticket when accepted.</summary>
/// <param name="Outcome">The dispatch disposition.</param>
/// <param name="Ticket">The admitted attempt ticket, when available.</param>
public readonly record struct LocalAdmission<TResult>(LocalAdmissionOutcome Outcome, LocalDispatchTicket<TResult>? Ticket = null);

/// <summary>A locally accepted work identity and its successful, faulted, or cancelled result.</summary>
/// <param name="WorkId">The ephemeral allocation identity.</param>
/// <param name="Completion">The typed handler result task. A configured attempt limit faults it with <see cref="TimeoutException"/>.</param>
public sealed record LocalDispatchTicket<TResult>(Guid WorkId, Task<TResult> Completion);
