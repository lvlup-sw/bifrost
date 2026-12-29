using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;

namespace Bifrost.Durable.Workflow.Supervisor;

internal enum SupervisorLaunchPhase
{
    Reserved,
    ExternalWait,
    Closed,
}

internal sealed record WorkflowSupervisorLaunch(
    Guid Id, Guid WorkId, string Budget, int Number, IsolatedWorkerRequest Request, SupervisorLaunchPhase Phase,
    int MaxAttempts, TimeSpan RetryDelay, DateTimeOffset? WaitUntil = null, DateTimeOffset? RetryAt = null,
    long? ActualSpend = null, AllocationOutcomeKind? Outcome = null, string? Reason = null,
    WorkerResultArtifact? Artifact = null, string? ResultJson = null, WorkflowEffectIntent? CompensableEffect = null,
    WorkerInferenceCandidate? InferenceCandidate = null, bool RequiresInferenceEvidence = false,
    RecoveryArtifactRegistration? ArtifactRegistration = null, DateTimeOffset? ReservedAt = null, DateTimeOffset? ClosedAt = null,
    bool EffectFreePlan = false, WorkflowEffectIntent? PinnedExternalEffect = null, string? WaitReason = null,
    DateTimeOffset? RecheckAt = null, long WaitCount = 0, DateTimeOffset? InheritedWaitUntil = null)
{
    public bool ReviewFailedActivities { get; init; }

    public bool Metered { get; init; }

    public Guid? YieldedLease { get; init; }

    public string? ExternalReference { get; init; }

    public bool DependencyHistoryFromFirstLaunch { get; init; }

    public long DependencyRevision { get; init; }

    public string? DependencyKey { get; init; }

    public bool ReleaseDependencyWhileParked { get; init; }

    public bool DependencyHeld { get; init; }

    public Guid? DependencyWakeLease { get; init; }

    public DateTimeOffset? DependencyWakeUntil { get; init; }

    /// <summary>Consecutive unknown observations, which set the backoff before the next look.</summary>
    public int UnknownCount { get; init; }

    /// <summary>Whether the provider deferred this launch's start: it closed with no outcome, ran nothing, and released everything.</summary>
    public bool Deferred { get; init; }

    /// <summary>How many earlier launches of this work were deferred; they never count as attempts.</summary>
    public int DeferredLaunches { get; init; }

    /// <summary>The route's external-deadline outcome, pinned when the launch was reserved.</summary>
    public ExternalDeadlineOutcome DeadlineOutcome { get; init; }

    /// <summary>The reason of a failure that the launcher reported as final, which ends the work with no retry.</summary>
    public string? FinalFailureReason { get; init; }

    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public WorkerFailure? Failure { get; init; }

    /// <summary>
    /// Whether the launch carries a step of a kernel run (task 4.1 step (v-d)). Such a step has no visit document: its
    /// outcome goes to the outcome sink of the kernel, and its launch history is derived, not written.
    /// </summary>
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingDefault)]
    public bool KernelRun { get; init; }

    internal int Attempt => this.Number - this.DeferredLaunches;

    internal DateTimeOffset? ExternalDeadline => WaitUntil < InheritedWaitUntil ? WaitUntil : InheritedWaitUntil ?? WaitUntil;
}

internal sealed record WorkflowSupervisorBudget(
    string Id, SupervisorLimits Limits, int Cpu = 0, int Providers = 0, int Waits = 0, long Spend = 0);

internal sealed record WorkflowDependencyBucket(string Id, DurableDependencyQuota Quota, decimal Tokens, DateTimeOffset RefilledAt)
{
    public bool OperatorAdjusted { get; init; }

    /// <summary>The quota an operator's last change replaced, or null when no change replaced a different quota.</summary>
    public DurableDependencyQuota? PreviousQuota { get; init; }

    /// <summary>When an operator last changed the quota.</summary>
    public DateTimeOffset? AdjustedAt { get; init; }

    internal decimal TokensAt(DateTimeOffset now)
    {
        var elapsed = Math.Max(0, (now - RefilledAt).Ticks) / (decimal)TimeSpan.TicksPerSecond;
        if (elapsed == 0)
        {
            return Tokens;
        }

        return Quota.StartsPerSecond >= (Quota.Burst - Tokens) / elapsed
            ? Quota.Burst
            : Tokens + elapsed * Quota.StartsPerSecond;
    }

    internal void RequireQuota(DurableDependencyQuota configured)
    {
        if (Quota != configured)
        {
            throw new InvalidOperationException("The shared dependency already has different pinned limits.");
        }
    }
}

internal sealed record WorkflowDependencyTransition(string Id, Guid WorkId, long Revision, int Launch,
    DateTimeOffset RecordedAt, SupervisorLaunchPhase Phase, bool Retired, bool PermitHeld, long WaitCount);

internal enum OperationPhase
{
    Waiting,
    Reserved,
    Sending,
    Completed,
    Stopped,
}

internal sealed record WorkflowOperation(
    string Id, string Tenant, Guid EffectId, string Step, string Schema, string Dependency, string Resource,
    Guid WorkId, Guid LaunchId, Guid LeaseId, string Activation, int Ordinal, Guid Grant, OperationPhase Phase,
    DateTimeOffset? GrantedAt, DateTimeOffset? RetryAt, string? Reason)
{
    public bool Holding { get; init; }

    public DateTimeOffset? ReleasedAt { get; init; }

    public string? Resolution { get; init; }
}
