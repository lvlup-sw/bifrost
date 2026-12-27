using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow.Effects;

/// <summary>One stable occurrence and item in the original dispatch visit.</summary>
/// <remarks>Worker effects retain one original case owner per tenant for each distinct occurrence and item.</remarks>
public sealed record WorkflowEffectKey(Guid OccurrenceId, string ItemKey);

/// <summary>The exact destination, account and immutable adapter version for a send.</summary>
public sealed record WorkflowEffectDestination(string Name, string Account, string AdapterVersion);

/// <summary>Immutable effect metadata. A zero replay window permits only the first send.</summary>
public sealed record WorkflowEffectIntent(
    WorkflowEffectKey Key, WorkflowEffectDestination Destination, string PayloadDigest, TimeSpan ReplayWindow);

/// <summary>The admitted visit and live worker fence.</summary>
public sealed record WorkflowEffectClaim(DispatchAddress Address, Guid WorkId, Guid LeaseId)
{
    /// <summary>Gets the issued allocation fence for a supervised in-process handler.</summary>
    /// <remarks>The journal checks ownership and expiry again for each operation. Never send the lease to a handler service.</remarks>
    /// <returns>The claim for the handler's visit, work and lease.</returns>
    /// <exception cref="InvalidOperationException">The attempt has no matching supervised allocation fence.</exception>
    public static WorkflowEffectClaim FromAttempt(JobAttemptContext attempt)
    {
        ArgumentNullException.ThrowIfNull(attempt);
        if (attempt.Fence is not { } fence || fence.Address.Tenant != attempt.Tenant ||
            fence.Address.InvocationId != attempt.InvocationId || fence.WorkId != attempt.WorkId ||
            fence.LaunchId != attempt.AttemptId || fence.EffectId != attempt.EffectId)
        {
            throw new InvalidOperationException("This attempt has no matching supervised lease.");
        }

        return new(fence.Address, fence.WorkId, fence.LeaseId);
    }
}

/// <summary>The exact successful terminal workflow and committed typed dispatch outcome that owns a publication.</summary>
public sealed record WorkflowPublicationAnchor(WorkflowRunIdentity Run, long WorkflowRevision, OutcomeNotification Outcome);

/// <summary>The state of an external write as observed through its trusted destination.</summary>
public abstract record WorkflowEffectObservation
{
    private WorkflowEffectObservation()
    {
    }

    /// <summary>The destination durably recorded the effect and issued its receipt.</summary>
    public sealed record Applied(string Receipt) : WorkflowEffectObservation;

    /// <summary>Verifiable evidence excludes even a delayed arrival of the indicated authorized send.</summary>
    public sealed record ProvenNotApplied(string Evidence, long SendRevision) : WorkflowEffectObservation;

    /// <summary>The effect remains unresolved, including an empty or incomplete lookup.</summary>
    public sealed record Unknown(string Reason) : WorkflowEffectObservation;
}

/// <summary>Durable, tenant-scoped record of an effect or pre-admission review.</summary>
public sealed record WorkflowEffectCase(
    Guid Id, DispatchAddress Address, Guid? WorkId, WorkflowEffectIntent? Intent, DateTimeOffset? FirstSendAt,
    DateTimeOffset? ReplayUntil, long? LastSendRevision, DateTimeOffset CreatedAt, long Revision,
    string? Owner, WorkflowEffectObservation? Observation, TimeSpan Age);

/// <summary>Whether an effect can send or records a different disposition.</summary>
[Bifrost.Conventions.ClosedOutcome]
public enum WorkflowEffectDisposition
{
    /// <summary>The journal committed permission for one send.</summary>
    SendAuthorized,

    /// <summary>The journal returned the existing case without permitting a send.</summary>
    Existing,

    /// <summary>The journal committed the evidence.</summary>
    Recorded,

    /// <summary>The identity, metadata, outcome or expected revision conflicts.</summary>
    Conflict,

    /// <summary>The tenant, generation, worker fence or proof cannot authorize the action.</summary>
    Ineligible,

    /// <summary>An earlier generation has an unresolved authorized send to this destination and account.</summary>
    BlockedByPriorPublication,
}

/// <summary>Returns the disposition and, when authorized, the durable case.</summary>
public sealed record WorkflowEffectResult(WorkflowEffectDisposition Disposition, WorkflowEffectCase? Case = null);

/// <summary>The operator's stable decision and the exact evidence they reviewed.</summary>
public sealed record WorkflowEffectDecision(
    Guid DecisionId, long ExpectedRevision, string Actor, string Reason, WorkflowEffectObservation Observation, string? Owner = null);

/// <summary>A disposition staged with the decision and its evidence.</summary>
public enum WorkflowEffectResolution
{
    /// <summary>Commit success with an exact typed result after all effects are known applied.</summary>
    ConfirmResult,

    /// <summary>Commit failure after all writes are conclusively absent.</summary>
    ConfirmNotApplied,
}

/// <summary>An optional, revision-fenced outcome committed with an effect decision.</summary>
public sealed record WorkflowEffectCompletion(
    Guid WorkId, long ExpectedWorkRevision, WorkflowEffectResolution Resolution, DurableTypedResult? Result = null);

/// <summary>The recorded case and optional outcome revision for this exact decision.</summary>
public sealed record WorkflowEffectDecisionReceipt(
    WorkflowEffectDisposition Disposition, long? CaseRevision = null, long? WorkRevision = null)
{
    /// <summary>The terminal workflow revision, when the operator closed an unadmitted visit.</summary>
    public long? WorkflowRevision { get; init; }
}

/// <summary>The actor, evidence and original receipt for a committed effect decision.</summary>
public sealed record WorkflowEffectDecisionAudit(
    Guid DecisionId, Guid CaseId, string Actor, string Reason, WorkflowEffectObservation Observation, DateTimeOffset RecordedAt,
    WorkflowEffectDecisionReceipt Receipt);

/// <summary>The exact suspended workflow revision and cursor to close without creating work.</summary>
public sealed record WorkflowPreAdmissionClosure(long ExpectedWorkflowRevision, Guid CursorId, string Node);

/// <summary>Stages a terminal before-admission decision on the existing workflow transaction.</summary>
public interface IWorkflowPreAdmissionCloser
{
    /// <summary>Closes the exact suspended cursor and its pending allocation, or returns null if stale.</summary>
    ValueTask<long?> CloseAsync(WorkflowTransactionContext context, DispatchAddress address,
        WorkflowPreAdmissionClosure closure, CancellationToken cancellationToken);
}

/// <summary>Validates the destination receipt or exclusion proof against a durable case.</summary>
/// <remarks>This validator must be deterministic and cannot perform external I/O inside the journal transaction.</remarks>
public interface IWorkflowEffectEvidenceVerifier
{
    /// <summary>Accepts authoritative evidence for the exact destination, operation and authorized send.</summary>
    bool Accepts(WorkflowEffectCase effect, WorkflowEffectObservation observation);
}

/// <summary>Declares the real replay guarantee for a tenant's exact destination and adapter.</summary>
public sealed record WorkflowEffectProtection(
    string Tenant, WorkflowEffectDestination Destination, TimeSpan MaximumReplayWindow, IWorkflowEffectEvidenceVerifier Verifier);
