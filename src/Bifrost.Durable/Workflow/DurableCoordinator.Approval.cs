using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

/// <summary>A committed terminal disposition for an approval cursor.</summary>
[Bifrost.Conventions.ClosedOutcome]
public enum DurableApprovalOutcome
{
    /// <summary>An authorized operator approved the request.</summary>
    Approved,

    /// <summary>An authorized operator rejected the request.</summary>
    Rejected,

    /// <summary>The original approval deadline elapsed.</summary>
    TimedOut,
}

/// <summary>The original approval deadline and first committed decision for a cursor.</summary>
public sealed record WorkflowApprovalDocument(
    Guid Id, WorkflowRunIdentity Run, string Node, DateTimeOffset OpenedAt, DateTimeOffset? Deadline,
    Guid? WakeToken, DurableApprovalOutcome? Outcome = null, Guid? DecisionId = null,
    string? Actor = null, DateTimeOffset? DecidedAt = null)
{
    /// <summary>The original first successor intent issued by this winning decision.</summary>
    public Guid? SuccessorInvocation { get; init; }
}

/// <summary>An authenticated operator's stable decision request.</summary>
public sealed record WorkflowApprovalDecision(
    Guid Id, string Actor, bool Approved, IReadOnlySet<string> Grants);

/// <summary>The saved approval decision and dispatch first issued by it.</summary>
public sealed record DurableApprovalResult(WorkflowApprovalDocument? Receipt, DispatchIntent? NextIntent = null);

public sealed partial class DurableCoordinator
{
    /// <summary>Arbitrates an authenticated approval against its original deadline on the workflow kernel.</summary>
    public async Task<DurableApprovalResult> DecideApprovalAsync(
        WorkflowRunIdentity run, Guid cursorId, WorkflowApprovalDecision decision, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentOutOfRangeException.ThrowIfEqual(cursorId, Guid.Empty);
        ArgumentNullException.ThrowIfNull(decision);
        ArgumentNullException.ThrowIfNull(decision.Grants);
        ArgumentException.ThrowIfNullOrWhiteSpace(decision.Actor);
        ArgumentOutOfRangeException.ThrowIfEqual(decision.Id, Guid.Empty);
        var outcome = decision.Approved ? DurableApprovalOutcome.Approved : DurableApprovalOutcome.Rejected;
        return await EmbeddedWorkflowKernelStore.TryResolveKernelApprovalAsync(
            transactions,
            activations,
            routes,
            run,
            cursorId,
            outcome,
            decision,
            wakeToken: null,
            cancellationToken) ?? new DurableApprovalResult(null);
    }
}
