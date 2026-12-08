// =============================================================================
// <copyright file="AwaitHumanApproval.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution;
using ContentPipeline.Services;
using ContentPipeline.State;

namespace ContentPipeline.Steps;

/// <summary>Typed job handler that records the editor's decision and the reviewer's identity.</summary>
public sealed class AwaitHumanApproval(IApprovalService approvalService, TimeProvider timeProvider) : IJobHandler<ContentState, ContentState>
{
    /// <inheritdoc/>
    public async ValueTask<ContentState> HandleAsync(ContentState state, JobAttemptContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(state);
        ArgumentNullException.ThrowIfNull(context);

        var decision = await approvalService.GetApprovalAsync(state.WorkflowId, cancellationToken);
        var auditEntry = new AuditEntry(
            Timestamp: timeProvider.GetUtcNow(),
            Action: "Human Approval Received",
            Actor: decision.ReviewerId,
            Details: decision.Approved
                ? "Content approved for publication"
                : $"Content rejected. Feedback: {decision.Feedback}");

        return state with
        {
            HumanDecision = decision,
            AuditEntries = [.. state.AuditEntries, auditEntry],
        };
    }
}
