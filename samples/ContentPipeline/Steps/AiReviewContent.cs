// =============================================================================
// <copyright file="AiReviewContent.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution;
using ContentPipeline.Services;
using ContentPipeline.State;

namespace ContentPipeline.Steps;

/// <summary>Typed job handler that scores the draft before a human sees it.</summary>
public sealed class AiReviewContent(ILlmService llmService, TimeProvider timeProvider) : IJobHandler<ContentState, ContentState>
{
    /// <inheritdoc/>
    public async ValueTask<ContentState> HandleAsync(ContentState state, JobAttemptContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(state);
        ArgumentNullException.ThrowIfNull(context);

        var (feedback, score) = await llmService.ReviewContentAsync(state.Draft, cancellationToken);
        var auditEntry = new AuditEntry(
            Timestamp: timeProvider.GetUtcNow(),
            Action: "AI Review Completed",
            Actor: "AI",
            Details: $"Quality score: {score:P0}. Feedback: {feedback}");

        return state with
        {
            AiReviewFeedback = feedback,
            AiQualityScore = score,
            AuditEntries = [.. state.AuditEntries, auditEntry],
        };
    }
}
