// =============================================================================
// <copyright file="UnpublishContent.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution;
using ContentPipeline.Services;
using ContentPipeline.State;

namespace ContentPipeline.Steps;

/// <summary>Typed job handler that undoes a publication and records the compensation in the audit trail.</summary>
public sealed class UnpublishContent(IPublishingService publishingService, TimeProvider timeProvider) : IJobHandler<ContentState, ContentState>
{
    /// <inheritdoc/>
    public async ValueTask<ContentState> HandleAsync(ContentState state, JobAttemptContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(state);
        ArgumentNullException.ThrowIfNull(context);

        if (string.IsNullOrEmpty(state.PublishedUrl))
        {
            return state;
        }

        var unpublished = await publishingService.UnpublishAsync(state.PublishedUrl, cancellationToken);
        var timestamp = timeProvider.GetUtcNow();
        if (!unpublished)
        {
            var failedAudit = new AuditEntry(
                Timestamp: timestamp,
                Action: "Content Unpublish Failed (Compensation)",
                Actor: "System",
                Details: $"Failed to remove: {state.PublishedUrl}");
            return state with { AuditEntries = [.. state.AuditEntries, failedAudit] };
        }

        var auditEntry = new AuditEntry(
            Timestamp: timestamp,
            Action: "Content Unpublished (Compensation)",
            Actor: "System",
            Details: $"Removed from: {state.PublishedUrl}");

        return state with
        {
            PublishedUrl = null,
            PublishedAt = null,
            AuditEntries = [.. state.AuditEntries, auditEntry],
        };
    }
}
