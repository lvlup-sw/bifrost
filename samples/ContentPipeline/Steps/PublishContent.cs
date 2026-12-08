// =============================================================================
// <copyright file="PublishContent.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution;
using ContentPipeline.Services;
using ContentPipeline.State;

namespace ContentPipeline.Steps;

/// <summary>Typed job handler that publishes approved content and leaves rejected content untouched.</summary>
public sealed class PublishContent(IPublishingService publishingService, TimeProvider timeProvider) : IJobHandler<ContentState, ContentState>
{
    /// <inheritdoc/>
    public async ValueTask<ContentState> HandleAsync(ContentState state, JobAttemptContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(state);
        ArgumentNullException.ThrowIfNull(context);

        if (state.HumanDecision?.Approved != true)
        {
            return state;
        }

        var publishedUrl = await publishingService.PublishAsync(state.Title, state.Draft, cancellationToken);
        var timestamp = timeProvider.GetUtcNow();
        var auditEntry = new AuditEntry(
            Timestamp: timestamp,
            Action: "Content Published",
            Actor: "System",
            Details: $"Published to: {publishedUrl}");

        return state with
        {
            PublishedUrl = publishedUrl,
            PublishedAt = timestamp,
            AuditEntries = [.. state.AuditEntries, auditEntry],
        };
    }
}
