// =============================================================================
// <copyright file="GenerateDraft.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution;
using ContentPipeline.Services;
using ContentPipeline.State;

namespace ContentPipeline.Steps;

/// <summary>Typed job handler that asks the language model for the first draft.</summary>
/// <remarks>The model call runs through <see cref="JobAttemptContext.RunAsync{T}"/>, so a retried attempt replays the draft it already generated.</remarks>
public sealed class GenerateDraft(ILlmService llmService, TimeProvider timeProvider) : IJobHandler<ContentState, ContentState>
{
    /// <summary>The memoized sub-step key of the model call.</summary>
    internal const string DraftStepKey = "llm.draft";

    /// <inheritdoc/>
    public async ValueTask<ContentState> HandleAsync(ContentState state, JobAttemptContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(state);
        ArgumentNullException.ThrowIfNull(context);

        var prompt = $"Write an article about: {state.Title}";
        var draft = await context.RunAsync(
            DraftStepKey,
            ContentJson.Default.String,
            ct => new ValueTask<string>(llmService.GenerateDraftAsync(prompt, ct)),
            cancellationToken: cancellationToken);

        var auditEntry = new AuditEntry(
            Timestamp: timeProvider.GetUtcNow(),
            Action: "Draft Generated",
            Actor: "AI",
            Details: $"Generated initial draft for '{state.Title}'");

        return state with
        {
            Draft = draft,
            AuditEntries = [.. state.AuditEntries, auditEntry],
        };
    }
}
