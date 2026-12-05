// =============================================================================
// <copyright file="RouterJobs.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using MultiModelRouter.Services;
using MultiModelRouter.State;
using MultiModelRouter.Steps;

using Strategos.Abstractions;
using Strategos.Execution;
using Strategos.Steps;

namespace MultiModelRouter;

internal sealed record RouterAnswer(RouterState State, decimal SelectionConfidence);

internal sealed class RouterJobs(IAgentSelector selector, IModelProvider provider)
{
    private readonly ClassifyQuery classifier = new();
    private readonly SelectModel select = new(selector, confidenceThreshold: 0.3m);
    private readonly GenerateResponse generate = new(provider);
    private readonly RecordFeedback feedback = new(selector);

    internal async ValueTask<RouterAnswer> AnswerAsync(JobAttemptContext attempt, string query, CancellationToken cancellationToken)
    {
        var workflowId = attempt.InvocationId;
        var state = new RouterState { WorkflowId = workflowId, UserQuery = query };
        var classified = await this.classifier.ExecuteAsync(state,
            StepContext.Create(workflowId, nameof(ClassifyQuery), "Classify"), cancellationToken);
        var selected = await this.select.ExecuteAsync(classified.UpdatedState,
            StepContext.Create(workflowId, nameof(SelectModel), "Select"), cancellationToken);
        var generated = await this.generate.ExecuteAsync(selected.UpdatedState,
            StepContext.Create(workflowId, nameof(GenerateResponse), "Generate"), cancellationToken);
        return new(generated.UpdatedState, selected.UpdatedState.Confidence);
    }

    internal async ValueTask<RouterState> FeedbackAsync(JobAttemptContext _, RouterState state, CancellationToken cancellationToken)
    {
        var result = await this.feedback.ExecuteAsync(state,
            StepContext.Create(state.WorkflowId, nameof(RecordFeedback), "Record"), cancellationToken);
        return result.UpdatedState;
    }
}
