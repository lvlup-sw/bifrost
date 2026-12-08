// =============================================================================
// <copyright file="RouterJobs.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json.Serialization;

using MultiModelRouter.Services;
using MultiModelRouter.State;
using MultiModelRouter.Steps;

using Bifrost.Abstractions;
using Bifrost.Execution;
using Bifrost.Selection;

namespace MultiModelRouter;

internal sealed record RouterAnswer(RouterState State, decimal SelectionConfidence);

/// <summary>Typed handler of the <c>answer</c> job: classify, select a model, then generate.</summary>
/// <remarks>
/// Each sub-step runs through <see cref="JobAttemptContext.RunAsync{T}"/>. When an attempt fails after the model
/// was chosen, the retry replays the recorded classification and selection instead of drawing a new Thompson sample,
/// and it replays a completed model response instead of paying for a second call.
/// </remarks>
internal sealed class AnswerQuery(IAgentSelector selector, IModelProvider provider) : IJobHandler<string, RouterAnswer>
{
    internal const string ClassifyStepKey = "classify";
    internal const string SelectStepKey = "select-model";
    internal const string GenerateStepKey = "generate";

    private readonly ClassifyQuery classifier = new();
    private readonly SelectModel select = new(selector, confidenceThreshold: 0.3m);
    private readonly GenerateResponse generate = new(provider);

    public async ValueTask<RouterAnswer> HandleAsync(string query, JobAttemptContext context, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(query);
        ArgumentNullException.ThrowIfNull(context);

        var state = new RouterState { WorkflowId = context.InvocationId, UserQuery = query };
        var classified = await context.RunAsync(ClassifyStepKey, RouterJson.Default.RouterState,
            ct => this.classifier.ExecuteAsync(state, ct), cancellationToken: cancellationToken);
        var selected = await context.RunAsync(SelectStepKey, RouterJson.Default.RouterState,
            ct => this.select.ExecuteAsync(classified, ct), cancellationToken: cancellationToken);
        var generated = await context.RunAsync(GenerateStepKey, RouterJson.Default.RouterState,
            ct => this.generate.ExecuteAsync(selected, ct), cancellationToken: cancellationToken);
        return new(generated, selected.Confidence);
    }
}

/// <summary>Source-generated serializers for the router jobs and their memoized sub-steps.</summary>
[JsonSerializable(typeof(string))]
[JsonSerializable(typeof(RouterState))]
[JsonSerializable(typeof(RouterAnswer))]
internal sealed partial class RouterJson : JsonSerializerContext;
