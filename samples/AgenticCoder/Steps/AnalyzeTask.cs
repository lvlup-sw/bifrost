// =============================================================================
// <copyright file="AnalyzeTask.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution;
using AgenticCoder.Services;
using AgenticCoder.State;

namespace AgenticCoder.Steps;

/// <summary>
/// Analyzes the coding task to validate and understand requirements.
/// </summary>
public sealed class AnalyzeTask : IJobHandler<CoderState, CoderState>
{
    private readonly ITaskAnalyzer _analyzer;

    /// <summary>
    /// Initializes a new instance of the <see cref="AnalyzeTask"/> class.
    /// </summary>
    /// <param name="analyzer">The task analyzer service.</param>
    public AnalyzeTask(ITaskAnalyzer analyzer)
    {
        ArgumentNullException.ThrowIfNull(analyzer, nameof(analyzer));
        _analyzer = analyzer;
    }

    // State remains unchanged - analysis is used in the next step

    /// <inheritdoc/>
    public async ValueTask<CoderState> HandleAsync(
        CoderState state,
        JobAttemptContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(state, nameof(state));

        var analysis = await _analyzer.AnalyzeTaskAsync(state.TaskDescription, cancellationToken);

        if (!analysis.IsValid)
        {
            throw new InvalidOperationException($"Task is not valid: {state.TaskDescription}");
        }

        return state;
    }
}
