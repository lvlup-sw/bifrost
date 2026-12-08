// =============================================================================
// <copyright file="GenerateCode.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution;
using AgenticCoder.Services;
using AgenticCoder.State;

namespace AgenticCoder.Steps;

/// <summary>
/// Generates code based on the task description and plan.
/// </summary>
/// <remarks>
/// On subsequent iterations, uses feedback from failed tests to improve the code.
/// </remarks>
public sealed class GenerateCode : IJobHandler<CoderState, CoderState>
{
    /// <summary>The memoized sub-step key of the model call.</summary>
    internal const string GenerateStepKey = "llm.generate";

    private readonly ICodeGenerator _generator;

    /// <summary>
    /// Initializes a new instance of the <see cref="GenerateCode"/> class.
    /// </summary>
    /// <param name="generator">The code generator service.</param>
    public GenerateCode(ICodeGenerator generator)
    {
        ArgumentNullException.ThrowIfNull(generator, nameof(generator));
        _generator = generator;
    }

    /// <inheritdoc/>
    public async ValueTask<CoderState> HandleAsync(
        CoderState state,
        JobAttemptContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(state, nameof(state));

        var previousAttempt = state.Attempts.Count > 0
            ? state.Attempts[^1].Code
            : null;

        var feedback = state.LatestTestResults is { Passed: false }
            ? string.Join("\n", state.LatestTestResults.Failures)
            : null;

        var attempt = await context.RunAsync(
            GenerateStepKey,
            CoderJson.Default.CodeAttempt,
            async ct =>
            {
                var (code, reasoning) = await _generator.GenerateCodeAsync(
                    state.TaskDescription,
                    state.Plan ?? string.Empty,
                    previousAttempt,
                    feedback,
                    ct);
                return new CodeAttempt(code, reasoning, DateTimeOffset.UtcNow);
            },
            cancellationToken: cancellationToken);

        var updatedState = state with
        {
            Attempts = [.. state.Attempts, attempt],
            AttemptCount = state.AttemptCount + 1,
        };

        return updatedState;
    }
}
