// =============================================================================
// <copyright file="Complete.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Execution;
using AgenticCoder.State;

namespace AgenticCoder.Steps;

/// <summary>
/// Terminal step that completes the workflow.
/// </summary>
public sealed class Complete : IJobHandler<CoderState, CoderState>
{
    // Terminal step - workflow is complete

    /// <inheritdoc/>
    public ValueTask<CoderState> HandleAsync(
        CoderState state,
        JobAttemptContext context,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(state, nameof(state));

        return ValueTask.FromResult(state);
    }
}
