// -----------------------------------------------------------------------
// <copyright file="CheckpointedLoopState.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;

using Strategos.Abstractions;
using Strategos.Attributes;

namespace Strategos.Generators.Behavioral.Tests.Workflows;

/// <summary>
/// Immutable workflow state used to verify generated <c>ReduceBatch</c>, <c>ReduceWithCheckpoints</c>,
/// and <c>ReplayFromCheckpoint</c> across 1,000+ step replay streams.
/// </summary>
[WorkflowState]
public sealed partial record CheckpointedLoopState : IWorkflowState
{
    /// <summary>Gets the workflow stream identifier.</summary>
    public Guid WorkflowId { get; init; }

    /// <summary>Gets the 1-based loop iteration counter.</summary>
    public int Iteration { get; init; }

    /// <summary>Gets the appended execution history.</summary>
    [Append]
    public IReadOnlyList<string> History { get; init; } = [];

    /// <summary>Gets the merged slot scores.</summary>
    [Merge]
    public IReadOnlyDictionary<string, int> Scores { get; init; } = ImmutableDictionary<string, int>.Empty;
}
