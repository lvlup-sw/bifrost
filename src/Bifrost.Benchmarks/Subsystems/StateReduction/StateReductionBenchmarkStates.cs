// =============================================================================
// <copyright file="StateReductionBenchmarkStates.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;

using Strategos.Abstractions;
using Strategos.Attributes;

namespace Strategos.Benchmarks.Subsystems.StateReduction;

/// <summary>
/// Immutable workflow state fixture with an <see cref="AppendAttribute"/> collection property.
/// </summary>
[WorkflowState]
public sealed record StateReductionAppendState : IWorkflowState
{
    /// <inheritdoc />
    public Guid WorkflowId { get; init; }

    /// <summary>
    /// Gets the current loop iteration counter.
    /// </summary>
    public int Iteration { get; init; }

    /// <summary>
    /// Gets the appended audit items accumulated across workflow steps.
    /// </summary>
    [Append]
    public IReadOnlyList<string> Items { get; init; } = [];
}

/// <summary>
/// Immutable workflow state fixture with a <see cref="MergeAttribute"/> dictionary property.
/// </summary>
[WorkflowState]
public sealed record StateReductionMergeState : IWorkflowState
{
    /// <inheritdoc />
    public Guid WorkflowId { get; init; }

    /// <summary>
    /// Gets the current loop iteration counter.
    /// </summary>
    public int Iteration { get; init; }

    /// <summary>
    /// Gets the merged key-value metadata accumulated across workflow steps.
    /// </summary>
    [Merge]
    public IReadOnlyDictionary<string, int> Metadata { get; init; } = ImmutableDictionary<string, int>.Empty;
}

/// <summary>
/// Immutable workflow state fixture combining scalar, <see cref="AppendAttribute"/>, and <see cref="MergeAttribute"/> properties.
/// </summary>
[WorkflowState]
public sealed record StateReductionMixedState : IWorkflowState
{
    /// <inheritdoc />
    public Guid WorkflowId { get; init; }

    /// <summary>
    /// Gets the current loop iteration counter.
    /// </summary>
    public int Iteration { get; init; }

    /// <summary>
    /// Gets the name of the last completed step.
    /// </summary>
    public string LastStep { get; init; } = string.Empty;

    /// <summary>
    /// Gets the appended audit trail entries.
    /// </summary>
    [Append]
    public IReadOnlyList<string> AuditTrail { get; init; } = [];

    /// <summary>
    /// Gets the merged step metrics dictionary.
    /// </summary>
    [Merge]
    public IReadOnlyDictionary<string, int> Metrics { get; init; } = ImmutableDictionary<string, int>.Empty;
}
