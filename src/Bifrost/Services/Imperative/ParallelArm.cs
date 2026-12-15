// =============================================================================
// <copyright file="ParallelArm.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;

namespace Bifrost.Services;

/// <summary>
/// A labeled parallel arm passed to <see cref="WorkflowContext{TState}.ParallelAsync(string, string, Func{TState, ImmutableArray{JoinedWorkflowArm{TState}}, TState}, VisitPolicy{TState}?, VisitPolicy{TState}?, string?, ParallelArm{TState}[])"/>.
/// </summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
/// <param name="Label">The stable portable fork edge label for this arm.</param>
/// <param name="Body">The imperative arm body.</param>
public sealed record ParallelArm<TState>(
    string Label,
    Func<WorkflowContext<TState>, TState, WorkflowTask<TState>> Body);
