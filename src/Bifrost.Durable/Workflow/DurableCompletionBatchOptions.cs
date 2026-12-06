// =============================================================================
// <copyright file="DurableCompletionBatchOptions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Durable.Workflow;

/// <summary>Configures transaction coalescing for concurrent durable lease completions.</summary>
public sealed record DurableCompletionBatchOptions
{
    /// <summary>The default maximum number of concurrent completions staged into one PostgreSQL transaction.</summary>
    public const int DefaultMaxBatchSize = 32;

    /// <summary>Gets the maximum number of concurrent completions staged into one PostgreSQL transaction.</summary>
    public int MaxBatchSize { get; init; } = DefaultMaxBatchSize;
}
