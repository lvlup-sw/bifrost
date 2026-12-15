// =============================================================================
// <copyright file="DispatchOutcomeHandlers.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Services;

/// <summary>
/// Groups optional non-success state reducers for a durable job dispatch so workflows
/// can reuse a single typed policy instead of repeating four handler arguments on every dispatch.
/// </summary>
/// <typeparam name="TState">The portable workflow state type.</typeparam>
/// <param name="OnFailure">Optional reducer invoked when the dispatch fails.</param>
/// <param name="OnCancelled">Optional reducer invoked when the dispatch is cancelled.</param>
/// <param name="OnSuperseded">Optional reducer invoked when the dispatch is superseded.</param>
/// <param name="OnReviewRequired">Optional reducer invoked when the dispatch requires operator review.</param>
public sealed record DispatchOutcomeHandlers<TState>(
    Func<TState, DispatchFailure, TState>? OnFailure = null,
    Func<TState, DispatchCancellation, TState>? OnCancelled = null,
    Func<TState, DispatchSupersession, TState>? OnSuperseded = null,
    Func<TState, DispatchReviewRequired, TState>? OnReviewRequired = null);
