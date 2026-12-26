// =============================================================================
// <copyright file="RunScopedExchangeCounter.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections.Concurrent;
using System.Threading;

namespace Bifrost.Tests.Shared;

/// <summary>
/// Tags SQL exchanges by logical run/correlation scope via <see cref="AsyncLocal{T}"/> so
/// concurrent background sweeper or supervisor ticks cannot pollute DR-15 SQL count-gate windows
/// under CPU load (DR-31).
/// </summary>
internal sealed class RunScopedExchangeCounter
{
    private static readonly AsyncLocal<string?> CurrentScopeId = new();
    private readonly ConcurrentDictionary<string, int> counts = new(StringComparer.Ordinal);

    /// <summary>Gets the active correlation scope id on the current async flow, if any.</summary>
    public static string? ActiveScope => CurrentScopeId.Value;

    /// <summary>Enters a logical counting scope for the current async flow.</summary>
    /// <param name="scopeId">The unique run or test-window scope identifier.</param>
    /// <returns>A disposable handle that restores the previous scope on exit.</returns>
    public ScopeHandle EnterScope(string scopeId)
    {
        if (string.IsNullOrWhiteSpace(scopeId))
        {
            throw new ArgumentException("Scope identifier must be non-empty.", nameof(scopeId));
        }

        this.counts.TryAdd(scopeId, 0);
        var previous = CurrentScopeId.Value;
        CurrentScopeId.Value = scopeId;
        return new ScopeHandle(previous);
    }

    /// <summary>Records one SQL exchange against the currently active async-flow scope, if present.</summary>
    public void RecordExchange()
    {
        if (CurrentScopeId.Value is { } scopeId)
        {
            this.counts.AddOrUpdate(scopeId, 1, static (_, count) => count + 1);
        }
    }

    /// <summary>Gets the exact count of exchanges recorded for <paramref name="scopeId"/>.</summary>
    /// <param name="scopeId">The scope identifier.</param>
    /// <returns>The recorded exchange count.</returns>
    public int CountFor(string scopeId) => this.counts.TryGetValue(scopeId, out var count) ? count : 0;

    /// <summary>Restores the prior async-flow correlation scope on disposal.</summary>
    internal readonly struct ScopeHandle : IDisposable
    {
        private readonly string? previous;

        internal ScopeHandle(string? previous)
        {
            this.previous = previous;
        }

        /// <inheritdoc/>
        public void Dispose() => CurrentScopeId.Value = this.previous;
    }
}
