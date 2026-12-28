// =============================================================================
// <copyright file="PoolReentrancyDetector.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections.Immutable;
using System.Threading;

#if BIFROST_SCHEMA_LOCAL
namespace Bifrost.Schema.Conventions;
#else
namespace Bifrost.Conventions.Shared;
#endif

/// <summary>
/// Tracks open pooled connections per async execution flow and throws
/// <see cref="PoolReentrancyException"/> when code holding one connection from a pool
/// attempts to open a second connection from the same pool (DR-26, U-14).
/// </summary>
/// <remarks>
/// Disabled by default in production so steady-state <c>OpenConnectionAsync</c> pays zero
/// <see cref="AsyncLocal{T}"/> write cost. Test hosts enable <see cref="Enabled"/> unconditionally
/// so nested pool re-entrancy fails deterministically even when <c>MaxPoolSize = 64</c>.
/// </remarks>
internal static class PoolReentrancyDetector
{
    private static readonly AsyncLocal<ImmutableStack<string>?> ActivePools = new();

    /// <summary>Gets or sets a value indicating whether pool re-entrancy detection is active.</summary>
    public static bool Enabled { get; set; }

    /// <summary>
    /// Enters a connection hold scope for <paramref name="poolKey"/>. Throws
    /// <see cref="PoolReentrancyException"/> when <see cref="Enabled"/> is <see langword="true"/>
    /// and the current async flow already holds a connection from the same pool.
    /// </summary>
    /// <param name="poolKey">The canonical identifier of the physical connection pool.</param>
    /// <returns>A zero-allocation scope handle whose disposal releases the hold.</returns>
    public static PoolHoldScope Enter(string poolKey)
    {
        if (!Enabled)
        {
            return default;
        }

        if (string.IsNullOrEmpty(poolKey))
        {
            throw new ArgumentException("Pool key must be non-empty.", nameof(poolKey));
        }

        var current = ActivePools.Value ?? ImmutableStack<string>.Empty;
        foreach (var held in current)
        {
            if (string.Equals(held, poolKey, StringComparison.Ordinal))
            {
                throw new PoolReentrancyException(
                    $"Async flow attempted nested OpenConnectionAsync on pool '{poolKey}' while already holding an open connection from that pool.");
            }
        }

        ActivePools.Value = current.Push(poolKey);
        return new PoolHoldScope(poolKey);
    }

    private static void Exit(string poolKey)
    {
        var current = ActivePools.Value;
        if (current is null || current.IsEmpty)
        {
            return;
        }

        if (string.Equals(current.Peek(), poolKey, StringComparison.Ordinal))
        {
            var next = current.Pop();
            ActivePools.Value = next.IsEmpty ? null : next;
            return;
        }

        var rebuilt = ImmutableStack<string>.Empty;
        var removed = false;
        foreach (var item in current)
        {
            if (!removed && string.Equals(item, poolKey, StringComparison.Ordinal))
            {
                removed = true;
                continue;
            }

            rebuilt = rebuilt.Push(item);
        }

        var ordered = ImmutableStack<string>.Empty;
        foreach (var item in rebuilt)
        {
            ordered = ordered.Push(item);
        }

        ActivePools.Value = ordered.IsEmpty ? null : ordered;
    }

    /// <summary>Disposable hold token for one physical pool checkout.</summary>
    internal struct PoolHoldScope : IDisposable
    {
        private string? poolKey;

        internal PoolHoldScope(string poolKey)
        {
            this.poolKey = poolKey;
        }

        /// <inheritdoc/>
        public void Dispose()
        {
            var key = Interlocked.Exchange(ref this.poolKey, null);
            if (key is not null)
            {
                Exit(key);
            }
        }
    }
}

/// <summary>Raised when an async flow opens a second pooled connection while already holding one from the same pool.</summary>
internal sealed class PoolReentrancyException : InvalidOperationException
{
    /// <summary>Initializes a new instance of the <see cref="PoolReentrancyException"/> class.</summary>
    /// <param name="message">The diagnostic message.</param>
    public PoolReentrancyException(string message)
        : base(message)
    {
    }
}
