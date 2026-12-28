// =============================================================================
// <copyright file="PoolReentrancyDetector.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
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
    private static readonly AsyncLocal<Hold?> ActivePools = new();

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

        var current = ActiveHead();
        for (var held = current; held is not null; held = held.Previous)
        {
            if (string.Equals(held.Key, poolKey, StringComparison.Ordinal))
            {
                throw new PoolReentrancyException("Async flow attempted a second checkout while already holding this connection pool.");
            }
        }

        var hold = new Hold(poolKey, current);
        ActivePools.Value = hold;
        return new PoolHoldScope(hold);
    }

    private static Hold? ActiveHead()
    {
        var head = ActivePools.Value;
        while (head is { Key: null })
        {
            head = head.Previous;
        }

        return head;
    }

    /// <summary>
    /// Each child flow inherits the current chain. An open failure or disposal in another execution
    /// context releases the same node, without installing the child's stack in its caller.
    /// </summary>
    internal sealed class Hold(string key, Hold? previous)
    {
        private string? key = key;

        internal string? Key => Volatile.Read(ref this.key);

        internal Hold? Previous { get; } = previous;

        internal void Release() => Interlocked.Exchange(ref this.key, null);
    }

    /// <summary>Disposable hold token for one physical pool checkout.</summary>
    internal readonly struct PoolHoldScope : IDisposable
    {
        private readonly Hold? hold;

        internal PoolHoldScope(Hold hold) => this.hold = hold;

        /// <inheritdoc/>
        public void Dispose()
        {
            if (this.hold is null)
            {
                return;
            }

            this.hold.Release();
            ActivePools.Value = ActiveHead();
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
