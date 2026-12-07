// =============================================================================
// <copyright file="InMemoryBeliefStoreOptions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Infrastructure.Selection;

/// <summary>
/// Configuration options for <see cref="InMemoryBeliefStore"/>.
/// </summary>
/// <remarks>
/// <para>
/// By default, <see cref="InMemoryBeliefStore"/> uses BitFaster.Caching's bounded
/// <c>ConcurrentLru</c> with a generous capacity of <see cref="DefaultMaxCapacity"/> entries
/// so long-lived hosts cannot grow belief state unboundedly in memory.
/// </para>
/// <para>
/// Set <see cref="UseBoundedCache"/> to <c>false</c> to opt out to an unbounded
/// <see cref="System.Collections.Concurrent.ConcurrentDictionary{TKey, TValue}"/>.
/// </para>
/// </remarks>
public sealed class InMemoryBeliefStoreOptions
{
    /// <summary>
    /// The default maximum number of belief entries retained in memory.
    /// </summary>
    public const int DefaultMaxCapacity = 100_000;

    private int maxCapacity = DefaultMaxCapacity;

    /// <summary>
    /// Gets or sets a value indicating whether bounded BitFaster caching is enabled.
    /// </summary>
    /// <value>
    /// <c>true</c> to use BitFaster <c>ConcurrentLru</c> with bounded eviction (default);
    /// <c>false</c> to use an unbounded <see cref="System.Collections.Concurrent.ConcurrentDictionary{TKey, TValue}"/>.
    /// </value>
    public bool UseBoundedCache { get; set; } = true;

    /// <summary>
    /// Gets or sets the maximum number of belief entries to retain when bounded caching is enabled.
    /// </summary>
    /// <value>
    /// The maximum number of entries. Default is 100,000.
    /// </value>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when value is zero or negative.</exception>
    public int MaxCapacity
    {
        get => this.maxCapacity;
        set
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value);
            this.maxCapacity = value;
        }
    }
}
