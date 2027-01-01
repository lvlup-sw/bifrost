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
/// <see cref="InMemoryBeliefStore"/> uses BitFaster.Caching's bounded <c>ConcurrentLru</c>
/// with a default capacity of <see cref="DefaultMaxCapacity"/> entries so long-lived hosts
/// never grow belief state unboundedly in memory (U-21, U-23).
/// </remarks>
public sealed class InMemoryBeliefStoreOptions
{
    /// <summary>
    /// The default maximum number of belief entries retained in memory.
    /// </summary>
    public const int DefaultMaxCapacity = 100_000;

    private int maxCapacity = DefaultMaxCapacity;

    /// <summary>
    /// Gets or sets the maximum number of belief entries to retain in memory.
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
