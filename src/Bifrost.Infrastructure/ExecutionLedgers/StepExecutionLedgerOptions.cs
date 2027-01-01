// =============================================================================
// <copyright file="StepExecutionLedgerOptions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Infrastructure.ExecutionLedgers;

/// <summary>
/// Configuration options for <see cref="InMemoryStepExecutionLedger"/>.
/// </summary>
/// <remarks>
/// <see cref="InMemoryStepExecutionLedger"/> uses BitFaster.Caching's bounded W-TinyLFU
/// (<c>ConcurrentLfu</c>) with bounded capacity and optional write-based expiration so long-lived hosts
/// never grow memory unboundedly (U-21, U-23).
/// </remarks>
public sealed class StepExecutionLedgerOptions
{
    private int cacheCapacity = 10000;
    private TimeSpan? expireAfterWrite = TimeSpan.FromHours(1);

    /// <summary>
    /// Gets or sets the maximum capacity of the bounded W-TinyLFU cache.
    /// </summary>
    /// <value>
    /// The maximum number of cache entries. Default is 10,000.
    /// </value>
    /// <remarks>
    /// When capacity is exceeded, cold/low-frequency entries are evicted.
    /// </remarks>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when value is zero or negative.</exception>
    public int CacheCapacity
    {
        get => this.cacheCapacity;
        set
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value);
            this.cacheCapacity = value;
        }
    }

    /// <summary>
    /// Gets or sets the maximum duration after write before a cached entry is evicted by BitFaster.
    /// </summary>
    /// <value>
    /// The write-expiration duration, or <c>null</c> to disable cache-level write expiration.
    /// Default is 1 hour.
    /// </value>
    /// <remarks>
    /// Per-call TTLs supplied to <see cref="InMemoryStepExecutionLedger.CacheResultAsync{TResult}"/>
    /// continue to be enforced via the injected <see cref="TimeProvider"/>.
    /// </remarks>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when value is zero or negative.</exception>
    public TimeSpan? ExpireAfterWrite
    {
        get => this.expireAfterWrite;
        set
        {
            if (value.HasValue)
            {
                ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value.GetValueOrDefault(), TimeSpan.Zero);
            }

            this.expireAfterWrite = value;
        }
    }
}
