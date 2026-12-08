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
/// <para>
/// These options control the caching behavior of the step execution ledger:
/// <list type="bullet">
///   <item><description>Cache implementation: BitFaster ConcurrentLfu (default) or ConcurrentDictionary (opt-out)</description></item>
///   <item><description>Cache capacity: Maximum number of entries (only for BitFaster)</description></item>
///   <item><description>ExpireAfterWrite: Optional write-based expiration window (only for BitFaster)</description></item>
/// </list>
/// </para>
/// <para>
/// By default, <see cref="InMemoryStepExecutionLedger"/> uses BitFaster.Caching's W-TinyLFU
/// (<c>ConcurrentLfu</c>) with bounded capacity and write-based expiration so long-lived hosts
/// do not grow memory unboundedly. Set <see cref="UseBitFasterCache"/> to <c>false</c> to opt out
/// to an unbounded <see cref="System.Collections.Concurrent.ConcurrentDictionary{TKey, TValue}"/>.
/// </para>
/// </remarks>
public sealed class StepExecutionLedgerOptions
{
    private int cacheCapacity = 10000;
    private TimeSpan? expireAfterWrite = TimeSpan.FromHours(1);

    /// <summary>
    /// Gets or sets a value indicating whether to use BitFaster ConcurrentLfu cache.
    /// </summary>
    /// <value>
    /// <c>true</c> to use BitFaster ConcurrentLfu (default); <c>false</c> to use ConcurrentDictionary.
    /// </value>
    /// <remarks>
    /// BitFaster's ConcurrentLfu provides bounded capacity with frequency-aware W-TinyLFU eviction.
    /// ConcurrentDictionary is unbounded but can be selected explicitly via opt-out.
    /// </remarks>
    public bool UseBitFasterCache { get; set; } = true;

    /// <summary>
    /// Gets or sets the maximum capacity of the cache when using BitFaster ConcurrentLfu.
    /// </summary>
    /// <value>
    /// The maximum number of cache entries. Default is 10,000.
    /// </value>
    /// <remarks>
    /// This setting only applies when <see cref="UseBitFasterCache"/> is <c>true</c>.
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
    /// This setting only applies when <see cref="UseBitFasterCache"/> is <c>true</c>.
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
