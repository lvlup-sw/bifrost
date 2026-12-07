// =============================================================================
// <copyright file="BifrostFusionCacheOptions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;

using StackExchange.Redis;

using ZiggyCreatures.Caching.Fusion;

namespace Bifrost.Caching.Fusion;

/// <summary>
/// Configuration options for registering ZiggyCreatures.FusionCache via <c>.AsHybridCache()</c>
/// as Bifrost's default <see cref="Microsoft.Extensions.Caching.Hybrid.HybridCache"/> implementation.
/// </summary>
/// <remarks>
/// <para>
/// Per Bifrost Invariant U-1, any Redis L2 cache and pub/sub backplane configured here are strictly
/// ephemeral cache and invalidation layers, never a durable system of record.
/// </para>
/// </remarks>
public sealed class BifrostFusionCacheOptions
{
    private TimeSpan _defaultDuration = TimeSpan.FromMinutes(15);
    private TimeSpan? _localCacheDuration;
    private long? _memoryCacheSizeLimit;
    private TimeSpan _jitterMaxDuration = TimeSpan.FromSeconds(5);
    private TimeSpan _failSafeMaxDuration = TimeSpan.FromHours(2);
    private TimeSpan _failSafeThrottleDuration = TimeSpan.FromSeconds(30);
    private TimeSpan? _factorySoftTimeout = TimeSpan.FromSeconds(2);
    private TimeSpan? _factoryHardTimeout = TimeSpan.FromSeconds(30);
    private TimeSpan? _distributedCacheSoftTimeout = TimeSpan.FromSeconds(1);
    private TimeSpan? _distributedCacheHardTimeout = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Gets or sets the default entry expiration duration. Defaults to 15 minutes.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when value is not positive.</exception>
    public TimeSpan DefaultDuration
    {
        get => _defaultDuration;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value, TimeSpan.Zero);
            _defaultDuration = value;
        }
    }

    /// <summary>
    /// Gets or sets an optional shorter L1 in-memory cache expiration duration.
    /// When <c>null</c>, <see cref="DefaultDuration"/> applies to both L1 and L2.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when non-null value is not positive.</exception>
    public TimeSpan? LocalCacheDuration
    {
        get => _localCacheDuration;
        set
        {
            if (value.HasValue)
            {
                ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value.GetValueOrDefault(), TimeSpan.Zero);
            }

            _localCacheDuration = value;
        }
    }

    /// <summary>
    /// Gets or sets an optional maximum size limit for the underlying L1 <see cref="Microsoft.Extensions.Caching.Memory.MemoryCache"/>.
    /// When specified, FusionCache uses its own size-limited L1 instance (the shared <c>IMemoryCache</c>
    /// keeps its options) and default entries are assigned size <c>1</c> unless overridden.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when non-null value is not positive.</exception>
    public long? MemoryCacheSizeLimit
    {
        get => _memoryCacheSizeLimit;
        set
        {
            if (value.HasValue)
            {
                ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value.GetValueOrDefault());
            }

            _memoryCacheSizeLimit = value;
        }
    }

    /// <summary>
    /// Gets or sets the maximum random jitter added to cache entry durations to prevent synchronized expiry avalanches.
    /// Defaults to 5 seconds. Set to <see cref="TimeSpan.Zero"/> to disable jitter.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when value is negative.</exception>
    public TimeSpan JitterMaxDuration
    {
        get => _jitterMaxDuration;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, TimeSpan.Zero);
            _jitterMaxDuration = value;
        }
    }

    /// <summary>
    /// Gets or sets a value indicating whether fail-safe stale-on-error fallback is enabled.
    /// Defaults to <c>true</c>.
    /// </summary>
    public bool EnableFailSafe { get; set; } = true;

    /// <summary>
    /// Gets or sets the maximum total duration a stale entry may remain eligible for fail-safe fallback.
    /// Defaults to 2 hours.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when value is not positive.</exception>
    public TimeSpan FailSafeMaxDuration
    {
        get => _failSafeMaxDuration;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value, TimeSpan.Zero);
            _failSafeMaxDuration = value;
        }
    }

    /// <summary>
    /// Gets or sets the cooldown duration before retrying a failed factory after a fail-safe activation.
    /// Defaults to 30 seconds.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when value is negative.</exception>
    public TimeSpan FailSafeThrottleDuration
    {
        get => _failSafeThrottleDuration;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, TimeSpan.Zero);
            _failSafeThrottleDuration = value;
        }
    }

    /// <summary>
    /// Gets or sets the soft timeout before returning a stale fail-safe value while the factory completes in the background.
    /// Defaults to 2 seconds. Set to <c>null</c> to disable soft timeouts.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when non-null value is not positive.</exception>
    public TimeSpan? FactorySoftTimeout
    {
        get => _factorySoftTimeout;
        set
        {
            if (value.HasValue)
            {
                ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value.GetValueOrDefault(), TimeSpan.Zero);
            }

            _factorySoftTimeout = value;
        }
    }

    /// <summary>
    /// Gets or sets the hard timeout for upstream factory execution.
    /// Defaults to 30 seconds. Set to <c>null</c> to disable hard timeouts.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when non-null value is not positive.</exception>
    public TimeSpan? FactoryHardTimeout
    {
        get => _factoryHardTimeout;
        set
        {
            if (value.HasValue)
            {
                ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value.GetValueOrDefault(), TimeSpan.Zero);
            }

            _factoryHardTimeout = value;
        }
    }

    /// <summary>
    /// Gets or sets the soft timeout for L2 distributed cache operations.
    /// Defaults to 1 second. Set to <c>null</c> to disable.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when non-null value is not positive.</exception>
    public TimeSpan? DistributedCacheSoftTimeout
    {
        get => _distributedCacheSoftTimeout;
        set
        {
            if (value.HasValue)
            {
                ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value.GetValueOrDefault(), TimeSpan.Zero);
            }

            _distributedCacheSoftTimeout = value;
        }
    }

    /// <summary>
    /// Gets or sets the hard timeout for L2 distributed cache operations.
    /// Defaults to 5 seconds. Set to <c>null</c> to disable.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when non-null value is not positive.</exception>
    public TimeSpan? DistributedCacheHardTimeout
    {
        get => _distributedCacheHardTimeout;
        set
        {
            if (value.HasValue)
            {
                ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value.GetValueOrDefault(), TimeSpan.Zero);
            }

            _distributedCacheHardTimeout = value;
        }
    }

    /// <summary>
    /// Gets or sets an optional cache key prefix applied to all FusionCache keys.
    /// Defaults to <c>"bifrost:"</c>.
    /// </summary>
    public string? CacheKeyPrefix { get; set; } = "bifrost:";

    /// <summary>
    /// Gets or sets the optional StackExchange.Redis connection string for L2 distributed caching.
    /// When <c>null</c> or whitespace, only L1 in-memory caching is configured unless an
    /// <see cref="Microsoft.Extensions.Caching.Distributed.IDistributedCache"/> is registered separately.
    /// </summary>
    public string? RedisConnectionString { get; set; }

    /// <summary>
    /// Gets or sets the Redis instance name prefix for <c>StackExchangeRedisCache</c>.
    /// Defaults to <c>"bifrost:"</c>.
    /// </summary>
    public string? RedisInstanceName { get; set; } = "bifrost:";

    /// <summary>
    /// Gets or sets an optional factory creating the <see cref="IConnectionMultiplexer"/> for Redis L2 and backplane.
    /// </summary>
    public Func<Task<IConnectionMultiplexer>>? ConnectionMultiplexerFactory { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether to register the StackExchange.Redis pub/sub backplane
    /// for multi-node L1 invalidation when Redis L2 is configured. Defaults to <c>true</c>.
    /// </summary>
    public bool EnableRedisBackplane { get; set; } = true;

    /// <summary>
    /// Gets or sets an optional separate Redis connection string for the backplane.
    /// Defaults to <see cref="RedisConnectionString"/> when <c>null</c>. When set, the backplane
    /// connects to this endpoint even if <see cref="ConnectionMultiplexerFactory"/> is set (the
    /// factory then serves only the L2 cache).
    /// </summary>
    public string? BackplaneRedisConnectionString { get; set; }

    /// <summary>
    /// Gets or sets an optional channel prefix for backplane pub/sub notifications.
    /// </summary>
    public string? BackplaneChannelPrefix { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether FusionCache may bind to an
    /// <see cref="Microsoft.Extensions.Caching.Distributed.MemoryDistributedCache"/> registered in DI.
    /// Defaults to <c>false</c>.
    /// </summary>
    public bool AllowMemoryDistributedCache { get; set; }

    /// <summary>
    /// Gets or sets optional <see cref="System.Text.Json.JsonSerializerOptions"/> passed to
    /// <c>WithSystemTextJsonSerializer</c>.
    /// </summary>
    public JsonSerializerOptions? JsonSerializerOptions { get; set; }

    /// <summary>
    /// Gets or sets an optional callback to customize the underlying <see cref="FusionCacheOptions"/>.
    /// </summary>
    public Action<FusionCacheOptions>? ConfigureFusionCache { get; set; }

    /// <summary>
    /// Gets or sets an optional callback to customize the default <see cref="FusionCacheEntryOptions"/>.
    /// </summary>
    public Action<FusionCacheEntryOptions>? ConfigureDefaultEntryOptions { get; set; }
}
