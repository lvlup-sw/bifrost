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
    /// <summary>The default L1 memory cache size limit (10,000 entries).</summary>
    public const long DefaultMemoryCacheSizeLimit = 10_000L;

    /// <summary>The default fraction of L1 memory cache entries compacted when the size limit is exceeded (10%).</summary>
    public const double DefaultMemoryCacheCompactionPercentage = 0.10;

    /// <summary>The default maximum number of queued auto-recovery items kept during prolonged Redis outages.</summary>
    public const int DefaultAutoRecoveryMaxItems = 10_000;

    private TimeSpan _defaultDuration = TimeSpan.FromMinutes(15);
    private TimeSpan? _localCacheDuration;
    private long _memoryCacheSizeLimit = DefaultMemoryCacheSizeLimit;
    private double _memoryCacheCompactionPercentage = DefaultMemoryCacheCompactionPercentage;
    private TimeSpan _jitterMaxDuration = TimeSpan.FromSeconds(5);
    private TimeSpan _failSafeMaxDuration = TimeSpan.FromHours(2);
    private TimeSpan _failSafeThrottleDuration = TimeSpan.FromSeconds(30);
    private TimeSpan? _factorySoftTimeout = TimeSpan.FromSeconds(2);
    private TimeSpan? _factoryHardTimeout = TimeSpan.FromSeconds(30);
    private TimeSpan? _distributedCacheSoftTimeout = TimeSpan.FromMilliseconds(100);
    private TimeSpan? _distributedCacheHardTimeout = TimeSpan.FromSeconds(1);
    private TimeSpan? _distributedCacheCircuitBreakerDuration = TimeSpan.FromSeconds(2);
    private TimeSpan? _backplaneCircuitBreakerDuration = TimeSpan.FromSeconds(2);
    private TimeSpan _distributedLockTimeout = TimeSpan.FromSeconds(2);
    private int _autoRecoveryMaxItems = DefaultAutoRecoveryMaxItems;
    private TimeSpan _autoRecoveryDelay = TimeSpan.FromMilliseconds(2500);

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
    /// Gets or sets the positive maximum size limit for the underlying L1 <see cref="Microsoft.Extensions.Caching.Memory.MemoryCache"/>.
    /// FusionCache uses its own size-limited L1 instance (the shared <c>IMemoryCache</c> keeps its options)
    /// and default entries are assigned size <c>1</c> unless overridden. Defaults to <see cref="DefaultMemoryCacheSizeLimit"/>.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when value is zero or negative.</exception>
    public long MemoryCacheSizeLimit
    {
        get => _memoryCacheSizeLimit;
        set
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value);
            _memoryCacheSizeLimit = value;
        }
    }

    /// <summary>
    /// Gets or sets the fraction of the L1 <see cref="Microsoft.Extensions.Caching.Memory.MemoryCache"/>
    /// compacted when <see cref="MemoryCacheSizeLimit"/> is exceeded. Defaults to <see cref="DefaultMemoryCacheCompactionPercentage"/> (0.10).
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when value is not finite or not strictly between 0 and 1.</exception>
    public double MemoryCacheCompactionPercentage
    {
        get => _memoryCacheCompactionPercentage;
        set
        {
            if (!double.IsFinite(value) || value <= 0.0 || value >= 1.0)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(value),
                    value,
                    "MemoryCacheCompactionPercentage must be strictly between 0.0 and 1.0.");
            }

            _memoryCacheCompactionPercentage = value;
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
    /// Gets or sets the soft timeout for L2 distributed cache operations. When it elapses and a
    /// fail-safe value exists, the stale value is served while the L2 call completes in the background.
    /// Defaults to 100 milliseconds (measured L2 p99 is at or below 5 ms). Set to <c>null</c> to disable.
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
    /// Gets or sets the hard timeout for L2 distributed cache operations, after which the L2 call is
    /// abandoned even without a fail-safe value. Defaults to 1 second. Set to <c>null</c> to disable.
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
    /// Gets or sets the circuit-breaker duration for L2 distributed cache failures.
    /// Defaults to 2 seconds. Set to <c>null</c> or <see cref="TimeSpan.Zero"/> to disable.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when non-null value is negative.</exception>
    public TimeSpan? DistributedCacheCircuitBreakerDuration
    {
        get => _distributedCacheCircuitBreakerDuration;
        set
        {
            if (value.HasValue)
            {
                ArgumentOutOfRangeException.ThrowIfLessThan(value.GetValueOrDefault(), TimeSpan.Zero);
            }

            _distributedCacheCircuitBreakerDuration = value;
        }
    }

    /// <summary>
    /// Gets or sets the circuit-breaker duration for backplane pub/sub failures.
    /// Defaults to 2 seconds. Set to <c>null</c> or <see cref="TimeSpan.Zero"/> to disable.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when non-null value is negative.</exception>
    public TimeSpan? BackplaneCircuitBreakerDuration
    {
        get => _backplaneCircuitBreakerDuration;
        set
        {
            if (value.HasValue)
            {
                ArgumentOutOfRangeException.ThrowIfLessThan(value.GetValueOrDefault(), TimeSpan.Zero);
            }

            _backplaneCircuitBreakerDuration = value;
        }
    }

    /// <summary>
    /// Gets or sets a value indicating whether L2 writes may complete in the background, so a
    /// <c>SetAsync</c> or factory result returns once L1 holds the value. Defaults to <c>true</c>.
    /// </summary>
    public bool AllowBackgroundDistributedCacheOperations { get; set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether backplane notifications may be published in the
    /// background. Defaults to <c>true</c>.
    /// </summary>
    public bool AllowBackgroundBackplaneOperations { get; set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether to register FusionCache's Redis distributed locker, so
    /// one factory runs across all nodes on a cache miss. Defaults to <c>false</c>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Use it for expensive factories, such as memoized model calls; it adds a lock round trip (and,
    /// under contention, waiting) to every miss, so it does not pay for cheap ones such as embeddings.
    /// The locker is a lease without a fencing token: it de-duplicates work, it does not make a
    /// read-modify-write atomic. It requires a Redis L2 (<see cref="RedisConnectionString"/> or
    /// <see cref="ConnectionMultiplexerFactory"/>) and shares its connection.
    /// </para>
    /// </remarks>
    public bool EnableDistributedLocker { get; set; }

    /// <summary>
    /// Gets or sets how long a factory waits for the distributed lock before it runs without it, so a
    /// timeout can still produce a duplicate factory run (single-flight is best effort).
    /// Defaults to 2 seconds. Applies only when <see cref="EnableDistributedLocker"/> is <c>true</c>.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when value is not positive.</exception>
    public TimeSpan DistributedLockTimeout
    {
        get => _distributedLockTimeout;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value, TimeSpan.Zero);
            _distributedLockTimeout = value;
        }
    }

    /// <summary>
    /// Gets or sets a value indicating whether FusionCache retries L2 writes and backplane
    /// notifications that failed while Redis was unreachable, once it recovers. Defaults to <c>true</c>.
    /// </summary>
    public bool EnableAutoRecovery { get; set; } = true;

    /// <summary>
    /// Gets or sets the maximum number of failed L2 and backplane items buffered for auto-recovery.
    /// Defaults to <see cref="DefaultAutoRecoveryMaxItems"/> (10,000).
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when value is zero or negative.</exception>
    public int AutoRecoveryMaxItems
    {
        get => _autoRecoveryMaxItems;
        set
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value);
            _autoRecoveryMaxItems = value;
        }
    }

    /// <summary>
    /// Gets or sets the delay before FusionCache drains queued auto-recovery items after reconnection.
    /// Defaults to 2.5 seconds.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when value is negative.</exception>
    public TimeSpan AutoRecoveryDelay
    {
        get => _autoRecoveryDelay;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(value, TimeSpan.Zero);
            _autoRecoveryDelay = value;
        }
    }

    /// <summary>
    /// Gets or sets a value indicating whether FusionCache disables tagging (<c>RemoveByTag</c> and <c>Clear</c>)
    /// to eliminate global tag checks on reads. Defaults to <c>true</c>.
    /// </summary>
    public bool DisableTagging { get; set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether the cache waits for the initial backplane subscription
    /// before it serves, so a node never misses invalidations sent right after start-up.
    /// Defaults to <c>true</c>.
    /// </summary>
    public bool WaitForInitialBackplaneSubscribe { get; set; } = true;

    /// <summary>
    /// Gets or sets the logical service name used in the Redis client name
    /// (<c>bifrost:{service}:{role}</c>) and in the default <see cref="BackplaneChannelPrefix"/>.
    /// When <c>null</c>, the entry assembly name is used.
    /// </summary>
    public string? ServiceName { get; set; }

    /// <summary>
    /// Gets or sets the RESP protocol for connections this package opens from a connection string.
    /// When <c>null</c>, the StackExchange.Redis default (RESP3 since 3.0) applies. Use
    /// <see cref="RedisProtocol.Resp2"/> behind a proxy that rejects <c>HELLO 3</c>. A
    /// <c>protocol=</c> setting in the connection string wins over this property.
    /// </summary>
    public RedisProtocol? Protocol { get; set; }

    /// <summary>
    /// Gets or sets an optional cache key prefix applied to all FusionCache keys.
    /// Defaults to <c>null</c> because L1 uses an isolated cache instance and Redis L2 applies
    /// <see cref="RedisInstanceName"/> directly in the socket buffer without string concatenation.
    /// </summary>
    public string? CacheKeyPrefix { get; set; }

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
    /// Gets or sets an optional factory creating the <see cref="IConnectionMultiplexer"/> for Redis L2,
    /// backplane and distributed locker. It is called once per registration and the result is shared;
    /// the package does not dispose a multiplexer the factory returns.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Without a factory, the package opens one multiplexer from <see cref="RedisConnectionString"/>
    /// (with <c>abortConnect=false</c> and <c>connectRetry=3</c> unless the string sets them) and
    /// shares it between the L2 cache, the backplane and the locker.
    /// </para>
    /// </remarks>
    public Func<Task<IConnectionMultiplexer>>? ConnectionMultiplexerFactory { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether to register the StackExchange.Redis pub/sub backplane
    /// for multi-node L1 invalidation when Redis L2 is configured. Defaults to <c>true</c>.
    /// </summary>
    public bool EnableRedisBackplane { get; set; } = true;

    /// <summary>
    /// Gets or sets an optional separate Redis connection string for the backplane.
    /// When <c>null</c>, the backplane shares the L2 connection. When set, the backplane opens its own
    /// multiplexer to this endpoint even if <see cref="ConnectionMultiplexerFactory"/> is set (the
    /// factory then serves only the L2 cache and the locker).
    /// </summary>
    public string? BackplaneRedisConnectionString { get; set; }

    /// <summary>
    /// Gets or sets an optional factory creating a separate <see cref="IConnectionMultiplexer"/> for the backplane.
    /// It is called once and the package does not dispose what it returns. Use it in place of
    /// <see cref="BackplaneRedisConnectionString"/> when the backplane endpoint needs token or certificate
    /// authentication that a connection string cannot carry.
    /// </summary>
    public Func<Task<IConnectionMultiplexer>>? BackplaneConnectionMultiplexerFactory { get; set; }

    /// <summary>
    /// Gets or sets an optional channel prefix for backplane pub/sub notifications.
    /// When <c>null</c>, it defaults to <c>bifrost:{service}</c> (see <see cref="ServiceName"/>), so
    /// services that share a Redis server do not receive each other's invalidations. Set the same
    /// value on services that deliberately share cache entries.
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
    /// the <see cref="System.Text.Json"/> fallback lane of Bifrost's three-lane buffer serializer.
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

    internal bool HasSeparateBackplane =>
        BackplaneConnectionMultiplexerFactory is not null || !string.IsNullOrWhiteSpace(BackplaneRedisConnectionString);

    internal bool HasRedisL2 => !string.IsNullOrWhiteSpace(RedisConnectionString) || ConnectionMultiplexerFactory is not null;

    internal string ResolvedServiceName =>
        !string.IsNullOrWhiteSpace(ServiceName)
            ? ServiceName
            : System.Reflection.Assembly.GetEntryAssembly()?.GetName().Name ?? "bifrost";

    internal string ResolvedBackplaneChannelPrefix =>
        !string.IsNullOrWhiteSpace(BackplaneChannelPrefix) ? BackplaneChannelPrefix : "bifrost:" + ResolvedServiceName;

    /// <summary>
    /// Validates the combination of settings that individual setters cannot check.
    /// </summary>
    /// <exception cref="InvalidOperationException">Thrown when the settings are inconsistent.</exception>
    internal void Validate()
    {
        if (EnableDistributedLocker && !HasRedisL2)
        {
            throw new InvalidOperationException(
                $"{nameof(EnableDistributedLocker)} requires a Redis L2: set {nameof(RedisConnectionString)} or {nameof(ConnectionMultiplexerFactory)}.");
        }

        if (BackplaneConnectionMultiplexerFactory is not null && !string.IsNullOrWhiteSpace(BackplaneRedisConnectionString))
        {
            throw new InvalidOperationException(
                $"Set {nameof(BackplaneRedisConnectionString)} or {nameof(BackplaneConnectionMultiplexerFactory)}, not both.");
        }

        if (LocalCacheDuration is { } local && local > DefaultDuration)
        {
            throw new InvalidOperationException(
                $"{nameof(LocalCacheDuration)} ({local}) must not exceed {nameof(DefaultDuration)} ({DefaultDuration}).");
        }
    }
}
