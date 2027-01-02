// =============================================================================
// <copyright file="FusionCacheServiceCollectionExtensions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.Caching.Distributed;
using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

using StackExchange.Redis;

using ZiggyCreatures.Caching.Fusion;
using ZiggyCreatures.Caching.Fusion.Backplane.StackExchangeRedis;
using ZiggyCreatures.Caching.Fusion.Locking.Distributed.Redis;

namespace Bifrost.Caching.Fusion;

/// <summary>
/// Extension methods for registering ZiggyCreatures.FusionCache via <c>.AsHybridCache()</c>
/// as Bifrost's default <see cref="HybridCache"/> implementation.
/// </summary>
public static class FusionCacheServiceCollectionExtensions
{
    /// <summary>
    /// The private DI key of the size-limited L1 <see cref="IMemoryCache"/> that FusionCache owns.
    /// The shared, unkeyed <see cref="IMemoryCache"/> is never given a size limit, because every
    /// host write to a size-limited cache must carry an entry size.
    /// </summary>
    private static readonly object SizeLimitedMemoryCacheKey = new();

    /// <summary>DI key of the shared L2 (and locker, and default backplane) connection.</summary>
    internal static readonly object CacheConnectionKey = new();

    /// <summary>DI key of the separate backplane connection, when one is configured.</summary>
    internal static readonly object BackplaneConnectionKey = new();

    /// <summary>The AppContext switch that turns on L2 forced reconnect.</summary>
    internal const string RedisCacheForceReconnectSwitch = "Microsoft.AspNetCore.Caching.StackExchangeRedis.UseForceReconnect";

    /// <summary>
    /// Registers <see cref="IFusionCache"/> and wires it via <c>.AsHybridCache()</c> as the
    /// default <see cref="HybridCache"/> service with L1 memory, optional L2 StackExchange.Redis,
    /// single-flight stampede protection, fail-safe stale-on-error fallback, soft/hard timeouts,
    /// jittered TTLs, optional Redis pub/sub backplane invalidation and an optional Redis distributed
    /// locker. The L2 cache, backplane and locker share one <c>IConnectionMultiplexer</c>.
    /// </summary>
    /// <exception cref="InvalidOperationException">Thrown when the configured options are inconsistent.</exception>
    /// <param name="services">The service collection.</param>
    /// <param name="configure">
    /// Optional action to configure <see cref="BifrostFusionCacheOptions"/>. It runs once, at
    /// registration, and is the only source of these options: registration-time decisions (L1 size
    /// limit, Redis L2, backplane and locker wiring) need them before the container is built. The
    /// validated result is registered as <c>IOptions&lt;BifrostFusionCacheOptions&gt;</c>, so the
    /// resolved options always equal what the cache was built from; <c>services.Configure</c> or
    /// <c>PostConfigure</c> calls for this type have no effect.
    /// </param>
    /// <param name="configureBuilder">Optional callback for advanced <see cref="IFusionCacheBuilder"/> customization.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <remarks>
    /// <para>
    /// One options snapshot drives both the registration-time decisions and
    /// <c>IOptions&lt;BifrostFusionCacheOptions&gt;</c>, so the two can never diverge.
    /// </para>
    /// <para>
    /// Each consumer resolves its connection from the container through its options, never from a
    /// captured instance, so the container owns the connection and disposes it at shutdown even
    /// when nothing else resolves it.
    /// </para>
    /// <para>
    /// With the <c>UseForceReconnect</c> switch on, the L2 distributed cache can replace its
    /// multiplexer independently. With a connection string it gets a connection of its own that it opens and
    /// disposes. With a host factory each reconnect calls the factory again and still receives a
    /// non-owning view. The backplane and the locker keep the shared connection.
    /// </para>
    /// </remarks>
    public static IServiceCollection AddBifrostFusionCache(
        this IServiceCollection services,
        Action<BifrostFusionCacheOptions>? configure = null,
        Action<IFusionCacheBuilder>? configureBuilder = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        var options = new BifrostFusionCacheOptions();
        configure?.Invoke(options);
        options.Validate();
        services.Replace(ServiceDescriptor.Singleton<IOptions<BifrostFusionCacheOptions>>(Options.Create(options)));

        long limit = options.MemoryCacheSizeLimit;
        double compaction = options.MemoryCacheCompactionPercentage;
        services.AddKeyedSingleton<IMemoryCache>(
            SizeLimitedMemoryCacheKey,
            (_, _) => new MemoryCache(new MemoryCacheOptions
            {
                SizeLimit = limit,
                CompactionPercentage = compaction,
            }));

        object? cacheConnectionKey = null;
        if (options.HasRedisL2)
        {
            cacheConnectionKey = CacheConnectionKey;
            ConfigureRedisL2(services, options);
        }

        if (options.EnableRedisBackplane
            && (cacheConnectionKey is not null || options.HasSeparateBackplane))
        {
            ConfigureRedisBackplane(services, options, cacheConnectionKey);
        }

        if (options.EnableDistributedLocker)
        {
            services.AddFusionCacheRedisDistributedLocker(_ => { });
            services.AddOptions<RedisDistributedLockerOptions>().Configure<IServiceProvider>((locker, sp) =>
                locker.ConnectionMultiplexerFactory = ResolveConnectionFactory(sp, CacheConnectionKey));
        }

        var builder = services.AddFusionCache();
        builder
            .WithOptions(fc =>
            {
                if (!string.IsNullOrWhiteSpace(options.CacheKeyPrefix))
                {
                    fc.CacheKeyPrefix = options.CacheKeyPrefix;
                }

                fc.BackplaneChannelPrefix = options.ResolvedBackplaneChannelPrefix;
                fc.EnableAutoRecovery = options.EnableAutoRecovery;
                fc.AutoRecoveryMaxItems = options.AutoRecoveryMaxItems;
                fc.AutoRecoveryDelay = options.AutoRecoveryDelay;
                fc.WaitForInitialBackplaneSubscribe = options.WaitForInitialBackplaneSubscribe;
                fc.DistributedCacheCircuitBreakerDuration = options.DistributedCacheCircuitBreakerDuration ?? TimeSpan.Zero;
                fc.BackplaneCircuitBreakerDuration = options.BackplaneCircuitBreakerDuration ?? TimeSpan.Zero;
                fc.PreferSyncSerialization = true;
                fc.SkipAutoCloneForImmutableObjects = true;
                fc.DisableTagging = options.DisableTagging;
                fc.DefaultEntryOptionsProvider = new PrefixRoutedEntryOptionsProvider();

                options.ConfigureFusionCache?.Invoke(fc);
            })
            .WithDefaultEntryOptions(entry =>
            {
                entry.Duration = options.DefaultDuration;
                entry.MemoryCacheDuration = options.LocalCacheDuration;
                entry.JitterMaxDuration = options.JitterMaxDuration;
                entry.IsFailSafeEnabled = options.EnableFailSafe;
                entry.FailSafeMaxDuration = options.FailSafeMaxDuration;
                entry.FailSafeThrottleDuration = options.FailSafeThrottleDuration;
                entry.FactorySoftTimeout = options.FactorySoftTimeout ?? Timeout.InfiniteTimeSpan;
                entry.FactoryHardTimeout = options.FactoryHardTimeout ?? Timeout.InfiniteTimeSpan;
                entry.DistributedCacheSoftTimeout = options.DistributedCacheSoftTimeout ?? Timeout.InfiniteTimeSpan;
                entry.DistributedCacheHardTimeout = options.DistributedCacheHardTimeout ?? Timeout.InfiniteTimeSpan;
                entry.AllowBackgroundDistributedCacheOperations = options.AllowBackgroundDistributedCacheOperations;
                entry.AllowBackgroundBackplaneOperations = options.AllowBackgroundBackplaneOperations;
                entry.DistributedLockTimeout = options.DistributedLockTimeout;
                entry.Size = 1;

                options.ConfigureDefaultEntryOptions?.Invoke(entry);
            })
            .WithSerializer(new BifrostBufferFusionCacheSerializer(options.JsonSerializerOptions))
            .TryWithRegisteredLogger()
            .TryWithRegisteredMemoryCache()
            .TryWithRegisteredDistributedCache(ignoreMemoryDistributedCache: !options.AllowMemoryDistributedCache)
            .TryWithRegisteredBackplane()
            .TryWithRegisteredDistributedLocker()
            .AsHybridCache();

        builder.WithMemoryCache(sp => sp.GetRequiredKeyedService<IMemoryCache>(SizeLimitedMemoryCacheKey));

        configureBuilder?.Invoke(builder);

        return services;
    }

    /// <summary>
    /// Whether the <c>UseForceReconnect</c> switch is on. With it, the L2 distributed cache closes and
    /// reopens its multiplexer after connection errors.
    /// </summary>
    internal static bool IsRedisCacheForceReconnectEnabled() =>
        AppContext.TryGetSwitch(RedisCacheForceReconnectSwitch, out var enabled) && enabled;

    private static void ConfigureRedisL2(IServiceCollection services, BifrostFusionCacheOptions options)
    {
        services.AddKeyedSingleton(
            CacheConnectionKey,
            (_, _) => CreateCacheConnection(options));

        string? instanceName = string.IsNullOrWhiteSpace(options.RedisInstanceName)
            ? null
            : options.RedisInstanceName;

        if (options.ConnectionMultiplexerFactory is { } hostFactory && IsRedisCacheForceReconnectEnabled())
        {
            RegisterRedisDistributedCache(
                services,
                _ => BifrostRedisBufferDistributedCache.CreateForceReconnectHost(hostFactory, instanceName));
            return;
        }

        if (IsRedisCacheForceReconnectEnabled())
        {
            var connectionString = options.RedisConnectionString
                ?? throw new InvalidOperationException("RedisConnectionString is required when Redis L2 is enabled.");
            var l2Configuration = SharedRedisConnection.BuildConfiguration(connectionString, options, "cache");
            RegisterRedisDistributedCache(
                services,
                _ => BifrostRedisBufferDistributedCache.CreateForceReconnectOwned(l2Configuration, instanceName));
            return;
        }

        RegisterRedisDistributedCache(
            services,
            sp => BifrostRedisBufferDistributedCache.CreateShared(
                sp.GetRequiredKeyedService<SharedRedisConnection>(CacheConnectionKey),
                instanceName));
    }

    private static void RegisterRedisDistributedCache(
        IServiceCollection services,
        Func<IServiceProvider, BifrostRedisBufferDistributedCache> factory)
    {
        services.Replace(ServiceDescriptor.Singleton(factory));
        services.Replace(ServiceDescriptor.Singleton<IDistributedCache>(
            static sp => sp.GetRequiredService<BifrostRedisBufferDistributedCache>()));
        services.Replace(ServiceDescriptor.Singleton<IBufferDistributedCache>(
            static sp => sp.GetRequiredService<BifrostRedisBufferDistributedCache>()));
    }

    private static void ConfigureRedisBackplane(
        IServiceCollection services,
        BifrostFusionCacheOptions options,
        object? cacheConnectionKey)
    {
        var backplaneConnectionKey = cacheConnectionKey;
        if (options.HasSeparateBackplane)
        {
            backplaneConnectionKey = BackplaneConnectionKey;
            RegisterSeparateBackplaneConnection(services, options);
        }

        var resolvedKey = backplaneConnectionKey
            ?? throw new InvalidOperationException("Backplane connection key must be resolved.");
        services.AddFusionCacheStackExchangeRedisBackplane(_ => { });
        services.AddOptions<RedisBackplaneOptions>().Configure<IServiceProvider>((backplane, sp) =>
            backplane.ConnectionMultiplexerFactory = ResolveConnectionFactory(sp, resolvedKey));
    }

    private static void RegisterSeparateBackplaneConnection(
        IServiceCollection services,
        BifrostFusionCacheOptions options) =>
        services.AddKeyedSingleton(
            BackplaneConnectionKey,
            (_, _) => CreateBackplaneConnection(options));

    private static SharedRedisConnection CreateCacheConnection(BifrostFusionCacheOptions options)
    {
        if (options.ConnectionMultiplexerFactory is { } factory)
        {
            return new SharedRedisConnection(factory, owned: false);
        }

        var connectionString = options.RedisConnectionString
            ?? throw new InvalidOperationException("RedisConnectionString is required when Redis L2 is enabled.");
        return SharedRedisConnection.FromConfiguration(
            SharedRedisConnection.BuildConfiguration(connectionString, options, "cache"));
    }

    private static SharedRedisConnection CreateBackplaneConnection(BifrostFusionCacheOptions options)
    {
        if (options.BackplaneConnectionMultiplexerFactory is { } backplaneFactory)
        {
            return new SharedRedisConnection(backplaneFactory, owned: false);
        }

        var connectionString = options.BackplaneRedisConnectionString
            ?? throw new InvalidOperationException("BackplaneRedisConnectionString is required for a separate backplane.");
        return SharedRedisConnection.FromConfiguration(
            SharedRedisConnection.BuildConfiguration(connectionString, options, "backplane"));
    }

    private static Func<Task<IConnectionMultiplexer>> ResolveConnectionFactory(IServiceProvider services, object key) =>
        services.GetRequiredKeyedService<SharedRedisConnection>(key).GetSharedAsync;

    private sealed class PrefixRoutedEntryOptionsProvider : FusionCacheEntryOptionsProvider
    {
        private FusionCacheEntryOptions? immutableOptions;
        private FusionCacheEntryOptions? pointerOptions;
        private FusionCacheEntryOptions? queryOptions;

        public override FusionCacheEntryOptions? GetEntryOptions(
            FusionCacheEntryOptionsProviderContext ctx,
            string key,
            out bool canMutate)
        {
            canMutate = false;
            var logicalKey = key.AsSpan();
            if (IsImmutablePrefix(logicalKey))
            {
                return Volatile.Read(ref this.immutableOptions) ?? this.CreateImmutableOptions(ctx);
            }

            if (logicalKey.StartsWith("ptr:", StringComparison.Ordinal))
            {
                return Volatile.Read(ref this.pointerOptions) ?? this.CreatePointerOptions(ctx);
            }

            if (!logicalKey.StartsWith("qry:", StringComparison.Ordinal))
            {
                return null;
            }

            return Volatile.Read(ref this.queryOptions) ?? this.CreateQueryOptions(ctx);
        }

        private FusionCacheEntryOptions CreateImmutableOptions(FusionCacheEntryOptionsProviderContext ctx)
        {
            var options = ctx.DuplicateDefaultEntryOptions();
            options.SkipBackplaneNotifications = true;
            return Interlocked.CompareExchange(ref this.immutableOptions, options, null) ?? options;
        }

        private FusionCacheEntryOptions CreatePointerOptions(FusionCacheEntryOptionsProviderContext ctx)
        {
            var options = ctx.DuplicateDefaultEntryOptions();
            options.IsFailSafeEnabled = false;
            options.DistributedCacheSoftTimeout = Timeout.InfiniteTimeSpan;
            options.DistributedCacheHardTimeout = TimeSpan.FromMilliseconds(250);
            return Interlocked.CompareExchange(ref this.pointerOptions, options, null) ?? options;
        }

        private FusionCacheEntryOptions CreateQueryOptions(FusionCacheEntryOptionsProviderContext ctx)
        {
            var options = ctx.DuplicateDefaultEntryOptions();
            options.IsFailSafeEnabled = false;
            options.SkipDistributedCacheRead = true;
            options.SkipDistributedCacheWrite = true;
            options.SkipBackplaneNotifications = false;
            options.MemoryCacheDuration = TimeSpan.FromSeconds(10);
            options.JitterMaxDuration = TimeSpan.FromMilliseconds(500);
            return Interlocked.CompareExchange(ref this.queryOptions, options, null) ?? options;
        }

        private static bool IsImmutablePrefix(ReadOnlySpan<char> key) =>
            key.StartsWith("imm:", StringComparison.Ordinal)
            || key.StartsWith("emb:", StringComparison.Ordinal)
            || key.StartsWith("step-json:", StringComparison.Ordinal)
            || key.StartsWith("step-mp:", StringComparison.Ordinal);
    }
}
