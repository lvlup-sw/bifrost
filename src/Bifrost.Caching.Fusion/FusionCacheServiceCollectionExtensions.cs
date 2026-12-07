// =============================================================================
// <copyright file="FusionCacheServiceCollectionExtensions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.DependencyInjection;

using ZiggyCreatures.Caching.Fusion;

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

    /// <summary>
    /// Registers <see cref="IFusionCache"/> and wires it via <c>.AsHybridCache()</c> as the
    /// default <see cref="HybridCache"/> service with L1 memory, optional L2 StackExchange.Redis,
    /// single-flight stampede protection, fail-safe stale-on-error fallback, soft/hard timeouts,
    /// jittered TTLs, and optional Redis pub/sub backplane invalidation.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="configure">
    /// Optional action to configure <see cref="BifrostFusionCacheOptions"/>. This delegate is the
    /// authoritative source for registration-time decisions (L1 size limit, Redis L2 and backplane
    /// wiring), because those services must be added before the container is built. It is also
    /// registered with the options pipeline so <c>IOptions&lt;BifrostFusionCacheOptions&gt;</c>
    /// reflects it; a separate <c>services.Configure</c> or <c>PostConfigure</c> call changes only
    /// that resolved view and does not add or remove Redis or size-limit registrations.
    /// </param>
    /// <param name="configureBuilder">Optional callback for advanced <see cref="IFusionCacheBuilder"/> customization.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddBifrostFusionCache(
        this IServiceCollection services,
        Action<BifrostFusionCacheOptions>? configure = null,
        Action<IFusionCacheBuilder>? configureBuilder = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        var options = new BifrostFusionCacheOptions();
        configure?.Invoke(options);

        services.AddOptions<BifrostFusionCacheOptions>();
        if (configure is not null)
        {
            services.Configure(configure);
        }

        if (options.MemoryCacheSizeLimit.HasValue)
        {
            var limit = options.MemoryCacheSizeLimit.Value;

            // FusionCache gets its own size-limited L1 so the host's shared IMemoryCache keeps
            // its options; DI owns (and disposes) the private instance.
            services.AddKeyedSingleton<IMemoryCache>(
                SizeLimitedMemoryCacheKey,
                (_, _) => new MemoryCache(new MemoryCacheOptions { SizeLimit = limit }));
        }
        else
        {
            services.AddMemoryCache();
        }

        var hasRedisL2 = !string.IsNullOrWhiteSpace(options.RedisConnectionString)
            || options.ConnectionMultiplexerFactory is not null;

        if (hasRedisL2)
        {
            services.AddStackExchangeRedisCache(redis =>
            {
                if (!string.IsNullOrWhiteSpace(options.RedisConnectionString))
                {
                    redis.Configuration = options.RedisConnectionString;
                }

                if (!string.IsNullOrWhiteSpace(options.RedisInstanceName))
                {
                    redis.InstanceName = options.RedisInstanceName;
                }

                if (options.ConnectionMultiplexerFactory is not null)
                {
                    redis.ConnectionMultiplexerFactory = options.ConnectionMultiplexerFactory;
                }
            });
        }

        var hasBackplaneConfig = !string.IsNullOrWhiteSpace(options.BackplaneRedisConnectionString)
            || hasRedisL2;

        if (options.EnableRedisBackplane && hasBackplaneConfig)
        {
            services.AddFusionCacheStackExchangeRedisBackplane(backplane =>
            {
                if (!string.IsNullOrWhiteSpace(options.BackplaneRedisConnectionString))
                {
                    // A dedicated backplane endpoint wins: the multiplexer factory connects to
                    // the L2 endpoint, so it must not be used for the backplane here.
                    backplane.Configuration = options.BackplaneRedisConnectionString;
                    return;
                }

                if (!string.IsNullOrWhiteSpace(options.RedisConnectionString))
                {
                    backplane.Configuration = options.RedisConnectionString;
                }

                if (options.ConnectionMultiplexerFactory is not null)
                {
                    backplane.ConnectionMultiplexerFactory = options.ConnectionMultiplexerFactory;
                }
            });
        }

        var builder = services.AddFusionCache();
        builder
            .WithOptions(fc =>
            {
                if (!string.IsNullOrWhiteSpace(options.CacheKeyPrefix))
                {
                    fc.CacheKeyPrefix = options.CacheKeyPrefix;
                }

                if (!string.IsNullOrWhiteSpace(options.BackplaneChannelPrefix))
                {
                    fc.BackplaneChannelPrefix = options.BackplaneChannelPrefix;
                }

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

                if (options.MemoryCacheSizeLimit.HasValue)
                {
                    entry.Size = 1;
                }

                options.ConfigureDefaultEntryOptions?.Invoke(entry);
            })
            .WithSystemTextJsonSerializer(options.JsonSerializerOptions)
            .TryWithRegisteredLogger()
            .TryWithRegisteredMemoryCache()
            .TryWithRegisteredDistributedCache(ignoreMemoryDistributedCache: !options.AllowMemoryDistributedCache)
            .TryWithRegisteredBackplane()
            .AsHybridCache();

        if (options.MemoryCacheSizeLimit.HasValue)
        {
            // Applied after TryWithRegisteredMemoryCache so the private instance wins.
            builder.WithMemoryCache(sp => sp.GetRequiredKeyedService<IMemoryCache>(SizeLimitedMemoryCacheKey));
        }

        configureBuilder?.Invoke(builder);

        return services;
    }
}
