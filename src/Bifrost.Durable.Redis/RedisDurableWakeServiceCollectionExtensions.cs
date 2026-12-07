// =============================================================================
// <copyright file="RedisDurableWakeServiceCollectionExtensions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

using StackExchange.Redis;

namespace Bifrost.Durable.Redis;

/// <summary>
/// Dependency injection extensions for registering the opt-in <see cref="RedisAdvisoryWakeNotifier"/>
/// Pub/Sub backplane as the active <see cref="IPoolWakeNotifier"/>.
/// </summary>
public static class RedisDurableWakeServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="RedisAdvisoryWakeNotifier"/> as the active <see cref="IPoolWakeNotifier"/>
    /// for high-fanout durable worker clusters.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="configure">Optional callback to configure <see cref="BifrostDurableRedisWakeOptions"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    public static IServiceCollection AddBifrostDurableRedisWake(
        this IServiceCollection services,
        Action<BifrostDurableRedisWakeOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddOptions<BifrostDurableRedisWakeOptions>();
        if (configure is not null)
        {
            services.Configure(configure);
        }

        services.TryAddSingleton(provider =>
        {
            var options = provider.GetRequiredService<IOptions<BifrostDurableRedisWakeOptions>>().Value;
            var logger = provider.GetService<ILogger<RedisAdvisoryWakeNotifier>>();
            var timeProvider = provider.GetService<TimeProvider>();

            // Precedence: factory, then the registered multiplexer, then the connection string.
            if (options.ConnectionMultiplexerFactory is null
                && provider.GetService<IConnectionMultiplexer>() is { } registeredMultiplexer)
            {
                return new RedisAdvisoryWakeNotifier(registeredMultiplexer, options, logger, timeProvider);
            }

            if (options.ConnectionMultiplexerFactory is null && string.IsNullOrWhiteSpace(options.ConnectionString))
            {
                throw new InvalidOperationException(
                    "Redis wake hints are enabled but no Redis connection is configured. Set "
                    + $"{nameof(BifrostDurableRedisWakeOptions)}.{nameof(BifrostDurableRedisWakeOptions.ConnectionMultiplexerFactory)}, "
                    + $"register an {nameof(IConnectionMultiplexer)}, or set {nameof(BifrostDurableRedisWakeOptions.ConnectionString)}.");
            }

            return new RedisAdvisoryWakeNotifier(options, logger, timeProvider);
        });

        services.Replace(ServiceDescriptor.Singleton<IPoolWakeNotifier>(
            provider => provider.GetRequiredService<RedisAdvisoryWakeNotifier>()));

        return services;
    }
}
