// =============================================================================
// <copyright file="PostgresWorkDispatcherRegistration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using Strategos.Durable.Workflow;

namespace Strategos.Durable.Allocation;

/// <summary>Registers hosted <see cref="PostgresWorkDispatcher"/> instances in dependency injection.</summary>
public static partial class PostgresWorkDispatcherRegistration
{
    /// <summary>Registers a keyed <see cref="PostgresWorkDispatcher"/> and starts its continuous drain loop with the host.</summary>
    /// <param name="services">The host service collection.</param>
    /// <param name="pool">The physical PostgreSQL pool identifier.</param>
    /// <param name="limits">The pool concurrency and dispatch ordering limits.</param>
    /// <param name="handler">The worker callback invoked for each granted allocation.</param>
    /// <param name="options">Optional batching, prefetch, shard-session, and lease settings.</param>
    /// <returns>The same service collection for chaining.</returns>
    public static IServiceCollection AddStrategosPostgresWorkDispatcher(
        this IServiceCollection services,
        string pool,
        AllocationLimits limits,
        Func<IServiceProvider, AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler,
        PostgresWorkDispatcherOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentNullException.ThrowIfNull(handler);
        var resolved = options ?? new PostgresWorkDispatcherOptions();
        PostgresAllocator.ValidateBatchGrantInputs(pool, 1, limits, resolved.LeaseDuration, out _);
        if (services.Any(descriptor => descriptor.ServiceType == typeof(PostgresWorkDispatcher) && Equals(descriptor.ServiceKey, pool)))
        {
            throw new InvalidOperationException($"Register one PostgresWorkDispatcher per physical pool ('{pool}').");
        }

        services.AddKeyedSingleton(pool, (provider, _) =>
        {
            var dataSource = DurableWorkflowRegistration.TryGetDataSource(provider)
                ?? provider.GetRequiredService<NpgsqlDataSource>();
            var scopeFactory = provider.GetRequiredService<IServiceScopeFactory>();
            return new PostgresWorkDispatcher(
                dataSource,
                pool,
                limits,
                async (grant, ct) =>
                {
                    await using var scope = scopeFactory.CreateAsyncScope();
                    return await handler(scope.ServiceProvider, grant, ct).ConfigureAwait(false);
                },
                resolved);
        });
        services.AddSingleton<IHostedService>(provider => new HostedPostgresWorkDispatcher(
            pool,
            provider.GetRequiredKeyedService<PostgresWorkDispatcher>(pool),
            resolved.PollDelay,
            provider.GetRequiredService<ILoggerFactory>().CreateLogger<PostgresWorkDispatcher>()));
        return services;
    }

    private sealed partial class HostedPostgresWorkDispatcher(
        string pool,
        PostgresWorkDispatcher dispatcher,
        TimeSpan retryDelay,
        ILogger<PostgresWorkDispatcher> logger) : BackgroundService
    {
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var backoff = retryDelay > TimeSpan.FromMilliseconds(50) ? retryDelay : TimeSpan.FromMilliseconds(250);
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    await dispatcher.RunAsync(stoppingToken).ConfigureAwait(false);
                    return;
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception error)
                {
                    LogDispatcherFault(logger, pool, error);
                    await Task.Delay(backoff, stoppingToken).ConfigureAwait(false);
                }
            }
        }

        [LoggerMessage(
            EventId = 1205,
            Level = LogLevel.Warning,
            Message = "PostgresWorkDispatcher for pool '{Pool}' encountered a database error and will retry.")]
        private static partial void LogDispatcherFault(ILogger logger, string pool, Exception error);
    }
}
