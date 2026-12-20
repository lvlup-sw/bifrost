// =============================================================================
// <copyright file="PostgresWorkDispatcherRegistration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;

namespace Bifrost.Durable.Allocation;

/// <summary>Holds dispatch until the owner of a pool has finished adopting existing runs.</summary>
internal sealed record PoolDispatchBarrier(Task Ready);

/// <summary>Registers hosted <see cref="PostgresWorkDispatcher"/> instances in dependency injection.</summary>
public static partial class PostgresWorkDispatcherRegistration
{
    private static readonly TimeSpan ListenerReadyTimeout = TimeSpan.FromSeconds(5);

    /// <summary>Registers a keyed <see cref="PostgresWorkDispatcher"/> and starts its continuous drain loop with the host.</summary>
    /// <param name="services">The host service collection.</param>
    /// <param name="pool">The physical PostgreSQL pool identifier.</param>
    /// <param name="limits">The pool concurrency and dispatch ordering limits.</param>
    /// <param name="handler">The worker callback invoked for each granted allocation.</param>
    /// <param name="configure">Optionally sets batching, prefetch, shard-session, and lease settings. Runs once, when this method runs.</param>
    /// <returns>The same service collection for chaining.</returns>
    public static IServiceCollection AddBifrostPostgresWorkDispatcher(
        this IServiceCollection services,
        string pool,
        AllocationLimits limits,
        Func<IServiceProvider, AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler,
        Action<PostgresWorkDispatcherOptions>? configure = null) =>
        AddBifrostPostgresWorkDispatcherCore(services, pool, limits, handler, singletonHandlerFactory: null, configure, dataSourceResolver: null);

    internal static IServiceCollection AddBifrostPostgresWorkDispatcher(
        this IServiceCollection services,
        string pool,
        AllocationLimits limits,
        Func<IServiceProvider, AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceResolver,
        Action<PostgresWorkDispatcherOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(dataSourceResolver);
        return AddBifrostPostgresWorkDispatcherCore(services, pool, limits, handler, singletonHandlerFactory: null, configure, dataSourceResolver);
    }

    internal static IServiceCollection AddBifrostSingletonPostgresWorkDispatcher(
        this IServiceCollection services,
        string pool,
        AllocationLimits limits,
        Func<IServiceProvider, Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>>> singletonHandlerFactory,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceResolver,
        Action<PostgresWorkDispatcherOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(singletonHandlerFactory);
        ArgumentNullException.ThrowIfNull(dataSourceResolver);
        return AddBifrostPostgresWorkDispatcherCore(services, pool, limits, handler: null, singletonHandlerFactory, configure, dataSourceResolver);
    }

    private static IServiceCollection AddBifrostPostgresWorkDispatcherCore(
        IServiceCollection services,
        string pool,
        AllocationLimits limits,
        Func<IServiceProvider, AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>>? handler,
        Func<IServiceProvider, Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>>>? singletonHandlerFactory,
        Action<PostgresWorkDispatcherOptions>? configure,
        Func<IServiceProvider, NpgsqlDataSource>? dataSourceResolver)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        if (handler is null && singletonHandlerFactory is null)
        {
            throw new ArgumentNullException(nameof(handler));
        }

        var resolved = new PostgresWorkDispatcherOptions();
        configure?.Invoke(resolved);
        PostgresAllocator.ValidateBatchGrantInputs(pool, 1, limits, resolved.LeaseDuration, out _);
        if (services.Any(descriptor => descriptor.ServiceType == typeof(PostgresWorkDispatcher) && Equals(descriptor.ServiceKey, pool)))
        {
            throw new InvalidOperationException($"Register one PostgresWorkDispatcher per physical pool ('{pool}').");
        }

        services.TryAddSingleton<HostedDispatcherMarker>();
        services.TryAddSingleton<DurableStartupReadiness>();
        string warmerKey = $"dispatcher:{pool}";
        services.AddSingleton(new DurableStartupReadiness.RequiredWarmer(warmerKey));
        services.AddKeyedSingleton(pool, (provider, _) =>
        {
            if (provider.GetService<DurableDispatchRoutes>()?.GetPoolCeiling(pool) is not null)
            {
                throw new InvalidOperationException(
                    $"The physical pool '{pool}' is fed by durable workflow routes. A PostgresWorkDispatcher would grant its visits " +
                    "without linking their workflow documents. Set DurableWorkflowOptions.BatchDispatch to grant durable pools in batches.");
            }

            var dataSource = dataSourceResolver is not null
                ? dataSourceResolver(provider)
                : DurableWorkflowRegistration.TryGetDataSource(provider)
                    ?? provider.GetRequiredService<NpgsqlDataSource>();
            var effectiveOptions = resolved with { Drain = provider.GetService<DurableWorkerDrain>() };
            if (effectiveOptions.WakeNotifier is null && provider.GetService<IPoolWakeNotifier>() is { } registeredWakeNotifier)
            {
                effectiveOptions = effectiveOptions with { WakeNotifier = registeredWakeNotifier };
            }

            Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> boundHandler;
            if (singletonHandlerFactory is not null)
            {
                boundHandler = singletonHandlerFactory(provider);
            }
            else
            {
                var scopeFactory = provider.GetRequiredService<IServiceScopeFactory>();
                var scopedHandler = handler!;
                boundHandler = async (grant, ct) =>
                {
                    await using var scope = scopeFactory.CreateAsyncScope();
                    return await scopedHandler(scope.ServiceProvider, grant, ct);
                };
            }

            return new PostgresWorkDispatcher(
                dataSource,
                pool,
                limits,
                boundHandler,
                effectiveOptions);
        });
        services.AddSingleton<IHostedService>(provider =>
            new HostedPostgresWorkDispatcher(
                pool,
                warmerKey,
                provider.GetRequiredKeyedService<PostgresWorkDispatcher>(pool),
                resolved.PollDelay,
                provider.GetKeyedService<DeferredPoolStartup>(pool),
                provider.GetKeyedService<PoolDispatchBarrier>(pool),
                provider.GetRequiredService<DurableStartupReadiness>(),
                provider.GetRequiredService<ILoggerFactory>().CreateLogger<PostgresWorkDispatcher>()));
        return services;
    }

    internal static bool HasHostedDispatchers(IServiceProvider provider) =>
        provider.GetService<HostedDispatcherMarker>() is not null;

    private sealed class HostedDispatcherMarker;

    private sealed partial class HostedPostgresWorkDispatcher(
        string pool,
        string warmerKey,
        PostgresWorkDispatcher dispatcher,
        TimeSpan retryDelay,
        DeferredPoolStartup? deferred,
        PoolDispatchBarrier? barrier,
        DurableStartupReadiness readiness,
        ILogger<PostgresWorkDispatcher> logger) : BackgroundService, IHostedLifecycleService
    {
        private IAsyncDisposable? wakeScope;

        public Task StartingAsync(CancellationToken cancellationToken) =>
            deferred is null ? this.WarmAsync(cancellationToken) : Task.CompletedTask;

        private async Task WarmAsync(CancellationToken cancellationToken)
        {
            this.wakeScope ??= dispatcher.ActiveWakeNotifier?.AcquireScope();
            try
            {
                var warmTask = dispatcher.WarmAsync(cancellationToken);
                if (dispatcher.ActiveWakeNotifier is PostgresWakeNotifier postgresWake)
                {
                    await Task.WhenAll(
                        warmTask,
                        postgresWake.WaitUntilListeningOrDisabledAsync(ListenerReadyTimeout, cancellationToken));
                }
                else
                {
                    await warmTask;
                }
            }
            catch (Exception)
            {
                if (Interlocked.Exchange(ref this.wakeScope, null) is { } failedScope)
                {
                    await failedScope.DisposeAsync();
                }

                throw;
            }

            readiness.MarkReady(warmerKey);
        }

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken)
        {
            dispatcher.BeginDrain();
            deferred?.Stop();
            return Task.CompletedTask;
        }

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public override async Task StopAsync(CancellationToken cancellationToken)
        {
            try
            {
                await base.StopAsync(cancellationToken);
            }
            finally
            {
                if (Interlocked.Exchange(ref this.wakeScope, null) is { } scope)
                {
                    await scope.DisposeAsync();
                }
            }
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            if (barrier is not null)
            {
                await barrier.Ready.WaitAsync(stoppingToken);
            }

            var backoff = retryDelay > TimeSpan.FromMilliseconds(50) ? retryDelay : TimeSpan.FromMilliseconds(250);
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    if (deferred is not null)
                    {
                        await deferred.InitializeAsync(stoppingToken);
                        await this.WarmAsync(stoppingToken);
                        stoppingToken.ThrowIfCancellationRequested();
                        if (!deferred.TryOpen()) return;
                    }

                    await dispatcher.RunAsync(stoppingToken);
                    return;
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception error)
                {
                    deferred?.Close();
                    LogDispatcherFault(logger, pool, error);
                    await Task.Delay(backoff, stoppingToken);
                    if (deferred is not null)
                    {
                        backoff = TimeSpan.FromMilliseconds(Math.Min(5000, backoff.TotalMilliseconds * 2));
                    }
                }
                finally
                {
                    deferred?.Close();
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
