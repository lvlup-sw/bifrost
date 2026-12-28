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

using Bifrost.Conventions;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Transport;

namespace Bifrost.Durable.Allocation;

/// <summary>Registers hosted <see cref="PostgresWorkDispatcher"/> instances in dependency injection.</summary>
public static partial class PostgresWorkDispatcherRegistration
{
    private static readonly TimeSpan ListenerReadyTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan MaximumDeferredBackoff = TimeSpan.FromSeconds(5);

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
        var registration = new DispatcherRegistration(pool, limits, handler, singletonHandlerFactory, resolved, dataSourceResolver);
        if (services.Any(registration.MatchesPool))
        {
            throw new InvalidOperationException($"Register one PostgresWorkDispatcher per physical pool ('{pool}').");
        }

        services.TryAddSingleton<HostedDispatcherMarker>();
        services.TryAddSingleton<DurableStartupReadiness>();
        services.AddSingleton(new DurableStartupReadiness.RequiredWarmer(registration.WarmerKey));
        services.AddKeyedSingleton(pool, registration.CreateDispatcher);
        services.AddSingleton<IHostedService>(registration.CreateHost);
        return services;
    }

    private sealed class DispatcherRegistration(
        string pool,
        AllocationLimits limits,
        Func<IServiceProvider, AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>>? handler,
        Func<IServiceProvider, Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>>>? singletonHandlerFactory,
        PostgresWorkDispatcherOptions resolved,
        Func<IServiceProvider, NpgsqlDataSource>? dataSourceResolver)
    {
        internal string WarmerKey { get; } = $"dispatcher:{pool}";

        internal bool MatchesPool(ServiceDescriptor descriptor) =>
            descriptor.ServiceType == typeof(PostgresWorkDispatcher) && Equals(descriptor.ServiceKey, pool);

        internal PostgresWorkDispatcher CreateDispatcher(IServiceProvider provider, object? key)
        {
            if (provider.GetService<DurableDispatchRoutes>()?.GetPoolCeiling(pool) is not null)
            {
                throw new InvalidOperationException(
                    $"The physical pool '{pool}' is fed by durable workflow routes. A PostgresWorkDispatcher would grant its visits " +
                    "without linking their workflow documents. Set DurableWorkflowOptions.BatchDispatch to grant durable pools in batches.");
            }

            var effectiveOptions = resolved with { Drain = provider.GetService<DurableWorkerDrain>() };
            if (effectiveOptions.WakeNotifier is null && provider.GetService<IPoolWakeNotifier>() is { } registeredWakeNotifier)
            {
                effectiveOptions = effectiveOptions with { WakeNotifier = registeredWakeNotifier };
            }

            Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> boundHandler = singletonHandlerFactory is not null
                ? singletonHandlerFactory(provider)
                : new ScopedHandler(provider.GetRequiredService<IServiceScopeFactory>(), handler!).InvokeAsync;
            return new PostgresWorkDispatcher(
                dataSourceResolver is not null
                    ? dataSourceResolver(provider)
                    : DurableWorkflowRegistration.TryGetDataSource(provider)
                        ?? provider.GetRequiredService<NpgsqlDataSource>(),
                pool,
                limits,
                boundHandler,
                effectiveOptions);
        }

        internal IHostedService CreateHost(IServiceProvider provider) =>
            new HostedPostgresWorkDispatcher(
                pool,
                this.WarmerKey,
                provider.GetRequiredKeyedService<PostgresWorkDispatcher>(pool),
                resolved.PollDelay,
                provider.GetKeyedService<DeferredPoolStartup>(pool),
                provider.GetRequiredService<DurableStartupReadiness>(),
                provider.GetService<TimeProvider>() ?? TimeProvider.System,
                provider.GetRequiredService<ILoggerFactory>().CreateLogger<PostgresWorkDispatcher>());
    }

    private sealed class ScopedHandler(
        IServiceScopeFactory scopeFactory,
        Func<IServiceProvider, AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler)
    {
        internal async ValueTask<AllocationOutcome> InvokeAsync(AllocatedWorkGrant grant, CancellationToken token)
        {
            await using var scope = scopeFactory.CreateAsyncScope();
            return await handler(scope.ServiceProvider, grant, token);
        }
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
        DurableStartupReadiness readiness,
        TimeProvider clock,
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
            await using var cleanup = new WakeScopeCleanup(this);
            await base.StopAsync(cancellationToken);
        }

        [ResourcePrimitive]
        [MustScopeResource]
        private readonly struct WakeScopeCleanup(HostedPostgresWorkDispatcher owner) : IAsyncDisposable
        {
            public ValueTask DisposeAsync() =>
                Interlocked.Exchange(ref owner.wakeScope, null)?.DisposeAsync() ?? default;
        }

        [ResourcePrimitive]
        [MustScopeResource]
        private readonly struct DeferredStartupScope(DeferredPoolStartup? startup) : IDisposable
        {
            public void Dispose() => startup?.Close();
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            var retry = this.StartRetry();
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    using var startup = new DeferredStartupScope(deferred);
                    await this.RunDispatcherOnceAsync(stoppingToken);
                    return;
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception error) when (retry.ShouldRetry(error))
                {
                    LogDispatcherFault(logger, pool, error);
                    await retry.DelayNextAsync(stoppingToken);
                }
            }
        }

        private async Task RunDispatcherOnceAsync(CancellationToken stoppingToken)
        {
            if (deferred is not null)
            {
                await deferred.InitializeAsync(stoppingToken);
                await this.WarmAsync(stoppingToken);
                stoppingToken.ThrowIfCancellationRequested();
                if (!deferred.TryOpen())
                {
                    return;
                }
            }

            await dispatcher.RunAsync(stoppingToken);
        }

        private BackoffRetry StartRetry()
        {
            var initial = retryDelay > TimeSpan.FromMilliseconds(50) ? retryDelay : TimeSpan.FromMilliseconds(250);
            var maximum = deferred is null || initial > MaximumDeferredBackoff ? initial : MaximumDeferredBackoff;
            return BackoffRetry.Start(clock, initial, maximum);
        }

        [LoggerMessage(
            EventId = 1205,
            Level = LogLevel.Warning,
            Message = "PostgresWorkDispatcher for pool '{Pool}' encountered a database error and will retry.")]
        private static partial void LogDispatcherFault(ILogger logger, string pool, Exception error);
    }
}
