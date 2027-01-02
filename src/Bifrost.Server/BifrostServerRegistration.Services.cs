// =============================================================================
// <copyright file="BifrostServerRegistration.Services.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Client;
using Bifrost.Concurrency;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Execution;
using Bifrost.Postgres;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Caching.Hybrid;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Bifrost.Server;

public static partial class BifrostServerRegistration
{
    private sealed class PooledDatabase(string normalized)
    {
        public ServerDataSourceHolder Create(IServiceProvider provider)
        {
            var serverOptions = provider.GetRequiredService<BifrostServerOptions>();
            int totalWorkers = WorkersOf(serverOptions.DefaultPoolCapacity);
            foreach (int poolCapacity in serverOptions.AdditionalPools.Values)
            {
                totalWorkers += WorkersOf(poolCapacity);
            }

            string sized = DurableWorkflowRegistration.SizeConnectionPool(normalized, totalWorkers + 32);
            return new ServerDataSourceHolder(BifrostNpgsqlDataSourceDefaults.CreatePooled(sized), OwnsDataSource: true);
        }
    }

    private sealed class ResolvedDatabase(Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory)
    {
        public ServerDataSourceHolder Create(IServiceProvider provider)
        {
            return new ServerDataSourceHolder(
                dataSourceFactory(provider) ?? throw new InvalidOperationException("The Bifrost Server data source factory returned null."),
                OwnsDataSource: false);
        }
    }

    private static NpgsqlDataSource ServerDatabase(IServiceProvider provider) =>
        provider.GetRequiredService<ServerDataSourceHolder>().DataSource;

    private static IServiceCollection RegisterCore(
        IServiceCollection services,
        Action<BifrostServerOptions>? configure)
    {
        var options = new BifrostServerOptions();
        configure?.Invoke(options);
        var registration = new ServerServices(options);
        services.Configure<Microsoft.AspNetCore.Server.Kestrel.Core.KestrelServerOptions>(static kestrel =>
        {
            if (kestrel.Limits.Http2.MaxStreamsPerConnection < 1024)
            {
                kestrel.Limits.Http2.MaxStreamsPerConnection = 1024;
            }
        });
        services.AddHttpContextAccessor();
        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton(options);
        services.AddSingleton<IValidateOptions<BifrostServerOptions>>(static provider => new BifrostServerOptionsValidator(provider));
        services.AddSingleton(registration.LeaseToken);
        services.AddSingleton(registration.AwakeableToken);
        services.AddSingleton(registration.HandlerAddresses);
        services.AddSingleton(registration.HandlerEndpoints);
        services.TryAddSingleton<IServerHandlerEndpointResolver>(static provider => provider.GetRequiredService<ServerHandlerEndpointRegistry>());
        services.TryAddSingleton<IBifrostTenantContextAccessor, HttpContextBifrostTenantContextAccessor>();
        services.TryAddSingleton(registration.Programs);
        services.TryAddSingleton(static provider => new ServerProgramPlanner(
            provider.GetRequiredService<ProgramRegistry>(),
            provider.GetService<TimeProvider>()));
        services.AddSingleton(static provider => new ServerMemoWriteLane(
            ServerDatabase(provider),
            provider.GetService<TimeProvider>()));
        services.AddSingleton(static provider => new ServerStepStore(
            ServerDatabase(provider),
            provider.GetRequiredService<ServerLeaseTokenCodec>(),
            provider.GetService<TimeProvider>(),
            provider.GetRequiredService<ServerMemoWriteLane>()));
        services.AddSingleton(registration.StepExecutor);
        services.Replace(ServiceDescriptor.Singleton<IStepExecutor>(static provider => provider.GetRequiredService<HttpStepExecutor>()));
        services.AddSingleton(registration.ContinuationBindings);
        services.AddSingleton(registration.Deployments);
        services.AddSingleton(registration.SchemaInitializer);
        services.AddSingleton<IHostedService>(static provider => provider.GetRequiredService<ServerSchemaInitializerHostedService>());
        if (options.DeferredStartupSystemIdentifier is { } systemId)
        {
            if (!ulong.TryParse(systemId, System.Globalization.NumberStyles.None,
                    System.Globalization.CultureInfo.InvariantCulture, out var id) || id == 0)
            {
                throw new ArgumentException("A numeric PostgreSQL system identifier is required.", nameof(configure));
            }

            services.AddKeyedSingleton<DeferredPoolStartup>(options.DefaultPool, static (provider, _) =>
                new(provider.GetRequiredService<ServerSchemaInitializerHostedService>().InitializeAsync));
        }

        services.TryAddSingleton(registration.DatabaseAdmission);
        services.TryAddSingleton<IPoolWakeNotifier>(static provider => PostgresWakeNotifier.Shared(ServerDatabase(provider)).Notifier);
        registration.RegisterPools(services);
        services.AddSingleton(registration.WakeScope);
        services.AddSingleton(static provider => new ServerWorkflowStore.DirectClaimSession(ServerDatabase(provider)));
        services.TryAddSingleton<BucketEpochDirectoryCache>();
        services.AddSingleton(registration.Runtime);
        services.AddSingleton<IHostedService>(static provider => new OpenAttemptDrain(provider.GetService<DurableWorkerDrain>()));
        services.AddSingleton<IHostedService>(registration.RecoverySweeper);
        services.TryAddSingleton(registration.Escrow);
        services.TryAddSingleton(registration.Transfers);
        services.TryAddSingleton(registration.HttpRelay);
        if (options.EnableBackgroundR14Relays)
        {
            services.AddSingleton(registration.RelayService);
            services.AddSingleton<IHostedService>(static provider => provider.GetRequiredService<CrossDomainRelayHostedService>());
            services.AddSingleton(registration.EscrowOutbox);
            services.AddSingleton<IHostedService>(static provider => provider.GetRequiredService<CapacityEscrowOutboxHostedService>());
        }

        RegisterInspection(services);
        return services;
    }

    private sealed class ServerServices(BifrostServerOptions options)
    {
        private readonly string[] additionalPools = [.. options.AdditionalPools.Keys.Order(StringComparer.Ordinal)];

        public ServerLeaseTokenCodec LeaseToken(IServiceProvider provider) => new(ResolveValidatedSigningKey(provider, options));

        public AwakeableTokenCodec AwakeableToken(IServiceProvider provider) => new(ResolveValidatedSigningKey(provider, options));

        public HandlerAddressAllowlist HandlerAddresses(IServiceProvider provider) => HandlerAddressAllowlist.Create(
            options,
            provider.GetService<IHostEnvironment>()?.IsDevelopment() == true);

        public ServerHandlerEndpointRegistry HandlerEndpoints(IServiceProvider provider) => new(options.DefaultHandlerBaseUri);

        public ProgramRegistry Programs(IServiceProvider provider) => new(
            ServerDatabase(provider),
            ProgramPolicyOf(options, provider.GetRequiredService<IHttpContextAccessor>()),
            provider.GetService<ProgramPublicationLimits>(),
            provider.GetService<HybridCache>() is { } hybridCache
                ? new HybridProgramArtifactCache(
                    hybridCache,
                    provider.GetService<ILoggerFactory>()?.CreateLogger<HybridProgramArtifactCache>() ?? (ILogger)NullLogger.Instance)
                : null);

        public HttpStepExecutor StepExecutor(IServiceProvider provider)
        {
            var clock = provider.GetService<TimeProvider>();
            using var client = ResourceAcquisition.Own(CreateHandlerClient(options, clock, provider.GetRequiredService<HandlerAddressAllowlist>()));
            return client.TransferTo(new HttpStepExecutor(
                client.Value,
                ownsHttpClient: true,
                provider.GetRequiredService<IServerHandlerEndpointResolver>(),
                provider.GetRequiredService<ServerStepStore>(),
                provider.GetRequiredService<ServerLeaseTokenCodec>(),
                allowDuplexSessions: true)
            {
                FetchHandler = options.FetchHandler,
                FetchTimeout = options.HandlerUnaryTimeout,
                Logger = provider.GetService<ILoggerFactory>()?.CreateLogger<HttpStepExecutor>() ?? (ILogger)NullLogger.Instance,
                SessionClock = clock ?? TimeProvider.System,
                StepSessionMaxAge = options.StepSessionMaxAge,
            });
        }

        public HttpRemoteContinuationBindings ContinuationBindings(IServiceProvider provider)
        {
            var clock = provider.GetService<TimeProvider>();
            using var client = ResourceAcquisition.Own(CreateHandlerClient(options, clock, provider.GetRequiredService<HandlerAddressAllowlist>()));
            return client.TransferTo(new HttpRemoteContinuationBindings(
                client.Value,
                ownsHttpClient: true,
                provider.GetRequiredService<IServerHandlerEndpointResolver>(),
                options.MaxBindingBatchSize,
                options.HandlerUnaryTimeout));
        }

        public ServerDeploymentRegistry Deployments(IServiceProvider provider)
        {
            var clock = provider.GetService<TimeProvider>();
            using var client = ResourceAcquisition.Own(CreateHandlerClient(options, clock, provider.GetRequiredService<HandlerAddressAllowlist>()));
            return client.TransferTo(new ServerDeploymentRegistry(
                ServerDatabase(provider),
                provider.GetRequiredService<ServerHandlerEndpointRegistry>(),
                provider.GetRequiredService<HttpRemoteContinuationBindings>(),
                client.Value,
                ownsClient: true,
                options.HandlerUnaryTimeout)
            {
                FetchHandler = options.FetchHandler,
                DiscoveryClock = clock ?? TimeProvider.System,
                Logger = provider.GetService<ILoggerFactory>()?.CreateLogger<ServerDeploymentRegistry>() ?? (ILogger)NullLogger.Instance,
                Programs = provider.GetRequiredService<ServerProgramPlanner>(),
                Cache = provider.GetService<HybridCache>(),
            });
        }

        public ServerSchemaInitializerHostedService SchemaInitializer(IServiceProvider provider) =>
            new(provider, ServerDatabase(provider), options, provider.GetRequiredService<ServerDeploymentRegistry>());

        public BifrostServerSharedDatabaseAdmission DatabaseAdmission(IServiceProvider provider) => new(options.DefaultPool);

        public void RegisterPools(IServiceCollection services)
        {
            int cap = options.DefaultPoolCapacity;
            int defaultPerTenant = options.ResolveDefaultPoolPerTenantCapacity();
            int threadFloor = Math.Max(16, cap);
            ThreadPool.GetMinThreads(out int minWorkers, out int minIo);
            int targetMinThreads = Math.Max(32, Math.Min(threadFloor, 64));
            if (minWorkers < targetMinThreads || minIo < targetMinThreads)
            {
                ThreadPool.SetMinThreads(Math.Max(minWorkers, targetMinThreads), Math.Max(minIo, targetMinThreads));
            }

            new PoolRegistration(options, options.DefaultPool, cap, defaultPerTenant, isDefault: true).Register(services);
            foreach (string pool in this.additionalPools)
            {
                PoolRegistration.Additional(options, pool).Register(services);
            }
        }

        public WorkflowWakeScope WakeScope(IServiceProvider provider)
        {
            if (!options.EnableBackgroundRecovery)
            {
                throw new InvalidOperationException("On-demand hosting needs server background recovery.");
            }

            if (options.PeerDomainEndpoints.Count != 0)
            {
                throw new InvalidOperationException("On-demand hosting requires one database. Keep cross-domain relay hosts resident.");
            }

            var startup = provider.GetKeyedService<DeferredPoolStartup>(options.DefaultPool);
            var runtime = provider.GetRequiredService<ServerWorkflowRuntime>();
            return new WorkflowWakeScope(ServerDatabase(provider), string.Empty,
                runtime.WakePools, [],
                new RecoveryReadiness(startup, runtime).IsQuiescent,
                CheckpointGrace: runtime.CheckpointGrace);
        }

        private Dictionary<string, PostgresWorkDispatcher> ResolveDispatchers(IServiceProvider provider)
        {
            var dispatchers = new Dictionary<string, PostgresWorkDispatcher>(this.additionalPools.Length, StringComparer.Ordinal);
            foreach (string pool in this.additionalPools)
            {
                dispatchers.Add(pool, provider.GetRequiredKeyedService<PostgresWorkDispatcher>(pool));
            }

            return dispatchers;
        }

        public ServerWorkflowRuntime Runtime(IServiceProvider provider)
        {
            var runtime = new ServerWorkflowRuntime(
                ServerDatabase(provider),
                options,
                provider.GetRequiredService<HttpStepExecutor>(),
                provider.GetRequiredService<HttpRemoteContinuationBindings>(),
                provider.GetRequiredKeyedService<PostgresWorkDispatcher>(options.DefaultPool),
                provider.GetRequiredService<ServerDeploymentRegistry>(),
                provider.GetRequiredService<ServerWorkflowStore.DirectClaimSession>(),
                provider.GetService<TimeProvider>(),
                this.ResolveDispatchers(provider))
            {
                Drain = provider.GetService<DurableWorkerDrain>(),
                Programs = provider.GetRequiredService<ServerProgramPlanner>(),
                QueryCache = provider.GetService<HybridCache>(),
                Logger = provider.GetService<ILoggerFactory>()?.CreateLogger<ServerWorkflowRuntime>() ?? (ILogger)NullLogger.Instance,
            };
            runtime.AttachBucketDirectoryCache(provider.GetRequiredService<BucketEpochDirectoryCache>());
            return runtime;
        }

        public ServerRecoverySweeperHostedService RecoverySweeper(IServiceProvider provider) => new(
            provider.GetRequiredService<ServerWorkflowRuntime>(),
            options,
            provider.GetKeyedService<DeferredPoolStartup>(options.DefaultPool),
            provider.GetService<DurableWorkerDrain>(),
            provider.GetService<ILoggerFactory>()?.CreateLogger("Bifrost.Server.Recovery") ?? NullLogger.Instance);

        public CapacityEscrowCoordinator Escrow(IServiceProvider provider)
        {
            byte[] key = options.EscrowAuthKey.IsEmpty
                ? System.Security.Cryptography.HMACSHA256.HashData(
                    ResolveValidatedSigningKey(provider, options).Span,
                    "bifrost-escrow-auth-v1"u8)
                : options.EscrowAuthKey.ToArray();
            return new CapacityEscrowCoordinator(key);
        }

        public CrossDomainHttpRelayClient HttpRelay(IServiceProvider provider)
        {
            using var client = ResourceAcquisition.Own(Http2RelayClient.CreateClient(
                options.R14RelayHttpMessageHandlerFactory is { } factory
                    ? factory()
                    : new SocketsHttpHandler { AllowAutoRedirect = false, EnableMultipleHttp2Connections = true },
                disposeHandler: true));
            return client.TransferTo(new CrossDomainHttpRelayClient(
                client.Value,
                ownsClient: true,
                provider.GetService<CapacityEscrowCoordinator>(),
                provider.GetService<TimeProvider>()));
        }

        public CrossDomainRelayHostedService RelayService(IServiceProvider provider)
        {
            var runtime = provider.GetRequiredService<ServerWorkflowRuntime>();
            using var relay = ResourceAcquisition.Own(new CrossDomainRelayHostedService(
                ServerDatabase(provider),
                options,
                provider.GetRequiredService<CrossDomainHttpRelayClient>(),
                runtime,
                provider.GetService<ILoggerFactory>()?.CreateLogger("Bifrost.Server.CrossDomainRelay") ?? NullLogger.Instance));
            runtime.CrossDomainRelayWake = relay.Value.Pulse;
            return relay.Transfer();
        }

        public CapacityEscrowTransferLane Transfers(IServiceProvider provider)
        {
            var outbox = provider.GetService<CapacityEscrowOutboxHostedService>();
            var stopping = provider.GetService<IHostApplicationLifetime>()?.ApplicationStopping ?? CancellationToken.None;
            return new CapacityEscrowTransferLane(
                ServerDatabase(provider), options.CellId, provider.GetRequiredService<CapacityEscrowCoordinator>(),
                outbox is null ? null : outbox.NotifyEscrowActivity,
                lifetimeToken: stopping);
        }

        public CapacityEscrowOutboxHostedService EscrowOutbox(IServiceProvider provider) => new(
            ServerDatabase(provider),
            options,
            provider.GetRequiredService<CrossDomainHttpRelayClient>(),
            provider.GetRequiredService<BucketEpochDirectoryCache>(),
            provider.GetRequiredService<CapacityEscrowCoordinator>(),
            provider.GetService<IPoolWakeNotifier>(),
            provider.GetService<ILoggerFactory>()?.CreateLogger("Bifrost.Server.CapacityEscrowRelay") ?? NullLogger.Instance);
    }

    private sealed class RecoveryReadiness(DeferredPoolStartup? startup, ServerWorkflowRuntime runtime)
    {
        public bool IsQuiescent() => startup is not { Ready: false } && !runtime.HasActiveRecovery && runtime.IsTimedSweepQuiescent;
    }

    private sealed class PoolRegistration(BifrostServerOptions options, string pool, int capacity, int perTenantCapacity, bool isDefault)
    {
        public static PoolRegistration Additional(BifrostServerOptions options, string pool)
        {
            if (string.Equals(pool, options.DefaultPool, StringComparison.Ordinal))
            {
                throw new ArgumentException($"The pool '{pool}' is the default pool. Add only other pools.", nameof(options));
            }

            return new PoolRegistration(
                options,
                pool,
                options.AdditionalPools[pool],
                options.ResolvePoolPerTenantCapacity(pool),
                isDefault: false);
        }

        public void Register(IServiceCollection services)
        {
            if (!isDefault && options.DeferredStartupSystemIdentifier is not null)
            {
                services.AddKeyedSingleton<DeferredPoolStartup>(pool, this.SharedStartup);
            }

            services.AddBifrostSingletonPostgresWorkDispatcher(
                pool,
                new AllocationLimits { Pool = capacity, PerTenant = perTenantCapacity, FirstInFirstOut = true },
                this.GrantHandler,
                ServerDatabase,
                this.Configure);
        }

        private DeferredPoolStartup SharedStartup(IServiceProvider provider, object? key) =>
            provider.GetRequiredKeyedService<DeferredPoolStartup>(options.DefaultPool);

        private Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> GrantHandler(IServiceProvider provider) =>
            new PoolGrantHandler(provider, isDefault ? null : pool).ExecuteAsync;

        private void Configure(PostgresWorkDispatcherOptions dispatcherOptions)
        {
            int workers = WorkersOf(capacity);
            ServerWorkflowRuntime.ConfigureCommittedPoolDispatcherOptions(dispatcherOptions);
            dispatcherOptions.WorkerCount = workers;
            dispatcherOptions.PrefetchPerWorker = Math.Max(1, (capacity / workers) - 1);
            dispatcherOptions.LeaseDuration = options.StepLeaseDuration;
        }
    }

    /// <summary>The dispatcher is a dependency of the runtime. Resolve it lazily on the first grant per provider.</summary>
    private sealed class PoolGrantHandler(IServiceProvider provider, string? pool)
    {
        private ServerWorkflowRuntime? runtime;

        public ValueTask<AllocationOutcome> ExecuteAsync(AllocatedWorkGrant grant, CancellationToken cancellationToken)
        {
            var target = this.runtime ??= provider.GetRequiredService<ServerWorkflowRuntime>();
            return pool is null
                ? target.ExecuteDispatchedGrantAsync(grant, cancellationToken)
                : target.ExecutePoolGrantAsync(pool, grant, cancellationToken);
        }
    }

    private static void RegisterInspection(IServiceCollection services)
    {
        var existing = services.FirstOrDefault(static d => d.ServiceType == typeof(IWorkflowInspectionSource));
        if (existing is null)
        {
            services.AddSingleton<IWorkflowInspectionSource>(static provider => new TenantScopedWorkflowInspectionSource(
                new ServerPostgresInspectionSource(
                    ServerDatabase(provider),
                    provider.GetRequiredService<ServerWorkflowRuntime>()),
                provider.GetRequiredService<IBifrostTenantContextAccessor>()));
            return;
        }

        services.Remove(existing);
        services.Add(new ServiceDescriptor(typeof(InnerInspectionHolder), new InspectionRegistration(existing).Create, existing.Lifetime));
        services.AddSingleton<IWorkflowInspectionSource>(static provider => new TenantScopedWorkflowInspectionSource(
            provider.GetRequiredService<InnerInspectionHolder>().Inner,
            provider.GetRequiredService<IBifrostTenantContextAccessor>()));
    }

    private sealed class InspectionRegistration(ServiceDescriptor existing)
    {
        public InnerInspectionHolder Create(IServiceProvider provider)
        {
            if (existing.ImplementationInstance is IWorkflowInspectionSource instance)
            {
                return new InnerInspectionHolder(instance);
            }

            object source = existing.ImplementationFactory is { } factory
                ? factory(provider)
                : ActivatorUtilities.GetServiceOrCreateInstance(
                    provider,
                    existing.ImplementationType ?? throw new InvalidOperationException("The inspection source registration has no implementation."));
            return new InnerInspectionHolder((IWorkflowInspectionSource)source);
        }
    }
}
