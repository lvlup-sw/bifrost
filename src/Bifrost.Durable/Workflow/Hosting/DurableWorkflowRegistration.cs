// =============================================================================
// <copyright file="DurableWorkflowRegistration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Data.Common;

using Bifrost.Concurrency;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Schema;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>Registers one PostgreSQL database for durable workflow state, allocation and internal messaging.</summary>
public static class DurableWorkflowRegistration
{
    private static readonly object WorkflowDataSource = new();
    private static readonly object ListenerDataSource = new();
    internal static readonly TimeSpan DefaultQueuePollingInterval = TimeSpan.FromMilliseconds(100);

    /// <summary>The PostgreSQL queue for persisted admission wakes.</summary>
    public const string AdmissionQueue = "bifrost_workflow_admit";

    /// <summary>Registers durable workflow storage, pure-SQL message routes and the selected role services.</summary>
    /// <param name="services">Service collection for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database.</param>
    /// <param name="schemas">The PostgreSQL schemas for records, messages and queues.</param>
    /// <param name="roles">The compiled roles hosted in this process.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostDurableWorkflow(
        this IServiceCollection services,
        string connectionString,
        DurableWorkflowSchemas schemas,
        params HostActivationCheck[] roles) =>
        services.AddBifrostDurableWorkflowCore(
            configureWorkflow: null,
            roles,
            (connectionString, schemas),
            static (s, storage) => s.AddBifrostWorkflowPostgresql(storage.connectionString, storage.schemas));

    /// <summary>Registers durable workflow storage, pure-SQL message routes, co-located fast-path options and the selected role services.</summary>
    /// <param name="services">Service collection for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database.</param>
    /// <param name="schemas">The PostgreSQL schemas for records, messages and queues.</param>
    /// <param name="configureWorkflow">Sets the eager co-located fast-path and pool wake options. Runs once, when this method runs.</param>
    /// <param name="roles">The compiled roles hosted in this process.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostDurableWorkflow(
        this IServiceCollection services,
        string connectionString,
        DurableWorkflowSchemas schemas,
        Action<DurableWorkflowOptions> configureWorkflow,
        params HostActivationCheck[] roles)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configureWorkflow);
        return services.AddBifrostDurableWorkflowCore(
            configureWorkflow,
            roles,
            (connectionString, schemas),
            static (s, storage) => s.AddBifrostWorkflowPostgresql(storage.connectionString, storage.schemas));
    }

    /// <summary>Registers durable workflow storage on a configured data source, pure-SQL message routes and the selected role services.</summary>
    /// <param name="services">Service collection for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database.</param>
    /// <param name="configureDataSource">Configures the data source builder; see <see cref="AddBifrostWorkflowPostgresql(IServiceCollection, string, Action{IServiceProvider, NpgsqlDataSourceBuilder}, DurableWorkflowSchemas)"/>.</param>
    /// <param name="schemas">The PostgreSQL schemas for records, messages and queues.</param>
    /// <param name="roles">The compiled roles hosted in this process.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostDurableWorkflow(
        this IServiceCollection services,
        string connectionString,
        Action<IServiceProvider, NpgsqlDataSourceBuilder> configureDataSource,
        DurableWorkflowSchemas schemas,
        params HostActivationCheck[] roles) =>
        services.AddBifrostDurableWorkflowCore(
            configureWorkflow: null,
            roles,
            (connectionString, configureDataSource, schemas),
            static (s, storage) => s.AddBifrostWorkflowPostgresql(storage.connectionString, storage.configureDataSource, storage.schemas));

    /// <summary>Registers durable workflow storage on a configured data source, pure-SQL message routes, co-located fast-path options and the selected role services.</summary>
    /// <param name="services">Service collection for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database.</param>
    /// <param name="configureDataSource">Configures the data source builder; see <see cref="AddBifrostWorkflowPostgresql(IServiceCollection, string, Action{IServiceProvider, NpgsqlDataSourceBuilder}, DurableWorkflowSchemas)"/>.</param>
    /// <param name="schemas">The PostgreSQL schemas for records, messages and queues.</param>
    /// <param name="configureWorkflow">Sets the eager co-located fast-path and pool wake options. Runs once, when this method runs.</param>
    /// <param name="roles">The compiled roles hosted in this process.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostDurableWorkflow(
        this IServiceCollection services,
        string connectionString,
        Action<IServiceProvider, NpgsqlDataSourceBuilder> configureDataSource,
        DurableWorkflowSchemas schemas,
        Action<DurableWorkflowOptions> configureWorkflow,
        params HostActivationCheck[] roles)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configureWorkflow);
        return services.AddBifrostDurableWorkflowCore(
            configureWorkflow,
            roles,
            (connectionString, configureDataSource, schemas),
            static (s, storage) => s.AddBifrostWorkflowPostgresql(storage.connectionString, storage.configureDataSource, storage.schemas));
    }

    /// <summary>Registers durable workflow storage on a data source from a factory, pure-SQL message routes and the selected role services.</summary>
    /// <param name="services">Service collection for the durable host.</param>
    /// <param name="dataSourceFactory">Returns the data source for the shared PostgreSQL database; see <see cref="AddBifrostWorkflowPostgresql(IServiceCollection, Func{IServiceProvider, NpgsqlDataSource}, DurableWorkflowSchemas)"/>.</param>
    /// <param name="schemas">The PostgreSQL schemas for records, messages and queues.</param>
    /// <param name="roles">The compiled roles hosted in this process.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostDurableWorkflow(
        this IServiceCollection services,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
        DurableWorkflowSchemas schemas,
        params HostActivationCheck[] roles) =>
        services.AddBifrostDurableWorkflowCore(
            configureWorkflow: null,
            roles,
            (dataSourceFactory, schemas),
            static (s, storage) => s.AddBifrostWorkflowPostgresql(storage.dataSourceFactory, storage.schemas));

    /// <summary>Registers durable workflow storage on a data source from a factory, pure-SQL message routes, co-located fast-path options and the selected role services.</summary>
    /// <param name="services">Service collection for the durable host.</param>
    /// <param name="dataSourceFactory">Returns the data source for the shared PostgreSQL database; see <see cref="AddBifrostWorkflowPostgresql(IServiceCollection, Func{IServiceProvider, NpgsqlDataSource}, DurableWorkflowSchemas)"/>.</param>
    /// <param name="schemas">The PostgreSQL schemas for records, messages and queues.</param>
    /// <param name="configureWorkflow">Sets the eager co-located fast-path and pool wake options. Runs once, when this method runs.</param>
    /// <param name="roles">The compiled roles hosted in this process.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostDurableWorkflow(
        this IServiceCollection services,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
        DurableWorkflowSchemas schemas,
        Action<DurableWorkflowOptions> configureWorkflow,
        params HostActivationCheck[] roles)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configureWorkflow);
        return services.AddBifrostDurableWorkflowCore(
            configureWorkflow,
            roles,
            (dataSourceFactory, schemas),
            static (s, storage) => s.AddBifrostWorkflowPostgresql(storage.dataSourceFactory, storage.schemas));
    }

    internal static IServiceCollection AddBifrostDurableWorkflowCore(
        this IServiceCollection services,
        Action<DurableWorkflowOptions>? configureWorkflow,
        HostActivationCheck[] roles,
        Action<IServiceCollection> useStorage) =>
        services.AddBifrostDurableWorkflowCore(configureWorkflow, roles, useStorage, static (s, install) => install(s));

    internal static IServiceCollection AddBifrostDurableWorkflowCore<TStorage>(
        this IServiceCollection services,
        Action<DurableWorkflowOptions>? configureWorkflow,
        HostActivationCheck[] roles,
        TStorage storage,
        Action<IServiceCollection, TStorage> useStorage)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(roles);
        if (roles.Length == 0 || roles.Any(role => role is null || !Enum.IsDefined(role.Role)))
        {
            throw new ArgumentException("Register at least one valid durable workflow role.", nameof(roles));
        }

        var preconfiguredWorkflowOptions = services
            .LastOrDefault(descriptor => !descriptor.IsKeyedService && descriptor.ServiceType == typeof(DurableWorkflowOptions))
            ?.ImplementationInstance as DurableWorkflowOptions;
        DurableWorkflowOptions? configuredWorkflowOptions = preconfiguredWorkflowOptions;
        if (configureWorkflow is not null)
        {
            configuredWorkflowOptions = preconfiguredWorkflowOptions is null
                ? new DurableWorkflowOptions()
                : preconfiguredWorkflowOptions with { };
            configureWorkflow(configuredWorkflowOptions);
            services.AddSingleton(configuredWorkflowOptions);
        }
        else
        {
            services.TryAddSingleton<DurableWorkflowOptions>();
        }

        useStorage(services, storage);

        services.TryAddSingleton<DurableCapacityWakes>();
        AddDefaultPoolWakeNotifier(services);
        services.TryAddSingleton(provider => new DurableEagerCoordinatorBridge(
            provider.GetServices<HostActivationCheck>(),
            provider.GetService<DurableWorkflowOptions>()));
        services.TryAddSingleton(provider => new DurableCompletionBatch(provider.GetService<DurableCompletionBatchOptions>()));
        services.TryAddSingleton(provider => new ProgramRegistry(
            DataSource(provider), provider.GetService<AuthorizeProgramOperation>(), provider.GetService<ProgramPublicationLimits>()));
        services.TryAddSingleton(provider => WorkflowProgramResolver.Attach(
            provider.GetService<WorkflowActivationCatalog>(), provider.GetRequiredService<ProgramRegistry>(), provider.GetService<TimeProvider>()));
        services.TryAddSingleton(provider => new WorkflowCatalogChangeListener(
            provider.GetRequiredService<WorkflowProgramResolver>(),
            DataSource(provider),
            provider.GetService<ILogger<WorkflowCatalogChangeListener>>()));
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, WorkflowCatalogChangeListener>(
            static provider => provider.GetRequiredService<WorkflowCatalogChangeListener>()));

        foreach (var role in roles)
        {
            services.AddBifrostDurableRole(role);
        }

        if (roles.Any(role => role.Role == ServiceRole.Coordinator))
        {
            services.TryAddScoped<DurableCoordinator>();
        }

        if (roles.Any(role => role.Role == ServiceRole.Dispatcher))
        {
            services.TryAddScoped<DurableDispatcher>();
            services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, WorkflowPendingDeadlineSweeper>());
        }

        if (roles.Any(role => role.Role == ServiceRole.Worker))
        {
            services.TryAddScoped<DurableOutcomeWriter>();
        }

        if (roles.Any(role => role.Role == ServiceRole.Dispatcher)
            && services.Any(service => service.ServiceType == typeof(IStepExecutor) || service.ServiceType == typeof(InProcessWorkerHosting)))
        {
            services.TryAddScoped<DurableOutcomeWriter>();
            services.TryAddSingleton<DirectStepExecutionActive>();
            services.TryAddSingleton<DirectStepExecutionHub>();
            services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, DirectStepExecutionService>());
        }

        return services;
    }

    /// <summary>Enables supervisor-free background step execution using the registered <see cref="IStepExecutor"/>.</summary>
    /// <param name="services">Service collection for the durable host.</param>
    /// <param name="configure">Optionally configures lease duration, poll interval, execution timeout, and concurrency.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostStepExecution(
        this IServiceCollection services,
        Action<StepExecutionOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        var resolved = new StepExecutionOptions();
        configure?.Invoke(resolved);
        services.RemoveAll<StepExecutionOptions>();
        services.AddSingleton(resolved);
        services.TryAddScoped<DurableOutcomeWriter>();
        services.TryAddSingleton<DirectStepExecutionActive>();
        services.TryAddSingleton<DirectStepExecutionHub>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, DirectStepExecutionService>());
        return services;
    }

    /// <summary>Configures the stores used by the durable transaction boundary.</summary>
    /// <param name="services">Service collection for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database.</param>
    /// <param name="schemas">The PostgreSQL schemas for records, messages and queues.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostWorkflowPostgresql(
        this IServiceCollection services,
        string connectionString,
        DurableWorkflowSchemas schemas)
    {
        ArgumentNullException.ThrowIfNull(services);
        string normalizedConnectionString = PrepareManagedConnectionString(services, connectionString);
        return services.AddBifrostWorkflowPostgresqlCore(
            CreateManagedDataSourceFactory(normalizedConnectionString),
            schemas);
    }

    /// <summary>Configures the stores used by the durable transaction boundary on a data source that Bifrost builds.</summary>
    /// <param name="services">Service collection for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database, without the credential the callback supplies.</param>
    /// <param name="configureDataSource">Configures the data source builder, with the host's services.</param>
    /// <param name="schemas">The PostgreSQL schemas for records, messages and queues.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostWorkflowPostgresql(
        this IServiceCollection services,
        string connectionString,
        Action<IServiceProvider, NpgsqlDataSourceBuilder> configureDataSource,
        DurableWorkflowSchemas schemas)
    {
        ArgumentNullException.ThrowIfNull(services);
        return services.AddBifrostWorkflowPostgresqlCore(
            PrepareConfiguredDataSourceFactory(services, connectionString, configureDataSource),
            schemas);
    }

    /// <summary>Configures the stores used by the durable transaction boundary on a data source from a factory.</summary>
    /// <param name="services">Service collection for the durable host.</param>
    /// <param name="dataSourceFactory">Returns the data source for the shared PostgreSQL database.</param>
    /// <param name="schemas">The PostgreSQL schemas for records, messages and queues.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostWorkflowPostgresql(
        this IServiceCollection services,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
        DurableWorkflowSchemas schemas)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(dataSourceFactory);
        return services.AddBifrostWorkflowPostgresqlCore(dataSourceFactory, schemas);
    }

    internal static string PrepareManagedConnectionString(IServiceCollection services, string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        string normalizedConnectionString = ApplyDefaultDataSourceSettings(connectionString).ConnectionString;
        string listenerConnectionString = BuildUnpooledListenerConnectionString(normalizedConnectionString);
        services.AddKeyedSingleton<NpgsqlDataSource>(
            ListenerDataSource, new ManagedSourceFactory(listenerConnectionString).CreateListener);
        return normalizedConnectionString;
    }

    internal static Func<IServiceProvider, NpgsqlDataSource> CreateManagedDataSourceFactory(string normalizedConnectionString) =>
        new ManagedSourceFactory(normalizedConnectionString).CreatePrimary;

    private sealed class ManagedSourceFactory(string connectionString)
    {
        internal NpgsqlDataSource CreateListener(IServiceProvider provider, object? key) =>
            BifrostNpgsqlDataSourceDefaults.CreateDedicated(connectionString);

        internal NpgsqlDataSource CreatePrimary(IServiceProvider provider)
        {
            using var source = ResourceAcquisition.Own(BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString));
            PostgresWakeNotifier.BindDedicatedListenerDataSource(
                source.Value, provider.GetRequiredKeyedService<NpgsqlDataSource>(ListenerDataSource));
            return source.Transfer();
        }
    }

    private sealed class ConfiguredSourceFactory(
        string connectionString,
        Action<IServiceProvider, NpgsqlDataSourceBuilder> configure)
    {
        internal ConfiguredWorkflowDataSources Create(IServiceProvider provider, object? key)
        {
            var builder = BifrostNpgsqlDataSourceDefaults.CreateBuilder(connectionString);
            configure(provider, builder);
            return new ConfiguredWorkflowDataSources(builder);
        }
    }

    internal static Func<IServiceProvider, NpgsqlDataSource> PrepareConfiguredDataSourceFactory(
        IServiceCollection services,
        string connectionString,
        Action<IServiceProvider, NpgsqlDataSourceBuilder> configureDataSource)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentNullException.ThrowIfNull(configureDataSource);
        string normalizedConnectionString = ApplyDefaultDataSourceSettings(connectionString).ConnectionString;
        services.AddKeyedSingleton<ConfiguredWorkflowDataSources>(
            ListenerDataSource,
            new ConfiguredSourceFactory(normalizedConnectionString, configureDataSource).Create);
        services.AddKeyedSingleton<NpgsqlDataSource>(
            ListenerDataSource,
            (provider, _) => provider.GetRequiredKeyedService<ConfiguredWorkflowDataSources>(ListenerDataSource).TakeListener());
        return static provider =>
        {
            var configured = provider.GetRequiredKeyedService<ConfiguredWorkflowDataSources>(ListenerDataSource);
            var listener = provider.GetRequiredKeyedService<NpgsqlDataSource>(ListenerDataSource);
            using var source = ResourceAcquisition.Own(configured.TakePrimary());
            PostgresWakeNotifier.BindDedicatedListenerDataSource(source.Value, listener);
            return source.Transfer();
        };
    }

    internal static IServiceCollection AddBifrostWorkflowPostgresqlCore(
        this IServiceCollection services,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
        DurableWorkflowSchemas schemas)
    {
        ArgumentNullException.ThrowIfNull(schemas);
        ValidateSchema(schemas.Documents);
        ValidateSchema(schemas.Messages);
        ValidateSchema(schemas.Queues);
        if (UsesWorkflowStorage(services))
        {
            throw new InvalidOperationException("Configure durable workflow storage once per host.");
        }

        DurableSchemaPreflight.Register(services, "allocator");
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostResourceSource, DurableHostResources>());
        var registration = new WorkflowStoreRegistration(dataSourceFactory, schemas);
        services.AddKeyedSingleton<NpgsqlDataSource>(WorkflowDataSource, registration.CreateDataSource);
        services.AddSingleton(registration.CreateVisitStore);
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<PostgresDurableMessageTransport>(registration.CreateTransport);
        services.AddSingleton(registration.CreateWakeScope);
        services.TryAddSingleton<ITerminalOutboxEmitter>(NoOpTerminalOutboxEmitter.Instance);
        services.TryAddSingleton<IDurableTransactionOutbox>(provider => provider.GetRequiredService<PostgresDurableMessageTransport>());
        services.TryAddSingleton<IDurableInboxTransaction>(provider => provider.GetRequiredService<PostgresDurableMessageTransport>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, ActiveInternalTransportHostedService>());
        services.TryAddSingleton<DurableTerminalMessages>();
        services.TryAddSingleton<PostgresAttemptStepMemoizer>(provider => new PostgresAttemptStepMemoizer(DataSource(provider)));
        services.TryAddSingleton<IAttemptStepMemoizer>(provider => provider.GetRequiredService<PostgresAttemptStepMemoizer>());
        services.TryAddSingleton<IWorkflowInspectionSource>(provider => new PostgresWorkflowInspectionSource(
            provider.GetRequiredService<VisitAndResultStore>(),
            DataSource(provider),
            provider.GetRequiredService<IServiceScopeFactory>()));
        services.TryAddSingleton<IWorkerDemandSource>(registration.CreateDemandSource);
        services.TryAddScoped(provider => new PostgresAllocator(provider.GetService<ITransactionObserver>()));
        services.TryAddScoped(provider => new WorkflowTransactions(
            DataSource(provider),
            provider.GetRequiredService<VisitAndResultStore>(),
            provider,
            provider.GetRequiredService<ILogger<WorkflowTransactions>>(),
            provider.GetRequiredService<TimeProvider>(),
            provider.GetService<ITransactionObserver>(),
            provider.GetService<RecoveryRuntimeSession>()) { RefillSlot = provider.GetService<SupervisorRefillSlot>() });
        return services;
    }

    private sealed class WorkflowStoreRegistration(
        Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
        DurableWorkflowSchemas schemas)
    {
        internal NpgsqlDataSource CreateDataSource(IServiceProvider provider, object? key) =>
            dataSourceFactory(provider)
                ?? throw new InvalidOperationException("The durable workflow data source factory returned null.");

        internal VisitAndResultStore CreateVisitStore(IServiceProvider provider) =>
            new(DataSource(provider), schemas.Documents);

        internal IWorkerDemandSource CreateDemandSource(IServiceProvider provider) =>
            new PostgresWorkerDemandSource(
                DataSource(provider), schemas.Documents, provider.GetRequiredService<SupervisorLimits>(), provider.GetService<DurableDispatchRoutes>());

        internal PostgresDurableMessageTransport CreateTransport(IServiceProvider provider)
        {
            var roles = provider.GetServices<HostActivationCheck>().ToArray();
            var queues = new List<string>(1);
            if (roles.Length == 0 || roles.Any(r => r.Role == ServiceRole.Dispatcher))
            {
                queues.Add(AdmissionQueue);
            }

            return new PostgresDurableMessageTransport(
                DataSource(provider),
                schemas.Documents,
                provider.GetRequiredService<ILogger<PostgresDurableMessageTransport>>(),
                provider.GetRequiredService<IServiceScopeFactory>(),
                queues)
            {
                Drain = provider.GetService<Hosting.DurableWorkerDrain>(),
            };
        }

        internal Hosting.WorkflowWakeScope CreateWakeScope(IServiceProvider provider)
        {
            var kernel = provider.GetRequiredService<EmbeddedWorkflowKernelService>();
            var transport = provider.GetRequiredService<PostgresDurableMessageTransport>();
            if (!ReferenceEquals(provider.GetRequiredService<IDurableTransactionOutbox>(), transport) ||
                !ReferenceEquals(provider.GetRequiredService<IDurableInboxTransaction>(), transport))
            {
                throw new InvalidOperationException("On-demand hosting requires the PostgreSQL inbox and outbox.");
            }

            return new Hosting.WorkflowWakeScope(DataSource(provider), schemas.Documents,
                kernel.WakePools, transport.WakeQueues, kernel.Quiescent,
                provider.GetService<SupervisorPollingPolicy>() is null ? null : provider.GetRequiredService<SupervisorLimits>().Budget);
        }
    }

    /// <summary>Adds startup preflight for a coordinator, dispatcher or worker on the durable backend.</summary>
    /// <remarks>Check current and retained workflows after registration. A job-only dispatcher
    /// still uses the catalog for its jobs and needs only the allocator store.</remarks>
    /// <param name="services">Service collection for the durable host.</param>
    /// <param name="activation">The role manifest and actual host registrations.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostDurableRole(
        this IServiceCollection services, HostActivationCheck activation)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(activation);
        if (!UsesWorkflowStorage(services))
        {
            throw new InvalidOperationException("Configure Bifrost durable workflow storage before adding a role.");
        }

        if (activation.Role is ServiceRole.Coordinator or ServiceRole.Dispatcher)
        {
            services.AddSingleton<DurableSchemaPreflight.RequiredStore>(activation.Role == ServiceRole.Coordinator
                ? static _ => new("workflow")
                : static provider => new(EmbeddedWorkflowKernelService.HasWorkflows(provider.GetService<WorkflowActivationCatalog>())
                    ? "workflow"
                    : "allocator"));
            services.TryAddSingleton<EmbeddedWorkflowKernelService>();
            services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, EmbeddedWorkflowKernelService>(
                provider => provider.GetRequiredService<EmbeddedWorkflowKernelService>()));
        }

        if (activation.Role == ServiceRole.Coordinator)
        {
            services.AddSingleton(new TerminalCoordinatorRole(activation.GraphDigest, activation.RoleSchemaVersion));
            services.AddHostedService<TerminalMessagePreflight>();
        }

        services.AddBifrostHostPreflight(activation with { RequiredMode = HostExecutionMode.Durable });
        return services;
    }

    /// <summary>Applies the schemas explicitly before starting durable listeners.</summary>
    /// <remarks>
    /// This includes every store that the host's registrations need, such as the schedule journal of
    /// <c>AddBifrostPostgresSchedules</c>, and the storage steps of packages such as <c>LevelUp.Bifrost.Durable.Wolverine</c>
    /// or the Quartz wake.
    /// </remarks>
    /// <param name="services">The built host's service provider.</param>
    /// <param name="cancellationToken">Cancellation between schema operations.</param>
    /// <returns>A task that completes when all schemas are ready.</returns>
    public static async Task MigrateBifrostWorkflowStorageAsync(
        this IServiceProvider services,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(services);
        await using (var scope = services.CreateAsyncScope())
        {
            var provider = scope.ServiceProvider;
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(DataSource(provider), cancellationToken);
            var connection = connectionScope.Connection;
            await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
            var scopedDocuments = provider.GetRequiredService<VisitAndResultStore>();
            await using (var ensureDocSchema = new NpgsqlCommand(
                $"CREATE SCHEMA IF NOT EXISTS {PgIdentifier.Quote(scopedDocuments.SchemaName)}",
                connection,
                transaction))
            {
                await ensureDocSchema.ExecuteNonQueryAsync(cancellationToken);
            }

            await provider.GetRequiredService<PostgresAllocator>().InitializeAsync(transaction, cancellationToken);
            var stepMemoizer = provider.GetService<PostgresAttemptStepMemoizer>();
            bool sharedMemoizer = stepMemoizer is not null && ReferenceEquals(stepMemoizer.DataSource, DataSource(provider));
            if (sharedMemoizer)
            {
                await stepMemoizer!.InitializeAsync(transaction, cancellationToken);
            }

            foreach (var store in provider.GetServices<DurableSchemaPreflight.RequiredStore>()
                .Select(required => required.Name).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal))
            {
                await SchemaMigrator.ApplyAsync(store, SchemaMigrator.CurrentTarget(store), transaction, cancellationToken);
            }

            await FencedCommit.CommitOnceAsync(transaction, cancellationToken);

            if (stepMemoizer is not null && !sharedMemoizer)
            {
                await stepMemoizer.InitializeAsync(cancellationToken);
            }
        }

        cancellationToken.ThrowIfCancellationRequested();
        foreach (var step in services.GetServices<IDurableStorageMigration>())
        {
            await step.ApplyAsync(services, cancellationToken);
        }
    }

    internal static bool UsesWorkflowStorage(IServiceCollection services) =>
        services.Any(service => ReferenceEquals(service.ServiceKey, WorkflowDataSource));

    internal static void UseCallerDataSource(IServiceCollection services, NpgsqlDataSource source)
    {
        var assigned = services.Single(service => ReferenceEquals(service.ServiceKey, WorkflowDataSource));
        services.Remove(assigned);
        services.AddKeyedSingleton(WorkflowDataSource, source);
    }

    internal static NpgsqlDataSource DataSource(IServiceProvider services) =>
        services.GetRequiredKeyedService<NpgsqlDataSource>(WorkflowDataSource);

    internal static NpgsqlDataSource? TryGetDataSource(IServiceProvider services) =>
        services.GetKeyedService<NpgsqlDataSource>(WorkflowDataSource);

    /// <summary>Applies the Npgsql defaults that Bifrost uses on the data sources it builds.</summary>
    /// <param name="builder">The host's data source builder.</param>
    /// <returns>The same builder.</returns>
    public static NpgsqlDataSourceBuilder ApplyBifrostDefaults(this NpgsqlDataSourceBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ApplyDefaultDataSourceSettings(builder.ConnectionStringBuilder);
        return builder;
    }

    internal static string SizeConnectionPool(string connectionString, int capacity)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString);
        var raw = new DbConnectionStringBuilder { ConnectionString = builder.ConnectionString };
        if (builder.Pooling && !raw.ContainsKey("Maximum Pool Size") && !raw.ContainsKey("MaxPoolSize")
            && capacity > builder.MaxPoolSize)
        {
            builder.MaxPoolSize = capacity;
        }

        return builder.ConnectionString;
    }

    internal static NpgsqlConnectionStringBuilder ApplyDefaultDataSourceSettings(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        var builder = new NpgsqlConnectionStringBuilder(connectionString);
        ApplyDefaultDataSourceSettings(builder);
        return builder;
    }

    internal static void ApplyDefaultDataSourceSettings(NpgsqlConnectionStringBuilder builder) =>
        BifrostNpgsqlDataSourceDefaults.ApplyDefaults(builder);

    private static string BuildUnpooledListenerConnectionString(string connectionString)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString)
        {
            Pooling = false,
            NoResetOnClose = false,
            MaxAutoPrepare = 0,
        };
        return builder.ConnectionString;
    }

    private static void ValidateSchema(string schema)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(schema);
        if (schema.Length > 63 || !char.IsAsciiLetterLower(schema[0])
            || schema.Any(character => !char.IsAsciiLetterLower(character) && !char.IsAsciiDigit(character) && character != '_'))
        {
            throw new ArgumentException("Use a PostgreSQL identifier with lowercase ASCII letters, digits, and underscore.", nameof(schema));
        }
    }

    internal static void AddDefaultPoolWakeNotifier(IServiceCollection services)
    {
        services.TryAddSingleton(provider => PostgresWakeNotifier.SharedFor(DataSource(provider)));
        services.TryAddSingleton<IPoolWakeNotifier>(provider => provider.GetRequiredService<PostgresWakeNotifier>());
    }

    /// <summary>An external messaging adapter owns dispatch, including when hosts decorate its outbox.</summary>
    internal sealed class ExternalMessageTransport;

    private sealed class ActiveInternalTransportHostedService(IServiceProvider services) : IHostedService
    {
        private readonly PostgresDurableMessageTransport? transport = services.GetService<ExternalMessageTransport>() is null
            ? services.GetRequiredService<PostgresDurableMessageTransport>()
            : null;

        public Task StartAsync(CancellationToken cancellationToken) =>
            this.transport?.StartAsync(cancellationToken) ?? Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) =>
            this.transport?.StopAsync(cancellationToken) ?? Task.CompletedTask;
    }

    /// <summary>
    /// Builds both sources with one user configuration callback. A keyed singleton takes ownership
    /// on first resolution. The container disposes this holder to release any unresolved source.
    /// </summary>
    private sealed class ConfiguredWorkflowDataSources : IDisposable
    {
        private NpgsqlDataSource? primary;
        private NpgsqlDataSource? listener;

        public ConfiguredWorkflowDataSources(NpgsqlDataSourceBuilder builder)
        {
            using var setup = ResourceAcquisition.Own(BifrostNpgsqlDataSourceDefaults.BuildConfigured(builder));
            builder.ConnectionStringBuilder.Pooling = false;
            builder.ConnectionStringBuilder.NoResetOnClose = false;
            builder.ConnectionStringBuilder.MaxAutoPrepare = 0;
            this.listener = BifrostNpgsqlDataSourceDefaults.BuildConfigured(builder);
            this.primary = setup.Transfer();
        }

        internal NpgsqlDataSource TakePrimary() => Interlocked.Exchange(ref this.primary, null)
            ?? throw new InvalidOperationException("The primary workflow data source was already resolved.");

        internal NpgsqlDataSource TakeListener() => Interlocked.Exchange(ref this.listener, null)
            ?? throw new InvalidOperationException("The workflow listener data source was already resolved.");

        public void Dispose()
        {
            using var unusedPrimary = Interlocked.Exchange(ref this.primary, null);
            using var unusedListener = Interlocked.Exchange(ref this.listener, null);
        }
    }
}
