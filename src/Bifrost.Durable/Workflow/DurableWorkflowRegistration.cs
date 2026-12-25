// =============================================================================
// <copyright file="DurableWorkflowRegistration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Data.Common;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Registry;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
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
    private const int DefaultMaxAutoPrepare = 64;
    private const int DefaultAutoPrepareMinUsages = 2;
    private static readonly object WorkflowDataSource = new();
    private static readonly object ListenerDataSource = new();
    internal static readonly TimeSpan DefaultQueuePollingInterval = TimeSpan.FromMilliseconds(100);

    /// <summary>The PostgreSQL queue for persisted admission wakes.</summary>
    public const string AdmissionQueue = "bifrost_workflow_admit";

    /// <summary>The PostgreSQL queue for committed outcome notices.</summary>
    public const string OutcomeQueue = "bifrost_workflow_outcome";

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
            s => s.AddBifrostWorkflowPostgresql(connectionString, schemas));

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
            s => s.AddBifrostWorkflowPostgresql(connectionString, schemas));
    }

    /// <summary>Registers durable workflow storage on a configured data source, pure-SQL message routes and the selected role services.</summary>
    /// <param name="services">Service collection for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database.</param>
    /// <param name="configureDataSource">Configures the data source builder; see <see cref="AddBifrostWorkflowPostgresql(IServiceCollection, string, Action{IServiceProvider, NpgsqlDataSourceBuilder}, DurableWorkflowSchemas, Action{DurableRecordStore}?)"/>.</param>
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
            s => s.AddBifrostWorkflowPostgresql(connectionString, configureDataSource, schemas));

    /// <summary>Registers durable workflow storage on a configured data source, pure-SQL message routes, co-located fast-path options and the selected role services.</summary>
    /// <param name="services">Service collection for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database.</param>
    /// <param name="configureDataSource">Configures the data source builder; see <see cref="AddBifrostWorkflowPostgresql(IServiceCollection, string, Action{IServiceProvider, NpgsqlDataSourceBuilder}, DurableWorkflowSchemas, Action{DurableRecordStore}?)"/>.</param>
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
            s => s.AddBifrostWorkflowPostgresql(connectionString, configureDataSource, schemas));
    }

    /// <summary>Registers durable workflow storage on a data source from a factory, pure-SQL message routes and the selected role services.</summary>
    /// <param name="services">Service collection for the durable host.</param>
    /// <param name="dataSourceFactory">Returns the data source for the shared PostgreSQL database; see <see cref="AddBifrostWorkflowPostgresql(IServiceCollection, Func{IServiceProvider, NpgsqlDataSource}, DurableWorkflowSchemas, Action{DurableRecordStore}?)"/>.</param>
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
            s => s.AddBifrostWorkflowPostgresql(dataSourceFactory, schemas));

    /// <summary>Registers durable workflow storage on a data source from a factory, pure-SQL message routes, co-located fast-path options and the selected role services.</summary>
    /// <param name="services">Service collection for the durable host.</param>
    /// <param name="dataSourceFactory">Returns the data source for the shared PostgreSQL database; see <see cref="AddBifrostWorkflowPostgresql(IServiceCollection, Func{IServiceProvider, NpgsqlDataSource}, DurableWorkflowSchemas, Action{DurableRecordStore}?)"/>.</param>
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
            s => s.AddBifrostWorkflowPostgresql(dataSourceFactory, schemas));
    }

    internal static IServiceCollection AddBifrostDurableWorkflowCore(
        this IServiceCollection services,
        Action<DurableWorkflowOptions>? configureWorkflow,
        HostActivationCheck[] roles,
        Action<IServiceCollection> useStorage)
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

        useStorage(services);
        bool useWorkflowKernel = configuredWorkflowOptions?.UseWorkflowKernel ?? true;
        if (roles.Any(role => role.Role == ServiceRole.Coordinator))
        {
            DurableSchemaPreflight.Register(services, "workflow");
        }

        services.TryAddSingleton<DurableCapacityWakes>();
        AddDefaultPoolWakeNotifier(services);
        services.TryAddSingleton(provider => new DurableEagerCoordinatorBridge(
            provider.GetServices<HostActivationCheck>(),
            provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<ILogger<DurableEagerCoordinatorBridge>>(),
            provider.GetService<DurableWorkflowOptions>()));
        services.TryAddSingleton(provider => new DurableCompletionBatch(provider.GetService<DurableCompletionBatchOptions>()));
        services.TryAddSingleton<DurableStartBatch>();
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

        if (useWorkflowKernel
            && roles.Any(role => role.Role == ServiceRole.Coordinator))
        {
            services.TryAddSingleton<EmbeddedWorkflowKernelService>();
            services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, EmbeddedWorkflowKernelService>(
                provider => provider.GetRequiredService<EmbeddedWorkflowKernelService>()));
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
    /// <param name="configureRecords">Optional custom record registrations for this host.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostWorkflowPostgresql(
        this IServiceCollection services,
        string connectionString,
        DurableWorkflowSchemas schemas,
        Action<DurableRecordStore>? configureRecords = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        string normalizedConnectionString = PrepareManagedConnectionString(services, connectionString);
        return services.AddBifrostWorkflowPostgresqlCore(
            CreateManagedDataSourceFactory(normalizedConnectionString),
            schemas,
            configureRecords);
    }

    /// <summary>Configures the stores used by the durable transaction boundary on a data source that Bifrost builds.</summary>
    /// <param name="services">Service collection for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database, without the credential the callback supplies.</param>
    /// <param name="configureDataSource">Configures the data source builder, with the host's services.</param>
    /// <param name="schemas">The PostgreSQL schemas for records, messages and queues.</param>
    /// <param name="configureRecords">Optional custom record registrations for this host.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostWorkflowPostgresql(
        this IServiceCollection services,
        string connectionString,
        Action<IServiceProvider, NpgsqlDataSourceBuilder> configureDataSource,
        DurableWorkflowSchemas schemas,
        Action<DurableRecordStore>? configureRecords = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        return services.AddBifrostWorkflowPostgresqlCore(
            PrepareConfiguredDataSourceFactory(services, connectionString, configureDataSource),
            schemas,
            configureRecords);
    }

    /// <summary>Configures the stores used by the durable transaction boundary on a data source from a factory.</summary>
    /// <param name="services">Service collection for the durable host.</param>
    /// <param name="dataSourceFactory">Returns the data source for the shared PostgreSQL database.</param>
    /// <param name="schemas">The PostgreSQL schemas for records, messages and queues.</param>
    /// <param name="configureRecords">Optional custom record registrations for this host.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddBifrostWorkflowPostgresql(
        this IServiceCollection services,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
        DurableWorkflowSchemas schemas,
        Action<DurableRecordStore>? configureRecords = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(dataSourceFactory);
        return services.AddBifrostWorkflowPostgresqlCore(
            provider => dataSourceFactory(provider)
                ?? throw new InvalidOperationException("The durable workflow data source factory returned null."),
            schemas,
            configureRecords);
    }

    internal static string PrepareManagedConnectionString(IServiceCollection services, string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        string normalizedConnectionString = ApplyDefaultDataSourceSettings(connectionString).ConnectionString;
        string listenerConnectionString = BuildUnpooledListenerConnectionString(normalizedConnectionString);
        services.AddKeyedSingleton<NpgsqlDataSource>(
            ListenerDataSource, (_, _) => NpgsqlDataSource.Create(listenerConnectionString));
        return normalizedConnectionString;
    }

    internal static Func<IServiceProvider, NpgsqlDataSource> CreateManagedDataSourceFactory(string normalizedConnectionString) =>
        provider =>
        {
            var source = NpgsqlDataSource.Create(normalizedConnectionString);
            PostgresWakeNotifier.BindDedicatedListenerDataSource(
                source, provider.GetRequiredKeyedService<NpgsqlDataSource>(ListenerDataSource));
            return source;
        };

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
            (provider, _) =>
            {
                var builder = new NpgsqlDataSourceBuilder(normalizedConnectionString);
                configureDataSource(provider, builder);
                return new ConfiguredWorkflowDataSources(builder);
            });
        services.AddKeyedSingleton<NpgsqlDataSource>(
            ListenerDataSource,
            (provider, _) => provider.GetRequiredKeyedService<ConfiguredWorkflowDataSources>(ListenerDataSource).Listener);
        return provider =>
        {
            var source = provider.GetRequiredKeyedService<ConfiguredWorkflowDataSources>(ListenerDataSource).Primary;
            PostgresWakeNotifier.BindDedicatedListenerDataSource(
                source, provider.GetRequiredKeyedService<NpgsqlDataSource>(ListenerDataSource));
            return source;
        };
    }

    internal static IServiceCollection AddBifrostWorkflowPostgresqlCore(
        this IServiceCollection services,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
        DurableWorkflowSchemas schemas,
        Action<DurableRecordStore>? configureRecords)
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
        services.AddKeyedSingleton<NpgsqlDataSource>(
            WorkflowDataSource, (provider, _) => dataSourceFactory(provider));
        services.AddSingleton(provider =>
        {
            var store = new DurableRecordStore(DataSource(provider), schemas.Documents);
            configureRecords?.Invoke(store);
            return store;
        });
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton(provider =>
        {
            var roles = provider.GetServices<HostActivationCheck>().ToArray();
            var queues = new List<string>(2);
            if (roles.Length == 0 || roles.Any(r => r.Role == ServiceRole.Dispatcher))
            {
                queues.Add(AdmissionQueue);
            }

            if (roles.Length == 0 || roles.Any(r => r.Role == ServiceRole.Coordinator))
            {
                queues.Add(OutcomeQueue);
            }

            return new PostgresDurableMessageTransport(
                DataSource(provider),
                schemas.Documents,
                provider.GetRequiredService<ILogger<PostgresDurableMessageTransport>>(),
                provider.GetRequiredService<IServiceScopeFactory>(),
                queues);
        });
        services.TryAddSingleton<ITerminalOutboxEmitter>(NoOpTerminalOutboxEmitter.Instance);
        services.TryAddSingleton<IDurableTransactionOutbox>(provider => provider.GetRequiredService<PostgresDurableMessageTransport>());
        services.TryAddSingleton<IDurableInboxTransaction>(provider => provider.GetRequiredService<PostgresDurableMessageTransport>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, ActiveInternalTransportHostedService>());
        services.TryAddSingleton<DurableTerminalMessages>();
        services.TryAddSingleton<PostgresAttemptStepMemoizer>(provider => new PostgresAttemptStepMemoizer(DataSource(provider)));
        services.TryAddSingleton<IAttemptStepMemoizer>(provider => provider.GetRequiredService<PostgresAttemptStepMemoizer>());
        services.TryAddSingleton<IWorkflowInspectionSource>(provider => new PostgresWorkflowInspectionSource(
            provider.GetRequiredService<DurableRecordStore>(),
            DataSource(provider),
            provider.GetRequiredService<IServiceScopeFactory>()));
        services.TryAddSingleton<IWorkerDemandSource>(provider => new PostgresWorkerDemandSource(
            DataSource(provider), schemas.Documents, provider.GetRequiredService<SupervisorLimits>(), provider.GetService<DurableDispatchRoutes>()));
        services.TryAddScoped(provider => new PostgresAllocator(provider.GetService<ITransactionObserver>()));
        services.TryAddScoped(provider => new WorkflowTransactions(
            DataSource(provider),
            provider.GetRequiredService<DurableRecordStore>(),
            provider,
            provider.GetRequiredService<ILogger<WorkflowTransactions>>(),
            provider.GetRequiredService<TimeProvider>(),
            provider.GetService<ITransactionObserver>(),
            provider.GetService<RecoveryRuntimeSession>()) { RefillSlot = provider.GetService<SupervisorRefillSlot>() });
        return services;
    }

    /// <summary>Adds startup preflight for a coordinator, dispatcher or worker on the durable backend.</summary>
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

        if (activation.Role == ServiceRole.Coordinator)
        {
            DurableSchemaPreflight.Register(services, "workflow");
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
            await using var connection = await DataSource(provider).OpenConnectionAsync(cancellationToken);
            await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
            var scopedDocuments = provider.GetRequiredService<DurableRecordStore>();
            await using (var ensureDocSchema = new NpgsqlCommand(
                $"CREATE SCHEMA IF NOT EXISTS \"{scopedDocuments.SchemaName.Replace("\"", "\"\"", StringComparison.Ordinal)}\"",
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

            await transaction.CommitAsync(cancellationToken);

            if (stepMemoizer is not null && !sharedMemoizer)
            {
                await stepMemoizer.InitializeAsync(cancellationToken);
            }
        }

        var documents = services.GetRequiredService<DurableRecordStore>();
        await Supervisor.SqlSupervisorAndBatchStore.MigrateLegacyMartenDocumentsAsync(
            DataSource(services),
            documents.SchemaName,
            cancellationToken);
        await WorkflowActivationStore.PreseedCatalogAsync(
            DataSource(services),
            documents,
            services.GetService<Bifrost.Execution.Continuation.WorkflowActivationCatalog>(),
            cancellationToken);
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

    internal static void ApplyDefaultDataSourceSettings(NpgsqlConnectionStringBuilder builder)
    {
        var raw = new DbConnectionStringBuilder { ConnectionString = builder.ConnectionString };
        bool explicitNoResetOnClose = raw.ContainsKey("No Reset On Close") || raw.ContainsKey("NoResetOnClose");
        if (!explicitNoResetOnClose)
        {
            builder.NoResetOnClose = true;
        }

        bool explicitMaxAutoPrepare = raw.ContainsKey("Max Auto Prepare") || raw.ContainsKey("MaxAutoPrepare");
        if (!explicitMaxAutoPrepare)
        {
            builder.MaxAutoPrepare = DefaultMaxAutoPrepare;
        }

        bool explicitMinUsages = raw.ContainsKey("Auto Prepare Min Usages") || raw.ContainsKey("AutoPrepareMinUsages");
        if (!explicitMinUsages && builder.MaxAutoPrepare > 0)
        {
            builder.AutoPrepareMinUsages = DefaultAutoPrepareMinUsages;
        }
    }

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

    private sealed class ConfiguredWorkflowDataSources
    {
        public ConfiguredWorkflowDataSources(NpgsqlDataSourceBuilder builder)
        {
            this.Primary = builder.Build();
            builder.ConnectionStringBuilder.Pooling = false;
            builder.ConnectionStringBuilder.NoResetOnClose = false;
            builder.ConnectionStringBuilder.MaxAutoPrepare = 0;
            this.Listener = builder.Build();
        }

        public NpgsqlDataSource Primary { get; }

        public NpgsqlDataSource Listener { get; }
    }
}
