// =============================================================================
// <copyright file="DurableWorkflowRegistration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Data.Common;

using JasperFx;
using JasperFx.CodeGeneration;

using Marten;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Schema;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Bifrost.Durable;
using Bifrost.Durable.Workflow.Supervisor;
using Wolverine;
using Wolverine.Postgresql;
using Wolverine.Postgresql.Transport;
using Wolverine.Runtime;

namespace Bifrost.Durable.Workflow;

/// <summary>Registers one PostgreSQL database for durable workflow documents, allocation and messaging.</summary>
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

    /// <summary>Registers durable workflow storage, message routes and the selected role listeners.</summary>
    /// <param name="options">Wolverine options for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database.</param>
    /// <param name="schemas">The PostgreSQL schemas for documents, messages and queues.</param>
    /// <param name="roles">The compiled roles hosted in this process.</param>
    /// <returns>The same Wolverine options.</returns>
    public static WolverineOptions UseBifrostDurableWorkflow(
        this WolverineOptions options,
        string connectionString,
        DurableWorkflowSchemas schemas,
        params HostActivationCheck[] roles) =>
        options.UseBifrostDurableWorkflow(
            configureWorkflow: null,
            roles,
            storage => storage.UseBifrostWorkflowPostgresql(
                connectionString, schemas, DurableWorkflowDocuments.Configure));

    /// <summary>Registers durable workflow storage, message routes, co-located fast-path options and the selected role listeners.</summary>
    /// <param name="options">Wolverine options for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database.</param>
    /// <param name="schemas">The PostgreSQL schemas for documents, messages and queues.</param>
    /// <param name="configureWorkflow">Sets the eager co-located fast-path and pool wake options. Runs once, when this method runs.</param>
    /// <param name="roles">The compiled roles hosted in this process.</param>
    /// <returns>The same Wolverine options.</returns>
    public static WolverineOptions UseBifrostDurableWorkflow(
        this WolverineOptions options,
        string connectionString,
        DurableWorkflowSchemas schemas,
        Action<DurableWorkflowOptions> configureWorkflow,
        params HostActivationCheck[] roles)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(configureWorkflow);
        return options.UseBifrostDurableWorkflow(
            configureWorkflow,
            roles,
            storage => storage.UseBifrostWorkflowPostgresql(
                connectionString, schemas, DurableWorkflowDocuments.Configure));
    }

    /// <summary>Registers durable workflow storage on a configured data source, message routes and the selected role listeners.</summary>
    /// <param name="options">Wolverine options for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database.</param>
    /// <param name="configureDataSource">Configures the data source builder; see <see cref="UseBifrostWorkflowPostgresql(WolverineOptions, string, Action{IServiceProvider, NpgsqlDataSourceBuilder}, DurableWorkflowSchemas, Action{StoreOptions}?)"/>.</param>
    /// <param name="schemas">The PostgreSQL schemas for documents, messages and queues.</param>
    /// <param name="roles">The compiled roles hosted in this process.</param>
    /// <returns>The same Wolverine options.</returns>
    public static WolverineOptions UseBifrostDurableWorkflow(
        this WolverineOptions options,
        string connectionString,
        Action<IServiceProvider, NpgsqlDataSourceBuilder> configureDataSource,
        DurableWorkflowSchemas schemas,
        params HostActivationCheck[] roles) =>
        options.UseBifrostDurableWorkflow(
            configureWorkflow: null,
            roles,
            storage => storage.UseBifrostWorkflowPostgresql(
                connectionString, configureDataSource, schemas, DurableWorkflowDocuments.Configure));

    /// <summary>Registers durable workflow storage on a configured data source, message routes, co-located fast-path options and the selected role listeners.</summary>
    /// <param name="options">Wolverine options for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database.</param>
    /// <param name="configureDataSource">Configures the data source builder; see <see cref="UseBifrostWorkflowPostgresql(WolverineOptions, string, Action{IServiceProvider, NpgsqlDataSourceBuilder}, DurableWorkflowSchemas, Action{StoreOptions}?)"/>.</param>
    /// <param name="schemas">The PostgreSQL schemas for documents, messages and queues.</param>
    /// <param name="configureWorkflow">Sets the eager co-located fast-path and pool wake options. Runs once, when this method runs.</param>
    /// <param name="roles">The compiled roles hosted in this process.</param>
    /// <returns>The same Wolverine options.</returns>
    public static WolverineOptions UseBifrostDurableWorkflow(
        this WolverineOptions options,
        string connectionString,
        Action<IServiceProvider, NpgsqlDataSourceBuilder> configureDataSource,
        DurableWorkflowSchemas schemas,
        Action<DurableWorkflowOptions> configureWorkflow,
        params HostActivationCheck[] roles)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(configureWorkflow);
        return options.UseBifrostDurableWorkflow(
            configureWorkflow,
            roles,
            storage => storage.UseBifrostWorkflowPostgresql(
                connectionString, configureDataSource, schemas, DurableWorkflowDocuments.Configure));
    }

    /// <summary>Registers durable workflow storage on a data source from a factory, message routes and the selected role listeners.</summary>
    /// <param name="options">Wolverine options for the durable host.</param>
    /// <param name="dataSourceFactory">Returns the data source for the shared PostgreSQL database; see <see cref="UseBifrostWorkflowPostgresql(WolverineOptions, Func{IServiceProvider, NpgsqlDataSource}, DurableWorkflowSchemas, Action{StoreOptions}?)"/>.</param>
    /// <param name="schemas">The PostgreSQL schemas for documents, messages and queues.</param>
    /// <param name="roles">The compiled roles hosted in this process.</param>
    /// <returns>The same Wolverine options.</returns>
    public static WolverineOptions UseBifrostDurableWorkflow(
        this WolverineOptions options,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
        DurableWorkflowSchemas schemas,
        params HostActivationCheck[] roles) =>
        options.UseBifrostDurableWorkflow(
            configureWorkflow: null,
            roles,
            storage => storage.UseBifrostWorkflowPostgresql(
                dataSourceFactory, schemas, DurableWorkflowDocuments.Configure));

    /// <summary>Registers durable workflow storage on a data source from a factory, message routes, co-located fast-path options and the selected role listeners.</summary>
    /// <param name="options">Wolverine options for the durable host.</param>
    /// <param name="dataSourceFactory">Returns the data source for the shared PostgreSQL database; see <see cref="UseBifrostWorkflowPostgresql(WolverineOptions, Func{IServiceProvider, NpgsqlDataSource}, DurableWorkflowSchemas, Action{StoreOptions}?)"/>.</param>
    /// <param name="schemas">The PostgreSQL schemas for documents, messages and queues.</param>
    /// <param name="configureWorkflow">Sets the eager co-located fast-path and pool wake options. Runs once, when this method runs.</param>
    /// <param name="roles">The compiled roles hosted in this process.</param>
    /// <returns>The same Wolverine options.</returns>
    public static WolverineOptions UseBifrostDurableWorkflow(
        this WolverineOptions options,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
        DurableWorkflowSchemas schemas,
        Action<DurableWorkflowOptions> configureWorkflow,
        params HostActivationCheck[] roles)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(configureWorkflow);
        return options.UseBifrostDurableWorkflow(
            configureWorkflow,
            roles,
            storage => storage.UseBifrostWorkflowPostgresql(
                dataSourceFactory, schemas, DurableWorkflowDocuments.Configure));
    }

    private static WolverineOptions UseBifrostDurableWorkflow(
        this WolverineOptions options,
        Action<DurableWorkflowOptions>? configureWorkflow,
        HostActivationCheck[] roles,
        Action<WolverineOptions> useStorage)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(roles);
        if (roles.Length == 0 || roles.Any(role => role is null || !Enum.IsDefined(role.Role)))
        {
            throw new ArgumentException("Register at least one valid durable workflow role.", nameof(roles));
        }

        var preconfiguredWorkflowOptions = options.Services
            .LastOrDefault(descriptor => !descriptor.IsKeyedService && descriptor.ServiceType == typeof(DurableWorkflowOptions))
            ?.ImplementationInstance as DurableWorkflowOptions;
        DurableWorkflowOptions? configuredWorkflowOptions = preconfiguredWorkflowOptions;
        if (configureWorkflow is not null)
        {
            configuredWorkflowOptions = preconfiguredWorkflowOptions is null
                ? new DurableWorkflowOptions()
                : preconfiguredWorkflowOptions with { };
            configureWorkflow(configuredWorkflowOptions);
            options.Services.AddSingleton(configuredWorkflowOptions);
        }
        else
        {
            options.Services.TryAddSingleton<DurableWorkflowOptions>();
        }

        useStorage(options);
        bool useWorkflowKernel = configuredWorkflowOptions?.UseWorkflowKernel ?? true;
        if (roles.Any(role => role.Role == ServiceRole.Coordinator))
        {
            DurableSchemaPreflight.Register(options.Services, "workflow");
        }

        options.Discovery.DisableConventionalDiscovery();
        options.Services.TryAddSingleton<DurableCapacityWakes>();
        AddDefaultPoolWakeNotifier(options.Services);
        options.Services.TryAddSingleton(services => new DurableEagerCoordinatorBridge(
            services.GetServices<HostActivationCheck>(),
            services.GetRequiredService<IServiceScopeFactory>(),
            services.GetRequiredService<ILogger<DurableEagerCoordinatorBridge>>(),
            services.GetService<DurableWorkflowOptions>()));
        options.Services.TryAddSingleton(services => new DurableCompletionBatch(services.GetService<DurableCompletionBatchOptions>()));
        options.Services.TryAddSingleton<DurableStartBatch>();
        options.PublishMessage<DurableAdmissionMessage>().ToPostgresqlQueue(AdmissionQueue).UseDurableOutbox();
        options.PublishMessage<DurableOutcomeMessage>().ToPostgresqlQueue(OutcomeQueue).UseDurableOutbox();
        options.PublishMessage<DurableChildOutcomeMessage>().ToPostgresqlQueue(OutcomeQueue).UseDurableOutbox();
        options.PublishMessage<DurableApprovalTimeout>().ToPostgresqlQueue(OutcomeQueue).UseDurableOutbox();
        options.PublishMessage<DurableSleepWake>().ToPostgresqlQueue(OutcomeQueue).UseDurableOutbox();
        options.PublishMessage<DurableSignalTimeout>().ToPostgresqlQueue(OutcomeQueue).UseDurableOutbox();

        foreach (var role in roles)
        {
            options.AddBifrostDurableRole(role);
        }

        if (roles.Any(role => role.Role == ServiceRole.Coordinator))
        {
            options.Services.TryAddScoped<DurableCoordinator>();
            options.CodeGeneration.AlwaysUseServiceLocationFor<DurableCoordinator>();
            options.Discovery.IncludeType(typeof(DurableOutcomeHandler));
            options.Discovery.IncludeType(typeof(DurableChildOutcomeHandler));
            options.Discovery.IncludeType(typeof(DurableApprovalTimeoutHandler));
            options.Discovery.IncludeType(typeof(DurableSleepWakeHandler));
            options.Discovery.IncludeType(typeof(DurableSignalTimeoutHandler));
            options.ListenToPostgresqlQueue(OutcomeQueue).PollingInterval(DefaultQueuePollingInterval).UseDurableInbox();
        }

        if (roles.Any(role => role.Role == ServiceRole.Dispatcher))
        {
            options.Services.TryAddScoped<DurableDispatcher>();
            options.CodeGeneration.AlwaysUseServiceLocationFor<DurableDispatcher>();
            options.Discovery.IncludeType(typeof(DurableAdmissionHandler));
            options.ListenToPostgresqlQueue(AdmissionQueue).PollingInterval(DefaultQueuePollingInterval).UseDurableInbox();
            options.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, WorkflowPendingDeadlineSweeper>());
        }

        if (roles.Any(role => role.Role == ServiceRole.Worker))
        {
            options.Services.TryAddScoped<DurableOutcomeWriter>();
        }

        if (roles.Any(role => role.Role == ServiceRole.Dispatcher)
            && options.Services.Any(service => service.ServiceType == typeof(IStepExecutor) || service.ServiceType == typeof(InProcessWorkerHosting)))
        {
            options.Services.TryAddScoped<DurableOutcomeWriter>();
            options.Services.TryAddSingleton<DirectStepExecutionActive>();
            options.Services.TryAddSingleton<DirectStepExecutionHub>();
            options.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, DirectStepExecutionService>());
        }

        if (useWorkflowKernel
            && roles.Any(role => role.Role == ServiceRole.Coordinator))
        {
            options.Services.TryAddSingleton<EmbeddedWorkflowKernelService>();
            options.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, EmbeddedWorkflowKernelService>(
                provider => provider.GetRequiredService<EmbeddedWorkflowKernelService>()));
        }

        return options;
    }

    /// <summary>Enables supervisor-free background step execution using the registered <see cref="IStepExecutor"/>.</summary>
    /// <param name="options">Wolverine options for the durable host.</param>
    /// <param name="configure">Optionally configures lease duration, poll interval, execution timeout, and concurrency.</param>
    /// <returns>The same Wolverine options.</returns>
    public static WolverineOptions UseBifrostStepExecution(
        this WolverineOptions options,
        Action<StepExecutionOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        var resolved = new StepExecutionOptions();
        configure?.Invoke(resolved);
        options.Services.RemoveAll<StepExecutionOptions>();
        options.Services.AddSingleton(resolved);
        options.Services.TryAddScoped<DurableOutcomeWriter>();
        options.Services.TryAddSingleton<DirectStepExecutionActive>();
        options.Services.TryAddSingleton<DirectStepExecutionHub>();
        options.Services.TryAddEnumerable(ServiceDescriptor.Singleton<Microsoft.Extensions.Hosting.IHostedService, DirectStepExecutionService>());
        return options;
    }

    /// <summary>Configures the stores used by the durable transaction boundary.</summary>
    /// <param name="options">Wolverine options for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database.</param>
    /// <param name="schemas">The PostgreSQL schemas for documents, messages and queues.</param>
    /// <param name="configureDocuments">Document mappings for this host.</param>
    /// <returns>The same Wolverine options for explicit role routes.</returns>
    public static WolverineOptions UseBifrostWorkflowPostgresql(
        this WolverineOptions options,
        string connectionString,
        DurableWorkflowSchemas schemas,
        Action<StoreOptions>? configureDocuments = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        var normalizedConnectionString = ApplyDefaultDataSourceSettings(connectionString).ConnectionString;
        var listenerConnectionString = BuildUnpooledListenerConnectionString(normalizedConnectionString);
        options.Services.AddKeyedSingleton<NpgsqlDataSource>(
            ListenerDataSource, (_, _) => NpgsqlDataSource.Create(listenerConnectionString));
        return options.UseBifrostWorkflowPostgresql(
            services =>
            {
                var source = NpgsqlDataSource.Create(normalizedConnectionString);
                PostgresWakeNotifier.BindDedicatedListenerDataSource(
                    source, services.GetRequiredKeyedService<NpgsqlDataSource>(ListenerDataSource));
                return source;
            },
            schemas,
            configureDocuments,
            wolverine => wolverine.UsePostgresqlPersistenceAndTransport(normalizedConnectionString, schemas.Messages, schemas.Queues));
    }

    /// <summary>Configures the stores used by the durable transaction boundary on a data source that Bifrost builds.</summary>
    /// <remarks>
    /// <para>
    /// This follows Npgsql's <c>AddNpgsqlDataSource(connectionString, dataSourceBuilderAction)</c>. Bifrost applies its
    /// auto-prepare defaults to the builder, runs <paramref name="configureDataSource"/>, and builds the data source
    /// once, when the host first needs it. Settings made in the callback win over the defaults.
    /// </para>
    /// <para>
    /// Use it when a connection string cannot hold the credential, such as a Microsoft Entra or managed-identity
    /// token refreshed with
    /// <see cref="NpgsqlDataSourceBuilder.UsePeriodicPasswordProvider(Func{NpgsqlConnectionStringBuilder, CancellationToken, ValueTask{string}}?, TimeSpan, TimeSpan)"/>.
    /// The data source backs the Marten document store, the allocator, step memoization, the inspection and demand
    /// sources, the health check, and Wolverine's inbox, outbox and PostgreSQL queues. The host disposes it.
    /// </para>
    /// </remarks>
    /// <param name="options">Wolverine options for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database, without the credential the callback supplies.</param>
    /// <param name="configureDataSource">Configures the data source builder, with the host's services.</param>
    /// <param name="schemas">The PostgreSQL schemas for documents, messages and queues.</param>
    /// <param name="configureDocuments">Document mappings for this host.</param>
    /// <returns>The same Wolverine options for explicit role routes.</returns>
    public static WolverineOptions UseBifrostWorkflowPostgresql(
        this WolverineOptions options,
        string connectionString,
        Action<IServiceProvider, NpgsqlDataSourceBuilder> configureDataSource,
        DurableWorkflowSchemas schemas,
        Action<StoreOptions>? configureDocuments = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentNullException.ThrowIfNull(configureDataSource);
        var normalizedConnectionString = ApplyDefaultDataSourceSettings(connectionString).ConnectionString;
        options.Services.AddKeyedSingleton<ConfiguredWorkflowDataSources>(
            ListenerDataSource,
            (services, _) =>
            {
                var builder = new NpgsqlDataSourceBuilder(normalizedConnectionString);
                configureDataSource(services, builder);
                return new ConfiguredWorkflowDataSources(builder);
            });
        options.Services.AddKeyedSingleton<NpgsqlDataSource>(
            ListenerDataSource,
            (services, _) => services.GetRequiredKeyedService<ConfiguredWorkflowDataSources>(ListenerDataSource).Listener);
        return options.UseBifrostWorkflowPostgresql(
            services =>
            {
                var source = services.GetRequiredKeyedService<ConfiguredWorkflowDataSources>(ListenerDataSource).Primary;
                PostgresWakeNotifier.BindDedicatedListenerDataSource(
                    source, services.GetRequiredKeyedService<NpgsqlDataSource>(ListenerDataSource));
                return source;
            },
            schemas,
            configureDocuments,
            UseContainerDataSourceForMessaging(schemas));
    }

    /// <summary>Configures the stores used by the durable transaction boundary on a data source from a factory.</summary>
    /// <remarks>
    /// <para>
    /// This follows Wolverine's <c>PersistMessagesWithPostgresqlUsingDataSourceFromContainer</c>. Use it to bring a data
    /// source that is built elsewhere, such as one registered with <c>AddNpgsqlDataSource</c> or by Aspire:
    /// <c>services =&gt; services.GetRequiredKeyedService&lt;NpgsqlDataSource&gt;("workflows")</c>. The factory runs once,
    /// when the host first needs the data source, and its result backs the same stores as the other overloads.
    /// </para>
    /// <para>
    /// Bifrost applies no defaults to a data source that is already built. Call
    /// <see cref="ApplyBifrostDefaults(NpgsqlDataSourceBuilder)"/> on the host's builder, or use
    /// <see cref="UseBifrostWorkflowPostgresql(WolverineOptions, string, Action{IServiceProvider, NpgsqlDataSourceBuilder}, DurableWorkflowSchemas, Action{StoreOptions}?)"/>, to get the auto-prepare defaults.
    /// </para>
    /// </remarks>
    /// <param name="options">Wolverine options for the durable host.</param>
    /// <param name="dataSourceFactory">Returns the data source for the shared PostgreSQL database.</param>
    /// <param name="schemas">The PostgreSQL schemas for documents, messages and queues.</param>
    /// <param name="configureDocuments">Document mappings for this host.</param>
    /// <returns>The same Wolverine options for explicit role routes.</returns>
    public static WolverineOptions UseBifrostWorkflowPostgresql(
        this WolverineOptions options,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
        DurableWorkflowSchemas schemas,
        Action<StoreOptions>? configureDocuments = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(dataSourceFactory);
        return options.UseBifrostWorkflowPostgresql(
            services => dataSourceFactory(services)
                ?? throw new InvalidOperationException("The durable workflow data source factory returned null."),
            schemas,
            configureDocuments,
            UseContainerDataSourceForMessaging(schemas));
    }

    private static Action<WolverineOptions> UseContainerDataSourceForMessaging(DurableWorkflowSchemas schemas) =>
        wolverine => wolverine
            .PersistMessagesWithPostgresqlUsingDataSourceFromContainer(DataSource, schemas.Messages)
            .EnableMessageTransport(transport => transport.TransportSchemaName(schemas.Queues));

    private static WolverineOptions UseBifrostWorkflowPostgresql(
        this WolverineOptions options,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
        DurableWorkflowSchemas schemas,
        Action<StoreOptions>? configureDocuments,
        Action<WolverineOptions> useMessaging)
    {
        ArgumentNullException.ThrowIfNull(schemas);
        ValidateSchema(schemas.Documents);
        ValidateSchema(schemas.Messages);
        ValidateSchema(schemas.Queues);
        if (UsesWorkflowStorage(options.Services))
        {
            throw new InvalidOperationException("Configure durable workflow storage once per host.");
        }

        DurableSchemaPreflight.Register(options.Services, "allocator");
        options.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostResourceSource, DurableHostResources>());
        options.Services.AddKeyedSingleton<NpgsqlDataSource>(
            WorkflowDataSource, (services, _) => dataSourceFactory(services));
        options.Services.AddMarten(services =>
        {
            var store = new StoreOptions();
            configureDocuments?.Invoke(store);
            store.Connection(DataSource(services));
            store.DatabaseSchemaName = schemas.Documents;
            store.AutoCreateSchemaObjects = AutoCreate.None;
            return store;
        });
        options.Services.TryAddSingleton(TimeProvider.System);
        options.Services.TryAddSingleton<ITerminalOutboxEmitter, LegacyWolverineTerminalOutboxEmitter>();
        options.Services.TryAddSingleton<IDurableInboxTransaction, LegacyWolverineDurableInboxTransaction>();
        options.Services.TryAddSingleton<DurableTerminalMessages>();
        options.Services.TryAddSingleton<PostgresAttemptStepMemoizer>(services => new PostgresAttemptStepMemoizer(DataSource(services)));
        options.Services.TryAddSingleton<IAttemptStepMemoizer>(services => services.GetRequiredService<PostgresAttemptStepMemoizer>());
        options.Services.TryAddSingleton<IWorkflowInspectionSource>(services => new PostgresWorkflowInspectionSource(
            services.GetRequiredService<IDocumentStore>(),
            DataSource(services),
            services.GetRequiredService<IServiceScopeFactory>()));
        options.Services.TryAddSingleton<IWorkerDemandSource>(services => new PostgresWorkerDemandSource(
            DataSource(services), schemas.Documents, services.GetRequiredService<SupervisorLimits>(), services.GetService<DurableDispatchRoutes>()));
        options.Services.TryAddScoped(services => new PostgresAllocator(services.GetService<ITransactionObserver>()));
        options.Services.TryAddScoped(services => new WorkflowTransactions(
            DataSource(services),
            services.GetRequiredService<IDocumentStore>(),
            services.GetRequiredService<IWolverineRuntime>(),
            services.GetRequiredService<ILogger<WorkflowTransactions>>(),
            services.GetRequiredService<TimeProvider>(),
            services.GetService<ITransactionObserver>(),
            services.GetService<RecoveryRuntimeSession>()) { RefillSlot = services.GetService<SupervisorRefillSlot>() });

        options.AutoBuildMessageStorageOnStartup = AutoCreate.None;
        if (options.CodeGeneration.TypeLoadMode != TypeLoadMode.Static)
        {
            options.UseRuntimeCompilation();
        }

        options.CodeGeneration.AlwaysUseServiceLocationFor<WorkflowTransactions>();
        useMessaging(options);
        return options;
    }

    /// <summary>Adds startup preflight for a coordinator, dispatcher or worker on the durable backend.</summary>
    /// <param name="options">Wolverine options for the durable host.</param>
    /// <param name="activation">The role manifest and actual host registrations.</param>
    /// <returns>The same Wolverine options.</returns>
    public static WolverineOptions AddBifrostDurableRole(
        this WolverineOptions options, HostActivationCheck activation)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(activation);
        if (!UsesWorkflowStorage(options.Services))
        {
            throw new InvalidOperationException("Configure Bifrost durable workflow storage before adding a role.");
        }

        if (activation.Role == ServiceRole.Coordinator)
        {
            DurableSchemaPreflight.Register(options.Services, "workflow");
            options.Services.AddSingleton(new TerminalCoordinatorRole(activation.GraphDigest, activation.RoleSchemaVersion));
            options.Services.AddHostedService<TerminalMessagePreflight>();
        }

        options.Services.AddBifrostHostPreflight(activation with { RequiredMode = HostExecutionMode.Durable });
        return options;
    }

    /// <summary>Applies the schemas explicitly before starting durable listeners.</summary>
    /// <remarks>
    /// This includes every store that the host's registrations need, such as the schedule journal of
    /// <c>AddBifrostPostgresSchedules</c>, and the storage steps of packages such as the Quartz wake.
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

        var documents = services.GetRequiredService<IDocumentStore>();
        await documents.Storage.ApplyAllConfiguredChangesToDatabaseAsync(AutoCreate.CreateOrUpdate);
        await Supervisor.SqlSupervisorAndBatchStore.MigrateLegacyMartenDocumentsAsync(
            DataSource(services),
            documents.Options.DatabaseSchemaName,
            cancellationToken);
        await WorkflowActivationStore.PreseedCatalogAsync(
            DataSource(services),
            documents,
            services.GetService<Bifrost.Execution.Continuation.WorkflowActivationCatalog>(),
            cancellationToken);
        cancellationToken.ThrowIfCancellationRequested();
        var runtime = services.GetRequiredService<IWolverineRuntime>();
        var transport = runtime.Options.Transports.GetOrCreate<PostgresqlTransport>(null);
        await transport.ConfigureAsync(runtime);
        await runtime.Storage.Admin.MigrateAsync(AutoCreate.CreateOrUpdate);
        foreach (var step in services.GetServices<IDurableStorageMigration>())
        {
            await step.ApplyAsync(services, cancellationToken);
        }
    }

    private static bool UsesWorkflowStorage(IServiceCollection services) =>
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
    /// <remarks>
    /// <para>
    /// Call this on a data source builder that the host owns, for example one shared with other stores, before it builds the
    /// data source that it passes to Bifrost. It sets <see cref="NpgsqlConnectionStringBuilder.MaxAutoPrepare"/> to 64, and
    /// <see cref="NpgsqlConnectionStringBuilder.AutoPrepareMinUsages"/> to 2 while auto-prepare is on. A value that the
    /// connection string sets explicitly is kept. It also sets <see cref="NpgsqlConnectionStringBuilder.NoResetOnClose"/>
    /// unless the connection string sets it.
    /// </para>
    /// <para>
    /// An explicit <c>No Reset On Close=true</c> does not turn auto-prepare off. A host behind a transaction-pooling proxy sets
    /// <c>Max Auto Prepare=0</c> in its connection string.
    /// </para>
    /// <para>The connection-string overloads apply the same defaults, so a later change of the defaults reaches both.</para>
    /// </remarks>
    /// <param name="builder">The host's data source builder.</param>
    /// <returns>The same builder.</returns>
    public static NpgsqlDataSourceBuilder ApplyBifrostDefaults(this NpgsqlDataSourceBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ApplyDefaultDataSourceSettings(builder.ConnectionStringBuilder);
        return builder;
    }

    // Size only Bifrost-owned pools. Preserve explicit connection budgets, including the driver default.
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

    /// <remarks>
    /// Npgsql's builder answers <c>ContainsKey</c> for every known keyword, so the explicit settings are read
    /// from a plain <see cref="DbConnectionStringBuilder"/> over the same connection string.
    /// </remarks>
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

    /// <summary>
    /// Registers PostgreSQL <c>LISTEN</c>/<c>NOTIFY</c> as the fallback <see cref="IPoolWakeNotifier"/>; a notifier
    /// registered earlier (for example, the Redis backplane) keeps precedence.
    /// </summary>
    internal static void AddDefaultPoolWakeNotifier(IServiceCollection services)
    {
        services.TryAddSingleton(provider => PostgresWakeNotifier.SharedFor(DataSource(provider)));
        services.TryAddSingleton<IPoolWakeNotifier>(provider => provider.GetRequiredService<PostgresWakeNotifier>());
    }

    /// <summary>
    /// Holds the primary and listener data sources built from one configured builder. The host callback runs once. The
    /// listener is built second from the same builder, so it keeps the callback's providers but has no pooling, a reset on
    /// close, and no auto-prepare.
    /// </summary>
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
