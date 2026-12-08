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
using Microsoft.Extensions.Logging;

using Npgsql;

using Bifrost.Durable.Allocation;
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
    internal static readonly TimeSpan DefaultQueuePollingInterval = TimeSpan.FromMilliseconds(100);

    /// <summary>The PostgreSQL queue for persisted admission wakes.</summary>
    public const string AdmissionQueue = "bifrost_workflow_admit";

    /// <summary>The PostgreSQL queue for committed outcome notices.</summary>
    public const string OutcomeQueue = "bifrost_workflow_outcome";

    /// <summary>Registers durable workflow storage, message routes and the selected role listeners.</summary>
    /// <param name="options">Wolverine options for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database.</param>
    /// <param name="documentSchema">Marten document schema.</param>
    /// <param name="messageSchema">Wolverine inbox and outbox schema.</param>
    /// <param name="queueSchema">Wolverine transport schema.</param>
    /// <param name="roles">The compiled roles hosted in this process.</param>
    /// <returns>The same Wolverine options.</returns>
    public static WolverineOptions UseBifrostDurableWorkflow(
        this WolverineOptions options,
        string connectionString,
        string documentSchema,
        string messageSchema,
        string queueSchema,
        params HostActivationCheck[] roles) =>
        options.UseBifrostDurableWorkflow(
            connectionString,
            documentSchema,
            messageSchema,
            queueSchema,
            workflowOptions: null,
            roles);

    /// <summary>Registers durable workflow storage, message routes, co-located fast-path options and the selected role listeners.</summary>
    /// <param name="options">Wolverine options for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database.</param>
    /// <param name="documentSchema">Marten document schema.</param>
    /// <param name="messageSchema">Wolverine inbox and outbox schema.</param>
    /// <param name="queueSchema">Wolverine transport schema.</param>
    /// <param name="workflowOptions">Optional eager co-located fast-path and pool wake configuration.</param>
    /// <param name="roles">The compiled roles hosted in this process.</param>
    /// <returns>The same Wolverine options.</returns>
    public static WolverineOptions UseBifrostDurableWorkflow(
        this WolverineOptions options,
        string connectionString,
        string documentSchema,
        string messageSchema,
        string queueSchema,
        DurableWorkflowOptions? workflowOptions,
        params HostActivationCheck[] roles)
    {
        ArgumentNullException.ThrowIfNull(roles);
        if (roles.Length == 0 || roles.Any(role => role is null || !Enum.IsDefined(role.Role)))
        {
            throw new ArgumentException("Register at least one valid durable workflow role.", nameof(roles));
        }

        if (workflowOptions is not null)
        {
            options.Services.AddSingleton(workflowOptions);
        }
        else
        {
            options.Services.TryAddSingleton<DurableWorkflowOptions>();
        }

        options.UseBifrostWorkflowPostgresql(
            connectionString, documentSchema, messageSchema, queueSchema, DurableWorkflowDocuments.Configure);
        options.Discovery.DisableConventionalDiscovery();
        options.Services.TryAddSingleton<DurableCapacityWakes>();
        AddDefaultPoolWakeNotifier(options.Services);
        options.Services.TryAddSingleton(services => new DurableEagerCoordinatorBridge(
            services.GetServices<HostActivationCheck>(),
            services.GetRequiredService<IServiceScopeFactory>(),
            services.GetRequiredService<ILogger<DurableEagerCoordinatorBridge>>(),
            services.GetService<DurableWorkflowOptions>()));
        options.Services.TryAddSingleton(services => new DurableCompletionBatch(services.GetService<DurableCompletionBatchOptions>()));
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
        }

        if (roles.Any(role => role.Role == ServiceRole.Worker))
        {
            options.Services.TryAddScoped<DurableOutcomeWriter>();
        }

        return options;
    }

    /// <summary>Configures the stores used by the durable transaction boundary.</summary>
    /// <param name="options">Wolverine options for the durable host.</param>
    /// <param name="connectionString">The connection string for the shared PostgreSQL database.</param>
    /// <param name="documentSchema">Marten document schema.</param>
    /// <param name="messageSchema">Wolverine inbox and outbox schema.</param>
    /// <param name="queueSchema">Wolverine transport schema.</param>
    /// <param name="configureDocuments">Document mappings for this host.</param>
    /// <returns>The same Wolverine options for explicit role routes.</returns>
    public static WolverineOptions UseBifrostWorkflowPostgresql(
        this WolverineOptions options,
        string connectionString,
        string documentSchema,
        string messageSchema,
        string queueSchema,
        Action<StoreOptions>? configureDocuments = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ValidateSchema(documentSchema);
        ValidateSchema(messageSchema);
        ValidateSchema(queueSchema);
        if (UsesWorkflowStorage(options.Services))
        {
            throw new InvalidOperationException("Configure durable workflow storage once per host.");
        }

        var normalizedConnectionString = ApplyDefaultDataSourceSettings(connectionString).ConnectionString;
        DurableSchemaPreflight.Register(options.Services, "allocator");
        options.Services.AddKeyedSingleton<NpgsqlDataSource>(
            WorkflowDataSource, (_, _) => NpgsqlDataSource.Create(normalizedConnectionString));
        options.Services.AddMarten(services =>
        {
            var store = new StoreOptions();
            configureDocuments?.Invoke(store);
            store.Connection(DataSource(services));
            store.DatabaseSchemaName = documentSchema;
            store.AutoCreateSchemaObjects = AutoCreate.None;
            return store;
        });
        options.Services.TryAddSingleton(TimeProvider.System);
        options.Services.TryAddSingleton<DurableTerminalMessages>();
        options.Services.TryAddSingleton<PostgresAttemptStepMemoizer>(services => new PostgresAttemptStepMemoizer(DataSource(services), documentSchema));
        options.Services.TryAddSingleton<IAttemptStepMemoizer>(services => services.GetRequiredService<PostgresAttemptStepMemoizer>());
        options.Services.TryAddSingleton<IWorkflowInspectionSource>(services => new PostgresWorkflowInspectionSource(
            services.GetRequiredService<IDocumentStore>(),
            DataSource(services),
            services.GetRequiredService<IServiceScopeFactory>()));
        options.Services.TryAddSingleton<IWorkerDemandSource>(services => new PostgresWorkerDemandSource(
            DataSource(services), documentSchema, services.GetRequiredService<SupervisorLimits>()));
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
        options.UsePostgresqlPersistenceAndTransport(normalizedConnectionString, messageSchema, queueSchema);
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
            options.Services.AddSingleton(new TerminalCoordinatorRole(activation.GraphDigest, activation.RoleSchemaVersion));
            options.Services.AddHostedService<TerminalMessagePreflight>();
        }

        options.Services.AddBifrostHostPreflight(activation with { RequiredMode = HostExecutionMode.Durable });
        return options;
    }

    /// <summary>Applies the schemas explicitly before starting durable listeners.</summary>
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

            await transaction.CommitAsync(cancellationToken);

            if (stepMemoizer is not null && !sharedMemoizer)
            {
                await stepMemoizer.InitializeAsync(cancellationToken);
            }
        }

        var documents = services.GetRequiredService<IDocumentStore>();
        await documents.Storage.ApplyAllConfiguredChangesToDatabaseAsync(AutoCreate.CreateOrUpdate);
        cancellationToken.ThrowIfCancellationRequested();
        var runtime = services.GetRequiredService<IWolverineRuntime>();
        var transport = runtime.Options.Transports.GetOrCreate<PostgresqlTransport>(null);
        await transport.ConfigureAsync(runtime);
        await runtime.Storage.Admin.MigrateAsync(AutoCreate.CreateOrUpdate);
    }

    private static bool UsesWorkflowStorage(IServiceCollection services) =>
        services.Any(service => ReferenceEquals(service.ServiceKey, WorkflowDataSource));

    internal static NpgsqlDataSource DataSource(IServiceProvider services) =>
        services.GetRequiredKeyedService<NpgsqlDataSource>(WorkflowDataSource);

    internal static NpgsqlDataSource? TryGetDataSource(IServiceProvider services) =>
        services.GetKeyedService<NpgsqlDataSource>(WorkflowDataSource);

    internal static NpgsqlConnectionStringBuilder ApplyDefaultDataSourceSettings(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        var raw = new DbConnectionStringBuilder { ConnectionString = connectionString };
        var builder = new NpgsqlConnectionStringBuilder(connectionString);
        if (builder.NoResetOnClose)
        {
            return builder;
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

        return builder;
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
}
