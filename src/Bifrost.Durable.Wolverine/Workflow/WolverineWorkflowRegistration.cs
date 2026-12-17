// =============================================================================
// <copyright file="WolverineWorkflowRegistration.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Wolverine;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using JasperFx;
using JasperFx.CodeGeneration;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Wolverine;
using Wolverine.Postgresql;

namespace Bifrost.Durable.Workflow
{
    /// <summary>Registers Wolverine PostgreSQL persistence, durable outbox/inbox queues, and role handlers for Bifrost durable workflows.</summary>
    public static class WolverineWorkflowRegistration
    {
        /// <summary>Registers durable workflow storage, Wolverine message routes and the selected role listeners.</summary>
        public static WolverineOptions UseBifrostDurableWorkflow(
            this WolverineOptions options,
            string connectionString,
            DurableWorkflowSchemas schemas,
            params HostActivationCheck[] roles) =>
            options.UseBifrostDurableWorkflow(
                configureWorkflow: null,
                roles,
                storage => storage.UseBifrostWorkflowPostgresql(connectionString, schemas));

        /// <summary>Registers durable workflow storage, Wolverine message routes, co-located fast-path options and the selected role listeners.</summary>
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
                storage => storage.UseBifrostWorkflowPostgresql(connectionString, schemas));
        }

        /// <summary>Registers durable workflow storage on a configured data source, Wolverine message routes and the selected role listeners.</summary>
        public static WolverineOptions UseBifrostDurableWorkflow(
            this WolverineOptions options,
            string connectionString,
            Action<IServiceProvider, NpgsqlDataSourceBuilder> configureDataSource,
            DurableWorkflowSchemas schemas,
            params HostActivationCheck[] roles) =>
            options.UseBifrostDurableWorkflow(
                configureWorkflow: null,
                roles,
                storage => storage.UseBifrostWorkflowPostgresql(connectionString, configureDataSource, schemas));

        /// <summary>Registers durable workflow storage on a configured data source, Wolverine message routes, co-located fast-path options and the selected role listeners.</summary>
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
                storage => storage.UseBifrostWorkflowPostgresql(connectionString, configureDataSource, schemas));
        }

        /// <summary>Registers durable workflow storage on a data source from a factory, Wolverine message routes and the selected role listeners.</summary>
        public static WolverineOptions UseBifrostDurableWorkflow(
            this WolverineOptions options,
            Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
            DurableWorkflowSchemas schemas,
            params HostActivationCheck[] roles) =>
            options.UseBifrostDurableWorkflow(
                configureWorkflow: null,
                roles,
                storage => storage.UseBifrostWorkflowPostgresql(dataSourceFactory, schemas));

        /// <summary>Registers durable workflow storage on a data source from a factory, Wolverine message routes, co-located fast-path options and the selected role listeners.</summary>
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
                storage => storage.UseBifrostWorkflowPostgresql(dataSourceFactory, schemas));
        }

        private static WolverineOptions UseBifrostDurableWorkflow(
            this WolverineOptions options,
            Action<DurableWorkflowOptions>? configureWorkflow,
            HostActivationCheck[] roles,
            Action<WolverineOptions> useStorage)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(roles);
            options.Services.AddBifrostDurableWorkflowCore(
                configureWorkflow,
                roles,
                _ => useStorage(options));

            options.Discovery.DisableConventionalDiscovery();
            options.PublishMessage<DurableAdmissionMessage>().ToPostgresqlQueue(DurableWorkflowRegistration.AdmissionQueue).UseDurableOutbox();
            options.PublishMessage<DurableOutcomeMessage>().ToPostgresqlQueue(DurableWorkflowRegistration.OutcomeQueue).UseDurableOutbox();
            options.PublishMessage<DurableChildOutcomeMessage>().ToPostgresqlQueue(DurableWorkflowRegistration.OutcomeQueue).UseDurableOutbox();
            options.PublishMessage<DurableApprovalTimeout>().ToPostgresqlQueue(DurableWorkflowRegistration.OutcomeQueue).UseDurableOutbox();
            options.PublishMessage<DurableSleepWake>().ToPostgresqlQueue(DurableWorkflowRegistration.OutcomeQueue).UseDurableOutbox();
            options.PublishMessage<DurableSignalTimeout>().ToPostgresqlQueue(DurableWorkflowRegistration.OutcomeQueue).UseDurableOutbox();

            if (roles.Any(role => role.Role == ServiceRole.Coordinator))
            {
                options.CodeGeneration.AlwaysUseServiceLocationFor<DurableCoordinator>();
                options.Discovery.IncludeType(typeof(DurableOutcomeHandler));
                options.Discovery.IncludeType(typeof(DurableChildOutcomeHandler));
                options.Discovery.IncludeType(typeof(DurableApprovalTimeoutHandler));
                options.Discovery.IncludeType(typeof(DurableSleepWakeHandler));
                options.Discovery.IncludeType(typeof(DurableSignalTimeoutHandler));
                options.ListenToPostgresqlQueue(DurableWorkflowRegistration.OutcomeQueue)
                    .PollingInterval(DurableWorkflowRegistration.DefaultQueuePollingInterval)
                    .UseDurableInbox();
            }

            if (roles.Any(role => role.Role == ServiceRole.Dispatcher))
            {
                options.CodeGeneration.AlwaysUseServiceLocationFor<DurableDispatcher>();
                options.Discovery.IncludeType(typeof(DurableAdmissionHandler));
                options.ListenToPostgresqlQueue(DurableWorkflowRegistration.AdmissionQueue)
                    .PollingInterval(DurableWorkflowRegistration.DefaultQueuePollingInterval)
                    .UseDurableInbox();
            }

            return options;
        }

        /// <summary>Enables supervisor-free background step execution using the registered <see cref="IStepExecutor"/>.</summary>
        public static WolverineOptions UseBifrostStepExecution(
            this WolverineOptions options,
            Action<StepExecutionOptions>? configure = null)
        {
            ArgumentNullException.ThrowIfNull(options);
            options.Services.AddBifrostStepExecution(configure);
            return options;
        }

        /// <summary>Configures the stores and Wolverine PostgreSQL transport used by the durable transaction boundary.</summary>
        public static WolverineOptions UseBifrostWorkflowPostgresql(
            this WolverineOptions options,
            string connectionString,
            DurableWorkflowSchemas schemas,
            Action<DurableRecordStore>? configureRecords = null)
        {
            ArgumentNullException.ThrowIfNull(options);
            string normalizedConnectionString = DurableWorkflowRegistration.PrepareManagedConnectionString(options.Services, connectionString);
            return options.UseBifrostWorkflowPostgresqlCore(
                DurableWorkflowRegistration.CreateManagedDataSourceFactory(normalizedConnectionString),
                schemas,
                configureRecords,
                wolverine => wolverine.UsePostgresqlPersistenceAndTransport(normalizedConnectionString, schemas.Messages, schemas.Queues));
        }

        /// <summary>Configures the stores and Wolverine PostgreSQL transport on a data source that Bifrost builds.</summary>
        public static WolverineOptions UseBifrostWorkflowPostgresql(
            this WolverineOptions options,
            string connectionString,
            Action<IServiceProvider, NpgsqlDataSourceBuilder> configureDataSource,
            DurableWorkflowSchemas schemas,
            Action<DurableRecordStore>? configureRecords = null)
        {
            ArgumentNullException.ThrowIfNull(options);
            var factory = DurableWorkflowRegistration.PrepareConfiguredDataSourceFactory(options.Services, connectionString, configureDataSource);
            return options.UseBifrostWorkflowPostgresqlCore(
                factory,
                schemas,
                configureRecords,
                UseContainerDataSourceForMessaging(schemas));
        }

        /// <summary>Configures the stores and Wolverine PostgreSQL transport on a data source from a factory.</summary>
        public static WolverineOptions UseBifrostWorkflowPostgresql(
            this WolverineOptions options,
            Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
            DurableWorkflowSchemas schemas,
            Action<DurableRecordStore>? configureRecords = null)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(dataSourceFactory);
            return options.UseBifrostWorkflowPostgresqlCore(
                services => dataSourceFactory(services)
                    ?? throw new InvalidOperationException("The durable workflow data source factory returned null."),
                schemas,
                configureRecords,
                UseContainerDataSourceForMessaging(schemas));
        }

        private static Action<WolverineOptions> UseContainerDataSourceForMessaging(DurableWorkflowSchemas schemas) =>
            wolverine => wolverine
                .PersistMessagesWithPostgresqlUsingDataSourceFromContainer(DurableWorkflowRegistration.DataSource, schemas.Messages)
                .EnableMessageTransport(transport => transport.TransportSchemaName(schemas.Queues));

        private static WolverineOptions UseBifrostWorkflowPostgresqlCore(
            this WolverineOptions options,
            Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
            DurableWorkflowSchemas schemas,
            Action<DurableRecordStore>? configureRecords,
            Action<WolverineOptions> useMessaging)
        {
            options.Services.AddBifrostWorkflowPostgresqlCore(dataSourceFactory, schemas, configureRecords);
            options.AddBifrostWolverineMessaging();
            options.AutoBuildMessageStorageOnStartup = AutoCreate.None;
            if (options.CodeGeneration.TypeLoadMode != TypeLoadMode.Static)
            {
                options.UseRuntimeCompilation();
            }

            options.CodeGeneration.AlwaysUseServiceLocationFor<WorkflowTransactions>();
            useMessaging(options);
            return options;
        }

        /// <summary>Adds startup preflight for a coordinator, dispatcher or worker on a Wolverine durable host.</summary>
        public static WolverineOptions AddBifrostDurableRole(
            this WolverineOptions options,
            HostActivationCheck activation)
        {
            ArgumentNullException.ThrowIfNull(options);
            options.Services.AddBifrostDurableRole(activation);
            return options;
        }

        /// <summary>Uses a Bifrost-configured PostgreSQL connection with Wolverine queues. Provision storage explicitly before starting the host.</summary>
        public static PostgresWorkflowBuilder UsePostgres(
            this BifrostServiceBuilder builder,
            WolverineOptions options,
            string connectionString,
            DurableWorkflowSchemas schemas)
        {
            ArgumentNullException.ThrowIfNull(builder);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
            ArgumentNullException.ThrowIfNull(schemas);
            if (!ReferenceEquals(builder.Services, options.Services))
            {
                throw new ArgumentException("Call AddBifrost on this Wolverine host's Services.", nameof(options));
            }

            return new(builder, null, null, connectionString, null, schemas, RegisterWithWolverine(options));
        }

        /// <summary>Uses a Bifrost-configured PostgreSQL data source builder with Wolverine queues. Provision storage explicitly before starting the host.</summary>
        public static PostgresWorkflowBuilder UsePostgres(
            this BifrostServiceBuilder builder,
            WolverineOptions options,
            string connectionString,
            Action<IServiceProvider, NpgsqlDataSourceBuilder> configureDataSource,
            DurableWorkflowSchemas schemas)
        {
            ArgumentNullException.ThrowIfNull(builder);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
            ArgumentNullException.ThrowIfNull(configureDataSource);
            ArgumentNullException.ThrowIfNull(schemas);
            if (!ReferenceEquals(builder.Services, options.Services))
            {
                throw new ArgumentException("Call AddBifrost on this Wolverine host's Services.", nameof(options));
            }

            return new(builder, null, null, connectionString, configureDataSource, schemas, RegisterWithWolverine(options));
        }

        /// <summary>Uses a PostgreSQL data source resolved from the host container with Wolverine queues. Provision storage explicitly before starting the host.</summary>
        public static PostgresWorkflowBuilder UsePostgres(
            this BifrostServiceBuilder builder,
            WolverineOptions options,
            Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory,
            DurableWorkflowSchemas schemas)
        {
            ArgumentNullException.ThrowIfNull(builder);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(dataSourceFactory);
            ArgumentNullException.ThrowIfNull(schemas);
            if (!ReferenceEquals(builder.Services, options.Services))
            {
                throw new ArgumentException("Call AddBifrost on this Wolverine host's Services.", nameof(options));
            }

            return new(builder, null, dataSourceFactory, null, null, schemas, RegisterWithWolverine(options));
        }

        /// <summary>Uses a caller-owned PostgreSQL data source with Wolverine queues. Provision storage explicitly before starting the host.</summary>
        public static PostgresWorkflowBuilder UsePostgres(
            this BifrostServiceBuilder builder,
            WolverineOptions options,
            NpgsqlDataSource dataSource,
            DurableWorkflowSchemas schemas)
        {
            ArgumentNullException.ThrowIfNull(builder);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(dataSource);
            ArgumentNullException.ThrowIfNull(schemas);
            if (!ReferenceEquals(builder.Services, options.Services))
            {
                throw new ArgumentException("Call AddBifrost on this Wolverine host's Services.", nameof(options));
            }

            return new(builder, dataSource, null, null, null, schemas, RegisterWithWolverine(options));
        }

        private static Action<IServiceCollection, NpgsqlDataSource?, Func<IServiceProvider, NpgsqlDataSource>?, string?, Action<IServiceProvider, NpgsqlDataSourceBuilder>?, DurableWorkflowSchemas, Action<DurableWorkflowOptions>, HostActivationCheck[], SupervisorPollingPolicy> RegisterWithWolverine(
            WolverineOptions options) =>
            (services, dataSource, dataSourceFactory, connectionString, configureDataSource, schemas, configureWorkflow, roleChecks, polling) =>
            {
                if (dataSource is { } callerDataSource)
                {
                    options.UseBifrostDurableWorkflow(_ => callerDataSource, schemas, configureWorkflow, roleChecks);
                    DurableWorkflowRegistration.UseCallerDataSource(services, callerDataSource);
                }
                else if (dataSourceFactory is { } containerFactory)
                {
                    options.UseBifrostDurableWorkflow(containerFactory, schemas, configureWorkflow, roleChecks);
                }
                else
                {
                    string connection = DurableWorkflowRegistration.SizeConnectionPool(connectionString!, Math.Min(128, polling.MaxOwned));
                    if (configureDataSource is { } dataSourceCallback)
                    {
                        options.UseBifrostDurableWorkflow(connection, dataSourceCallback, schemas, configureWorkflow, roleChecks);
                    }
                    else
                    {
                        options.UseBifrostDurableWorkflow(connection, schemas, configureWorkflow, roleChecks);
                    }
                }

                options.UseBifrostWorkflowSupervisor(polling);
            };
    }
}

namespace Bifrost.Durable.Workflow.Supervisor
{
    /// <summary>Registers trusted worker supervision on a Wolverine durable dispatcher host.</summary>
    public static class WolverineSupervisorRegistration
    {
        /// <summary>Enables supervision for an existing Wolverine durable dispatcher and validates its adapters before listeners start.</summary>
        public static WolverineOptions UseBifrostWorkflowSupervisor(this WolverineOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            options.Services.AddBifrostWorkflowSupervisor();
            return options;
        }

        /// <summary>Enables bounded automatic polling of eligible work in the registered Wolverine dispatcher pools.</summary>
        public static WolverineOptions UseBifrostWorkflowSupervisor(this WolverineOptions options, SupervisorPollingPolicy polling)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(polling);
            options.Services.AddBifrostWorkflowSupervisor(polling);
            return options;
        }
    }
}
