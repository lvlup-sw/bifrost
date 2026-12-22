using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json;

using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Workflow;

/// <summary>Verified deployment inputs that cannot be inferred from a portable service definition.</summary>
public sealed class WorkflowDeployment
{
    private readonly List<Action<WorkflowSignalCatalog, JsonSerializerOptions>> signals = [];

    /// <summary>Gets the activated coordinator bindings for this deployment.</summary>
    public required IActivatedContinuationBindings Bindings { get; init; }

    /// <summary>Gets the independently verified worker executable and reader pins.</summary>
    public required ImmutableArray<ActivatedJobExecutable> Workers { get; init; }

    /// <summary>Gets the environment settings included in the activation identity.</summary>
    public required JsonElement Settings { get; init; }

    /// <summary>Gets capabilities explicitly granted by the host.</summary>
    public required ImmutableArray<string> Capabilities { get; init; }

    /// <summary>For a pre-mapping retained activation only, the independently verified identity
    /// of its original artifacts and signal mapping computed with the current manifest format.</summary>
    /// <remarks>Obtain this from the archived original deployment. Without evidence, keep the old deployment running.</remarks>
    public string? RetainedSignalProof { get; init; }

    /// <summary>Adds a typed signal reader for a manually compiled catalog.</summary>
    public WorkflowDeployment AddSignal<TPayload>(WorkflowSignal<TPayload> signal)
    {
        ArgumentNullException.ThrowIfNull(signal);
        this.signals.Add((catalog, serializers) => catalog.Add(signal, serializers));
        return this;
    }

    internal (WorkflowActivation Activation, WorkflowSignalCatalog Signals) Compile(CompiledService service, JsonSerializerOptions serializers, bool retained = false)
    {
        ArgumentNullException.ThrowIfNull(Bindings);
        if (!retained && RetainedSignalProof is not null)
        {
            throw new InvalidOperationException("Only a retained deployment can use a legacy signal identity.");
        }

        var readers = new WorkflowSignalCatalog(service, Bindings);
        foreach (var add in this.signals)
        {
            add(readers, serializers);
        }

        var activation = readers.Activate(service, Bindings, Workers, Settings, RetainedSignalProof);
        return (activation, readers);
    }
}

/// <summary>Composes an application with the pure-SQL durable workflow runtime, supervisor and typed workers.</summary>
public static class WorkflowApplicationRegistration
{
    /// <summary>Uses a Bifrost-configured PostgreSQL connection. Provision storage explicitly before starting the host.</summary>
    public static PostgresWorkflowBuilder UsePostgres(this BifrostServiceBuilder builder,
        string connectionString, DurableWorkflowSchemas schemas)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentNullException.ThrowIfNull(schemas);
        return new(builder, null, null, connectionString, null, schemas, null);
    }

    /// <summary>Uses a Bifrost-configured PostgreSQL data source builder. Provision storage explicitly before starting the host.</summary>
    public static PostgresWorkflowBuilder UsePostgres(this BifrostServiceBuilder builder,
        string connectionString, Action<IServiceProvider, NpgsqlDataSourceBuilder> configureDataSource,
        DurableWorkflowSchemas schemas)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentNullException.ThrowIfNull(configureDataSource);
        ArgumentNullException.ThrowIfNull(schemas);
        return new(builder, null, null, connectionString, configureDataSource, schemas, null);
    }

    /// <summary>Uses a PostgreSQL data source resolved from the host container. Provision storage explicitly before starting the host.</summary>
    public static PostgresWorkflowBuilder UsePostgres(this BifrostServiceBuilder builder,
        Func<IServiceProvider, NpgsqlDataSource> dataSourceFactory, DurableWorkflowSchemas schemas)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(dataSourceFactory);
        ArgumentNullException.ThrowIfNull(schemas);
        return new(builder, null, dataSourceFactory, null, null, schemas, null);
    }

    /// <summary>Uses a caller-owned PostgreSQL data source. Provision storage explicitly before starting the host.</summary>
    /// <remarks>Call <see cref="DurableWorkflowRegistration.ApplyBifrostDefaults(NpgsqlDataSourceBuilder)"/> on the host's builder before creating the data source.</remarks>
    public static PostgresWorkflowBuilder UsePostgres(this BifrostServiceBuilder builder,
        NpgsqlDataSource dataSource, DurableWorkflowSchemas schemas)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(schemas);
        return new(builder, dataSource, null, null, null, schemas, null);
    }
}

/// <summary>Selects trusted roles and the activations that can continue existing runs.</summary>
public sealed class PostgresWorkflowBuilder
{
    private readonly BifrostServiceBuilder builder;
    private readonly NpgsqlDataSource? dataSource;
    private readonly Func<IServiceProvider, NpgsqlDataSource>? dataSourceFactory;
    private readonly string? connectionString;
    private readonly Action<IServiceProvider, NpgsqlDataSourceBuilder>? configureDataSource;
    private readonly DurableWorkflowSchemas schemas;
    private readonly Action<IServiceCollection, NpgsqlDataSource?, Func<IServiceProvider, NpgsqlDataSource>?, string?, Action<IServiceProvider, NpgsqlDataSourceBuilder>?, DurableWorkflowSchemas, Action<DurableWorkflowOptions>, HostActivationCheck[], SupervisorPollingPolicy>? customRegistration;
    private readonly List<(CompiledService Service, WorkflowDeployment Deployment)> retained = [];

    internal PostgresWorkflowBuilder(
        BifrostServiceBuilder builder,
        NpgsqlDataSource? dataSource,
        Func<IServiceProvider, NpgsqlDataSource>? dataSourceFactory,
        string? connectionString,
        Action<IServiceProvider, NpgsqlDataSourceBuilder>? configureDataSource,
        DurableWorkflowSchemas schemas,
        Action<IServiceCollection, NpgsqlDataSource?, Func<IServiceProvider, NpgsqlDataSource>?, string?, Action<IServiceProvider, NpgsqlDataSourceBuilder>?, DurableWorkflowSchemas, Action<DurableWorkflowOptions>, HostActivationCheck[], SupervisorPollingPolicy>? customRegistration)
    {
        this.builder = builder;
        this.dataSource = dataSource;
        this.dataSourceFactory = dataSourceFactory;
        this.connectionString = connectionString;
        this.configureDataSource = configureDataSource;
        this.schemas = schemas;
        this.customRegistration = customRegistration;
    }

    /// <summary>Retains a specific executable for already admitted runs. Supply its routes alongside the current routes.</summary>
    public PostgresWorkflowBuilder AddRetainedActivation(CompiledService service, WorkflowDeployment deployment)
    {
        ArgumentNullException.ThrowIfNull(service);
        ArgumentNullException.ThrowIfNull(deployment);
        this.retained.Add((service, deployment));
        return this;
    }

    /// <summary>Hosts the coordinator, dispatcher and trusted in-process worker. Bind every returned worker job before startup.</summary>
    /// <remarks>Register the trusted principal, admission policy, result reader and effect reconciler separately. Workflows run on the shared kernel.</remarks>
    public DurableWorkerHandlerBuilder AddAllRoles<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TAccess>(WorkflowDeployment deployment, DurableDispatchRoutes routes,
        SupervisorLimits limits, SupervisorPollingPolicy polling, Action<DurableWorkflowOptions>? configure = null)
        where TAccess : class, IWorkflowRunAccess
    {
        ArgumentNullException.ThrowIfNull(deployment);
        ArgumentNullException.ThrowIfNull(routes);
        ArgumentNullException.ThrowIfNull(limits);
        ArgumentNullException.ThrowIfNull(polling);

        void ConfigureWorkflow(DurableWorkflowOptions options)
        {
            configure?.Invoke(options);
        }

        var services = this.builder.Services;
        var compiled = this.builder.Service;
        var serializers = this.builder.Serializers;
        var current = deployment.Compile(compiled, serializers);
        var older = this.retained.Select(item => (item.Service, item.Deployment, Bound: item.Deployment.Compile(item.Service, serializers, retained: true))).ToArray();
        var activations = new WorkflowActivationCatalog(current.Activation, older.Select(item => item.Bound.Activation));
        var catalogs = new Dictionary<string, WorkflowSignalCatalog>(StringComparer.Ordinal)
        {
            [current.Activation.Manifest.Identity] = current.Signals,
        };
        var checks = new List<HostActivationCheck>();
        AddChecks(compiled, deployment, checks, routes);
        foreach (var item in older)
        {
            catalogs.Add(item.Bound.Activation.Manifest.Identity, item.Bound.Signals);
            AddChecks(item.Service, item.Deployment, checks, routes);
        }

        services.AddSingleton(activations);
        services.AddSingleton(routes);
        services.AddSingleton(limits);
        services.AddDurableWorkflowStarts(serializers);
        services.AddScoped<IWorkflowRunAccess, TAccess>();
        services.AddScoped<IWorkflowRunClient>(provider =>
        {
            var principal = provider.GetRequiredService<RemoteJobPrincipal>();
            var policy = provider.GetRequiredService<IWorkflowRunAccess>();
            var coordinator = provider.GetRequiredService<DurableCoordinator>();
            var access = new WorkflowRunAccess(provider.GetRequiredService<DurableRecordStore>(),
                provider.GetRequiredService<WorkflowTransactions>(), activations, principal,
                (caller, run, operation, token) => policy.AuthorizeAsync(caller, run, Map(operation), token));
            return new DurableWorkflowRuns(provider.GetRequiredService<DurableWorkflowClient>(), access, coordinator,
                serializers, provider.GetService<IRunObservation>(), new DurableWorkflowSignalAdapter(coordinator, principal, catalogs));
        });
        var workers = services.AddBifrostDurableWorker(compiled.Worker, current.Activation.Manifest, deployment.Workers, serializers)
            .WithCapabilities(deployment.Capabilities.ToHashSet(StringComparer.Ordinal));
        foreach (var item in older)
        {
            workers.Retain(item.Service.Worker, item.Bound.Activation.Manifest, item.Deployment.Workers);
        }

        services.AddBifrostInProcessWorker();
        HostActivationCheck[] roleChecks = [.. checks];
        if (this.customRegistration is not null)
        {
            this.customRegistration(
                services,
                this.dataSource,
                this.dataSourceFactory,
                this.connectionString,
                this.configureDataSource,
                this.schemas,
                ConfigureWorkflow,
                roleChecks,
                polling);
            return workers;
        }

        if (this.dataSource is { } callerDataSource)
        {
            services.AddBifrostDurableWorkflow(_ => callerDataSource, this.schemas, ConfigureWorkflow, roleChecks);
            DurableWorkflowRegistration.UseCallerDataSource(services, callerDataSource);
        }
        else if (this.dataSourceFactory is { } containerFactory)
        {
            services.AddBifrostDurableWorkflow(containerFactory, this.schemas, ConfigureWorkflow, roleChecks);
        }
        else
        {
            string connection = DurableWorkflowRegistration.SizeConnectionPool(this.connectionString!, Math.Min(128, polling.MaxOwned));
            if (this.configureDataSource is { } dataSourceCallback)
            {
                services.AddBifrostDurableWorkflow(connection, dataSourceCallback, this.schemas, ConfigureWorkflow, roleChecks);
            }
            else
            {
                services.AddBifrostDurableWorkflow(connection, this.schemas, ConfigureWorkflow, roleChecks);
            }
        }

        services.AddBifrostWorkflowSupervisor(polling);
        return workers;
    }

    internal static void AddChecks(CompiledService service, WorkflowDeployment deployment, List<HostActivationCheck> checks,
        DurableDispatchRoutes routes)
    {
        foreach (var job in service.Dispatcher.Jobs)
        {
            if (routes.Find(service.Digest, job.Key) is null)
            {
                throw new InvalidOperationException($"Register a dispatch route for '{job.Key.Name}' version {job.Key.Version}.");
            }
        }

        var dispatcher = service.Dispatcher;
        bool portable = service.Graph.FormatVersion == CanonicalGraphJson.PortableFormatVersion;
        if (portable)
        {
            if (RoleArtifacts.Write(dispatcher) != RoleArtifacts.Write(RoleArtifacts.Dispatcher(service.Graph, service.Digest)) ||
                RoleArtifacts.Write(service.Worker) != RoleArtifacts.Write(RoleArtifacts.Worker(service.Graph, service.Digest)))
            {
                throw new ArgumentException("The deployed dispatcher and worker must match the portable program.", nameof(service));
            }

            dispatcher = DurableDispatchRoutes.ManifestOf(service);
        }

        RoleRequirements[] roles = [RoleArtifacts.Requirements(service.Coordinator), RoleArtifacts.Requirements(dispatcher),
            RoleArtifacts.Requirements(service.Worker)];
        if (deployment.Capabilities.IsDefault || deployment.Capabilities.Any(grant =>
            !roles.Any(role => role.Header.RequiredCapabilities.Contains(grant, StringComparer.Ordinal))))
        {
            throw new InvalidOperationException("Grant only capabilities required by the selected workflow roles.");
        }

        foreach (var role in roles)
        {
            var registration = new HostRegistration(HostExecutionMode.Durable, role.Bindings, role.SchemaIds,
                deployment.Capabilities, role.Resources);
            var expected = portable && role.Header.Role == ServiceRole.Worker
                ? service.Worker.Header.GraphDigest
                : service.Digest;
            checks.Add(new(role, registration, role.Header.Role, expected, HostConfigurationSource.Unspecified,
                role.Header.RoleSchemaVersion)
            {
                WorkerGraphDigest = portable ? service.Worker.Header.GraphDigest : null,
            });
        }
    }

    private static WorkflowRunOperation Map(RunOperation operation) => operation switch
    {
        RunOperation.Connect => WorkflowRunOperation.Connect,
        RunOperation.Read => WorkflowRunOperation.Read,
        RunOperation.Observe => WorkflowRunOperation.Observe,
        RunOperation.Signal => WorkflowRunOperation.Signal,
        RunOperation.Cancel => WorkflowRunOperation.Cancel,
        RunOperation.Compensate => WorkflowRunOperation.Compensate,
        _ => throw new ArgumentOutOfRangeException(nameof(operation)),
    };
}
