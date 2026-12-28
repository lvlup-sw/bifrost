using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.WorkerRunner.Docker;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using PrDelivery.Catalog;
using Wolverine;

namespace PrDelivery.Coordinator;

/// <summary>The settings of the coordinator host. <see cref="DeliveryHost.ReadOptions"/> reads them from the environment.</summary>
public sealed record DeliveryOptions
{
    /// <summary>The tenant of every run of this installation.</summary>
    public string Tenant { get; init; } = "default";

    /// <summary>The workload PostgreSQL connection string.</summary>
    public required string WorkloadConnection { get; init; }

    /// <summary>The bearer token that intake callers present.</summary>
    public required string IntakeToken { get; init; }

    /// <summary>The root directory of the local Git repositories that <see cref="LocalGitPullRequestHost"/> writes.</summary>
    public required string RepositoryRoot { get; init; }

    /// <summary>The directory where the runner's Docker backend writes result artifacts.</summary>
    public required string ArtifactDirectory { get; init; }

    /// <summary>The HTTPS base address of the trusted worker runner.</summary>
    public Uri? RunnerUrl { get; init; }

    /// <summary>The bearer token for the runner.</summary>
    public string? RunnerToken { get; init; }

    /// <summary>How long a revision waits for a fixer before the dispatch fails.</summary>
    public TimeSpan AdmissionWindow { get; init; } = TimeSpan.FromMinutes(30);

    /// <summary>How long one worker may run.</summary>
    public TimeSpan ExecutionTimeout { get; init; } = TimeSpan.FromMinutes(10);

    /// <summary>The most workers that run at the same time.</summary>
    public int Capacity { get; init; } = 4;
}

/// <summary>
/// Composes the coordinator: the durable coordinator and dispatcher roles over PostgreSQL, the supervisor that calls
/// the worker runner, the intake endpoint and the patch publisher.
/// </summary>
public static class DeliveryHost
{
    private static PostgresQueue PatchQueue { get; } = new("pr_delivery_patch");

    /// <summary>Reads the options from the environment that <c>AddBifrostInstallation</c> and the README set.</summary>
    public static DeliveryOptions ReadOptions(Func<string, string?> read)
    {
        ArgumentNullException.ThrowIfNull(read);
        string Required(string name) => read(name) is { Length: > 0 } value
            ? value
            : throw new InvalidOperationException($"Set {name}.");
        return new DeliveryOptions
        {
            Tenant = read("DELIVERY_TENANT") ?? "default",
            WorkloadConnection = read("BIFROST_WORKLOAD_CONNECTION") is { Length: > 0 } name &&
                read("ConnectionStrings__" + name) is { Length: > 0 } fromAspire
                    ? fromAspire
                    : Required("DELIVERY_WORKLOAD_CONNECTION"),
            IntakeToken = Required("DELIVERY_INTAKE_TOKEN"),
            RepositoryRoot = Required("DELIVERY_REPOSITORY_ROOT"),
            ArtifactDirectory = Required("DELIVERY_ARTIFACTS"),
            RunnerUrl = (read("DELIVERY_RUNNER_URL") ?? read($"services__{read("BIFROST_WORKER_RUNNER") ?? "runner"}__https__0"))
                is { Length: > 0 } url ? new Uri(url.TrimEnd('/') + "/") : null,
            RunnerToken = read("DELIVERY_RUNNER_TOKEN"),
        };
    }

    /// <summary>
    /// Adds the coordinator to a web application. Pass a launcher to call the runner in process, as the tests do. Without
    /// one, the host calls the runner at <see cref="DeliveryOptions.RunnerUrl"/>.
    /// </summary>
    public static void Configure(WebApplicationBuilder builder, DeliveryOptions options, IIsolatedWorkerLauncher? launcher = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(options);
        var service = DeliveryCatalog.CompiledService;
        var bindings = new DeliveryCatalog.RuntimeBindings();
        var activation = DeliveryCatalog.Activation(bindings);
        var activationId = activation.Current.Manifest.Identity;

        builder.Services.AddSingleton(options);
        builder.Services.AddSingleton(BifrostNpgsqlDataSourceDefaults.CreatePooled(options.WorkloadConnection));
        builder.Services.AddSingleton<IPullRequestHost>(new LocalGitPullRequestHost(options.RepositoryRoot));
        builder.Services.AddSingleton<PatchPublisher>();
        builder.Services.AddSingleton<DeliveryIntake>();
        builder.Services.AddScoped<DeliveryStartPolicy>();
        builder.Services.AddScoped<IDurableWorkflowStartPolicy>(services => services.GetRequiredService<DeliveryStartPolicy>());
        builder.Services.AddScoped(services => services.GetRequiredService<DeliveryStartPolicy>().Principal);
        builder.Services.AddDurableWorkflowStarts(DeliveryJson.Options);

        builder.Host.UseWolverine(wolverine =>
        {
            wolverine.UseBifrostDurableWorkflow(options.WorkloadConnection, DeliveryCatalog.Schemas,
                Check(RoleArtifacts.Requirements(service.Coordinator), activationId),
                Check(RoleArtifacts.Requirements(service.Dispatcher), activationId));
            new WolverineRole
            {
                Listen = [new(PatchQueue) { DurableInbox = true }],
                Handlers = [typeof(PatchReadyHandler)],
                TerminalMessages = new(PatchQueue)
                {
                    Contracts = [TerminalRoute.For(DeliveryCatalog.PatchReadyMessage)],
                    ReaderDigest = DeliveryCatalog.ComponentDigest,
                    Json = DeliveryJson.Options,
                },
            }.Apply(wolverine);

            wolverine.Services.AddSingleton(activation);
            wolverine.Services.AddSingleton<IDurableResultReader>(bindings);
            wolverine.Services.AddSingleton(new DurableDispatchRoutes([service.Dispatcher], service.Dispatcher.Jobs.Select(job =>
                new DurableJobRoute(service.Digest, job.Key, job.Pool, new() { Pool = options.Capacity, PerTenant = options.Capacity }))));
            wolverine.Services.AddSingleton(launcher ?? RunnerClient(options));
            wolverine.Services.AddSingleton<IWorkerArtifactVerifier>(new FileWorkerArtifactVerifier(options.ArtifactDirectory));
            wolverine.Services.AddSingleton<IWorkerEffectReconciler, NoExternalEffects>();
            wolverine.Services.AddSingleton(new SupervisorLimits
            {
                Budget = "pr-delivery-fixers",
                CpuSlots = options.Capacity,
                ProviderPermits = options.Capacity,
                SpendLimit = 1_000_000,
                LaunchSpend = 1,
                WaitSlots = options.Capacity,
                ExternalWait = options.ExecutionTimeout,
                HeartbeatLease = TimeSpan.FromMinutes(1),
                ExecutionTimeout = options.ExecutionTimeout,
            });
            wolverine.UseBifrostWorkflowSupervisor(new SupervisorPollingPolicy
            {
                Interval = TimeSpan.FromSeconds(1),
                MaxOwned = options.Capacity,
                ScanBatch = 32,
            });
        });
    }

    /// <summary>Maps the intake endpoint.</summary>
    public static void Map(WebApplication app)
    {
        ArgumentNullException.ThrowIfNull(app);
        DeliveryIntake.Map(app);
    }

    /// <summary>Creates the workflow and intake tables. Run it once before the host starts.</summary>
    public static async Task MigrateAsync(IServiceProvider services, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(services);
        await services.MigrateBifrostWorkflowStorageAsync(cancellationToken);
        await DeliveryIntake.MigrateAsync(services.GetRequiredService<NpgsqlDataSource>(), cancellationToken);
    }

    private static IIsolatedWorkerLauncher RunnerClient(DeliveryOptions options)
    {
        if (options.RunnerUrl is null || string.IsNullOrEmpty(options.RunnerToken))
        {
            throw new InvalidOperationException("Set DELIVERY_RUNNER_URL and DELIVERY_RUNNER_TOKEN.");
        }

        var http = new HttpClient(new SocketsHttpHandler { AllowAutoRedirect = false }) { BaseAddress = options.RunnerUrl };
        http.DefaultRequestHeaders.Authorization = new("Bearer", options.RunnerToken);
        return new HttpIsolatedWorkerLauncher(http, enforcesLaunchAuthority: true);
    }

    private static HostActivationCheck Check(RoleRequirements requirements, string activationId) =>
        new(requirements, new HostRegistration(HostExecutionMode.Durable, requirements.Bindings, requirements.SchemaIds,
                requirements.Header.RequiredCapabilities, []), requirements.Header.Role, requirements.Header.GraphDigest,
            HostConfigurationSource.CSharp(), requirements.Header.RoleSchemaVersion)
        {
            ActivationId = activationId,
        };

    private sealed class NoExternalEffects : IWorkerEffectReconciler
    {
        public ValueTask<WorkerEffectDecision> ReconcileAsync(WorkflowTransactionContext context, SupervisedClaim claim,
            IsolatedWorkerRequest request, CancellationToken cancellationToken) => ValueTask.FromResult(WorkerEffectDecision.SafeToRetry);
    }
}
