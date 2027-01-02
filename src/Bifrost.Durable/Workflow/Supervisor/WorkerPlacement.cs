using System.Collections.Frozen;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Collections;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor.Runner;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>Names the approved installation tenant and restricted runtime principal for an isolated job.</summary>
public sealed class WorkerIsolationIdentity
{
    /// <summary>Gets the tenant that owns the deployment.</summary>
    public required string Tenant { get; init; }

    /// <summary>Gets the restricted worker identity from the deployment manifest.</summary>
    public required string WorkerIdentity { get; init; }
}

/// <summary>Decides where one versioned job from the deployed catalog may execute.</summary>
public sealed class WorkerPlacement
{
    private WorkerPlacement(VersionedKey job, string? tenant, string? identity)
    {
        this.Job = job ?? throw new ArgumentNullException(nameof(job));
        this.Tenant = tenant;
        this.Identity = identity;
    }

    internal VersionedKey Job { get; }
    internal string? Tenant { get; }
    internal string? Identity { get; }

    /// <summary>Trusts the handler to run with the coordinator's privileges.</summary>
    public static WorkerPlacement Trusted(VersionedKey job) => new(job, null, null);

    /// <summary>Requires a pinned deployment for this tenant, executable and restricted worker identity.</summary>
    public static WorkerPlacement Isolated(VersionedKey job, WorkerIsolationIdentity identity)
    {
        ArgumentNullException.ThrowIfNull(identity);
        ArgumentException.ThrowIfNullOrWhiteSpace(identity.Tenant);
        ArgumentException.ThrowIfNullOrWhiteSpace(identity.WorkerIdentity);
        return new(job, identity.Tenant, identity.WorkerIdentity);
    }
}

/// <summary>Composes one catalog with the existing durable worker and supervisor registrations.</summary>
public static class WorkerPlacementRegistration
{
    /// <summary>Places jobs using the application's source-generated JSON metadata.</summary>
    public static IServiceCollection AddBifrostWorkerPlacements(this IServiceCollection services, CompiledService service,
        ActivationManifest activation, IEnumerable<WorkerPlacement> placements, JsonSerializerContext serializers,
        Action<DurableWorkerHandlerBuilder>? bindTrusted, SupervisorPollingPolicy polling)
    {
        ArgumentNullException.ThrowIfNull(serializers);
        return services.AddBifrostWorkerPlacements(service, activation, placements, serializers.Options, bindTrusted, polling);
    }

    /// <summary>Assigns every job to a trusted handler or to the registered <see cref="TrustedWorkerRunner"/>.</summary>
    /// <remarks>
    /// Register durable storage, dispatcher routes, supervisor limits, effect and result policies first. For isolated work
    /// register the runner with <see cref="PinnedWorkerIsolationDeployments"/> and a separate artifact verifier. The
    /// callback may bind only trusted jobs. Supply null when all jobs are isolated. This host serves one activation.
    /// </remarks>
    public static IServiceCollection AddBifrostWorkerPlacements(this IServiceCollection services, CompiledService service,
        ActivationManifest activation, IEnumerable<WorkerPlacement> placements, JsonSerializerOptions serializers,
        Action<DurableWorkerHandlerBuilder>? bindTrusted, SupervisorPollingPolicy polling)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(service);
        ArgumentNullException.ThrowIfNull(activation);
        ArgumentNullException.ThrowIfNull(placements);
        ArgumentNullException.ThrowIfNull(serializers);
        ArgumentNullException.ThrowIfNull(polling);

        var plan = new PlacementPlan(service, activation, placements);
        if (plan.Trusted.Count == 0)
        {
            if (bindTrusted is not null)
            {
                throw new ArgumentException("An isolated host cannot bind local handlers.", nameof(bindTrusted));
            }

            services.AddSingleton<IIsolatedWorkerLauncher>(static provider => provider.GetRequiredService<TrustedWorkerRunner>());
        }
        else
        {
            ArgumentNullException.ThrowIfNull(bindTrusted);
            var builder = services.AddBifrostDurableWorker(service.Worker, activation, activation.Workers, serializers);
            builder.TrustedJobs = plan.Trusted;
            bindTrusted(builder);
            InProcessWorkerRegistration.RegisterInProcessWorker(services, directSteps: false);
            foreach (var name in plan.IsolatedNames)
            {
                services.AddBifrostIsolatedWorkerLauncher(name, ResolveRunner);
            }
        }

        services.AddSingleton(plan);
        services.AddHostedService<PlacementStartup>();
        return services.AddBifrostWorkflowSupervisor(polling);
    }

    private static IIsolatedWorkerLauncher ResolveRunner(IServiceProvider provider) =>
        provider.GetRequiredService<TrustedWorkerRunner>();

    private sealed class PlacementStartup(PlacementPlan plan, IServiceScopeFactory scopes) : IHostedLifecycleService
    {
        public async Task StartingAsync(CancellationToken cancellationToken)
        {
            await using var scope = scopes.CreateAsyncScope();
            await plan.ValidateAsync(scope.ServiceProvider, cancellationToken);
        }

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}

internal sealed class PlacementPlan
{
    private readonly ActivationManifest activation;
    private readonly Dictionary<VersionedKey, WorkerPlacement> jobs = [];

    internal PlacementPlan(CompiledService service, ActivationManifest activation, IEnumerable<WorkerPlacement> placements)
    {
        this.activation = activation;
        foreach (var placement in placements)
        {
            ArgumentNullException.ThrowIfNull(placement);
            if (!this.jobs.TryAdd(placement.Job, placement))
            {
                throw new ArgumentException("Each job needs exactly one placement.", nameof(placements));
            }
        }

        var catalog = service.Worker.Jobs.Select(static job => job.Key).ToFrozenSet();
        if (catalog.Count == 0 || catalog.Count != service.Worker.Jobs.Length || !catalog.SetEquals(this.jobs.Keys) ||
            activation.GraphDigest != service.Digest || activation.Service != service.Worker.Header.ServiceKey ||
            !catalog.SetEquals(activation.Workers.Select(static worker => worker.Job)))
        {
            throw new ArgumentException("Place every job from this catalog and its pinned activation exactly once.", nameof(placements));
        }

        this.Trusted = this.jobs.Values.Where(static job => job.Tenant is null).Select(static job => job.Job).ToFrozenSet();
        this.IsolatedNames = this.jobs.Values.Where(static job => job.Tenant is not null)
            .Select(static job => job.Job.Name).ToFrozenSet(StringComparer.Ordinal);
        if (this.IsolatedNames.Overlaps(this.Trusted.Select(static job => job.Name)))
        {
            throw new ArgumentException("All versions of a job name must share one launcher.", nameof(placements));
        }
    }

    internal FrozenSet<VersionedKey> Trusted { get; }
    internal FrozenSet<string> IsolatedNames { get; }

    internal async Task ValidateAsync(IServiceProvider services, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (services.GetServices<PlacementPlan>().Count() != 1 ||
            services.GetRequiredService<IServiceProviderIsService>().IsService(typeof(IStepExecutor)))
        {
            throw new InvalidOperationException("Register one supervised placement plan without a direct executor.");
        }

        var routes = services.GetRequiredService<DurableDispatchRoutes>();
        foreach (var (route, _) in routes.JobRoutes)
        {
            if (route.GraphDigest != this.activation.GraphDigest || !this.jobs.ContainsKey(route.Job))
            {
                throw new InvalidOperationException("A dispatcher route has no placement in this activation.");
            }
        }

        foreach (var job in this.jobs.Keys)
        {
            if (routes.Find(this.activation.GraphDigest, job) is null)
            {
                throw new InvalidOperationException("A placed job has no dispatch route.");
            }
        }

        var launcher = services.GetServices<IIsolatedWorkerLauncher>().Single();
        var routed = services.GetServices<IsolatedWorkerLaunchers>().SingleOrDefault();
        var handlers = services.GetServices<DurableWorkerHandlers>().SingleOrDefault();
        var session = services.GetService<RecoveryRuntimeSession>();
        if (services.GetServices<IsolatedWorkerLauncherRoute>().Count() != (this.Trusted.Count == 0 ? 0 : this.IsolatedNames.Count) ||
            (this.Trusted.Count != 0) != (handlers is not null) || (this.Trusted.Count != 0 && launcher is not InProcessWorkerLauncher) ||
            (routed?.All.Count() ?? 0) != (this.Trusted.Count == 0 ? 0 : this.IsolatedNames.Count))
        {
            throw new InvalidOperationException("The registered handlers and launchers differ from their explicit placements.");
        }

        if (session is not null && !launcher.EnforcesRecoveryEpoch)
        {
            throw new RecoveryGateException("The default worker cannot enforce this recovery session.");
        }

        if (this.IsolatedNames.Count == 0)
        {
            return;
        }

        var runner = services.GetServices<TrustedWorkerRunner>().Single();
        var pinned = runner.RequirePinnedDeployments(session);
        if (services.GetRequiredService<IWorkerArtifactVerifier>() is InProcessWorkerLauncher)
        {
            throw new InvalidOperationException("Isolated jobs need a separate artifact verifier.");
        }

        foreach (var placement in this.jobs.Values)
        {
            if (placement.Tenant is { } tenant && (placement.Identity is not { } identity ||
                !ReferenceEquals(routed?.Find(placement.Job.Name) ?? launcher, runner) ||
                !pinned.Matches(tenant, this.activation.Identity, this.activation.GetExecutable(placement.Job), identity)))
            {
                throw new InvalidOperationException("An isolated job needs its pinned runner, executable and restricted identity.");
            }
        }

        await runner.VerifyStorageAsync(cancellationToken);
    }
}
