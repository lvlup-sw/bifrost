using System.Reflection;

using Bifrost.Durable;
using Marten;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Wolverine;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>Registers trusted worker supervision on a durable dispatcher host.</summary>
public static class SupervisorRegistration
{
    /// <summary>Enables supervision for an existing durable dispatcher and validates its adapters before listeners start.</summary>
    /// <remarks>
    /// By default a supervisor host never also runs the worker role, because the supervisor holds launch authority that
    /// untrusted step code must not reach. The smallest isolated deployment is therefore two replica sets built from one image:
    /// a dispatcher with supervision, and a worker. A host whose handlers are all trusted can opt in to running them in its own
    /// process by calling <see cref="InProcessWorkerRegistration.AddBifrostInProcessWorker"/> first.
    /// </remarks>
    public static WolverineOptions UseBifrostWorkflowSupervisor(this WolverineOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        var roles = options.Services
            .Where(service => service.ServiceType == typeof(HostActivationCheck))
            .Select(service => service.ImplementationInstance)
            .OfType<HostActivationCheck>()
            .ToArray();
        bool inProcess = options.Services.Any(service => service.ServiceType == typeof(InProcessWorkerHosting));
        if (!roles.Any(role => role is { Role: ServiceRole.Dispatcher, RequiredMode: HostExecutionMode.Durable }) ||
            (!inProcess && roles.Any(role => role.Role == ServiceRole.Worker)))
        {
            throw new InvalidOperationException(
                "Isolated supervision requires a trusted durable dispatcher host without a worker role, unless the host opts in with AddBifrostInProcessWorker.");
        }

        options.Services.TryAddScoped<DurableOutcomeWriter>();
        options.Services.TryAddScoped<AttemptSupervisor>();
        options.Services.TryAddSingleton<ManualSupervisionMarker>();
        options.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, SupervisorStartup>());
        return options;
    }

    /// <summary>Routes isolated launches of one job name to its own launcher instead of the host's default launcher.</summary>
    /// <remarks>
    /// Every routed launcher must enforce launch authority, and the recovery epoch when a recovery session is configured. A routed
    /// launcher that also implements <see cref="IWorkerArtifactVerifier"/> verifies its own results. Otherwise the host's verifier does.
    /// </remarks>
    public static IServiceCollection AddBifrostIsolatedWorkerLauncher(
        this IServiceCollection services, string job, Func<IServiceProvider, IIsolatedWorkerLauncher> factory)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(job);
        ArgumentNullException.ThrowIfNull(factory);
        if (services.Any(service => service.ImplementationInstance is IsolatedWorkerLauncherRoute route && route.Job == job))
        {
            throw new InvalidOperationException($"Register one isolated worker launcher for job {job}.");
        }

        services.AddSingleton(new IsolatedWorkerLauncherRoute(job, factory));
        services.TryAddSingleton(provider => new IsolatedWorkerLaunchers(provider.GetServices<IsolatedWorkerLauncherRoute>()
            .ToDictionary(route => route.Job, route => route.Factory(provider), StringComparer.Ordinal)));
        return services;
    }

    /// <summary>Routes isolated launches of one job name to a launcher created from the service provider.</summary>
    public static IServiceCollection AddBifrostIsolatedWorkerLauncher<TLauncher>(this IServiceCollection services, string job)
        where TLauncher : class, IIsolatedWorkerLauncher =>
        services.AddBifrostIsolatedWorkerLauncher(job, provider => ActivatorUtilities.CreateInstance<TLauncher>(provider));

    /// <summary>Enables bounded automatic polling of eligible work in the registered dispatcher pools.</summary>
    public static WolverineOptions UseBifrostWorkflowSupervisor(this WolverineOptions options, SupervisorPollingPolicy polling)
    {
        ArgumentNullException.ThrowIfNull(polling);
        options.UseBifrostWorkflowSupervisor();
        if (options.Services.Any(service => service.ServiceType == typeof(SupervisorPollingPolicy)))
        {
            throw new InvalidOperationException("Register supervisor polling once per dispatcher host.");
        }

        options.Services.RemoveAll<ManualSupervisionMarker>();
        options.Services.AddSingleton(polling.Validated());
        options.Services.TryAddScoped<SupervisorRefillSlot>();
        options.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, SupervisorPollingService>());
        if (options.Services.Any(service => service.ServiceType == typeof(IStepExecutor) || service.ServiceType == typeof(InProcessWorkerHosting)))
        {
            options.Services.TryAddSingleton<DirectStepExecutionActive>();
            options.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, DirectStepExecutionService>());
        }

        return options;
    }

    /// <summary>Scales the number of supervised claims for a physical pool from its durable runnable demand.</summary>
    public static IServiceCollection AddDurableWorkerScaling(this IServiceCollection services, string pool,
        int tenantConcurrency, WorkerScalingPolicy policy)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(tenantConcurrency);
        ArgumentNullException.ThrowIfNull(policy);
        policy.Validated();
        if (services.Any(registration => registration.ServiceType == typeof(IWorkerTarget) && Equals(registration.ServiceKey, pool)))
        {
            throw new InvalidOperationException("Register one scaling controller per physical pool.");
        }

        services.AddKeyedSingleton<IWorkerTarget>(pool, (provider, _) => new DurableWorkerScaling(pool,
            provider.GetRequiredService<IWorkerDemandSource>(), tenantConcurrency, policy, provider.GetRequiredService<TimeProvider>()));
        return services;
    }

    private sealed class SupervisorStartup(IServiceScopeFactory scopes) : IHostedLifecycleService
    {
        private static readonly FieldInfo RoutesField =
            typeof(DurableDispatchRoutes).GetField("routes", BindingFlags.Instance | BindingFlags.NonPublic)
            ?? throw new InvalidOperationException("DurableDispatchRoutes.routes field was not found.");

        public async Task StartingAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await using var scope = scopes.CreateAsyncScope();
            var services = scope.ServiceProvider;
            var routes = services.GetRequiredService<DurableDispatchRoutes>();
            var limits = services.GetRequiredService<SupervisorLimits>();
            routes.RequireSupervisorBudget(limits.Budget);
            var registeredRoutes = RoutesField.GetValue(routes) as IReadOnlyDictionary<(string Graph, VersionedKey Job), DurableJobRoute>
                ?? throw new InvalidOperationException("DurableDispatchRoutes route table could not be read.");
            foreach (var route in registeredRoutes.Values)
            {
                if (route.Batch is not null)
                {
                    var batchLauncher = services.GetService<IsolatedWorkerLaunchers>()?.Find(route.Job.Name) ??
                        services.GetRequiredService<IIsolatedWorkerLauncher>();
                    if (batchLauncher is not InProcessWorkerLauncher)
                        throw new InvalidOperationException("Batch routes require a supervised in-process batch handler.");
                }

                if (route.OperationBindings.Count != 0)
                {
                    var launcher = services.GetService<IsolatedWorkerLaunchers>()?.Find(route.Job.Name) ??
                        services.GetRequiredService<IIsolatedWorkerLauncher>();
                    if (launcher is not InProcessWorkerLauncher || services.GetService<IWorkerEffectPlan>() is not IWorkerHandlerReentryPlan ||
                        !services.GetRequiredService<DurableWorkerHandlers>().SupportsOperations(route) ||
                        route.OperationBindings.Values.Any(binding => binding.Resources.ContainsKey(limits.Budget)))
                        throw new InvalidOperationException("Metered routes require a replay-safe in-process worker and distinct supervisor budget.");
                }

                if (route.LaunchSpend is { } routeLaunchSpend && routeLaunchSpend > limits.SpendLimit)
                {
                    throw new InvalidOperationException(
                        $"Route '{route.Job}' declares LaunchSpend ({routeLaunchSpend}) exceeding SupervisorLimits.SpendLimit ({limits.SpendLimit}).");
                }
            }

            await services.GetRequiredService<AttemptSupervisor>()
                .VerifyRecoveryConfigurationAsync(services.GetService<RecoveryRuntimeSession>(), cancellationToken);
            var documentStore = services.GetRequiredService<IDocumentStore>();
            foreach (var (key, quota) in routes.NamedDependencies)
            {
                var bucket = await SqlSupervisorAndBatchStore.LoadDependencyBucketAsync(documentStore, key, cancellationToken);
                bucket?.RequireQuota(quota);
            }

            _ = await SqlSupervisorAndBatchStore.CountDependencyTransitionsAsync(documentStore, cancellationToken);

            if (services.GetService<SupervisorPollingPolicy>() is { } polling &&
                polling.Interval >= limits.HeartbeatLease / 2)
            {
                throw new InvalidOperationException("The supervisor polling interval must be less than half its heartbeat lease.");
            }
        }

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}

internal sealed record IsolatedWorkerLauncherRoute(string Job, Func<IServiceProvider, IIsolatedWorkerLauncher> Factory);
