using System.Reflection;

using Bifrost.Collections;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace Bifrost.Durable.Workflow.Supervisor;

/// <summary>Registers trusted worker supervision on a durable dispatcher host.</summary>
public static class SupervisorRegistration
{
    /// <summary>Enables supervision for an existing durable dispatcher and validates its adapters before listeners start.</summary>
    public static IServiceCollection AddBifrostWorkflowSupervisor(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        var roles = services
            .Where(service => service.ServiceType == typeof(HostActivationCheck))
            .Select(service => service.ImplementationInstance)
            .OfType<HostActivationCheck>()
            .ToArray();
        bool inProcess = services.Any(service => service.ServiceType == typeof(InProcessWorkerHosting));
        if (!roles.Any(role => role is { Role: ServiceRole.Dispatcher, RequiredMode: HostExecutionMode.Durable }) ||
            (!inProcess && roles.Any(role => role.Role == ServiceRole.Worker)))
        {
            throw new InvalidOperationException(
                "Isolated supervision requires a trusted durable dispatcher host without a worker role, unless the host opts in with AddBifrostInProcessWorker.");
        }

        services.TryAddScoped<DurableOutcomeWriter>();
        services.TryAddScoped<AttemptSupervisor>();
        services.TryAddSingleton<ManualSupervisionMarker>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, SupervisorStartup>());
        return services;
    }

    /// <summary>Routes isolated launches of one job name to its own launcher instead of the host's default launcher.</summary>
    public static IServiceCollection AddBifrostIsolatedWorkerLauncher(
        this IServiceCollection services, string job, Func<IServiceProvider, IIsolatedWorkerLauncher> factory)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(job);
        ArgumentNullException.ThrowIfNull(factory);
        if (services.Any(job, static (job, service) => service.ImplementationInstance is IsolatedWorkerLauncherRoute route && route.Job == job))
        {
            throw new InvalidOperationException($"Register one isolated worker launcher for job {job}.");
        }

        services.AddSingleton(new IsolatedWorkerLauncherRoute(job, factory));
        services.TryAddSingleton(static provider =>
        {
            var launchers = new Dictionary<string, IIsolatedWorkerLauncher>(StringComparer.Ordinal);
            foreach (var route in provider.GetServices<IsolatedWorkerLauncherRoute>())
            {
                launchers.Add(route.Job, route.Factory(provider));
            }

            return new IsolatedWorkerLaunchers(launchers);
        });
        return services;
    }

    /// <summary>Routes isolated launches of one job name to a launcher created from the service provider.</summary>
    public static IServiceCollection AddBifrostIsolatedWorkerLauncher<TLauncher>(this IServiceCollection services, string job)
        where TLauncher : class, IIsolatedWorkerLauncher =>
        services.AddBifrostIsolatedWorkerLauncher(job, provider => ActivatorUtilities.CreateInstance<TLauncher>(provider));

    /// <summary>Enables bounded automatic polling of eligible work in the registered dispatcher pools.</summary>
    public static IServiceCollection AddBifrostWorkflowSupervisor(this IServiceCollection services, SupervisorPollingPolicy polling)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(polling);
        services.AddBifrostWorkflowSupervisor();
        if (services.Any(service => service.ServiceType == typeof(SupervisorPollingPolicy)))
        {
            throw new InvalidOperationException("Register supervisor polling once per dispatcher host.");
        }

        services.RemoveAll<ManualSupervisionMarker>();
        services.AddSingleton(polling.Validated());
        services.TryAddScoped<SupervisorRefillSlot>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, SupervisorPollingService>());
        if (services.Any(service => service.ServiceType == typeof(IStepExecutor) || service.ServiceType == typeof(InProcessWorkerHosting)))
        {
            services.TryAddSingleton<DirectStepExecutionActive>();
            services.TryAddSingleton<PoolGrantRegistry>();
            services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, DirectStepExecutionService>());
        }

        return services;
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
        if (services.Any(pool, static (pool, registration) => registration.ServiceType == typeof(IWorkerTarget) && Equals(registration.ServiceKey, pool)))
        {
            throw new InvalidOperationException("Register one scaling controller per physical pool.");
        }

        services.AddKeyedSingleton<IWorkerTarget>(pool, ServiceFactory.BindKeyed((pool, tenantConcurrency, policy),
            static (provider, _, settings) => new DurableWorkerScaling(settings.pool, provider.GetRequiredService<IWorkerDemandSource>(),
                settings.tenantConcurrency, settings.policy, provider.GetRequiredService<TimeProvider>())));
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
                ValidateRoute(services, route, limits);
            }

            await services.GetRequiredService<AttemptSupervisor>()
                .VerifyRecoveryConfigurationAsync(services.GetService<RecoveryRuntimeSession>(), cancellationToken);
            var documentStore = services.GetRequiredService<VisitAndResultStore>();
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

        private static void ValidateRoute(IServiceProvider services, DurableJobRoute route, SupervisorLimits limits)
        {
            if (route.Batch is not null)
            {
                var batchLauncher = services.GetService<IsolatedWorkerLaunchers>()?.Find(route.Job.Name) ??
                    services.GetRequiredService<IIsolatedWorkerLauncher>();
                if (batchLauncher is not InProcessWorkerLauncher)
                {
                    throw new InvalidOperationException("Batch routes require a supervised in-process batch handler.");
                }
            }

            if (route.OperationBindings.Count != 0)
            {
                var launcher = services.GetService<IsolatedWorkerLaunchers>()?.Find(route.Job.Name) ??
                    services.GetRequiredService<IIsolatedWorkerLauncher>();
                if (launcher is not InProcessWorkerLauncher || services.GetService<IWorkerEffectPlan>() is not IWorkerHandlerReentryPlan ||
                    !services.GetRequiredService<DurableWorkerHandlers>().SupportsOperations(route) ||
                    route.OperationBindings.Values.Any(limits, static (limits, binding) => binding.Resources.ContainsKey(limits.Budget)))
                {
                    throw new InvalidOperationException("Metered routes require a replay-safe in-process worker and distinct supervisor budget.");
                }
            }

            if (route.LaunchSpend is { } routeLaunchSpend && routeLaunchSpend > limits.SpendLimit)
            {
                throw new InvalidOperationException(
                    $"Route '{route.Job}' declares LaunchSpend ({routeLaunchSpend}) exceeding SupervisorLimits.SpendLimit ({limits.SpendLimit}).");
            }
        }
    }
}

internal sealed record IsolatedWorkerLauncherRoute(string Job, Func<IServiceProvider, IIsolatedWorkerLauncher> Factory);
