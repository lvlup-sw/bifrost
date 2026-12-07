using Bifrost.Durable;
using Marten;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

using Strategos.Durable.Workflow.Recovery;
using Strategos.Services;
using Strategos.Services.Compilation;

using Wolverine;

namespace Strategos.Durable.Workflow.Supervisor;

/// <summary>Registers trusted worker supervision on a durable dispatcher host.</summary>
public static class SupervisorRegistration
{
    /// <summary>Enables supervision for an existing durable dispatcher and validates its adapters before listeners start.</summary>
    public static WolverineOptions UseStrategosWorkflowSupervisor(this WolverineOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        var roles = options.Services
            .Where(service => service.ServiceType == typeof(HostActivationCheck))
            .Select(service => service.ImplementationInstance)
            .OfType<HostActivationCheck>()
            .ToArray();
        if (!roles.Any(role => role is { Role: ServiceRole.Dispatcher, RequiredMode: HostExecutionMode.Durable }) ||
            roles.Any(role => role.Role == ServiceRole.Worker))
        {
            throw new InvalidOperationException("Isolated supervision requires a trusted durable dispatcher host without a worker role.");
        }

        options.Services.TryAddScoped<DurableOutcomeWriter>();
        options.Services.TryAddScoped<AttemptSupervisor>();
        options.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, SupervisorStartup>());
        return options;
    }

    /// <summary>Enables bounded automatic polling of eligible work in the registered dispatcher pools.</summary>
    public static WolverineOptions UseStrategosWorkflowSupervisor(this WolverineOptions options, SupervisorPollingPolicy polling)
    {
        ArgumentNullException.ThrowIfNull(polling);
        options.UseStrategosWorkflowSupervisor();
        if (options.Services.Any(service => service.ServiceType == typeof(SupervisorPollingPolicy)))
        {
            throw new InvalidOperationException("Register supervisor polling once per dispatcher host.");
        }

        options.Services.AddSingleton(polling);
        options.Services.TryAddScoped<SupervisorRefillSlot>();
        options.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, SupervisorPollingService>());
        return options;
    }

    /// <summary>Scales the number of supervised claims for a physical pool from its durable runnable demand.</summary>
    public static IServiceCollection AddDurableWorkerScaling(this IServiceCollection services, string pool,
        int tenantConcurrency, WorkerScalingOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(pool);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(tenantConcurrency);
        ArgumentNullException.ThrowIfNull(options);
        if (services.Any(registration => registration.ServiceType == typeof(IWorkerTarget) && Equals(registration.ServiceKey, pool)))
        {
            throw new InvalidOperationException("Register one scaling controller per physical pool.");
        }

        services.AddKeyedSingleton<IWorkerTarget>(pool, (provider, _) => new DurableWorkerScaling(pool,
            provider.GetRequiredService<IWorkerDemandSource>(), tenantConcurrency, options, provider.GetRequiredService<TimeProvider>()));
        return services;
    }

    private sealed class SupervisorStartup(IServiceScopeFactory scopes) : IHostedLifecycleService
    {
        public async Task StartingAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await using var scope = scopes.CreateAsyncScope();
            var services = scope.ServiceProvider;
            var routes = services.GetRequiredService<DurableDispatchRoutes>();
            routes.RequireSupervisorBudget(services.GetRequiredService<SupervisorLimits>().Budget);
            await services.GetRequiredService<AttemptSupervisor>()
                .VerifyRecoveryConfigurationAsync(services.GetService<RecoveryRuntimeSession>(), cancellationToken).ConfigureAwait(false);
            await using var read = services.GetRequiredService<IDocumentStore>().QuerySession();
            foreach (var (key, quota) in routes.NamedDependencies)
            {
                var bucket = await read.LoadAsync<WorkflowDependencyBucket>(key, cancellationToken).ConfigureAwait(false);
                bucket?.RequireQuota(quota);
            }

            _ = await read.Query<WorkflowDependencyTransition>().AnyAsync(cancellationToken).ConfigureAwait(false);

            if (services.GetService<SupervisorPollingPolicy>() is { } polling &&
                polling.Interval >= services.GetRequiredService<SupervisorLimits>().HeartbeatLease / 2)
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
