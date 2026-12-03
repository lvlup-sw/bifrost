using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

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

    private sealed class SupervisorStartup(IServiceScopeFactory scopes) : IHostedLifecycleService
    {
        public async Task StartingAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await using var scope = scopes.CreateAsyncScope();
            _ = scope.ServiceProvider.GetRequiredService<AttemptSupervisor>();
        }

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
