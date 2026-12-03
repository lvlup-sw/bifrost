using Strategos.Durable.Workflow;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Npgsql;

namespace Strategos.Durable.Workflow.Recovery;

/// <summary>Opts a dedicated workflow role into the externally issued recovery epoch.</summary>
public static class RuntimeRecoveryRegistration
{
    /// <summary>Registers runtime fencing and verifies the issued epoch before the host starts listeners.</summary>
    /// <remarks>Provision the independent store using operator credentials. The caller owns the control data source.</remarks>
    public static IServiceCollection AddStrategosRecoveryRuntime(this IServiceCollection services, NpgsqlDataSource control,
        RecoveryEpoch issuedEpoch, IRecoveryFenceAuthority authority)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(control);
        ArgumentNullException.ThrowIfNull(issuedEpoch);
        ArgumentNullException.ThrowIfNull(authority);
        if (services.Any(value => value.ServiceType == typeof(RecoveryRuntimeSession)))
        {
            throw new InvalidOperationException("The host already has an issued recovery epoch.");
        }

        services.AddSingleton(provider => new PostgresRecoveryRuntimeGate(control, DurableWorkflowRegistration.DataSource(provider), authority));
        services.AddSingleton(provider => new RecoveryRuntimeSession(provider.GetRequiredService<PostgresRecoveryRuntimeGate>(), issuedEpoch));
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, RecoveryRuntimeStartup>());
        return services;
    }

    private sealed class RecoveryRuntimeStartup(PostgresRecoveryRuntimeGate gate, RecoveryRuntimeSession session) : IHostedLifecycleService
    {
        public Task StartingAsync(CancellationToken cancellationToken) => gate.VerifyHostAsync(session.Epoch, cancellationToken);

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
