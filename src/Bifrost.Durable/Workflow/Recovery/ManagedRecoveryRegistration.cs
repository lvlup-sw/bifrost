using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Bifrost.Execution;
namespace Bifrost.Durable.Workflow.Recovery;

/// <summary>Opts a host into the managed PostgreSQL recovery profile.</summary>
public static class ManagedRecoveryRegistration
{
    /// <summary>Registers the managed epoch gate and joins the installation epoch before the host starts listeners.</summary>
    /// <remarks>
    /// The epoch row lives in the workload database. Migrate the allocator store before the host starts. A host takes either
    /// this profile or <see cref="RuntimeRecoveryRegistration.AddBifrostRecoveryRuntime"/>, never both. A high-water store or an effect observer left unset in the options
    /// is resolved from the container when one is registered there. A second call does nothing.
    /// </remarks>
    public static IServiceCollection AddBifrostManagedRecovery(this IServiceCollection services, Action<ManagedRecoveryOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);
        var options = new ManagedRecoveryOptions();
        configure(options);
        if (string.IsNullOrWhiteSpace(options.Installation))
        {
            throw new ArgumentException("Set ManagedRecoveryOptions.Installation to the identity that every host of this workload shares.", nameof(configure));
        }

        if (services.Any(value => value.ServiceType == typeof(ManagedRecoveryRuntimeGate)))
        {
            return services;
        }

        if (services.Any(value => value.ServiceType == typeof(RecoveryRuntimeSession)))
        {
            throw new InvalidOperationException(
                "The host already has a recovery profile. Register either the managed or the protected recovery profile, not both.");
        }

        services.AddSingleton(ServiceFactory.Bind(options, static (provider, options) =>
        {
            var resolved = options.Copy();
            resolved.HighWater ??= provider.GetService<IManagedRecoveryHighWater>();
            resolved.Observer ??= provider.GetService<IEffectDestinationObserver>();
            return new ManagedRecoveryRuntimeGate(DurableWorkflowRegistration.DataSource(provider), resolved,
                provider.GetService<ILogger<ManagedRecoveryRuntimeGate>>());
        }));
        services.AddSingleton(ServiceFactory.Bind(options, static (provider, options) => new RecoveryRuntimeSession(provider.GetRequiredService<ManagedRecoveryRuntimeGate>(),
            new RecoveryEpoch(options.Installation, 1))));
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, ManagedRecoveryStartup>());
        return services;
    }

    private sealed class ManagedRecoveryStartup(ManagedRecoveryRuntimeGate gate) : IHostedLifecycleService
    {
        public Task StartingAsync(CancellationToken cancellationToken) => gate.StartAsync(cancellationToken);

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
