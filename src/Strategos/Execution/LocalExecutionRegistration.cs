using System.Runtime.CompilerServices;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Execution;

/// <summary>Configures a host with explicit in-process dispatch and worker roles.</summary>
public static class LocalExecutionRegistration
{
    /// <summary>Adds the local roles and validates them during host startup.</summary>
    /// <param name="services">The host service collection.</param>
    /// <param name="compiled">The compiled service graph and role manifests.</param>
    /// <param name="worker">The frozen worker bindings for this service.</param>
    /// <param name="limits">The deployed pool limits.</param>
    /// <param name="capabilities">The registered capabilities of these roles.</param>
    /// <param name="file">The source file of the registration.</param>
    /// <param name="line">The source line of the registration.</param>
    /// <returns>The same service collection.</returns>
    public static IServiceCollection AddStrategosLocalExecution(this IServiceCollection services, CompiledService compiled,
        BoundWorker worker, IReadOnlyDictionary<string, LocalPoolLimits> limits, IReadOnlySet<string>? capabilities = null,
        [CallerFilePath] string file = "", [CallerLineNumber] int line = 0)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(compiled);
        ArgumentNullException.ThrowIfNull(worker);
        ArgumentNullException.ThrowIfNull(limits);
        if (services.Any(service => service.ServiceType == typeof(LocalDispatcher)))
        {
            throw new InvalidOperationException("A Strategos host can register only one local dispatcher.");
        }

        var source = HostConfigurationSource.CSharp(file, line);
        var configuredLimits = limits.ToDictionary(StringComparer.Ordinal);
        var registeredCapabilities = new HashSet<string>(capabilities ?? Enumerable.Empty<string>(), StringComparer.Ordinal);
        var workerRequirements = RoleArtifacts.Requirements(compiled.Worker);
        var workerRegistration = RoleArtifacts.Requirements(worker.Manifest);
        services.AddStrategosHostPreflight(new(workerRequirements,
            new(HostExecutionMode.Local, workerRegistration.Bindings, workerRegistration.SchemaIds, [.. registeredCapabilities], []),
            ServiceRole.Worker, compiled.Digest, source, RequiredMode: HostExecutionMode.Local));

        var dispatcherRequirements = RoleArtifacts.Requirements(compiled.Dispatcher);
        services.AddStrategosHostPreflight(new(dispatcherRequirements,
            new(HostExecutionMode.Local, [], [.. compiled.Dispatcher.Jobs.Select(job => job.InputSchema).Distinct(StringComparer.Ordinal)],
                [.. registeredCapabilities], [.. configuredLimits.Keys.Select(pool => new LogicalResource(LogicalResourceKind.Pool, pool))]),
            ServiceRole.Dispatcher, compiled.Digest, source, RequiredMode: HostExecutionMode.Local));

        services.AddSingleton(worker);
        services.AddSingleton(provider => new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest,
            configuredLimits, provider.GetService<TimeProvider>(), registeredCapabilities));
        services.AddHostedService<LocalStartup>();
        return services;
    }

    private sealed class LocalStartup(IServiceProvider services) : IHostedLifecycleService
    {
        private LocalDispatcher? dispatcher;
        private Task? drained;

        public Task StartingAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            this.dispatcher = services.GetRequiredService<LocalDispatcher>();
            return Task.CompletedTask;
        }

        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StoppingAsync(CancellationToken cancellationToken)
        {
            this.drained = this.dispatcher?.DisposeAsync().AsTask();
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken) =>
            this.drained?.WaitAsync(cancellationToken) ?? Task.CompletedTask;

        public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
