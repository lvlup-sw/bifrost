using Bifrost.Durable.Workflow.Supervisor.Runner;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

namespace Bifrost.WorkerRunner.Docker;

/// <summary>Registers the local Docker isolation backend for the trusted worker runner.</summary>
public static class DockerWorkerIsolationServiceCollectionExtensions
{
    /// <summary>Registers <see cref="DockerWorkerIsolationBackend"/> as the runner's <see cref="IWorkerIsolationBackend"/>.</summary>
    /// <param name="services">The runner's services.</param>
    /// <param name="configure">Sets the Engine endpoint, the state directory and the artifact directory. Each call adds to the options, as <c>Configure</c> does.</param>
    /// <returns>The same services.</returns>
    public static IServiceCollection AddBifrostDockerWorkerIsolation(
        this IServiceCollection services, Action<DockerWorkerIsolationOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);
        services.AddOptions<DockerWorkerIsolationOptions>()
            .Configure(configure)
            .Validate(static options => options.IsValid(),
                "DockerWorkerIsolationOptions needs an endpoint, a state directory, an artifact directory, a container prefix, " +
                "a network mode, non-negative limits and a positive MaxResultBytes.")
            .ValidateOnStart();
        services.TryAddSingleton(provider => new DockerWorkerIsolationBackend(
            provider.GetRequiredService<IOptions<DockerWorkerIsolationOptions>>().Value, provider.GetService<TimeProvider>()));
        services.TryAddSingleton<IWorkerIsolationBackend>(provider => provider.GetRequiredService<DockerWorkerIsolationBackend>());
        return services;
    }
}
