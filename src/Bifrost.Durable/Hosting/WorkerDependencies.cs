using Bifrost.Collections;
using Bifrost.Concurrency;
using Bifrost.Execution;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Bifrost.Durable.Hosting;

/// <summary>Startup prerequisites for every worker on one host.</summary>
public static class WorkerDependencyRegistration
{
    /// <summary>Blocks claims and launches until the application reports the expected data source identity.</summary>
    /// <remarks>Register worker drain first. Return null while unavailable. Identity mismatches fail closed.</remarks>
    public static IServiceCollection AddBifrostWorkerDependency(this IServiceCollection services, string identity,
        Func<IServiceProvider, CancellationToken, Task<string?>> initialize)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(identity);
        ArgumentNullException.ThrowIfNull(initialize);
        if (identity.Length > 128 || identity.Any(c => !char.IsAsciiLetterOrDigit(c) && c is not ('-' or '.' or '_')))
            throw new ArgumentException("Use a stable dependency name.", nameof(identity));
        if (!services.Any(s => s.ServiceType == typeof(DurableWorkerDrain)))
            throw new InvalidOperationException("Register worker drain before declaring dependencies.");
        if (services.Any(identity, static (identity, s) => s.ImplementationInstance is WorkerDependency item && item.Identity == identity))
            throw new ArgumentException("Duplicate dependency.", nameof(identity));
        var dependency = new WorkerDependency(identity);
        services.AddSingleton(dependency);
        return services.AddSingleton<IHostedService>(ServiceFactory.Bind((dependency, initialize), static (provider, setup) =>
            new InitializeWorkerDependency(setup.dependency, provider, setup.initialize, provider.GetRequiredService<DurableWorkerDrain>())));
    }
}

internal sealed class WorkerDependency(string identity)
{
    internal string Identity => identity;
    internal volatile bool Ready;
}

internal sealed class InitializeWorkerDependency(WorkerDependency dependency, IServiceProvider provider,
    Func<IServiceProvider, CancellationToken, Task<string?>> initialize, DurableWorkerDrain drain) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var stop = DeadlineScope.Link(stoppingToken, drain.Stopping);
        while (!stop.Token.IsCancellationRequested)
        {
            var observed = await initialize(provider, stop.Token);
            if (observed is null)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(250), stop.Token);
                continue;
            }

            if (!string.Equals(observed, dependency.Identity, StringComparison.Ordinal))
            {
                drain.BeginDrain();
                throw new InvalidOperationException("Worker dependency identity mismatch.");
            }

            dependency.Ready = true;
            return;
        }
    }
}
