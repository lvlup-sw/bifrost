using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow;

internal sealed class DurableProducerPreflight(IServiceScopeFactory scopes) : IHostedLifecycleService
{
    internal sealed class WorkflowIngress;

    public async Task StartingAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await using var scope = scopes.CreateAsyncScope();
        var services = scope.ServiceProvider;
        var registered = services.GetRequiredService<IServiceProviderIsService>();
        if (services.GetService<DurableProducerCatalog>() is { } catalog)
        {
            if (!registered.IsService(typeof(IJobStartPolicy)))
            {
                throw new InvalidOperationException("Standalone durable ingress requires an application job start policy.");
            }

            catalog.Validate(services.GetRequiredService<WorkflowActivationCatalog>().Current,
                services.GetRequiredService<DurableDispatchRoutes>(), services.GetServices<RemoteJobInput>());
        }

        if (registered.IsService(typeof(WorkflowIngress)) &&
            (!registered.IsService(typeof(IDurableWorkflowStartPolicy)) || !registered.IsService(typeof(RemoteJobPrincipal))))
        {
            throw new InvalidOperationException("Durable workflow ingress requires an application start policy and a trusted principal.");
        }
    }

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StoppedAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
