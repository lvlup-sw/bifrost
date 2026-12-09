using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Workflow;

/// <summary>Reports the pools, dependencies and schedules a durable dispatcher configured through its routes and schedule delivery.</summary>
internal sealed class DurableHostResources(IServiceProvider services) : IHostResourceSource
{
    public IReadOnlyCollection<LogicalResource>? GetConfiguredResources(HostActivationCheck activation)
    {
        ArgumentNullException.ThrowIfNull(activation);
        if (activation.Registration.Mode != HostExecutionMode.Durable || activation.Role != ServiceRole.Dispatcher)
        {
            return null;
        }

        var configured = new HashSet<LogicalResource>();
        if (services.GetService<DurableDispatchRoutes>() is { } routes)
        {
            configured.UnionWith(routes.ConfiguredResources(activation.GraphDigest));
        }

        if (services.GetService<IReadOnlyDictionary<string, PostgresScheduleBindings>>() is { } schedules &&
            schedules.TryGetValue(activation.GraphDigest, out var scheduled))
        {
            // Schedule delivery carries its own routes, so a host can configure pools and dependencies there alone.
            configured.UnionWith(scheduled.Routes.ConfiguredResources(activation.GraphDigest));
            configured.UnionWith(activation.Requirements.Resources.Where(resource => resource.Kind == LogicalResourceKind.Schedule));
        }

        return configured;
    }
}
