using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Workflow;

/// <summary>Reports the pools and dependencies a durable dispatcher configured through its routes and schedule delivery.</summary>
/// <remarks>
/// Schedules are reported as configured on every durable dispatcher. Schedule delivery is a separate, per-host opt-in, and any
/// dispatcher of the service can deliver a claimed occurrence, so one host cannot observe whether another host delivers.
/// </remarks>
internal sealed class DurableHostResources(IServiceProvider services) : IHostResourceSource
{
    public IReadOnlyCollection<LogicalResource>? GetConfiguredResources(HostActivationCheck activation)
    {
        ArgumentNullException.ThrowIfNull(activation);
        if (activation.Registration.Mode != HostExecutionMode.Durable || activation.Role != ServiceRole.Dispatcher)
        {
            return null;
        }

        var configured = new HashSet<LogicalResource>(
            activation.Requirements.Resources.Where(resource => resource.Kind == LogicalResourceKind.Schedule));
        if (services.GetService<DurableDispatchRoutes>() is { } routes)
        {
            configured.UnionWith(routes.ConfiguredResources(activation.GraphDigest));
        }

        if (services.GetService<IReadOnlyDictionary<string, PostgresScheduleBindings>>() is { } schedules &&
            schedules.TryGetValue(activation.GraphDigest, out var scheduled))
        {
            configured.UnionWith(scheduled.Routes.ConfiguredResources(activation.GraphDigest));
        }

        return configured;
    }
}
