using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

internal sealed class DurableEagerCoordinatorBridge(
    IEnumerable<HostActivationCheck> registrations,
    DurableWorkflowOptions? options = null)
{
    private readonly DurableWorkflowOptions resolvedOptions = ResolveOptions(registrations, options);

    public DurableWorkflowOptions Options => this.resolvedOptions;

    private static DurableWorkflowOptions ResolveOptions(
        IEnumerable<HostActivationCheck> registrations,
        DurableWorkflowOptions? options)
    {
        _ = registrations;
        return options ?? new DurableWorkflowOptions();
    }
}
