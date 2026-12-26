using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

internal sealed class DurableEagerCoordinatorBridge(
    IEnumerable<HostActivationCheck> registrations,
    DurableWorkflowOptions? options = null)
{
    private readonly HostActivationCheck[] dispatchers = registrations.Where(static role => role.Role == ServiceRole.Dispatcher).ToArray();
    private readonly DurableWorkflowOptions resolvedOptions = options ?? new DurableWorkflowOptions();

    public DurableWorkflowOptions Options => this.resolvedOptions;

    public bool CanEagerAdmit(WorkflowVisitDocument visit) =>
        this.resolvedOptions.EnableEagerAdmission
        && this.dispatchers.Length > 0
        && visit.Origin?.Schedule is null
        && visit.Route.Limits.RelaxedPriority is null
        && DurableDispatcher.CanDispatch(this.dispatchers, visit);
}
