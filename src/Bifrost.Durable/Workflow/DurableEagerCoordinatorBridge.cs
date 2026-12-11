using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

internal sealed partial class DurableEagerCoordinatorBridge(
    IEnumerable<HostActivationCheck> registrations,
    IServiceScopeFactory scopeFactory,
    ILogger<DurableEagerCoordinatorBridge> logger,
    DurableWorkflowOptions? options = null)
{
    private readonly HostActivationCheck[] dispatchers = registrations.Where(static role => role.Role == ServiceRole.Dispatcher).ToArray();
    private readonly HostActivationCheck[] coordinators = registrations.Where(static role => role.Role == ServiceRole.Coordinator).ToArray();
    private readonly DurableWorkflowOptions resolvedOptions = options ?? new DurableWorkflowOptions();

    public DurableWorkflowOptions Options => this.resolvedOptions;

    public bool CanEagerAdmit(WorkflowVisitDocument visit) =>
        this.resolvedOptions.EnableEagerAdmission
        && this.dispatchers.Length > 0
        && visit.Origin?.Schedule is null
        && visit.Route.Limits.RelaxedPriority is null
        && DurableDispatcher.CanDispatch(this.dispatchers, visit);

    public bool CanEagerResume(WorkflowRunIdentity run) =>
        this.resolvedOptions.EnableEagerOutcomeResume && this.MatchesCoordinator(run);

    public bool CanFuseContinuation(WorkflowRunIdentity run) =>
        this.resolvedOptions.EnableEagerOutcomeResume
        && this.resolvedOptions.FuseContinuationInOutcomeTransaction
        && this.MatchesCoordinator(run);

    private bool MatchesCoordinator(WorkflowRunIdentity run)
    {
        if (this.coordinators.Length == 0)
        {
            return false;
        }

        for (int i = 0; i < this.coordinators.Length; i++)
        {
            var role = this.coordinators[i];
            if (role.GraphDigest == run.GraphDigest &&
                (role.ActivationId is null || role.ActivationId == run.ActivationId))
            {
                return true;
            }
        }

        return false;
    }

    public async Task ResumeOutcomesAsync(IReadOnlyList<OutcomeNotification> notices)
    {
        if (notices.Count == 0 || !this.resolvedOptions.EnableEagerOutcomeResume)
        {
            return;
        }

        if (notices.Count == 1)
        {
            await this.ResumeSingleOutcomeAsync(notices[0]);
            return;
        }

        await Parallel.ForEachAsync(
            notices,
            new ParallelOptions { MaxDegreeOfParallelism = Math.Min(8, notices.Count) },
            async (notice, _) => await this.ResumeSingleOutcomeAsync(notice));
    }

    private async Task ResumeSingleOutcomeAsync(OutcomeNotification notice)
    {
        try
        {
            await using var scope = scopeFactory.CreateAsyncScope();
            var coordinator = scope.ServiceProvider.GetService<DurableCoordinator>();
            if (coordinator is null)
            {
                return;
            }

            try
            {
                await coordinator.ResumeAsync(notice, incoming: null, CancellationToken.None);
            }
            catch (Exception exception)
            {
                LogEagerResumeFailure(logger, notice.Address.InvocationId, notice.Revision, exception);
            }
        }
        catch (Exception exception)
        {
            LogEagerResumeSetupFailure(logger, exception);
        }
    }

    [LoggerMessage(
        EventId = 1207,
        Level = LogLevel.Debug,
        Message = "Post-commit eager resume deferred to durable queue because coordinator scope initialization failed.")]
    private static partial void LogEagerResumeSetupFailure(
        ILogger logger,
        Exception exception);

    [LoggerMessage(
        EventId = 1206,
        Level = LogLevel.Debug,
        Message = "Post-commit eager resume deferred to durable queue for invocation {InvocationId} revision {Revision}")]
    private static partial void LogEagerResumeFailure(
        ILogger logger,
        Guid invocationId,
        long revision,
        Exception exception);
}
