using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Strategos.Durable.Workflow.Effects;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow;

public static partial class DurableRemoteJobRegistration
{
    /// <summary>Enables remote effect-free replacement with the application's explicit rerun grant.</summary>
    public static IServiceCollection AddStrategosDurableRemoteEffectFreeReruns<TAccess>(this IServiceCollection services)
        where TAccess : class, IWorkflowWorkRerunAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddStrategosDurableRemoteJobAdmission();
        services.AddStrategosEffectFreeWorkReruns<TAccess>();
        services.TryAddScoped<IRemoteJobEffectFreeRerun, DurableRemoteEffectFreeReruns>();
        return services;
    }
}

internal sealed class DurableRemoteEffectFreeReruns(
    DurableRemoteJobAdmission admissions, DurableCoordinator coordinator, IWorkflowWorkRerunAccess access,
    IWorkerEffectPlan effects, WorkflowEffectJournal journal) : IRemoteJobEffectFreeRerun
{
    public ValueTask<RemoteJobEffectFreeRerun> IssueEffectFreeRerunAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid parentWorkId,
        Guid decisionId, JobEffectFreeRerunRequestV1 request, CancellationToken cancellationToken = default) =>
        admissions.IssueEffectFreeRerunAsync(coordinator, access, effects, journal, principal, job, parentWorkId, decisionId, request,
            cancellationToken);
}

internal sealed partial class DurableRemoteJobAdmission
{
    internal async ValueTask<RemoteJobEffectFreeRerun> IssueEffectFreeRerunAsync(
        DurableCoordinator coordinator, IWorkflowWorkRerunAccess access, IWorkerEffectPlan effects, WorkflowEffectJournal journal,
        RemoteJobPrincipal principal, JobKeyV1 job, Guid parentWorkId, Guid decisionId, JobEffectFreeRerunRequestV1 request,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        var parent = await this.ResolveWorkAsync(principal, job, parentWorkId, ct).ConfigureAwait(false);
        if (parent is null)
        {
            return new(RemoteJobEffectFreeRerunStatus.NotFound);
        }

        var command = new WorkflowWorkRerun(parent.Visit.Intent.Address, parentWorkId, decisionId, request.ExpectedRevision, request.Reason);
        var authorization = new RemoteRerunAccess(this, access);
        var result = await coordinator.IssueEffectFreeRerunAsync(principal, command, authorization, effects, journal, ct)
            .ConfigureAwait(false);
        return result.Status switch
        {
            WorkflowWorkRerunStatus.Issued or WorkflowWorkRerunStatus.Existing when result.Receipt is { } receipt =>
                new(RemoteJobEffectFreeRerunStatus.Recorded, new(1, job, receipt.Lineage.ParentWorkId, receipt.Allocation.WorkId,
                    decisionId, receipt.ParentRevision)),
            WorkflowWorkRerunStatus.NotFound => new(RemoteJobEffectFreeRerunStatus.NotFound),
            WorkflowWorkRerunStatus.Conflict => new(RemoteJobEffectFreeRerunStatus.Conflict),
            WorkflowWorkRerunStatus.Ineligible => new(RemoteJobEffectFreeRerunStatus.Ineligible),
            WorkflowWorkRerunStatus.DeadlineElapsed => new(RemoteJobEffectFreeRerunStatus.DeadlineElapsed),
            WorkflowWorkRerunStatus.Full => new(RemoteJobEffectFreeRerunStatus.Full),
            _ => throw new InvalidOperationException("The durable rerun did not return an expected disposition."),
        };
    }

    private sealed class RemoteRerunAccess(DurableRemoteJobAdmission admissions, IWorkflowWorkRerunAccess access) : IWorkflowWorkRerunAccess
    {
        public async ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, WorkflowWorkRerun rerun,
            CancellationToken cancellationToken) =>
            await admissions.AllowsVisitAsync(principal, intent, submit: false, cancellationToken).ConfigureAwait(false) &&
            await access.AllowsAsync(principal, intent, rerun, cancellationToken).ConfigureAwait(false);
    }
}
