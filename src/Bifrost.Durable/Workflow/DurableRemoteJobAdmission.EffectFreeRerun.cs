using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

public static partial class DurableRemoteJobRegistration
{
    /// <summary>Enables remote replacement for an exact reviewed external effect.</summary>
    public static IServiceCollection AddBifrostDurableRemoteExternalReruns<TAccess>(this IServiceCollection services)
        where TAccess : class, IExternalWorkRerunAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddBifrostDurableRemoteJobAdmission();
        services.AddBifrostExternalWorkReruns<TAccess>();
        services.TryAddScoped<IRemoteJobExternalRerun, DurableRemoteExternalReruns>();
        return services;
    }

    /// <summary>Enables remote effect-free replacement with the application's explicit rerun grant.</summary>
    /// <remarks>The host refuses to start unless the pinned effect plan and the effect journal are registered.</remarks>
    public static IServiceCollection AddBifrostDurableRemoteEffectFreeReruns<TAccess>(this IServiceCollection services)
        where TAccess : class, IWorkflowWorkRerunAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddBifrostEffectFreeWorkReruns<TAccess>();
        return services.AddBifrostDurableRemoteCancelledWorkReruns<TAccess>();
    }

    /// <summary>Enables remote replacement of cancelled work that never launched, with the application's explicit rerun grant.</summary>
    /// <remarks>
    /// Every other rerun answers ineligible, even when the host also registers an effect plan and the effect journal; only
    /// <see cref="AddBifrostDurableRemoteEffectFreeReruns{TAccess}(IServiceCollection)"/> lets launched work be replaced.
    /// </remarks>
    public static IServiceCollection AddBifrostDurableRemoteCancelledWorkReruns<TAccess>(this IServiceCollection services)
        where TAccess : class, IWorkflowWorkRerunAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddBifrostDurableRemoteJobAdmission();
        services.AddBifrostCancelledWorkReruns<TAccess>();
        services.TryAddScoped<IRemoteJobEffectFreeRerun>(provider =>
        {
            var (effects, journal) = DurableWorkRerunRegistration.LaunchedWorkEvidence(provider);
            return new DurableRemoteEffectFreeReruns(provider.GetRequiredService<DurableRemoteJobAdmission>(),
                provider.GetRequiredService<DurableCoordinator>(), provider.GetRequiredService<IWorkflowWorkRerunAccess>(), effects, journal);
        });
        return services;
    }
}

internal sealed class DurableRemoteEffectFreeReruns(
    DurableRemoteJobAdmission admissions, DurableCoordinator coordinator, IWorkflowWorkRerunAccess access,
    IWorkerEffectPlan? effects, WorkflowEffectJournal? journal) : IRemoteJobEffectFreeRerun
{
    public ValueTask<RemoteJobEffectFreeRerun> IssueEffectFreeRerunAsync(RemoteJobPrincipal principal, EffectFreeRerunTarget target,
        JobEffectFreeRerunRequestV1 request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        return admissions.IssueReviewedRerunAsync(coordinator, access, effects, journal, principal, target.Job, target.WorkId, target.DecisionId,
            request, null, cancellationToken);
    }
}

internal sealed class DurableRemoteExternalReruns(DurableRemoteJobAdmission admissions, DurableCoordinator coordinator,
    IExternalWorkRerunAccess access, IWorkerEffectPlan effects, WorkflowEffectJournal journal) : IRemoteJobExternalRerun
{
    public ValueTask<RemoteJobEffectFreeRerun> IssueExternalRerunAsync(RemoteJobPrincipal principal, EffectReviewTarget target, long caseRevision,
        JobEffectFreeRerunRequestV1 request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        return admissions.IssueReviewedRerunAsync(coordinator, access, effects, journal, principal, target.Job, target.WorkId, target.DecisionId,
            request, new(target.CaseId, caseRevision), cancellationToken);
    }
}

internal sealed partial class DurableRemoteJobAdmission
{
    internal async ValueTask<RemoteJobEffectFreeRerun> IssueReviewedRerunAsync(
        DurableCoordinator coordinator, IWorkflowWorkRerunAccess access, IWorkerEffectPlan? effects, WorkflowEffectJournal? journal,
        RemoteJobPrincipal principal, JobKeyV1 job, Guid parentWorkId, Guid decisionId, JobEffectFreeRerunRequestV1 request,
        ReviewedExternalEffect? reviewed, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        var parent = await this.ResolveWorkAsync(principal, job, parentWorkId, cancellationToken);
        if (parent is null)
        {
            return await this.TryRefuseKernelWorkRerunAsync(principal, job, parentWorkId, decisionId, request, reviewed, access, cancellationToken);
        }

        var command = new WorkflowWorkRerun(parent.Visit.Intent.Address, parentWorkId, decisionId, request.ExpectedRevision, request.Reason)
            { ExternalEffect = reviewed };
        var authorization = new RemoteRerunAccess(this, access);
        var result = await coordinator.IssueReviewedRerunAsync(principal, command, authorization, effects, journal, cancellationToken);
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
            await admissions.AllowsVisitAsync(principal, intent, submit: false, cancellationToken) &&
            await access.AllowsAsync(principal, intent, rerun, cancellationToken);
    }
}
