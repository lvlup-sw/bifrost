using Bifrost.Contracts;

using Bifrost.Execution;

namespace Bifrost.AspNetCore;

internal sealed partial class LocalWorkManagement
{
    /// <remarks>A queued item's first local revision is admission. Its wire outcome revision is still zero.</remarks>
    public ValueTask<RemoteJobWorkStop> RequestStopAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, Guid decisionId,
        string reason, CancellationToken cancellationToken = default) =>
        this.RequestStopAsync(principal, job, workId, decisionId, 0, reason, cancellationToken);

    public ValueTask<RemoteJobWorkStop> RequestStopAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, Guid decisionId,
        long expectedRevision, string reason, CancellationToken cancellationToken = default)
    {
        var hit = this.Find(principal, job, workId, LocalManagementOperation.Stop, cancellationToken);
        if (hit is not { } found)
        {
            return ValueTask.FromResult(new RemoteJobWorkStop(RemoteJobWorkStopStatus.NotFound));
        }

        if (expectedRevision != 0)
        {
            return ValueTask.FromResult(new RemoteJobWorkStop(RemoteJobWorkStopStatus.Conflict));
        }

        var decision = new LocalWorkDecision(decisionId, 1, principal.ActorId, reason);
        var work = dispatcher.StopQueuedWork(found.Pool, principal.TenantId, workId, decision);
        return ValueTask.FromResult(work?.Decision == decision
            ? new RemoteJobWorkStop(RemoteJobWorkStopStatus.Recorded, StopAudit(job, work, decision))
            : new RemoteJobWorkStop(RemoteJobWorkStopStatus.Conflict));
    }

    public ValueTask<JobActionAuditV1?> FindActionAuditAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        Guid decisionId, CancellationToken cancellationToken = default)
    {
        var hit = this.Find(principal, job, workId, LocalManagementOperation.Audit, cancellationToken);
        if (hit is not { Item: var work })
        {
            return ValueTask.FromResult<JobActionAuditV1?>(null);
        }

        if (work.Decision is { } stop && stop.ActionId == decisionId)
        {
            return ValueTask.FromResult<JobActionAuditV1?>(StopAudit(job, work, stop));
        }

        if (work.Replacement is { Decision: var rerun } replacement && rerun.ActionId == decisionId &&
            this.Find(principal, job, replacement.Child, LocalManagementOperation.Audit, cancellationToken) is { Item.Lineage.Parent: var parent } &&
            parent == workId)
        {
            return ValueTask.FromResult<JobActionAuditV1?>(new(1, Receipt(job, work), decisionId.ToString("N"), rerun.Actor, 1, 2,
                OutcomeKindV1.Cancelled, work.Current.At, rerun.Reason));
        }

        return ValueTask.FromResult<JobActionAuditV1?>(null);
    }

    public ValueTask<RemoteJobEffectFreeRerun> IssueEffectFreeRerunAsync(RemoteJobPrincipal principal, EffectFreeRerunTarget target,
        JobEffectFreeRerunRequestV1 request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        ArgumentNullException.ThrowIfNull(request);
        var (job, parentWorkId, decisionId) = (target.Job, target.WorkId, target.DecisionId);
        var hit = this.Find(principal, job, parentWorkId, LocalManagementOperation.Rerun, cancellationToken);
        if (hit is not { } found)
        {
            return ValueTask.FromResult(new RemoteJobEffectFreeRerun(RemoteJobEffectFreeRerunStatus.NotFound));
        }

        var work = found.Item;
        if (work.Current.State != LocalWorkState.Cancelled || work.History.Any(change => change.State == LocalWorkState.Running))
        {
            return ValueTask.FromResult(new RemoteJobEffectFreeRerun(RemoteJobEffectFreeRerunStatus.Ineligible));
        }

        if (request.ExpectedRevision != 1 || work.Decision?.ActionId == decisionId)
        {
            return ValueTask.FromResult(new RemoteJobEffectFreeRerun(RemoteJobEffectFreeRerunStatus.Conflict));
        }

        var decision = new LocalWorkDecision(decisionId, work.Replacement?.Decision.ExpectedRevision ?? work.Current.Revision, principal.ActorId, request.Reason);
        var result = dispatcher.TryRerunStoppedWork(found.Pool, principal.TenantId, parentWorkId, decision);
        if (result.Replacement is { } child)
        {
            return ValueTask.FromResult(new RemoteJobEffectFreeRerun(RemoteJobEffectFreeRerunStatus.Recorded,
                new(1, job, parentWorkId, child.Child, decisionId, 2)));
        }

        return ValueTask.FromResult(new RemoteJobEffectFreeRerun(result.Status switch
        {
            LocalWorkRerunStatus.NotFound => RemoteJobEffectFreeRerunStatus.NotFound,
            LocalWorkRerunStatus.Conflict => RemoteJobEffectFreeRerunStatus.Conflict,
            LocalWorkRerunStatus.Ineligible => RemoteJobEffectFreeRerunStatus.Ineligible,
            LocalWorkRerunStatus.Full => RemoteJobEffectFreeRerunStatus.Full,
            LocalWorkRerunStatus.DeadlineElapsed => RemoteJobEffectFreeRerunStatus.DeadlineElapsed,
            _ => throw new InvalidOperationException("The local dispatcher returned a replacement without a receipt."),
        }));
    }

    public ValueTask<JobRerunLineageV1?> FindRerunLineageAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId,
        CancellationToken cancellationToken = default)
    {
        if (this.Find(principal, job, workId, LocalManagementOperation.Audit, cancellationToken) is not { Item.Lineage: { } lineage } ||
            this.Find(principal, job, lineage.Parent, LocalManagementOperation.Audit, cancellationToken) is not { Item.Replacement: { } issued } ||
            issued.Child != workId || this.Find(principal, job, lineage.Root, LocalManagementOperation.Audit, cancellationToken) is null)
        {
            return ValueTask.FromResult<JobRerunLineageV1?>(null);
        }

        return ValueTask.FromResult<JobRerunLineageV1?>(new(1, job, workId, lineage.Parent, lineage.Root));
    }

    private static JobActionAuditV1 StopAudit(JobKeyV1 job, LocalWorkSnapshot work, LocalWorkDecision decision) =>
        new(1, Receipt(job, work), decision.ActionId.ToString("N"), decision.Actor, 0, 1, OutcomeKindV1.Cancelled, work.History.First(e => e.State == LocalWorkState.Cancelled).At, decision.Reason);
}
