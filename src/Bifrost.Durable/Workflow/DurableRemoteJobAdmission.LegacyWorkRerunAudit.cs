using Bifrost.Contracts;

using Marten.Services;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;

namespace Bifrost.Durable.Workflow;

public static partial class DurableRemoteJobRegistration
{
    /// <summary>Enables retained effect-free replacement audits under the application's separate audit and lineage grants.</summary>
    public static IServiceCollection AddBifrostDurableLegacyWorkRerunAudit<TAccess>(this IServiceCollection services)
        where TAccess : class, IRemoteWorkflowActionAuditAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddBifrostDurableRemoteJobAdmission();
        services.TryAddScoped<IRemoteWorkflowActionAuditAccess, TAccess>();
        services.TryAddScoped<IRemoteLegacyWorkRerunAudit, DurableLegacyWorkRerunAudit>();
        return services;
    }
}

internal sealed class DurableLegacyWorkRerunAudit(
    DurableRemoteJobAdmission admissions, IRemoteWorkflowActionAuditAccess authority, IRemoteWorkflowRerunLineageAccess? lineageAccess = null)
    : IRemoteLegacyWorkRerunAudit
{
    public ValueTask<LegacyWorkRerunAudit?> FindLegacyWorkRerunAuditAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool,
        Guid workId, Guid actionId, CancellationToken cancellationToken = default) =>
        admissions.FindLegacyWorkRerunAuditAsync(principal, job, physicalPool, workId, actionId, authority, lineageAccess, cancellationToken);
}

internal sealed partial class DurableRemoteJobAdmission
{
    internal async ValueTask<LegacyWorkRerunAudit?> FindLegacyWorkRerunAuditAsync(RemoteJobPrincipal principal, JobKeyV1 job,
        string physicalPool, Guid workId, Guid actionId, IRemoteWorkflowActionAuditAccess authority,
        IRemoteWorkflowRerunLineageAccess? lineageAccess, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(job);
        if (lineageAccess is null || workId == Guid.Empty || actionId == Guid.Empty || job.Service != activations.Current.Manifest.Service)
        {
            return null;
        }

        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        await using var transaction = await BeginLegacyWorkReadAsync(connection, cancellationToken);
        await using var session = documents.LightweightSession(SessionOptions.ForTransaction(transaction, shouldAutoCommit: false));
        var parent = await this.ReadLineageVisitAsync(transaction, session, principal, job, workId, cancellationToken);
        if (parent is null || parent.Document.Route.Pool != physicalPool || parent.Document.IssuedRerun is not { } issued ||
            issued.Request.DecisionId != actionId || issued.Request.ParentWorkId != workId)
        {
            return null;
        }

        var intent = parent.Document.Visit.Intent;
        if (issued.Request.Parent != intent.Address ||
            !await authority.AllowsAsync(principal, intent, actionId, cancellationToken))
        {
            return null;
        }

        var audit = await PostgresAllocator.FindActionAuditAsync(transaction, intent, physicalPool, workId, actionId, cancellationToken);
        if (audit is not { Outcome: AllocationOutcomeKind.Failed, DecisionReason: { } reason } ||
            audit.Receipt != parent.Receipt || audit.Actor != issued.Actor || reason != issued.Request.Reason ||
            audit.ExpectedRevision != issued.Request.ExpectedWorkRevision || audit.CommittedRevision != issued.Receipt.ParentRevision ||
            audit.CommittedRevision - 1 != audit.ExpectedRevision)
        {
            return null;
        }

        Guid childId = issued.Receipt.Allocation.WorkId;
        var child = await this.ReadLineageVisitAsync(transaction, session, principal, job, childId, cancellationToken);
        if (child is null || child.Document.Route.Pool != physicalPool ||
            await this.ReadRerunLineageAsync(transaction, session, principal, job, child, lineageAccess, cancellationToken) is not { } lineage ||
            lineage.ParentWorkId != workId)
        {
            return null;
        }

        return new(audit.Actor, new(actionId.ToString("D"), "Rerun", reason, audit.ExpectedRevision),
            new("Applied", audit.CommittedRevision, "Failed", childId.ToString("D")));
    }
}
