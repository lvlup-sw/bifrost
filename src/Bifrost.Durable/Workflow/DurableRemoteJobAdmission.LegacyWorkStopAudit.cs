using Bifrost.Contracts;

using Marten.Services;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;

namespace Bifrost.Durable.Workflow;

public static partial class DurableRemoteJobRegistration
{
    /// <summary>Enables exact retained stop audits under the application's separate operator audit grant.</summary>
    public static IServiceCollection AddBifrostDurableLegacyWorkStopAudit<TAccess>(this IServiceCollection services)
        where TAccess : class, IRemoteWorkflowActionAuditAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddBifrostDurableRemoteJobAdmission();
        services.TryAddScoped<IRemoteWorkflowActionAuditAccess, TAccess>();
        services.TryAddScoped<IRemoteLegacyWorkStopAudit, DurableLegacyWorkStopAudit>();
        return services;
    }
}

internal sealed class DurableLegacyWorkStopAudit(DurableRemoteJobAdmission admissions, IRemoteWorkflowActionAuditAccess authority)
    : IRemoteLegacyWorkStopAudit
{
    public ValueTask<LegacyWorkStopAudit?> FindLegacyWorkStopAuditAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool,
        Guid workId, Guid actionId, CancellationToken cancellationToken = default) =>
        admissions.FindLegacyWorkStopAuditAsync(principal, job, physicalPool, workId, actionId, authority, cancellationToken);
}

internal sealed partial class DurableRemoteJobAdmission
{
    internal async ValueTask<LegacyWorkStopAudit?> FindLegacyWorkStopAuditAsync(RemoteJobPrincipal principal, JobKeyV1 job,
        string physicalPool, Guid workId, Guid actionId, IRemoteWorkflowActionAuditAccess authority, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(job);
        if (workId == Guid.Empty || actionId == Guid.Empty || job.Service != activations.Current.Manifest.Service)
        {
            return null;
        }

        await using var connection = await database.OpenConnectionAsync(cancellationToken);
        await using var transaction = await BeginLegacyWorkReadAsync(connection, cancellationToken);
        await using var session = documents.LightweightSession(SessionOptions.ForTransaction(transaction, shouldAutoCommit: false));
        var retained = await this.ReadLineageVisitAsync(transaction, session, principal, job, workId, cancellationToken);
        if (retained is null || retained.Document.Route.Pool != physicalPool || retained.Document.StopDecisionId != actionId)
        {
            return null;
        }

        var intent = retained.Document.Visit.Intent;
        if (!await authority.AllowsAsync(principal, intent, actionId, cancellationToken))
        {
            return null;
        }

        var audit = await PostgresAllocator.FindActionAuditAsync(transaction, intent, physicalPool, workId, actionId, cancellationToken);
        if (audit is not { ExpectedRevision: 0, CommittedRevision: 1, DecisionReason: { } reason } ||
            audit.Receipt != retained.Receipt ||
            audit.Outcome is not (AllocationOutcomeKind.Cancelled or AllocationOutcomeKind.ReviewRequired))
        {
            return null;
        }

        var state = audit.Outcome == AllocationOutcomeKind.Cancelled ? LegacyWorkStopState.Cancelled : LegacyWorkStopState.NeedsReview;
        return new(audit.Actor, new(actionId.ToString("D"), "Cancel", reason), new("Applied", audit.CommittedRevision, state));
    }
}
