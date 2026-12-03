using System.Data;

using Bifrost.Contracts;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Strategos.Durable.Allocation;
using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow;

/// <summary>Checks a current operator's authority to audit an exact decision on a persisted workflow visit.</summary>
public interface IRemoteWorkflowActionAuditAccess
{
    /// <summary>Authorizes the operator before looking up the specified decision.</summary>
    ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, Guid decisionId, CancellationToken cancellationToken);
}

/// <summary>Opt-in registration for authorized durable action audit access.</summary>
public static class DurableWorkActionAuditRegistration
{
    /// <summary>Binds the work-action audit port to the application's explicit authorization policy.</summary>
    public static IServiceCollection AddStrategosDurableWorkActionAudit<TAccess>(this IServiceCollection services)
        where TAccess : class, IRemoteWorkflowActionAuditAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddStrategosDurableRemoteJobAdmission();
        services.TryAddScoped<IRemoteWorkflowActionAuditAccess, TAccess>();
        services.TryAddScoped<IRemoteJobActionAudit, DurableWorkActionAudit>();
        return services;
    }
}

internal sealed class DurableWorkActionAudit(DurableRemoteJobAdmission admissions, IRemoteWorkflowActionAuditAccess authority)
    : IRemoteJobActionAudit
{
    public ValueTask<JobActionAuditV1?> FindActionAuditAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, Guid decisionId, CancellationToken cancellationToken = default) =>
        admissions.FindActionAuditAsync(principal, job, workId, decisionId, authority, cancellationToken);
}

internal sealed partial class DurableRemoteJobAdmission
{
    internal async ValueTask<JobActionAuditV1?> FindActionAuditAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, Guid decisionId, IRemoteWorkflowActionAuditAccess authority, CancellationToken ct)
    {
        if (decisionId == Guid.Empty)
        {
            return null;
        }

        var visit = await this.ResolveWorkAsync(principal, job, workId, ct).ConfigureAwait(false);
        if (visit is null || !await authority.AllowsAsync(principal, visit.Visit.Intent, decisionId, ct).ConfigureAwait(false))
        {
            return null;
        }

        var intent = visit.Visit.Intent;
        await using var connection = await database.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct).ConfigureAwait(false);
        var audit = await PostgresAllocator.FindActionAuditAsync(transaction, intent, visit.Route.Pool, workId, decisionId, ct)
            .ConfigureAwait(false);
        return audit is null ? null : new(1, Receipt(job, intent, audit.Receipt), decisionId.ToString("N"), audit.Actor,
            audit.ExpectedRevision, audit.CommittedRevision, ToWireOutcome(audit.Outcome), audit.RecordedAt, audit.DecisionReason);
    }
}
