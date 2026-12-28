using System.Data;

using Bifrost.Contracts;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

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
    public static IServiceCollection AddBifrostDurableWorkActionAudit<TAccess>(this IServiceCollection services)
        where TAccess : class, IRemoteWorkflowActionAuditAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddBifrostDurableRemoteJobAdmission();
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
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, Guid decisionId, IRemoteWorkflowActionAuditAccess authority, CancellationToken cancellationToken)
    {
        if (decisionId == Guid.Empty)
        {
            return null;
        }

        var visit = await this.ResolveWorkAsync(principal, job, workId, cancellationToken);
        if (visit is null)
        {
            return await this.TryFindKernelActionAuditAsync(principal, job, workId, decisionId, authority, cancellationToken);
        }

        if (!await authority.AllowsAsync(principal, visit.Visit.Intent, decisionId, cancellationToken))
        {
            return null;
        }

        var intent = visit.Visit.Intent;
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        var audit = await PostgresAllocator.FindActionAuditAsync(transaction, intent, visit.Route.Pool, workId, decisionId, cancellationToken);
        return audit is null ? null : new(1, Receipt(job, intent, audit.Receipt), decisionId.ToString("N"), audit.Actor,
            audit.ExpectedRevision, audit.CommittedRevision, ToWireOutcome(audit.Outcome), audit.RecordedAt, audit.DecisionReason);
    }
}
