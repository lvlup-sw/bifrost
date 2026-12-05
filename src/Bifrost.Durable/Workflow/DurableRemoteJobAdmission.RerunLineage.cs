using System.Data;

using Bifrost.Contracts;

using Marten;
using Marten.Services;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

using Npgsql;

using Strategos.Durable.Allocation;
using Strategos.Execution;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow;

/// <summary>Checks the current caller's application grant to read replacement work lineage.</summary>
public interface IRemoteWorkflowRerunLineageAccess
{
    /// <summary>Authorizes reading the lineage attached to a visible replacement visit.</summary>
    ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent replacement, CancellationToken cancellationToken);
}

/// <summary>Opt-in registration for authorized replacement work lineage.</summary>
public static class DurableRerunLineageRegistration
{
    /// <summary>Binds retained lineage reads to the application's explicit read grant.</summary>
    public static IServiceCollection AddStrategosDurableRerunLineage<TAccess>(this IServiceCollection services)
        where TAccess : class, IRemoteWorkflowRerunLineageAccess
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddStrategosDurableRemoteJobAdmission();
        services.TryAddScoped<IRemoteWorkflowRerunLineageAccess, TAccess>();
        services.TryAddScoped<IRemoteJobRerunLineage, DurableRerunLineage>();
        return services;
    }
}

internal sealed class DurableRerunLineage(DurableRemoteJobAdmission admissions, IRemoteWorkflowRerunLineageAccess authority)
    : IRemoteJobRerunLineage
{
    public ValueTask<JobRerunLineageV1?> FindRerunLineageAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, CancellationToken cancellationToken = default) =>
        admissions.FindRerunLineageAsync(principal, job, workId, authority, cancellationToken);
}

internal sealed partial class DurableRemoteJobAdmission
{
    internal async ValueTask<JobRerunLineageV1?> FindRerunLineageAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, IRemoteWorkflowRerunLineageAccess authority, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(job);
        if (workId == Guid.Empty || job.Service != activations.Current.Manifest.Service)
        {
            return null;
        }

        await using var connection = await database.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct).ConfigureAwait(false);
        await using var session = documents.LightweightSession(SessionOptions.ForTransaction(transaction, shouldAutoCommit: false));
        var child = await this.ReadLineageVisitAsync(transaction, session, principal, job, workId, ct).ConfigureAwait(false);
        return child is null ? null : await this.ReadRerunLineageAsync(transaction, session, principal, job, child, authority, ct)
            .ConfigureAwait(false);
    }

    private async Task<JobRerunLineageV1?> ReadRerunLineageAsync(NpgsqlTransaction transaction, IDocumentSession session,
        RemoteJobPrincipal principal, JobKeyV1 job, RetainedLineageVisit child, IRemoteWorkflowRerunLineageAccess authority,
        CancellationToken ct)
    {
        Guid workId = child.Receipt.WorkId;
        if (child.Document.RerunLineage is not { } lineage || lineage.ParentWorkId == workId || lineage.RootWorkId == workId ||
            !await authority.AllowsAsync(principal, child.Document.Visit.Intent, ct).ConfigureAwait(false))
        {
            return null;
        }

        var replacement = child.Document.Visit.Intent;
        var parent = await this.ReadLineageVisitAsync(transaction, session, principal, job, lineage.ParentWorkId, ct).ConfigureAwait(false);
        if (parent is not { Document.IssuedRerun: { } issued } || parent.Document.Visit.Intent.Run != replacement.Run ||
            (parent.Document.RerunLineage?.RootWorkId ?? parent.Receipt.WorkId) != lineage.RootWorkId ||
            issued.Request.Parent != parent.Document.Visit.Intent.Address || issued.Request.ParentWorkId != parent.Receipt.WorkId ||
            issued.Receipt.Child != replacement.Address || issued.Receipt.Allocation != child.Receipt || issued.Receipt.Lineage != lineage)
        {
            return null;
        }

        var root = lineage.RootWorkId == lineage.ParentWorkId
            ? parent
            : await this.ReadLineageVisitAsync(transaction, session, principal, job, lineage.RootWorkId, ct).ConfigureAwait(false);
        return root is { } retained && retained.Document.RerunLineage is null && retained.Document.Visit.Intent.Run == replacement.Run
            ? new(1, job, workId, lineage.ParentWorkId, lineage.RootWorkId)
            : null;
    }

    private async Task<RetainedLineageVisit?> ReadLineageVisitAsync(
        NpgsqlTransaction transaction, IDocumentSession session, RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, CancellationToken ct)
    {
        var id = await PostgresAllocator.FindRetainedInvocationAsync(transaction, principal.TenantId, workId, ct).ConfigureAwait(false);
        if (id is not { } invocation)
        {
            return null;
        }

        var visit = await session.LoadAsync<WorkflowVisitDocument>(invocation, ct).ConfigureAwait(false);
        if (visit is not { Visit: { WorkId: var linked, Intent: var intent } } || linked != workId || intent.InvocationId != invocation ||
            intent.Job.Name != job.Job || intent.Job.Version != job.Version ||
            !await this.AllowsVisitAsync(principal, intent, submit: false, ct).ConfigureAwait(false))
        {
            return null;
        }

        var receipt = await allocator.FindReceiptAsync(transaction, intent.Run.Tenant, intent.Run.Scope, visit.Route.Pool, intent.OperationKey, ct)
            .ConfigureAwait(false);
        return receipt is { } retained && retained.InvocationId == invocation && retained.WorkId == workId ? new(visit, retained) : null;
    }

    private sealed record RetainedLineageVisit(WorkflowVisitDocument Document, AllocationReceipt Receipt);
}
