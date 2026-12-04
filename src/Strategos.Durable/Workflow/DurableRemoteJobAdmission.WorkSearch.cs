using System.Data;
using System.Text;

using Bifrost.Contracts;

using Strategos.Durable.Allocation;
using Strategos.Execution;

namespace Strategos.Durable.Workflow;

/// <summary>Checks the application's current authority to discover work within an exact workflow scope.</summary>
/// <remarks>Use a scope discovery grant from the application. Permission to read one visit does not grant discovery.</remarks>
public interface IRemoteWorkflowSearchAccess
{
    /// <summary>Authorizes discovery and a bounded census for this tenant, actor, job, scope and generation.</summary>
    ValueTask<bool> AllowsAsync(
        RemoteJobPrincipal principal, JobKeyV1 job, string scope, long generation, CancellationToken cancellationToken);
}

internal sealed partial class DurableRemoteJobAdmission
{
    private const int SearchScanBudget = 512;
    private const int SearchBatchSize = 64;

    public async ValueTask<WorkflowWorkSearchPage?> SearchAsync(
        RemoteJobPrincipal principal, WorkflowWorkSearchQuery query, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(query);
        ArgumentNullException.ThrowIfNull(query.Job);
        if (string.IsNullOrWhiteSpace(query.Scope) || query.Scope.Contains('\0') ||
            Encoding.UTF8.GetByteCount(query.Scope) > 512 || query.Generation <= 0 || query.Limit is < 1 or > 100 ||
            query.AdmittedFrom.Offset != TimeSpan.Zero || query.AdmittedBefore.Offset != TimeSpan.Zero ||
            query.AdmittedBefore <= query.AdmittedFrom || query.AdmittedBefore - query.AdmittedFrom > TimeSpan.FromDays(1))
        {
            throw new ArgumentException("Work search requires an exact scope, an admission window of at most one day, and a bounded page.", nameof(query));
        }

        if (searchAccess is null || query.Job.Service != activations.Current.Manifest.Service ||
            !await searchAccess.AllowsAsync(principal, query.Job, query.Scope, query.Generation, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        var selection = new RetainedWorkSelection(query.Job, query.Scope, query.Generation, query.AdmittedFrom,
            query.AdmittedBefore, query.Limit, query.State);
        return await this.SearchVisibleWorkAsync(principal, selection, query.AfterWorkId, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<WorkflowWorkSearchPage?> SearchVisibleWorkAsync(RemoteJobPrincipal principal,
        RetainedWorkSelection selection, Guid? afterWorkId, CancellationToken cancellationToken)
    {
        AllocationReceipt? cursor = null;
        if (afterWorkId is { } workId)
        {
            var visit = await this.ResolveWorkAsync(principal, selection.Job, workId, cancellationToken).ConfigureAwait(false);
            var status = await this.ReadSearchStatusAsync(visit, selection, workId, cancellationToken).ConfigureAwait(false);
            if (status is null)
            {
                return null;
            }

            cursor = status.Receipt;
        }

        var visible = new List<JobStatusV1>(selection.Limit);
        Guid? lastVisible = null;
        for (int scanned = 0; scanned < SearchScanBudget; scanned += SearchBatchSize)
        {
            var receipts = await this.ReadSearchBatchAsync(principal.TenantId, selection, cursor, cancellationToken).ConfigureAwait(false);
            foreach (var receipt in receipts)
            {
                var visit = await this.ResolveLinkedVisitAsync(principal, selection.Job, receipt.WorkId, receipt.InvocationId, cancellationToken)
                    .ConfigureAwait(false);
                var status = await this.ReadSearchStatusAsync(visit, selection, receipt.WorkId, cancellationToken).ConfigureAwait(false);
                if (visit is null || status is null)
                {
                    continue;
                }

                var item = Status(status, Receipt(selection.Job, visit.Visit.Intent, status.Receipt));
                if (selection.State is { } state && item.State != state)
                {
                    continue;
                }

                if (visible.Count == selection.Limit)
                {
                    return new(visible, lastVisible);
                }

                visible.Add(item);
                lastVisible = status.Receipt.WorkId;
            }

            if (receipts.Count < SearchBatchSize)
            {
                return new(visible, null);
            }

            cursor = receipts[^1];
        }

        var overflow = await this.ReadSearchBatchAsync(principal.TenantId, selection, cursor, cancellationToken, limit: 1).ConfigureAwait(false);
        return overflow.Count == 0 ? new(visible, null) : new([], null, WindowTooBroad: true);
    }

    private async Task<IReadOnlyList<AllocationReceipt>> ReadSearchBatchAsync(
        string tenant, RetainedWorkSelection selection, AllocationReceipt? cursor, CancellationToken ct, int limit = SearchBatchSize)
    {
        await using var connection = await database.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct).ConfigureAwait(false);
        return selection.Generation is { } generation
            ? await PostgresAllocator.FindRetainedScopePageAsync(transaction, tenant, selection.Key, generation,
                selection.AdmittedFrom, selection.AdmittedBefore, cursor, limit, ct).ConfigureAwait(false)
            : await PostgresAllocator.FindRetainedPoolPageAsync(transaction, tenant, selection.Key,
                selection.AdmittedFrom, selection.AdmittedBefore, cursor, limit, ct).ConfigureAwait(false);
    }

    private async Task<AllocationStatusSnapshot?> ReadSearchStatusAsync(
        WorkflowVisitDocument? visit, RetainedWorkSelection selection, Guid workId, CancellationToken ct)
    {
        if (visit is null || !selection.Contains(visit))
        {
            return null;
        }

        var status = await this.ReadStatusAsync(visit, ct).ConfigureAwait(false);
        return status?.Receipt.WorkId == workId && status.Receipt.AdmittedAt >= selection.AdmittedFrom &&
            status.Receipt.AdmittedAt < selection.AdmittedBefore ? status : null;
    }

    private sealed record RetainedWorkSelection(JobKeyV1 Job, string Key, long? Generation, DateTimeOffset AdmittedFrom,
        DateTimeOffset AdmittedBefore, int Limit, JobStateV1? State, WorkflowWorkClass? WorkClass = null)
    {
        internal bool Contains(WorkflowVisitDocument visit) => this.Generation is { } generation
            ? visit.Visit.Intent.Run.Scope == this.Key && visit.Visit.Intent.Run.Generation == generation
            : visit.Route.Pool == this.Key && (this.WorkClass is null || visit.Route.WorkClass == this.WorkClass);
    }
}
