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

        AllocationReceipt? cursor = null;
        if (query.AfterWorkId is { } workId)
        {
            var visit = await this.ResolveWorkAsync(principal, query.Job, workId, cancellationToken).ConfigureAwait(false);
            var status = await this.ReadSearchStatusAsync(visit, query, workId, cancellationToken).ConfigureAwait(false);
            if (status is null)
            {
                return null;
            }

            cursor = status.Receipt;
        }

        var visible = new List<JobStatusV1>(query.Limit);
        Guid? lastVisible = null;
        for (int scanned = 0; scanned < SearchScanBudget; scanned += SearchBatchSize)
        {
            var receipts = await this.ReadSearchBatchAsync(principal.TenantId, query, cursor, cancellationToken).ConfigureAwait(false);
            foreach (var receipt in receipts)
            {
                var visit = await this.ResolveLinkedVisitAsync(principal, query.Job, receipt.WorkId, receipt.InvocationId, cancellationToken)
                    .ConfigureAwait(false);
                var status = await this.ReadSearchStatusAsync(visit, query, receipt.WorkId, cancellationToken).ConfigureAwait(false);
                if (visit is null || status is null)
                {
                    continue;
                }

                var item = Status(status, Receipt(query.Job, visit.Visit.Intent, status.Receipt));
                if (query.State is { } state && item.State != state)
                {
                    continue;
                }

                if (visible.Count == query.Limit)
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

        var overflow = await this.ReadSearchBatchAsync(principal.TenantId, query, cursor, cancellationToken, limit: 1).ConfigureAwait(false);
        return overflow.Count == 0 ? new(visible, null) : new([], null, WindowTooBroad: true);
    }

    private async Task<IReadOnlyList<AllocationReceipt>> ReadSearchBatchAsync(
        string tenant, WorkflowWorkSearchQuery query, AllocationReceipt? cursor, CancellationToken ct, int limit = SearchBatchSize)
    {
        await using var connection = await database.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct).ConfigureAwait(false);
        return await PostgresAllocator.FindRetainedScopePageAsync(transaction, tenant, query.Scope, query.Generation,
            query.AdmittedFrom, query.AdmittedBefore, cursor, limit, ct).ConfigureAwait(false);
    }

    private async Task<AllocationStatusSnapshot?> ReadSearchStatusAsync(
        WorkflowVisitDocument? visit, WorkflowWorkSearchQuery query, Guid workId, CancellationToken ct)
    {
        if (visit?.Visit.Intent.Run is not { } run || run.Scope != query.Scope || run.Generation != query.Generation)
        {
            return null;
        }

        var status = await this.ReadStatusAsync(visit, ct).ConfigureAwait(false);
        return status?.Receipt.WorkId == workId && status.Receipt.AdmittedAt >= query.AdmittedFrom &&
            status.Receipt.AdmittedAt < query.AdmittedBefore ? status : null;
    }
}
