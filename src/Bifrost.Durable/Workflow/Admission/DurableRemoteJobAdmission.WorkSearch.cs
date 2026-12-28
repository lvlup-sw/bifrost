using System.Data;
using System.Text;

using Bifrost.Contracts;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Transport;

namespace Bifrost.Durable.Workflow;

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
            query.AdmittedBefore <= query.AdmittedFrom || query.AdmittedBefore - query.AdmittedFrom > WorkSearchWindow.Maximum)
        {
            throw new ArgumentException("Work search requires an exact scope, an admission window of " + WorkSearchWindow.Description + ", and a bounded page.", nameof(query));
        }

        if (searchAccess is null || query.Job.Service != activations.Current.Manifest.Service ||
            !await searchAccess.AllowsAsync(principal, query.Job, query.Scope, query.Generation, cancellationToken))
        {
            return null;
        }

        var selection = new RetainedWorkSelection(query.Job, query.Scope, query.Generation, query.AdmittedFrom,
            query.AdmittedBefore, query.Limit, query.State) { AllVersions = query.AllVersions };
        return await this.SearchVisibleWorkAsync(principal, selection, query.AfterWorkId,
            job => searchAccess!.AllowsAsync(principal, job, query.Scope, query.Generation, cancellationToken), cancellationToken);
    }

    private async ValueTask<WorkflowWorkSearchPage?> SearchVisibleWorkAsync(RemoteJobPrincipal principal,
        RetainedWorkSelection selection, Guid? afterWorkId, Func<JobKeyV1, ValueTask<bool>> allows, CancellationToken cancellationToken)
    {
        var granted = new Dictionary<long, bool> { [selection.Job.Version] = true };
        AllocationReceipt? cursor = null;
        if (afterWorkId is { } workId)
        {
            var visit = await this.ResolveWorkAsync(principal, selection.Job, workId, cancellationToken, selection.AllVersions);
            if (visit is null)
            {
                cursor = await this.TryResolveKernelSearchCursorAsync(principal, selection, workId, allows, granted, cancellationToken);
                if (cursor is null)
                {
                    return null;
                }
            }
            else
            {
                long cursorVersion = visit.Visit.Intent.Job.Version;
                await ProcessGrantedAsync(selection, allows, granted, cursorVersion);

                var status = granted[cursorVersion] ? await this.ReadSearchStatusAsync(visit, selection, workId, cancellationToken) : null;
                if (status is null)
                {
                    return null;
                }

                cursor = status.Receipt;
            }
        }

        AllocationReceipt? initialCursor = cursor;
        var visible = new List<JobStatusV1>(selection.Limit);
        bool hasMoreDocuments = false;
        bool exhaustedDocuments = false;
        for (int scanned = 0; scanned < SearchScanBudget; scanned += SearchBatchSize)
        {
            var receipts = await this.ReadSearchBatchAsync(principal.TenantId, selection, cursor, cancellationToken);
            foreach (var receipt in receipts)
            {
                var visit = await this.ResolveLinkedVisitAsync(principal, selection.Job, receipt.WorkId, receipt.InvocationId, cancellationToken,
                    selection.AllVersions);
                if (visit is null)
                {
                    continue;
                }

                var job = selection.Job with { Version = visit.Visit.Intent.Job.Version };
                var allowed = await ProcessReceiptAsync(allows, granted, job);

                var status = allowed ? await this.ReadSearchStatusAsync(visit, selection, receipt.WorkId, cancellationToken) : null;
                if (status is null)
                {
                    continue;
                }

                var item = Status(status, Receipt(job, visit.Visit.Intent, status.Receipt));
                if (selection.State is { } state && item.State != state)
                {
                    continue;
                }

                if (ProcessReceipt(selection, visible, ref hasMoreDocuments))
                {
                    break;
                }

                visible.Add(item);
            }

            if (hasMoreDocuments)
            {
                break;
            }

            if (receipts.Count < SearchBatchSize)
            {
                exhaustedDocuments = true;
                break;
            }

            cursor = receipts[^1];
        }

        if (!hasMoreDocuments && !exhaustedDocuments)
        {
            var overflow = await this.ReadSearchBatchAsync(principal.TenantId, selection, cursor, cancellationToken, limit: 1);
            if (overflow.Count > 0)
            {
                return new([], null, WindowTooBroad: true);
            }
        }

        return await this.MergeKernelSearchItemsAsync(
            principal,
            selection,
            initialCursor,
            visible,
            hasMoreDocuments,
            allows,
            granted,
            cancellationToken);

        static bool ProcessReceipt(RetainedWorkSelection selection, List<JobStatusV1> visible, ref bool hasMoreDocuments)
        {
            if (!(visible.Count == selection.Limit))
            {
                return false;
            }

            hasMoreDocuments = true;
            return true;
        }

        static async ValueTask<bool> ProcessReceiptAsync(
            Func<JobKeyV1, ValueTask<bool>> allows,
            Dictionary<long, bool> granted,
            JobKeyV1 job)
        {
            if (!granted.TryGetValue(job.Version, out bool allowed))
            {
                allowed = await allows(job);
                granted[job.Version] = allowed;
            }

            return allowed;
        }

        static async ValueTask ProcessGrantedAsync(
            RetainedWorkSelection selection,
            Func<JobKeyV1, ValueTask<bool>> allows,
            Dictionary<long, bool> granted,
            long cursorVersion)
        {
            if (!granted.ContainsKey(cursorVersion))
            {
                granted[cursorVersion] = await allows(selection.Job with { Version = cursorVersion });
            }
        }
    }

    private async Task<IReadOnlyList<AllocationReceipt>> ReadSearchBatchAsync(
        string tenant, RetainedWorkSelection selection, AllocationReceipt? cursor, CancellationToken cancellationToken, int limit = SearchBatchSize)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(database, cancellationToken);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken);
        return selection.Generation is { } generation
            ? await PostgresAllocator.FindRetainedScopePageAsync(transaction, tenant, selection.Key, generation,
                selection.AdmittedFrom, selection.AdmittedBefore, cursor, limit, cancellationToken)
            : await PostgresAllocator.FindRetainedPoolPageAsync(transaction, tenant, selection.Key,
                selection.AdmittedFrom, selection.AdmittedBefore, cursor, limit, cancellationToken);
    }

    private async Task<AllocationStatusSnapshot?> ReadSearchStatusAsync(
        WorkflowVisitDocument? visit, RetainedWorkSelection selection, Guid workId, CancellationToken cancellationToken)
    {
        if (visit is null || !selection.Contains(visit))
        {
            return null;
        }

        var status = await this.ReadStatusAsync(visit, cancellationToken);
        return status?.Receipt.WorkId == workId && status.Receipt.AdmittedAt >= selection.AdmittedFrom &&
            status.Receipt.AdmittedAt < selection.AdmittedBefore ? status : null;
    }

    private sealed record RetainedWorkSelection(JobKeyV1 Job, string Key, long? Generation, DateTimeOffset AdmittedFrom,
        DateTimeOffset AdmittedBefore, int Limit, JobStateV1? State, WorkflowWorkClass? WorkClass = null)
    {
        internal bool AllVersions { get; init; }

        internal bool Contains(WorkflowVisitDocument visit) => this.Generation is { } generation
            ? visit.Visit.Intent.Run.Scope == this.Key && visit.Visit.Intent.Run.Generation == generation
            : visit.Route.Pool == this.Key && (this.WorkClass is null || visit.Route.WorkClass == this.WorkClass);
    }
}
