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

/// <summary>A retained-work query bounded to one scope, generation and admission time window.</summary>
/// <param name="Job">The exact job and version to find.</param>
/// <param name="Scope">The application's workflow scope identifier.</param>
/// <param name="Generation">The workflow generation to find.</param>
/// <param name="AdmittedFrom">Inclusive UTC start of the admission window.</param>
/// <param name="AdmittedBefore">Exclusive UTC end, at most one day after the start.</param>
/// <param name="Limit">The number of visible results, from one to one hundred.</param>
/// <param name="AfterWorkId">The last visible work ID from the preceding page, if any.</param>
public sealed record WorkflowWorkSearchQuery(
    JobKeyV1 Job, string Scope, long Generation, DateTimeOffset AdmittedFrom, DateTimeOffset AdmittedBefore,
    int Limit = 25, Guid? AfterWorkId = null);

/// <summary>The currently visible work ordered by admission time and work ID.</summary>
/// <param name="Items">The committed retained statuses visible to the caller.</param>
/// <param name="NextAfterWorkId">Present when another visible row was found in the window.</param>
/// <param name="WindowTooBroad">The authorized scope census exceeded the scan budget. Narrow the admission window.</param>
public sealed record WorkflowWorkSearchPage(
    IReadOnlyList<JobStatusV1> Items, Guid? NextAfterWorkId, bool WindowTooBroad = false);

/// <summary>Discovers retained work through the application scope grant and current visit policy.</summary>
public interface IRemoteWorkflowWorkSearch
{
    /// <summary>Searches from a host-authenticated actor. An unavailable scope or cursor returns null.</summary>
    ValueTask<WorkflowWorkSearchPage?> SearchAsync(
        RemoteJobPrincipal principal, WorkflowWorkSearchQuery query, CancellationToken cancellationToken = default);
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

                if (visible.Count == query.Limit)
                {
                    return new(visible, lastVisible);
                }

                visible.Add(Status(status, Receipt(query.Job, visit.Visit.Intent, status.Receipt)));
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
