using Bifrost.Contracts;

using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Transport;
using Bifrost.Services;

namespace Bifrost.AspNetCore;

internal sealed partial class LocalWorkManagement
{
    public ValueTask<WorkflowWorkSearchPage?> SearchAsync(RemoteJobPrincipal principal, WorkflowWorkSearchQuery query,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        if (string.IsNullOrWhiteSpace(query.Scope) || query.Generation <= 0)
        {
            throw new ArgumentException("Specify a workflow scope and positive generation.", nameof(query));
        }

        RefuseAllVersions(query.AllVersions);

        var page = this.Search(principal, query.Job, this.Pool(query.Job), query.Scope, query.Generation, query.AdmittedFrom,
            query.AdmittedBefore, query.State, null, query.AfterWorkId, query.Limit, cancellationToken);
        return ValueTask.FromResult(page);
    }

    public ValueTask<WorkflowPoolWorkSearchPage?> SearchAsync(RemoteJobPrincipal principal, WorkflowPoolWorkSearchQuery query,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        RefuseAllVersions(query.AllVersions);
        var filter = query with { Cursor = null };
        if (query.PhysicalPool != this.Pool(query.Job) || (query.Cursor is { } cursor && (cursor.Principal != principal || cursor.Filter != filter)))
        {
            return ValueTask.FromResult<WorkflowPoolWorkSearchPage?>(null);
        }

        PoolWorkClass? workClass = query.WorkClass switch
        {
            null => null,
            WorkflowWorkClass.Default => PoolWorkClass.Default,
            WorkflowWorkClass.Batch => PoolWorkClass.Batch,
            WorkflowWorkClass.Interactive => PoolWorkClass.Interactive,
            _ => throw new ArgumentOutOfRangeException(nameof(query)),
        };
        var page = this.Search(principal, query.Job, query.PhysicalPool, null, 0, query.AdmittedFrom, query.AdmittedBefore, query.State,
            workClass, query.Cursor?.WorkId, query.Limit, cancellationToken);
        return ValueTask.FromResult<WorkflowPoolWorkSearchPage?>(page is null ? null : new(page.Items,
            page.NextAfterWorkId is { } next ? new(principal, filter, next) : null, page.WindowTooBroad));
    }

    // Local hosts keep no retained activations, so a search spans one job version only.
    private static void RefuseAllVersions(bool allVersions)
    {
        if (allVersions)
        {
            throw new ArgumentException("A local host searches one job version. Version-spanning search needs a durable host.");
        }
    }

    private WorkflowWorkSearchPage? Search(RemoteJobPrincipal principal, JobKeyV1 job, string? pool, string? scope,
        long generation, DateTimeOffset from, DateTimeOffset before, JobStateV1? state, PoolWorkClass? workClass, Guid? after,
        int limit, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (limit is < 1 or > 100 || before <= from || before - from > WorkSearchWindow.Maximum ||
            from.Offset != TimeSpan.Zero || before.Offset != TimeSpan.Zero || (state.HasValue && !Enum.IsDefined(state.Value)))
        {
            throw new ArgumentException("Specify a bounded UTC admission window, state and page size.");
        }

        if (pool is null || !access.Allows(principal, job, pool, LocalManagementOperation.Search, scope, null) ||
            (after is { } id && this.Find(principal, job, id, LocalManagementOperation.Read, cancellationToken) is null))
        {
            return null;
        }

        var native = state switch
        {
            JobStateV1.Pending => LocalWorkState.Pending,
            JobStateV1.Running => LocalWorkState.Running,
            JobStateV1.Succeeded => LocalWorkState.Succeeded,
            JobStateV1.Failed => LocalWorkState.Failed,
            JobStateV1.Cancelled => LocalWorkState.Cancelled,
            _ => (LocalWorkState?)null,
        };
        if (state.HasValue && native is null)
        {
            return new([], null);
        }

        var query = new LocalWorkQuery(new VersionedKey(job.Job, (int)job.Version), workClass, native, from, before) { IncludeAbandonedWithCancelled = true };
        var hits = new List<JobStatusV1>(limit);
        for (int scanned = 0; scanned < 512; scanned += 64)
        {
            var batch = dispatcher.SearchAdmissions(pool, principal.TenantId, query, scope, generation, after, 65, scope is null);
            if (batch is null)
            {
                return null;
            }

            foreach (var item in batch.Take(64))
            {
                cancellationToken.ThrowIfCancellationRequested();
                after = item.WorkId;
                if (!access.Allows(principal, job, pool, LocalManagementOperation.Read, item.Origin?.Scope, item))
                {
                    continue;
                }

                if (hits.Count == limit)
                {
                    return new(hits, Guid.ParseExact(hits[^1].Receipt.WorkId, "N"));
                }

                hits.Add(Status(job, item));
            }

            if (batch.Count < 65)
            {
                return new(hits, null);
            }
        }

        return new([], null, true);
    }
}
