using Bifrost.Contracts;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;

using Marten;

namespace Bifrost.Durable.Workflow;

public sealed partial class DurableStandaloneJobStore : IBatchItemStore
{
    /// <inheritdoc/>
    public async ValueTask<BatchItemStatusV1?> GetBatchItemAsync(RemoteJobPrincipal caller, JobKeyV1 job, Guid id, CancellationToken cancellationToken)
    {
        if (await this.DenialAsync(caller, job, JobStartOperation.Read, cancellationToken) is not null) return null;
        await using var query = documents.QuerySession();
        var item = await query.LoadAsync<WorkflowBatchItem>(id, cancellationToken);
        if (item is null || !item.Visible(caller, job)) return null;
        var group = await query.LoadAsync<WorkflowBatchGroup>(item.Group, cancellationToken);
        return group is null ? null : Inspect(item, group);
    }

    /// <inheritdoc/>
    public async ValueTask<BatchItemStatusV1?> CancelBatchItemAsync(RemoteJobPrincipal caller, JobKeyV1 job, Guid id, CancellationToken cancellationToken)
    {
        if (await this.DenialAsync(caller, job, JobStartOperation.Read, cancellationToken) is not null ||
            await this.DenialAsync(caller, job, JobStartOperation.CancelBatchItem, cancellationToken) is not null)
            return null;
        await using var query = documents.QuerySession();
        var observed = await query.LoadAsync<WorkflowBatchItem>(id, cancellationToken);
        if (observed is null || !observed.Visible(caller, job)) return null;
        return await transactions.ExecuteScopedAsync<BatchItemStatusV1?>(ExecutionTransaction.Outcome, id, null,
            new RecoveryScope(caller.TenantId, $"standalone-{id:N}"), async (context, ct) =>
            {
                await WorkflowBatchGroup.LockAsync(context, observed.Partition, true, ct);
                var item = await context.Documents.LoadAsync<WorkflowBatchItem>(id, ct);
                if (item is null || !item.Visible(caller, job) || item.Partition != observed.Partition) return null;
                var group = await context.Documents.LoadAsync<WorkflowBatchGroup>(item.Group, ct);
                if (group is null) return null;
                if (item.Pending && !item.CancelRequested)
                {
                    if (group.Open)
                    {
                        var remaining = group.Members.Remove(id);
                        var now = await DurableCoordinator.DatabaseNowAsync(context, ct);
                        group = group with
                        {
                            Members = remaining, Bytes = group.Bytes - item.Payload.Length, Open = !remaining.IsEmpty,
                            CheckAt = remaining.IsEmpty ? null : group.CheckAt, Settled = remaining.IsEmpty,
                            CleanupAt = remaining.IsEmpty ? group.RetentionEnd(now) : null,
                        };
                        context.Documents.Store(group);
                    }

                    item = group.Started is null
                        ? item with { CancelRequested = true, Pending = false, State = JobStateV1.Cancelled, Reason = "cancelled" }
                        : item with { CancelRequested = true };
                    context.Documents.Store(item);
                    await context.ObserveWriteAsync("batch-cancellation", ct);
                }

                return Inspect(item, group);
            }, cancellationToken);
    }

    private static BatchItemStatusV1 Inspect(WorkflowBatchItem item, WorkflowBatchGroup group) =>
        new(1, item.Status, group.Id.ToString("N"), item.Attempts, item.CancelRequested,
            group.Reason?.ToString(), group.Open ? group.Due : null, item.Reason);

    internal async Task CleanupBatchesAsync(DateTimeOffset now, int limit, CancellationToken token)
    {
        await using var query = documents.QuerySession();
        var expired = await query.Query<WorkflowBatchGroup>().Where(group => group.CleanupAt <= now)
            .OrderBy(group => group.CleanupAt).Take(limit).ToListAsync(token);
        foreach (var candidate in expired)
        {
            var run = candidate.Template.Visit.Intent.Run;
            await transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, candidate.Id, null,
                new RecoveryScope(run.Tenant, run.Scope), async (context, ct) =>
                {
                    if (!await WorkflowBatchGroup.LockAsync(context, candidate.Partition, false, ct)) return false;
                    var group = await context.Documents.LoadAsync<WorkflowBatchGroup>(candidate.Id, ct);
                    if (group is not { Settled: true, CleanupAt: { } end } || end > now) return false;
                    var members = await context.Documents.Query<WorkflowBatchItem>().Where(item => item.Group == candidate.Id)
                        .Take(128).ToListAsync(ct);
                    if (members.Any(item => item.Pending || item.State == JobStateV1.ReviewRequired))
                        throw new InvalidOperationException("Outstanding batch work prevents cleanup.");
                    foreach (var member in members) context.Documents.Delete(member);
                    if (members.Count < 128)
                    {
                        context.Documents.Delete(group);
                        if (group.Parent is { } previous &&
                            await context.Documents.LoadAsync<WorkflowBatchGroup>(previous, ct) is { Settled: true, HasReview: false } parent)
                            context.Documents.Store(parent with { CleanupAt = end });
                    }

                    await context.ObserveWriteAsync("batch-retention", ct);
                    return true;
                }, token);
        }
    }
}
