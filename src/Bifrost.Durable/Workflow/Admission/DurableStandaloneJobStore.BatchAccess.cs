using Bifrost.Contracts;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Postgres;

namespace Bifrost.Durable.Workflow;

public sealed partial class DurableStandaloneJobStore : IBatchItemStore
{
    /// <inheritdoc/>
    public async ValueTask<BatchItemStatusV1?> GetBatchItemAsync(RemoteJobPrincipal caller, JobKeyV1 job, Guid id, CancellationToken cancellationToken)
    {
        if (await this.DenialAsync(caller, job, JobStartOperation.Read, cancellationToken) is not null) return null;
        string serviceSchema = documents.Options.DatabaseSchemaName;
        await using var connScope = await WorkflowConnectionScope.OpenAsync(database, cancellationToken);
        var conn = connScope.Connection;
        var item = await Supervisor.SqlSupervisorAndBatchStore.LoadBatchItemAsync(conn, null, serviceSchema, id, cancellationToken);
        if (item is null || !item.Visible(caller, job)) return null;
        var group = await Supervisor.SqlSupervisorAndBatchStore.LoadBatchGroupAsync(conn, null, serviceSchema, item.Group, cancellationToken);
        return group is null ? null : Inspect(item, group);
    }

    /// <inheritdoc/>
    public async ValueTask<BatchItemStatusV1?> CancelBatchItemAsync(RemoteJobPrincipal caller, JobKeyV1 job, Guid id, CancellationToken cancellationToken)
    {
        if (await this.DenialAsync(caller, job, JobStartOperation.Read, cancellationToken) is not null ||
            await this.DenialAsync(caller, job, JobStartOperation.CancelBatchItem, cancellationToken) is not null)
            return null;
        var observed = await Supervisor.SqlSupervisorAndBatchStore.LoadBatchItemAsync(
            database, documents.Options.DatabaseSchemaName, id, cancellationToken);
        if (observed is null || !observed.Visible(caller, job)) return null;
        return await transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, id, null,
            new RecoveryScope(caller.TenantId, $"standalone-{id:N}"), (caller, job, id, observed),
            static async Task<BatchItemStatusV1?> (state, context, ct) =>
            {
                var (caller, job, id, observed) = state;
                await WorkflowBatchGroup.LockAsync(context, observed.Partition, true, ct);
                var item = await Supervisor.SqlSupervisorAndBatchStore.LoadBatchItemAsync(context, id, ct);
                if (item is null || !item.Visible(caller, job) || item.Partition != observed.Partition) return null;
                var group = await Supervisor.SqlSupervisorAndBatchStore.LoadBatchGroupAsync(context, item.Group, ct);
                if (group is null) return null;
                if (item.Pending && !item.CancelRequested)
                {
                    if (group.Open)
                    {
                        var remaining = group.Members.Remove(id);
                        var now = await EmbeddedWorkflowKernelStore.DatabaseNowAsync(context, ct);
                        group = group with
                        {
                            Members = remaining, Bytes = group.Bytes - item.Payload.Length, Open = !remaining.IsEmpty,
                            CheckAt = remaining.IsEmpty ? null : group.CheckAt, Settled = remaining.IsEmpty,
                            CleanupAt = remaining.IsEmpty ? group.RetentionEnd(now) : null,
                        };
                        await Supervisor.SqlSupervisorAndBatchStore.StoreBatchGroupAsync(context, group, ct);
                    }

                    item = group.Started is null
                        ? item with { CancelRequested = true, Pending = false, State = JobStateV1.Cancelled, Reason = "cancelled" }
                        : item with { CancelRequested = true };
                    await Supervisor.SqlSupervisorAndBatchStore.StoreBatchItemAsync(context, item, ct);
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
        var expired = await Supervisor.SqlSupervisorAndBatchStore.ListExpiredBatchGroupsAsync(
            database, documents.Options.DatabaseSchemaName, now, limit, token);
        foreach (var candidate in expired)
        {
            var run = candidate.Template.Visit.Intent.Run;
            await transactions.ExecuteScopedAsync(ExecutionTransaction.Outcome, candidate.Id, null,
                new RecoveryScope(run.Tenant, run.Scope), (now, candidate),
                static async (state, context, ct) =>
                {
                    return await ProcessCandidateAsync(state, context, ct);
                }, token);
        }

        static async ValueTask<bool> ProcessCandidateAsync(
            (DateTimeOffset now, WorkflowBatchGroup candidate) state,
            WorkflowTransactionContext context,
            CancellationToken ct)
        {
            var (now, candidate) = state;
            if (!await WorkflowBatchGroup.LockAsync(context, candidate.Partition, false, ct)) return false;
            var group = await Supervisor.SqlSupervisorAndBatchStore.LoadBatchGroupAsync(context, candidate.Id, ct);
            if (group is not { Settled: true, CleanupAt: { } end } || end > now) return false;
            var members = await Supervisor.SqlSupervisorAndBatchStore.ListBatchItemsByGroupAsync(context, candidate.Id, 128, ct);
            if (members.Any(item => item.Pending || item.State == JobStateV1.ReviewRequired))
                throw new InvalidOperationException("Outstanding batch work prevents cleanup.");
            await Supervisor.SqlSupervisorAndBatchStore.DeleteBatchItemsAsync(
                context, members.Select(item => item.Id).ToArray(), ct);
            if (members.Count < 128)
            {
                await Supervisor.SqlSupervisorAndBatchStore.DeleteBatchGroupAsync(context, group.Id, ct);
                if (group.Parent is { } previous &&
                    await Supervisor.SqlSupervisorAndBatchStore.LoadBatchGroupAsync(context, previous, ct) is { Settled: true, HasReview: false } parent)
                    await Supervisor.SqlSupervisorAndBatchStore.StoreBatchGroupAsync(context, parent with { CleanupAt = end }, ct);
            }

            await context.ObserveWriteAsync("batch-retention", ct);
            return true;
        }
    }
}
