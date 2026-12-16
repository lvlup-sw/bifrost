using System.Collections.Immutable;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Execution;

using Marten;

namespace Bifrost.Durable.Workflow;

internal sealed partial record WorkflowBatchGroup
{
    internal DateTimeOffset? RetentionEnd(DateTimeOffset now) =>
        Template.Route.Limits.ReceiptRetention is { } retention && retention < DateTimeOffset.MaxValue - now ? now.Add(retention) : null;

    internal static async Task<WorkflowBatchGroup> LockGroupAsync(WorkflowTransactionContext context, Guid id, CancellationToken token)
    {
        var partition = await Supervisor.SqlSupervisorAndBatchStore.FindBatchGroupPartitionAsync(context, id, token);
        await LockAsync(context, partition, true, token);
        return await Supervisor.SqlSupervisorAndBatchStore.LoadBatchGroupAsync(context, id, token) ??
            throw new InvalidOperationException("Missing group for this batch.");
    }

    internal async Task<WorkflowBatchItem[]> LoadAsync(WorkflowTransactionContext context, CancellationToken token)
    {
        var items = (await Supervisor.SqlSupervisorAndBatchStore.LoadBatchItemsByIdsAsync(context, Members.ToArray(), token))
            .ToDictionary(item => item.Id);
        if (items.Count != Members.Length || items.Values.Any(item => item.Group != Id || item.Partition != Partition ||
            item.Tenant != Template.Visit.Intent.Run.Tenant || item.Actor != Template.Origin!.Actor))
            throw new InvalidOperationException("Batch membership is inconsistent.");
        return Members.Select(id => items[id]).ToArray();
    }

    internal static bool Accepts(JsonElement payload, IDurableResultReader readers, string schema, string digest)
    {
        if (payload.ValueKind != JsonValueKind.Array) return false;
        var outcomes = payload.Deserialize(DurableDefaultJsonContext.Default.BatchOutputs);
        return !outcomes.IsDefault && outcomes.All(item => item is not null &&
            (item.Disposition != BatchDisposition.Succeeded || readers.Accepts(schema, digest, item.Value)));
    }

    internal static async Task SettleAsync(WorkflowTransactionContext context, WorkflowVisitDocument visit, AllocationOutcomeKind kind,
        JsonElement? payload, CancellationToken token)
    {
        var group = await LockGroupAsync(context, visit.Id, token);
        if (group.Template.Visit.Intent.Address != visit.Visit.Intent.Address || group.Open || group.CheckAt is not null)
            throw new InvalidOperationException("The allocator outcome does not match this batch.");
        if (group.Settled) return;
        var items = await group.LoadAsync(context, token);
        var now = await DurableCoordinator.DatabaseNowAsync(context, token);
        var results = kind == AllocationOutcomeKind.Succeeded && payload is { ValueKind: JsonValueKind.Array } value
            ? value.Deserialize(DurableDefaultJsonContext.Default.BatchOutputs) : default;
        var byId = group.Started is { } active && BatchRules.Valid(active, results)
            ? results.ToDictionary(item => item.Id) : null;
        var retry = ImmutableArray.CreateBuilder<Guid>();
        var retryId = Guid.NewGuid();
        int bytes = 0;
        bool review = false;
        foreach (var member in items.Where(item => item.Pending))
        {
            var outcome = byId?.GetValueOrDefault(member.Id);
            WorkflowBatchItem updated;
            if (outcome?.Disposition == BatchDisposition.Retry && member.Attempts < group.Policy.MaxAttempts &&
                !member.CancelRequested && member.Receipt.AdmissionDeadline > now)
            {
                retry.Add(member.Id);
                bytes = checked(bytes + member.Payload.Length);
                updated = member with { Group = retryId, State = JobStateV1.RetryScheduled, Reason = outcome.Reason };
            }
            else
            {
                var state = outcome?.Disposition switch
                {
                    BatchDisposition.Succeeded => JobStateV1.Succeeded,
                    BatchDisposition.Failed => JobStateV1.Failed,
                    BatchDisposition.Retry => member.CancelRequested ? JobStateV1.Cancelled : JobStateV1.Failed,
                    null when group.Started is null && kind == AllocationOutcomeKind.Cancelled => JobStateV1.Cancelled,
                    _ => JobStateV1.ReviewRequired,
                };
                review |= state == JobStateV1.ReviewRequired;
                updated = member with
                {
                    Pending = false, State = state,
                    Value = state == JobStateV1.Succeeded ? outcome!.Value.GetRawText() : null,
                    Reason = outcome?.Reason ?? (state == JobStateV1.ReviewRequired ? "Missing or uncertain batch result." :
                        outcome?.Disposition == BatchDisposition.Retry ? "Member no longer eligible for retry." : null),
                };
            }

            await Supervisor.SqlSupervisorAndBatchStore.StoreBatchItemAsync(context, updated, token);
        }

        if (retry.Count > 0)
        {
            await Supervisor.SqlSupervisorAndBatchStore.InsertBatchGroupAsync(
                context,
                new WorkflowBatchGroup(retryId, group.Budget, group.Partition, group.Key, group.Policy,
                    VisitFor(group.Template, retryId), retry.ToImmutable(), bytes, now)
                {
                    Parent = group.Id, CanReplay = group.CanReplay, Open = false, Reason = BatchFlushReason.Retry, CheckAt = now,
                },
                token);
        }

        await Supervisor.SqlSupervisorAndBatchStore.StoreBatchGroupAsync(
            context,
            group with
            {
                Settled = true, HasReview = review,
                CleanupAt = !review && retry.Count == 0 ? group.RetentionEnd(now) : null,
            },
            token);
        await context.ObserveWriteAsync("batch-settled", token);
    }
}
