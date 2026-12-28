using System.Collections.Immutable;
using System.Text.Json;

using Bifrost.Collections;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Execution;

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
        if (items.Count != Members.Length || Template.Origin is not { } origin || items.Values.Any((owner: this, origin), static (state, item) => item.Group != state.owner.Id || item.Partition != state.owner.Partition ||
            item.Tenant != state.owner.Template.Visit.Intent.Run.Tenant || item.Actor != state.origin.Actor))
            throw new InvalidOperationException("Batch membership is inconsistent.");
        return Members.Select(items, static (items, id) => items[id]).ToArray();
    }

    internal static bool Accepts(JsonElement payload, IDurableResultReader readers, string schema, string digest)
    {
        if (payload.ValueKind != JsonValueKind.Array) return false;
        var outcomes = payload.Deserialize(DurableDefaultJsonContext.Default.BatchOutputs);
        return !outcomes.IsDefault && outcomes.All((readers, schema, digest), static (state, item) =>
            item is not null && (item.Disposition != BatchDisposition.Succeeded ||
                state.readers.Accepts(state.schema, state.digest, item.Value)));
    }

    /// <summary>
    /// Settles a batch group after its outcome is recorded on its carrier intent in the same transaction (task 4.1 step
    /// (v-e)). The settlement is one call of the kernel owner (<see cref="WorkflowKernel.SettleBatchGroupAsync"/>): it
    /// locks the carrier, the partition, the group and its members in one order, samples the database clock one time after
    /// the locks, and gives each member that was pending one closed result. A group that was settled before is left as it
    /// is. A stale claim or a group that does not match the outcome writes nothing and rolls the transaction back.
    /// </summary>
    /// <param name="context">The transaction that recorded the outcome.</param>
    /// <param name="visit">The visit of the group.</param>
    /// <param name="kind">The outcome kind that the transaction recorded.</param>
    /// <param name="payload">The result of the handler, or null.</param>
    /// <param name="token">The cancellation token.</param>
    /// <returns>The settlement.</returns>
    internal static async Task<WorkflowKernel.BatchGroupSettlement> SettleAsync(WorkflowTransactionContext context, WorkflowVisitDocument visit,
        AllocationOutcomeKind kind, JsonElement? payload, CancellationToken token)
    {
        var group = await Supervisor.SqlSupervisorAndBatchStore.LoadBatchGroupAsync(context, visit.Id, token) ??
            throw new InvalidOperationException("Missing group for this batch.");
        var results = kind == AllocationOutcomeKind.Succeeded && payload is { ValueKind: JsonValueKind.Array } value
            ? value.Deserialize(DurableDefaultJsonContext.Default.BatchOutputs) : default;
        var retryId = Guid.NewGuid();
        var retry = new WorkflowBatchGroup(retryId, group.Budget, group.Partition, group.Key, group.Policy,
            VisitFor(group.Template, retryId), [], 0, default)
        {
            Parent = group.Id, CanReplay = group.CanReplay, Open = false, Reason = BatchFlushReason.Retry,
        };
        var retention = group.Template.Route.Limits.ReceiptRetention;
        var claim = new WorkflowKernel.BatchGroupClaim(visit.Visit.Intent.Address,
            WorkflowKernel.CarrierWorkId.From(visit.Visit.WorkId ?? Guid.Empty), kind);
        var settled = await WorkflowKernel.SettleBatchGroupAsync(context.Transaction, Supervisor.SqlSupervisorAndBatchStore.SchemaOf(context),
            claim, results, retryId, JsonSerializer.Serialize(retry, DurableDefaultJsonContext.Default.WorkflowBatchGroup),
            retention, token);
        switch (settled.Code)
        {
            case WorkflowKernel.BatchSettleCode.Applied:
                await context.ObserveWriteAsync("batch-settled", token);
                return settled;
            case WorkflowKernel.BatchSettleCode.AlreadySettled:
                return settled;
            case WorkflowKernel.BatchSettleCode.Stale:
            case WorkflowKernel.BatchSettleCode.Mismatch:
                throw new InvalidOperationException("The allocator outcome does not match this batch.");
            default:
                throw new InvalidOperationException($"Unknown batch settlement code {settled.Code}.");
        }
    }
}
