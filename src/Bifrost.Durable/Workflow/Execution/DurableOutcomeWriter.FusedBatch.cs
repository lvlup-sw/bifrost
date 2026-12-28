// =============================================================================
// <copyright file="DurableOutcomeWriter.FusedBatch.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

internal sealed record FastBatchLeaseCompletion(
    DurableOutcomeWriter Writer,
    DispatchAddress Address,
    Guid WorkId,
    Guid LeaseId,
    AllocationOutcome Outcome,
    DurableTypedResult? Result,
    Func<WorkflowTransactionContext, CancellationToken, Task<OutcomeResult>> FallbackStage,
    WorkflowVisitDocument? PreloadedVisit = null);

public sealed partial class DurableOutcomeWriter
{
    internal async Task<List<OutcomeResult>> CompleteFastBatchInTransactionAsync(
        WorkflowTransactionContext context,
        IReadOnlyList<FastBatchLeaseCompletion> items,
        CancellationToken cancellationToken)
    {
        int count = items.Count;
        var results = new OutcomeResult[count];
        var visitById = new Dictionary<Guid, WorkflowVisitDocument>(count);
        List<Guid>? missingVisitIds = null;
        for (int i = 0; i < count; i++)
        {
            var item = items[i];
            if (item.PreloadedVisit is { } preloaded && preloaded.Id == item.Address.InvocationId)
            {
                visitById[preloaded.Id] = preloaded;
            }
            else
            {
                (missingVisitIds ??= []).Add(item.Address.InvocationId);
            }
        }

        if (missingVisitIds is { Count: 1 })
        {
            if (await context.Documents.LoadAsync<WorkflowVisitDocument>(missingVisitIds[0], cancellationToken) is { } singleVisit)
            {
                visitById[singleVisit.Id] = singleVisit;
            }
        }
        else if (missingVisitIds is { Count: > 1 })
        {
            var visits = await context.Documents.LoadManyAsync<WorkflowVisitDocument>(cancellationToken, missingVisitIds);
            foreach (var visit in visits)
            {
                visitById[visit.Id] = visit;
            }
        }

        var batchEntries = new List<CompleteLeaseBatchEntry>(count);
        var batchIndices = new List<int>(count);
        var hasResults = new bool[count];
        var fallbackIndices = new List<int>();

        for (int i = 0; i < count; i++)
        {
            var item = items[i];
            if (!visitById.TryGetValue(item.Address.InvocationId, out var visit) ||
                visit.Visit.Intent.Address != item.Address ||
                (visit.Visit.WorkId is not null && visit.Visit.WorkId != item.WorkId) ||
                (item.Outcome.Kind != AllocationOutcomeKind.Succeeded && string.IsNullOrWhiteSpace(item.Outcome.Reason)))
            {
                fallbackIndices.Add(i);
                continue;
            }

            if (visit.Visit.WorkId is null)
            {
                visit = visit with
                {
                    Visit = visit.Visit with { Phase = DispatchPhase.AwaitingOutcome, WorkId = item.WorkId },
                    WakeAt = null,
                    WakeToken = null,
                    CapacityRetry = false,
                };
                visitById[visit.Id] = visit;
            }

            if (item.Outcome.Kind == AllocationOutcomeKind.Succeeded &&
                this.RequiresInference(visit))
            {
                results[i] = new OutcomeResult(OutcomeStatus.Conflict);
                continue;
            }

            bool hasResult = item.Writer.ValidateAndDigestResult(visit.Visit.Intent, item.Outcome, item.Result, out string? digest);
            hasResults[i] = hasResult;
            batchIndices.Add(i);
            batchEntries.Add(new CompleteLeaseBatchEntry(
                item.Address,
                item.WorkId,
                item.LeaseId,
                item.Outcome.Kind,
                digest,
                item.Outcome.Reason));
        }

        if (batchEntries.Count > 0)
        {
            var batchRows = await PostgresAllocator.CompleteLeaseBatchAsync(context.Transaction, batchEntries, cancellationToken);
            var freedPools = new HashSet<string>(StringComparer.Ordinal);

            for (int b = 0; b < batchEntries.Count; b++)
            {
                int idx = batchIndices[b];
                var row = batchRows[b];
                if (row.AppliedRevision is not { } revision)
                {
                    fallbackIndices.Add(idx);
                    continue;
                }

                var item = items[idx];
                var entry = batchEntries[b];
                var visit = visitById[item.Address.InvocationId];
                freedPools.Add(visit.Route.Pool);
                var intent = visit.Visit.Intent;
                var appliedOutcome = new AllocationOutcome(entry.OutcomeKind, entry.ResultReference, entry.Reason);
                var receipt = new AllocationOutcomeReceipt(revision, appliedOutcome, row.RecordedAt);
                var outcomeResult = new OutcomeResult(OutcomeStatus.Applied, receipt);
                results[idx] = outcomeResult;

                ProcessBatchEntries(context, hasResults, idx, revision, item, entry, intent);

                long activeGeneration = row.ActiveGeneration ?? item.Address.Generation;
                await ProcessBatchEntriesAsync(context, cancellationToken, item, visit, activeGeneration, transactions, allocator);

                if (visit.Origin is null)
                {
                    continue;
                }

                await CompleteStandaloneAsync(context, visit, receipt, item.Result, cancellationToken);
                continue;
            }

            foreach (string pool in freedPools)
            {
                context.StagePoolWake(pool);
            }
        }

        for (int f = 0; f < fallbackIndices.Count; f++)
        {
            int idx = fallbackIndices[f];
            results[idx] = await items[idx].FallbackStage(context, cancellationToken);
        }

        return [.. results];

        static void ProcessBatchEntries(
            WorkflowTransactionContext context,
            bool[] hasResults,
            int idx,
            long revision,
            FastBatchLeaseCompletion item,
            CompleteLeaseBatchEntry entry,
            DispatchIntent intent)
        {
            if (!(entry.OutcomeKind == AllocationOutcomeKind.Succeeded && hasResults[idx] && item.Result is not null))
            {
                return;
            }

            var activationId = intent.Run.ActivationId
                ?? throw new InvalidOperationException("Fused batch completion missing ActivationId.");
            var resultReference = entry.ResultReference
                ?? throw new InvalidOperationException("Succeeded fused batch completion missing ResultReference.");
            context.Documents.Insert(WorkflowResultDocument.ForResult(
                WorkflowResultDocument.Key(item.WorkId, revision),
                item.Address,
                activationId,
                intent.ResultSchema,
                resultReference,
                item.Result.Value));
        }

        async ValueTask ProcessBatchEntriesAsync(
            WorkflowTransactionContext context,
            CancellationToken cancellationToken,
            FastBatchLeaseCompletion item,
            WorkflowVisitDocument visit,
            long activeGeneration,
            WorkflowTransactions transactions,
            PostgresAllocator allocator)
        {
            if (activeGeneration == item.Address.Generation && transactions.CapacityWakes is { } wakes)
            {
                await wakes.NotifyAsync(context, visit, item.WorkId, this.dispatcher, allocator, transactions.RefillSlot, cancellationToken);
            }
        }
    }
}
