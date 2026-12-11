// =============================================================================
// <copyright file="DurableOutcomeWriter.FusedBatch.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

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
    // One fused continuation runs per run. A second outcome of the same run, such as another fork arm, resumes through
    // the queued coordinator after commit, so it sees the run revision that the first continuation wrote.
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
                await this.RequiresInferenceAsync(context, visit, cancellationToken))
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
            var fusable = new List<FusableAppliedOutcome>(batchEntries.Count);
            HashSet<Guid>? fusedRuns = null;
            var freedSlots = new Dictionary<(string Pool, string Tenant), int>(batchEntries.Count);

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
                var slotKey = (visit.Route.Pool, item.Address.Tenant);
                freedSlots[slotKey] = freedSlots.GetValueOrDefault(slotKey) + 1;
                var intent = visit.Visit.Intent;
                var appliedOutcome = new AllocationOutcome(entry.OutcomeKind, entry.ResultReference, entry.Reason);
                var receipt = new AllocationOutcomeReceipt(revision, appliedOutcome, row.RecordedAt);
                var outcomeResult = new OutcomeResult(OutcomeStatus.Applied, receipt);
                results[idx] = outcomeResult;

                if (entry.OutcomeKind == AllocationOutcomeKind.Succeeded && hasResults[idx] && item.Result is not null)
                {
                    context.Documents.Insert(WorkflowResultDocument.ForResult(
                        WorkflowResultDocument.Key(item.WorkId, revision),
                        item.Address,
                        intent.Run.ActivationId!,
                        intent.ResultSchema,
                        entry.ResultReference!,
                        item.Result.Value));
                }

                long activeGeneration = row.ActiveGeneration ?? item.Address.Generation;
                if (activeGeneration == item.Address.Generation && transactions.CapacityWakes is { } wakes)
                {
                    await wakes.NotifyAsync(context, visit, item.WorkId, this.dispatcher, allocator, transactions.RefillSlot, cancellationToken);
                }

                if (visit.Origin is not null)
                {
                    var phase = entry.OutcomeKind == AllocationOutcomeKind.ReviewRequired
                        ? DispatchPhase.AwaitingReview
                        : DispatchPhase.Completed;
                    context.Documents.Store(visit with { Visit = visit.Visit with { Phase = phase, LastOutcomeRevision = revision } });
                    continue;
                }

                var notice = new OutcomeNotification(item.Address, item.WorkId, revision);
                if (transactions.EagerBridge?.CanFuseContinuation(intent.Run) == true &&
                    (fusedRuns ??= []).Add(WorkflowRunDocument.Key(intent.Run)) &&
                    this.TryGetFusedCoordinator() is { } coordinator)
                {
                    fusable.Add(new FusableAppliedOutcome(
                        coordinator,
                        visit,
                        activeGeneration,
                        notice,
                        receipt,
                        BuildVerifiedOutcome(notice, receipt, intent.ResultSchema, item.Result)));
                }
                else
                {
                    await context.SendTracedAsync(new DurableOutcomeMessage(notice));
                    if (transactions.EagerBridge?.CanEagerResume(intent.Run) == true)
                    {
                        context.StageEagerOutcomeResume(notice);
                    }
                }
            }

            if (fusable.Count > 0)
            {
                var distinctRunIds = new HashSet<Guid>(fusable.Count);
                for (int i = 0; i < fusable.Count; i++)
                {
                    distinctRunIds.Add(WorkflowRunDocument.Key(fusable[i].Visit.Visit.Intent.Run));
                }

                var runById = await WorkflowActivationStore.LoadRunsWithCursorBatchAsync(
                    context,
                    transactions.DataSource,
                    transactions.DocumentStore,
                    distinctRunIds,
                    cancellationToken);

                var directCollector = new List<PendingDirectSuccessor>(fusable.Count);
                context.BatchDirectLeaseCollector = directCollector;
                try
                {
                    for (int i = 0; i < fusable.Count; i++)
                    {
                        var f = fusable[i];
                        runById.TryGetValue(WorkflowRunDocument.Key(f.Visit.Visit.Intent.Run), out var preloadedRun);
                        await f.Coordinator.ResumeInOutcomeTransactionAsync(
                            context,
                            f.Visit,
                            f.ActiveGeneration,
                            f.Notice,
                            f.Receipt,
                            f.VerifiedOutcome,
                            cancellationToken,
                            preloadedRun);
                    }
                }
                finally
                {
                    context.BatchDirectLeaseCollector = null;
                }

                if (directCollector.Count > 0)
                {
                    await fusable[0].Coordinator.FlushDirectLeaseBatchAsync(context, directCollector, freedSlots, cancellationToken);
                }
            }
        }

        for (int f = 0; f < fallbackIndices.Count; f++)
        {
            int idx = fallbackIndices[f];
            results[idx] = await items[idx].FallbackStage(context, cancellationToken);
        }

        return [.. results];
    }

    private static CommittedDispatchOutcome BuildVerifiedOutcome(
        OutcomeNotification notice,
        AllocationOutcomeReceipt receipt,
        string resultSchema,
        DurableTypedResult? result)
    {
        if (receipt.Outcome.Kind == AllocationOutcomeKind.Succeeded)
        {
            return new CommittedDispatchOutcome(notice, EdgeKind.Success, resultSchema, result!.Value.Clone());
        }

        var edge = receipt.Outcome.Kind switch
        {
            AllocationOutcomeKind.Failed => EdgeKind.Failure,
            AllocationOutcomeKind.Cancelled => EdgeKind.Cancelled,
            AllocationOutcomeKind.Superseded => EdgeKind.Superseded,
            AllocationOutcomeKind.ReviewRequired => EdgeKind.ReviewRequired,
            _ => throw new InvalidOperationException("The allocation outcome is unrecognized."),
        };
        return new CommittedDispatchOutcome(notice, edge, Detail: receipt.Outcome.Reason);
    }

    private DurableCoordinator? TryGetFusedCoordinator()
    {
        if (this.fusedCoordinator is { } cached)
        {
            return cached;
        }

        if (activations is null || transactions.DispatchRoutes is not { } routes)
        {
            return null;
        }

        var created = new DurableCoordinator(transactions, allocator, activations, routes, transactions.CompensationEvidence);
        this.fusedCoordinator = created;
        return created;
    }

    private readonly record struct FusableAppliedOutcome(
        DurableCoordinator Coordinator,
        WorkflowVisitDocument Visit,
        long ActiveGeneration,
        OutcomeNotification Notice,
        AllocationOutcomeReceipt Receipt,
        CommittedDispatchOutcome VerifiedOutcome);
}
