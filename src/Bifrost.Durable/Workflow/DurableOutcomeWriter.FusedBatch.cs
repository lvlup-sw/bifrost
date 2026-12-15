// =============================================================================
// <copyright file="DurableOutcomeWriter.FusedBatch.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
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
    WorkflowVisitDocument? PreloadedVisit = null,
    AllocatorCarrier? Carrier = null);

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
            WorkflowActivationStore.RecordLoadVisitsSelect();
            if (await context.Documents.LoadAsync<WorkflowVisitDocument>(missingVisitIds[0], cancellationToken) is { } singleVisit)
            {
                visitById[singleVisit.Id] = singleVisit;
            }
        }
        else if (missingVisitIds is { Count: > 1 })
        {
            WorkflowActivationStore.RecordLoadVisitsSelect();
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
                item.Carrier is { } carrier ? item.Address with { InvocationId = carrier.InvocationId } : item.Address,
                item.Carrier?.WorkId ?? item.WorkId,
                item.LeaseId,
                item.Outcome.Kind,
                digest,
                item.Outcome.Reason));
        }

        if (batchEntries.Count > 0)
        {
            await this.CarryDirectSuccessorsAsync(context, items, visitById, batchIndices, batchEntries, hasResults, results, cancellationToken);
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
                var directCollector = new List<PendingDirectSuccessor>(fusable.Count);
                string schema = transactions.DocumentStore.Options.DatabaseSchemaName;
                bool cursorReady = WorkflowActivationStore.IsCursorTableReady(transactions.DataSource, schema) ||
                    WorkflowActivationStore.IsCursorTableReady(transactions.DocumentStore);

                List<(int FusableIndex, ResidentContinuationSnapshot Resident, ResidentFastPlanResult Plan)>? plannedResidents = null;
                List<FencedCursorCasEntry>? casEntries = null;
                List<(int FusableIndex, ImmutableArray<WorkflowVisitDocument> PriorDeferred, bool CurrentVisitElided)>? authoritativeFallbacks = null;

                for (int i = 0; i < fusable.Count; i++)
                {
                    var f = fusable[i];
                    ResidentContinuationSnapshot resident = default;
                    bool hasResident = cursorReady &&
                        WorkflowActivationStore.TryTakeResidentContinuation(
                            transactions.DocumentStore,
                            f.Notice.Address.InvocationId,
                            out resident);
                    bool reconstructedElided = !hasResident &&
                        WorkflowActivationStore.TryConsumeReconstructedElidedVisit(
                            transactions.DocumentStore,
                            f.Notice.Address.InvocationId);

                    if (hasResident)
                    {
                        var plan = await f.Coordinator.TryPlanResidentFastContinuationAsync(
                            context,
                            resident,
                            f.Visit,
                            f.ActiveGeneration,
                            f.Notice,
                            f.Receipt,
                            f.VerifiedOutcome,
                            cancellationToken);
                        if (plan is not null)
                        {
                            (plannedResidents ??= new(fusable.Count)).Add((i, resident, plan));
                            (casEntries ??= new(fusable.Count)).Add(new FencedCursorCasEntry(
                                plan.ExpectedRun.Id,
                                plan.ExpectedRun.Run.Generation,
                                plan.ExpectedRun.Revision,
                                plan.AdvancedRun));
                            continue;
                        }
                    }

                    ImmutableArray<WorkflowVisitDocument> priorDeferred = hasResident && !resident.DeferredVisits.IsDefault
                        ? resident.DeferredVisits
                        : ImmutableArray<WorkflowVisitDocument>.Empty;
                    bool currentElided = (hasResident && resident.CurrentVisitElided) || reconstructedElided;
                    (authoritativeFallbacks ??= new(fusable.Count)).Add((i, priorDeferred, currentElided));
                }

                if (casEntries is { Count: > 0 } && plannedResidents is not null)
                {
                    var confirmedIds = await WorkflowActivationStore.TryApplyFencedCursorBatchAsync(
                        context.Transaction,
                        schema,
                        casEntries,
                        cancellationToken);

                    for (int p = 0; p < plannedResidents.Count; p++)
                    {
                        var (fusableIdx, resident, plan) = plannedResidents[p];
                        if (confirmedIds.Contains(plan.ExpectedRun.Id))
                        {
                            if (plan.DirectSuccessor is { } successor)
                            {
                                directCollector.Add(successor);
                            }
                            else if (plan.CommitTerminalSideEffectsAsync is { } commitTerminal)
                            {
                                await commitTerminal(context, cancellationToken);
                            }
                        }
                        else
                        {
                            WorkflowActivationStore.RecordCursorCasMissFallback();
                            ImmutableArray<WorkflowVisitDocument> priorDeferred = resident.DeferredVisits.IsDefault
                                ? ImmutableArray<WorkflowVisitDocument>.Empty
                                : resident.DeferredVisits;
                            (authoritativeFallbacks ??= new(fusable.Count)).Add((fusableIdx, priorDeferred, resident.CurrentVisitElided));
                        }
                    }
                }

                if (authoritativeFallbacks is { Count: > 0 })
                {
                    var distinctRunIds = new HashSet<Guid>(authoritativeFallbacks.Count);
                    for (int i = 0; i < authoritativeFallbacks.Count; i++)
                    {
                        var f = fusable[authoritativeFallbacks[i].FusableIndex];
                        distinctRunIds.Add(WorkflowRunDocument.Key(f.Visit.Visit.Intent.Run));
                    }

                    var runById = await WorkflowActivationStore.LoadRunsWithCursorBatchAsync(
                        context,
                        transactions.DataSource,
                        transactions.DocumentStore,
                        distinctRunIds,
                        cancellationToken);

                    context.BatchDirectLeaseCollector = directCollector;
                    try
                    {
                        for (int i = 0; i < authoritativeFallbacks.Count; i++)
                        {
                            var (fusableIdx, priorDeferred, currentVisitElided) = authoritativeFallbacks[i];
                            var f = fusable[fusableIdx];
                            runById.TryGetValue(WorkflowRunDocument.Key(f.Visit.Visit.Intent.Run), out var preloadedRun);

                            ImmutableArray<WorkflowVisitDocument> carryDeferred = priorDeferred;
                            if (currentVisitElided &&
                                transactions.FastPathEnabled &&
                                f.Receipt.Outcome.Kind != AllocationOutcomeKind.ReviewRequired &&
                                f.Visit.Origin is null &&
                                f.Visit.ForkArm is null &&
                                f.Visit.CompensationOf is null &&
                                transactions.DirectStepHub?.IsDirectPool(f.Visit.Route.Pool) == true)
                            {
                                var completedCurrent = f.Visit with
                                {
                                    Visit = f.Visit.Visit with
                                    {
                                        Phase = DispatchPhase.Completed,
                                        LastOutcomeRevision = Math.Max(f.Visit.Visit.LastOutcomeRevision, f.Receipt.Revision),
                                    },
                                };
                                carryDeferred = carryDeferred.Add(completedCurrent);
                            }

                            await f.Coordinator.ResumeInOutcomeTransactionAsync(
                                context,
                                f.Visit,
                                f.ActiveGeneration,
                                f.Notice,
                                f.Receipt,
                                f.VerifiedOutcome,
                                cancellationToken,
                                preloadedRun,
                                carryDeferred);
                        }
                    }
                    finally
                    {
                        context.BatchDirectLeaseCollector = null;
                    }
                }

                if (directCollector.Count > 0)
                {
                    await fusable[0].Coordinator.FlushDirectLeaseBatchAsync(context, directCollector, freedSlots, cancellationToken);
                }
            }

            foreach (var ((pool, _), remainingFreed) in freedSlots)
            {
                if (remainingFreed > 0)
                {
                    context.StagePoolWake(pool);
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

    // Hands each sequential direct step's successor the run's carrier allocator row instead of completing this step's row and
    // leasing a new one: only the run cursor moves, so the pool counters and allocator indexes see no write. Items it hands
    // off leave the batch; everything else, and any hand-off the fenced cursor update refuses, settles through the allocator.
    private async Task CarryDirectSuccessorsAsync(
        WorkflowTransactionContext context,
        IReadOnlyList<FastBatchLeaseCompletion> items,
        Dictionary<Guid, WorkflowVisitDocument> visitById,
        List<int> batchIndices,
        List<CompleteLeaseBatchEntry> batchEntries,
        bool[] hasResults,
        OutcomeResult[] results,
        CancellationToken cancellationToken)
    {
        if (!transactions.FastPathEnabled ||
            transactions.DirectStepHub is not { } hub ||
            transactions.EagerBridge is not { } bridge ||
            this.TryGetFusedCoordinator() is not { } coordinator)
        {
            return;
        }

        var store = transactions.DocumentStore;
        string schema = store.Options.DatabaseSchemaName;
        if (!(WorkflowActivationStore.IsCursorTableReady(transactions.DataSource, schema) || WorkflowActivationStore.IsCursorTableReady(store)) ||
            !await WorkflowActivationStore.EnsureCarrierCursorReadyAsync(transactions.DataSource, context.Transaction, schema, cancellationToken))
        {
            return;
        }

        var now = transactions.Clock.GetUtcNow();
        List<CarriedStep>? carried = null;
        for (int b = 0; b < batchEntries.Count; b++)
        {
            var entry = batchEntries[b];
            int idx = batchIndices[b];
            var item = items[idx];
            if (entry.OutcomeKind != AllocationOutcomeKind.Succeeded ||
                !visitById.TryGetValue(item.Address.InvocationId, out var visit) ||
                !IsCarriable(visit) ||
                !bridge.CanFuseContinuation(visit.Visit.Intent.Run) ||
                !hub.IsDirectPool(visit.Route.Pool) ||
                !WorkflowActivationStore.TryTakeResidentContinuation(store, item.Address.InvocationId, out var resident))
            {
                continue;
            }

            var receipt = new AllocationOutcomeReceipt(1, new AllocationOutcome(entry.OutcomeKind, entry.ResultReference, entry.Reason), now);
            var notice = new OutcomeNotification(item.Address, item.WorkId, receipt.Revision);
            var plan = await coordinator.TryPlanResidentFastContinuationAsync(
                context,
                resident,
                visit,
                item.Address.Generation,
                notice,
                receipt,
                BuildVerifiedOutcome(notice, receipt, visit.Visit.Intent.ResultSchema, item.Result),
                cancellationToken);
            bool handOff = plan?.DirectSuccessor is { } successor && CanCarry(visit, successor.Visit, now);
            bool settle = plan is { DirectSuccessor: null, CommitTerminalSideEffectsAsync: not null } && transactions.StartBatch is not null;
            if (!handOff && !settle)
            {
                WorkflowActivationStore.StageResidentContinuation(store, item.Address.InvocationId, resident);
                continue;
            }

            (carried ??= new(batchEntries.Count)).Add(new CarriedStep(
                b, idx, resident, plan!, handOff ? plan!.DirectSuccessor : null, receipt, handOff ? Guid.CreateVersion7() : null));
        }

        if (carried is null)
        {
            return;
        }

        var cursorEntries = new List<CarriedCursorEntry>(carried.Count);
        for (int i = 0; i < carried.Count; i++)
        {
            var step = carried[i];
            var item = items[step.ItemIndex];
            var carrier = item.Carrier ?? new AllocatorCarrier(item.Address.InvocationId, item.WorkId);
            var request = step.Successor is { } next ? DurableDispatchRoutes.Request(next.Visit) : null;
            cursorEntries.Add(new CarriedCursorEntry(
                step.Plan.ExpectedRun.Id,
                item.Address.Tenant,
                item.Address.Scope,
                step.Plan.ExpectedRun.Run.Generation,
                step.Plan.ExpectedRun.Revision,
                step.Plan.AdvancedRun,
                carrier.WorkId,
                item.LeaseId,
                step.StepWorkId,
                request?.Payload,
                request?.OperationKey,
                request?.Deadline));
        }

        var moved = await WorkflowActivationStore.TryApplyCarriedCursorBatchAsync(context.Transaction, schema, cursorEntries, cancellationToken);
        var handed = new List<int>(carried.Count);
        for (int i = 0; i < carried.Count; i++)
        {
            var step = carried[i];
            var item = items[step.ItemIndex];
            if (!moved.Contains(step.Plan.ExpectedRun.Id))
            {
                WorkflowActivationStore.StageResidentContinuation(store, item.Address.InvocationId, step.Resident);
                continue;
            }

            handed.Add(step.BatchPosition);
            results[step.ItemIndex] = new OutcomeResult(OutcomeStatus.Applied, step.Receipt);
            var intent = visitById[item.Address.InvocationId].Visit.Intent;
            if (hasResults[step.ItemIndex] && item.Result is not null)
            {
                context.Documents.Insert(new WorkflowResultDocument(
                    WorkflowResultDocument.Key(item.WorkId, step.Receipt.Revision),
                    item.Address,
                    intent.Run.ActivationId!,
                    intent.ResultSchema,
                    batchEntries[step.BatchPosition].ResultReference!,
                    string.Empty)
                {
                    Payload = item.Result.Value.Clone(),
                });
            }

            var carrier = item.Carrier ?? new AllocatorCarrier(item.Address.InvocationId, item.WorkId);
            if (step.Successor is { } successor)
            {
                coordinator.StageDirectLeasedVisit(
                    context,
                    successor.Visit,
                    step.StepWorkId!.Value,
                    item.LeaseId,
                    now,
                    successor.NextResidentRun,
                    successor.PriorDeferredVisits,
                    carrier);
                continue;
            }

            await step.Plan.CommitTerminalSideEffectsAsync!(context, cancellationToken);
            var entry = batchEntries[step.BatchPosition];
            context.StageCarrierRelease(new CarrierRelease(
                entry with { Address = item.Address with { InvocationId = carrier.InvocationId }, WorkId = carrier.WorkId },
                visitById[item.Address.InvocationId].Route.Pool));
        }

        handed.Sort();
        for (int i = handed.Count - 1; i >= 0; i--)
        {
            batchEntries.RemoveAt(handed[i]);
            batchIndices.RemoveAt(handed[i]);
        }
    }

    private static bool IsCarriable(WorkflowVisitDocument visit) =>
        visit.Origin is null &&
        visit.ForkArm is null &&
        visit.CompensationOf is null &&
        visit.ExternalWork is null &&
        visit.FairnessKey is null;

    // The successor keeps the run's slot, so it must belong to the same pool and allocation class, carry no fairness key
    // and still be admissible now.
    private static bool CanCarry(WorkflowVisitDocument current, WorkflowVisitDocument successor, DateTimeOffset now)
    {
        if (!IsCarriable(successor) ||
            !string.Equals(successor.Route.Pool, current.Route.Pool, StringComparison.Ordinal) ||
            successor.Route.AllocationClass != current.Route.AllocationClass ||
            successor.Route.Limits.FirstInFirstOut)
        {
            return false;
        }

        var request = DurableDispatchRoutes.Request(successor);
        return request.Deadline > now && request.LatestExternalAdmission >= now;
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

        var created = new DurableCoordinator(transactions, allocator, activations, routes, transactions.ScopedCompensationEvidence);
        this.fusedCoordinator = created;
        return created;
    }

    private readonly record struct CarriedStep(
        int BatchPosition,
        int ItemIndex,
        ResidentContinuationSnapshot Resident,
        ResidentFastPlanResult Plan,
        PendingDirectSuccessor? Successor,
        AllocationOutcomeReceipt Receipt,
        Guid? StepWorkId);

    private readonly record struct FusableAppliedOutcome(
        DurableCoordinator Coordinator,
        WorkflowVisitDocument Visit,
        long ActiveGeneration,
        OutcomeNotification Notice,
        AllocationOutcomeReceipt Receipt,
        CommittedDispatchOutcome VerifiedOutcome);
}
