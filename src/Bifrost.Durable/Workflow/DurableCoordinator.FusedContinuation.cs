// =============================================================================
// <copyright file="DurableCoordinator.FusedContinuation.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

internal readonly record struct PendingDirectSuccessor(
    WorkflowVisitDocument Visit,
    DateTimeOffset RecordedAt,
    TimeSpan LeaseDuration,
    WorkflowRunDocument? NextResidentRun = null,
    ImmutableArray<WorkflowVisitDocument> PriorDeferredVisits = default);

internal sealed record ResidentFastPlanResult(
    WorkflowRunDocument ExpectedRun,
    WorkflowRunDocument AdvancedRun,
    WorkflowVisitDocument CompletedVisit,
    ImmutableArray<WorkflowVisitDocument> DeferredVisitsToCarryOrFlush,
    PendingDirectSuccessor? DirectSuccessor,
    Func<WorkflowTransactionContext, CancellationToken, Task>? CommitTerminalSideEffectsAsync);

public sealed partial class DurableCoordinator
{
    internal async ValueTask<ResidentFastPlanResult?> TryPlanResidentFastContinuationAsync(
        WorkflowTransactionContext context,
        ResidentContinuationSnapshot resident,
        WorkflowVisitDocument document,
        long activeGeneration,
        OutcomeNotification notice,
        AllocationOutcomeReceipt receipt,
        CommittedDispatchOutcome verifiedOutcome,
        CancellationToken cancellationToken)
    {
        if (!transactions.FastPathEnabled ||
            context.RecordHistory ||
            activeGeneration != notice.Address.Generation ||
            document.Origin is not null ||
            document.ForkArm is not null ||
            document.CompensationOf is not null)
        {
            return null;
        }

        var run = resident.Run;
        var visit = document.Visit;
        if (run.TerminalOutcome is not null ||
            run.Rollback is not null ||
            !run.CompletedVisits.IsEmpty ||
            run.Run != visit.Intent.Run ||
            run.CurrentInvocation != notice.Address.InvocationId ||
            run.CursorId != visit.Intent.CursorId ||
            run.NextNode != visit.Intent.Node ||
            notice.Revision <= visit.LastOutcomeRevision ||
            visit.Phase == DispatchPhase.Completed)
        {
            return null;
        }

        var execution = this.RestoreExecution(run, receipt.RecordedAt);
        var updatedRun = await this.TryRecordCompletedVisitAsync(
            context,
            run,
            document,
            execution,
            verifiedOutcome,
            notice.Revision,
            cancellationToken);
        if (!updatedRun.CompletedVisits.IsEmpty)
        {
            return null;
        }

        var decision = execution.Planner.Plan(
            notice,
            new ContinuationObservation(run.Revision, activeGeneration, visit, run.State, receipt.Revision, verifiedOutcome));
        if (decision.Mutation is not { } mutation ||
            mutation.After.Phase != DispatchPhase.Completed)
        {
            return null;
        }

        var completedVisit = document with { Visit = mutation.After };
        ImmutableArray<WorkflowVisitDocument> nextDeferred = resident.DeferredVisits.IsDefault
            ? ImmutableArray<WorkflowVisitDocument>.Empty
            : resident.DeferredVisits;
        if (resident.CurrentVisitElided)
        {
            nextDeferred = nextDeferred.Add(completedVisit);
        }

        var cursor = ResolveCursor(execution, mutation.NextNode, mutation.State, run.LoopIterations, stateAlreadyCloned: true);
        if (cursor.Node is null)
        {
            var terminalEntry = new CursorEntry(cursor, CursorId: null, ArmTerminals: ImmutableArray<Cursor>.Empty);
            var terminalRun = run with
            {
                State = cursor.State,
                Revision = checked(run.Revision + 1),
                CurrentInvocation = null,
                NextNode = null,
                CursorId = null,
                LoopIterations = cursor.Iterations,
                TerminalOutcome = verifiedOutcome.Kind,
                LastTerminalInvocation = document.Id,
            };

            return new ResidentFastPlanResult(
                ExpectedRun: run,
                AdvancedRun: terminalRun,
                CompletedVisit: completedVisit,
                DeferredVisitsToCarryOrFlush: nextDeferred,
                DirectSuccessor: null,
                CommitTerminalSideEffectsAsync: async (txCtx, ct) =>
                {
                    txCtx.Documents.Store(terminalRun);
                    for (int i = 0; i < nextDeferred.Length; i++)
                    {
                        txCtx.Documents.Insert(nextDeferred[i]);
                    }

                    await StoreTerminalChildAsync(txCtx, terminalRun, receipt.RecordedAt, ct);
                    await this.StageTerminalAsync(txCtx, execution, terminalEntry, terminalRun, ct, dispatch: verifiedOutcome.Notification);
                });
        }

        if (!execution.Table.Nodes.TryGetValue(cursor.Node, out var nextNodeDef) ||
            nextNodeDef.Kind != NodeKind.Dispatch ||
            transactions.DirectStepHub is not { } hub)
        {
            return null;
        }

        Guid nextCursorId = mutation.NextCursorId ?? Guid.NewGuid();
        var nextIntent = mutation.NextIntent ?? Prepare(execution, run.Run, cursor, nextCursorId);
        if (nextIntent is null)
        {
            return null;
        }

        var nextVisit = routes.CreateVisit(nextIntent, arm: null, workClass: execution.WorkClass);
        if (nextVisit.Route.Limits.ContinuationBurst > 0) nextVisit = nextVisit with { IsContinuation = true };
        if (nextVisit.Route.Limits.FirstInFirstOut ||
            !hub.TryGetDirectLeaseDuration(nextVisit, out var directLeaseDuration))
        {
            return null;
        }

        var advancedRun = run with
        {
            State = cursor.State,
            Revision = checked(run.Revision + 1),
            CurrentInvocation = nextIntent.InvocationId,
            NextNode = cursor.Node,
            CursorId = nextCursorId,
            LoopIterations = cursor.Iterations,
            TerminalOutcome = null,
            LastTerminalInvocation = null,
        };

        var directSuccessor = new PendingDirectSuccessor(
            nextVisit,
            receipt.RecordedAt,
            directLeaseDuration,
            NextResidentRun: advancedRun,
            PriorDeferredVisits: nextDeferred);

        return new ResidentFastPlanResult(
            ExpectedRun: run,
            AdvancedRun: advancedRun,
            CompletedVisit: completedVisit,
            DeferredVisitsToCarryOrFlush: nextDeferred,
            DirectSuccessor: directSuccessor,
            CommitTerminalSideEffectsAsync: null);
    }

    internal async Task<ContinuationDecision> ResumeInOutcomeTransactionAsync(
        WorkflowTransactionContext context,
        WorkflowVisitDocument document,
        long activeGeneration,
        OutcomeNotification notice,
        AllocationOutcomeReceipt receipt,
        CommittedDispatchOutcome verifiedOutcome,
        CancellationToken cancellationToken,
        WorkflowRunDocument? preloadedRun = null,
        ImmutableArray<WorkflowVisitDocument> priorDeferredVisits = default)
    {
        var address = notice.Address;
        if (activeGeneration > address.Generation)
        {
            FlushDeferredVisitsToSession(context, priorDeferredVisits);
            return new ContinuationDecision(ContinuationDisposition.Superseded);
        }

        var visit = document.Visit;
        var run = preloadedRun
            ?? await WorkflowActivationStore.LoadRunWithCursorAsync(
                context,
                transactions.DataSource,
                transactions.DocumentStore,
                WorkflowRunDocument.Key(visit.Intent.Run),
                cancellationToken);
        if (run is null || run.Run != visit.Intent.Run)
        {
            FlushDeferredVisitsToSession(context, priorDeferredVisits);
            return Reconcile("The workflow generation is missing or does not match the visit.");
        }

        if (notice.Revision <= visit.LastOutcomeRevision || visit.Phase == DispatchPhase.Completed)
        {
            FlushDeferredVisitsToSession(context, priorDeferredVisits);
            return new ContinuationDecision(ContinuationDisposition.Ignored);
        }

        var execution = this.RestoreExecution(run, receipt.RecordedAt);
        if (document.CompensationOf is { } compTarget)
        {
            FlushDeferredVisitsToSession(context, priorDeferredVisits);
            return await this.ResumeCompensationVisitAsync(
                context, run, document, execution, compTarget, verifiedOutcome, receipt, cancellationToken);
        }

        if (document.ForkArm is { } arm)
        {
            FlushDeferredVisitsToSession(context, priorDeferredVisits);
            return await this.ResumeForkArmAsync(context, run, document, execution, arm, verifiedOutcome, receipt, cancellationToken);
        }

        if (run.CurrentInvocation != address.InvocationId || run.CursorId != visit.Intent.CursorId || run.NextNode != visit.Intent.Node)
        {
            FlushDeferredVisitsToSession(context, priorDeferredVisits);
            return Reconcile("The saved cursor is no longer bound to this visit.");
        }

        var decision = execution.Planner.Plan(
            notice,
            new ContinuationObservation(run.Revision, activeGeneration, visit, run.State, receipt.Revision, verifiedOutcome));
        if (decision.Mutation is not { } mutation)
        {
            FlushDeferredVisitsToSession(context, priorDeferredVisits);
            return decision;
        }

        int collectorBefore = context.BatchDirectLeaseCollector?.Count ?? 0;
        var applied = await this.StageContinuationAsync(context, run, document, execution, mutation, verifiedOutcome, receipt.RecordedAt, cancellationToken);
        if (context.BatchDirectLeaseCollector is { } collector &&
            collector.Count > collectorBefore &&
            applied.NextIntent is { } nextIntent &&
            applied.NextNode is { } nextNode &&
            run.Rollback is null &&
            run.CompletedVisits.IsEmpty)
        {
            int lastIdx = collector.Count - 1;
            var pending = collector[lastIdx];
            var stagedAdvanced = TryPeekStagedRunDocument(context, run.Id, checked(run.Revision + 1));
            if (pending.Visit.Id == nextIntent.InvocationId &&
                (stagedAdvanced is null || (stagedAdvanced.Rollback is null && stagedAdvanced.CompletedVisits.IsEmpty)))
            {
                var nextIterations = stagedAdvanced is not null
                    ? stagedAdvanced.LoopIterations
                    : mutation.NextNode is { } rawNext &&
                      execution.Table.Nodes.TryGetValue(rawNext, out var rawDef) &&
                      rawDef.Kind == NodeKind.Dispatch
                        ? run.LoopIterations
                        : ResolveCursor(execution, mutation.NextNode, mutation.State, run.LoopIterations).Iterations;
                var nextRunDoc = stagedAdvanced ?? run with
                {
                    State = applied.State,
                    Revision = checked(run.Revision + 1),
                    CurrentInvocation = nextIntent.InvocationId,
                    NextNode = nextNode,
                    CursorId = applied.NextCursorId,
                    LoopIterations = nextIterations,
                    TerminalOutcome = null,
                    LastTerminalInvocation = null,
                };
                collector[lastIdx] = pending with
                {
                    NextResidentRun = nextRunDoc,
                    PriorDeferredVisits = priorDeferredVisits,
                };
                return decision with { Mutation = applied };
            }
        }

        FlushDeferredVisitsToSession(context, priorDeferredVisits);
        return decision with { Mutation = applied };
    }

    private static WorkflowRunDocument? TryPeekStagedRunDocument(
        WorkflowTransactionContext context,
        Guid runId,
        long expectedRevision)
    {
        var cursors = context.TakeStagedRunCursors();
        if (cursors is not null)
        {
            WorkflowRunDocument? found = null;
            foreach (var (id, doc) in cursors)
            {
                context.StageRunCursorUpdate(doc);
                if (id == runId && doc.Revision == expectedRevision)
                {
                    found = doc;
                }
            }

            if (found is not null)
            {
                return found;
            }
        }

        if (context.Documents.PendingChanges is { } pendingChanges)
        {
            WorkflowRunDocument? updated = null;
            foreach (var doc in pendingChanges.UpdatesFor<WorkflowRunDocument>())
            {
                if (doc.Id == runId && doc.Revision == expectedRevision)
                {
                    updated = doc;
                }
            }

            return updated;
        }

        return null;
    }

    private static void FlushDeferredVisitsToSession(
        WorkflowTransactionContext context,
        ImmutableArray<WorkflowVisitDocument> deferredVisits)
    {
        if (deferredVisits.IsDefaultOrEmpty)
        {
            return;
        }

        for (int i = 0; i < deferredVisits.Length; i++)
        {
            context.Documents.Insert(deferredVisits[i]);
        }
    }

    internal async Task FlushDirectLeaseBatchAsync(
        WorkflowTransactionContext context,
        IReadOnlyList<PendingDirectSuccessor> items,
        Dictionary<(string Pool, string Tenant), int> freedSlots,
        CancellationToken cancellationToken)
    {
        if (items.Count == 0)
        {
            return;
        }

        var byPool = new SortedDictionary<string, List<PendingDirectSuccessor>>(StringComparer.Ordinal);
        var now = transactions.Clock.GetUtcNow();
        var fallbackList = new List<PendingDirectSuccessor>();
        for (int i = 0; i < items.Count; i++)
        {
            var item = items[i];
            var req = DurableDispatchRoutes.Request(item.Visit);
            var slotKey = (item.Visit.Route.Pool, req.Tenant);
            if (req.Deadline <= now ||
                req.LatestExternalAdmission < now ||
                !freedSlots.TryGetValue(slotKey, out int available) ||
                available <= 0)
            {
                fallbackList.Add(item);
                continue;
            }

            freedSlots[slotKey] = available - 1;
            if (!byPool.TryGetValue(item.Visit.Route.Pool, out var poolList))
            {
                poolList = [];
                byPool[item.Visit.Route.Pool] = poolList;
            }

            poolList.Add(item);
        }

        foreach (var (pool, poolItems) in byPool)
        {
            var sampleRoute = poolItems[0].Visit.Route;
            var candidates = new DirectLeaseCandidate[poolItems.Count];
            for (int i = 0; i < poolItems.Count; i++)
            {
                candidates[i] = new DirectLeaseCandidate(
                    DurableDispatchRoutes.Request(poolItems[i].Visit),
                    Guid.CreateVersion7(),
                    Guid.CreateVersion7());
            }

            var leased = await PostgresAllocator.HandOffFreedSlotsBatchAsync(
                context.Transaction,
                pool,
                sampleRoute.Pending,
                sampleRoute.Limits,
                poolItems[0].LeaseDuration,
                candidates,
                cancellationToken);

            for (int i = 0; i < poolItems.Count; i++)
            {
                if (leased.TryGetValue(i, out DateTimeOffset admittedAt))
                {
                    this.StageDirectLeasedVisit(
                        context,
                        poolItems[i].Visit,
                        candidates[i].WorkId,
                        candidates[i].LeaseId,
                        admittedAt,
                        poolItems[i].NextResidentRun,
                        poolItems[i].PriorDeferredVisits,
                        leaseExpiresAt: admittedAt + poolItems[0].LeaseDuration);
                }
                else
                {
                    fallbackList.Add(poolItems[i]);
                }
            }
        }

        for (int i = 0; i < fallbackList.Count; i++)
        {
            var fallback = fallbackList[i];
            FlushDeferredVisitsToSession(context, fallback.PriorDeferredVisits);
            var route = fallback.Visit.Route;
            var outcome = await allocator.RecordWorkflowIntentAsync(
                context.Transaction,
                DurableDispatchRoutes.Request(fallback.Visit),
                route.Pending,
                route.Priority,
                route.Limits,
                cancellationToken,
                adoptExisting: false,
                sharePool: this.ServesBatch(context, route.Pool));
            await this.StageWorkflowVisitAsync(context, fallback.Visit, outcome, fallback.RecordedAt, cancellationToken);
            if (outcome == IntentStatus.Recorded && fallback.NextResidentRun is { } nextResident)
            {
                WorkflowActivationStore.StageResidentContinuation(
                    transactions.DocumentStore,
                    fallback.Visit.Id,
                    new ResidentContinuationSnapshot(
                        nextResident,
                        ImmutableArray<WorkflowVisitDocument>.Empty,
                        CurrentVisitElided: false));
            }
        }
    }

    internal void StageDirectLeasedVisit(
        WorkflowTransactionContext context,
        WorkflowVisitDocument visit,
        Guid workId,
        Guid leaseId,
        DateTimeOffset admittedAt,
        WorkflowRunDocument? nextResidentRun = null,
        ImmutableArray<WorkflowVisitDocument> priorDeferredVisits = default,
        AllocatorCarrier? carrier = null,
        DateTimeOffset? leaseExpiresAt = null)
    {
        var address = visit.Visit.Intent.Address;
        var receipt = new AllocationReceipt(address.InvocationId, workId, admittedAt);
        var linked = (visit with { PendingReserved = true }).LinkReceipt(receipt) with
        {
            WakeAt = null,
            WakeToken = null,
            CapacityRetry = false,
        };
        bool elideVisitWrite = transactions.FastPathEnabled &&
            WorkflowActivationStore.IsCursorTableReady(transactions.DocumentStore) &&
            visit.Origin is null &&
            visit.ForkArm is null &&
            visit.CompensationOf is null;
        if (!elideVisitWrite)
        {
            FlushDeferredVisitsToSession(context, priorDeferredVisits);
            context.Documents.Insert(linked);
            if (nextResidentRun is not null)
            {
                WorkflowActivationStore.StageResidentContinuation(
                    transactions.DocumentStore,
                    linked.Id,
                    new ResidentContinuationSnapshot(
                        nextResidentRun,
                        ImmutableArray<WorkflowVisitDocument>.Empty,
                        CurrentVisitElided: false));
            }
        }
        else if (nextResidentRun is not null)
        {
            WorkflowActivationStore.StageResidentContinuation(
                transactions.DocumentStore,
                linked.Id,
                new ResidentContinuationSnapshot(
                    nextResidentRun,
                    priorDeferredVisits.IsDefault ? ImmutableArray<WorkflowVisitDocument>.Empty : priorDeferredVisits,
                    CurrentVisitElided: true));
        }
        else
        {
            FlushDeferredVisitsToSession(context, priorDeferredVisits);
            WorkflowActivationStore.MarkDirectStartVisitElided(transactions.DocumentStore, linked.Id);
        }

        context.StageCommittedAdmission(new AdmissionResult(AdmissionStatus.Accepted, receipt));
        context.StageDirectStepClaim(
            visit.Route.Pool,
            new ClaimedStepVisit(new SupervisedClaim(address, workId, leaseId), linked, carrier)
            {
                LeaseExpiresAt = leaseExpiresAt,
            });
    }
}
