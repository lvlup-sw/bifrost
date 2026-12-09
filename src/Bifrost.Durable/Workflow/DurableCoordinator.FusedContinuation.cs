// =============================================================================
// <copyright file="DurableCoordinator.FusedContinuation.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

internal readonly record struct PendingDirectSuccessor(
    WorkflowVisitDocument Visit,
    DateTimeOffset RecordedAt,
    TimeSpan LeaseDuration);

public sealed partial class DurableCoordinator
{
    internal async Task<ContinuationDecision> ResumeInOutcomeTransactionAsync(
        WorkflowTransactionContext context,
        WorkflowVisitDocument document,
        long activeGeneration,
        OutcomeNotification notice,
        AllocationOutcomeReceipt receipt,
        CommittedDispatchOutcome verifiedOutcome,
        CancellationToken cancellationToken,
        WorkflowRunDocument? preloadedRun = null)
    {
        var address = notice.Address;
        if (activeGeneration > address.Generation)
        {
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
            return Reconcile("The workflow generation is missing or does not match the visit.");
        }

        if (notice.Revision <= visit.LastOutcomeRevision || visit.Phase == DispatchPhase.Completed)
        {
            return new ContinuationDecision(ContinuationDisposition.Ignored);
        }

        var execution = this.RestoreExecution(run, receipt.RecordedAt);
        if (document.CompensationOf is { } compTarget)
        {
            return await this.ResumeCompensationVisitAsync(
                context, run, document, execution, compTarget, verifiedOutcome, receipt, cancellationToken);
        }

        if (document.ForkArm is { } arm)
        {
            return await this.ResumeForkArmAsync(context, run, document, execution, arm, verifiedOutcome, receipt, cancellationToken);
        }

        if (run.CurrentInvocation != address.InvocationId || run.CursorId != visit.Intent.CursorId || run.NextNode != visit.Intent.Node)
        {
            return Reconcile("The saved cursor is no longer bound to this visit.");
        }

        var decision = execution.Planner.Plan(
            notice,
            new ContinuationObservation(run.Revision, activeGeneration, visit, run.State, receipt.Revision, verifiedOutcome));
        if (decision.Mutation is not { } mutation)
        {
            return decision;
        }

        var applied = await this.StageContinuationAsync(context, run, document, execution, mutation, verifiedOutcome, receipt.RecordedAt, cancellationToken);
        return decision with { Mutation = applied };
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
                    this.StageDirectLeasedVisit(context, poolItems[i].Visit, candidates[i].WorkId, candidates[i].LeaseId, admittedAt);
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
        }
    }

    private void StageDirectLeasedVisit(
        WorkflowTransactionContext context,
        WorkflowVisitDocument visit,
        Guid workId,
        Guid leaseId,
        DateTimeOffset admittedAt)
    {
        var address = visit.Visit.Intent.Address;
        var receipt = new AllocationReceipt(address.InvocationId, workId, admittedAt);
        var linked = (visit with { PendingReserved = true }).LinkReceipt(receipt) with
        {
            WakeAt = null,
            WakeToken = null,
            CapacityRetry = false,
        };
        if (!transactions.FastPathEnabled ||
            visit.Origin is not null ||
            visit.ForkArm is not null ||
            visit.CompensationOf is not null)
        {
            context.Documents.Insert(linked);
        }

        context.StageCommittedAdmission(new AdmissionResult(AdmissionStatus.Accepted, receipt));
        context.StageDirectStepClaim(
            visit.Route.Pool,
            new ClaimedStepVisit(new SupervisedClaim(address, workId, leaseId), linked));
    }
}
