using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow;

public sealed partial class DurableCoordinator
{
    // RollbackWorkflowAsync also accepts *completed* runs. A consumer cancellation may only win
    // while the cursor is live, so decide eligibility and advance the existing rollback under one lock.
    internal Task<RunPosition> CancelRunAsync(WorkflowRunIdentity run, string actor, bool compensate, CancellationToken cancellationToken)
    {
        var decision = Guid.NewGuid();
        const string reason = "Workflow cancellation requested.";
        return transactions.ExecuteScopedAsync<RunPosition>(ExecutionTransaction.Resume, decision, null,
            new RecoveryScope(run.Tenant, run.Scope), async (context, ct) =>
            {
                var active = await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, ct);
                var current = await WorkflowActivationStore.LoadRunWithCursorAsync(
                    context,
                    transactions.DataSource,
                    transactions.DocumentStore,
                    WorkflowRunDocument.Key(run),
                    ct);
                if (active is null || active < run.Generation || current is null || current.Run != run)
                {
                    throw new UnauthorizedAccessException("Workflow unavailable.");
                }

                if (active > run.Generation || current.TerminalOutcome.HasValue || current.NextNode is null ||
                    current.ParentCallId.HasValue || current.Rollback is not null || (!compensate && HasPendingCompensations(current)))
                {
                    return new(current, active > run.Generation);
                }

                var now = await DatabaseNowAsync(context, ct);
                var execution = this.RestoreExecution(current, now);
                if (current.CurrentInvocation is { } invocation)
                {
                    var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(invocation, ct);
                    if (visit is null || visit.ForkArm is not null || visit.Visit.Intent.Run != run ||
                        visit.Visit.Intent.CursorId != current.CursorId || visit.Visit.Intent.Node != current.NextNode)
                    {
                        return new(current, false);
                    }

                    long revision = visit.Visit.LastOutcomeRevision;
                    if (visit.Visit is { WorkId: null, Phase: DispatchPhase.AwaitingAdmission })
                    {
                        if (visit.PendingReserved)
                        {
                            await allocator.CloseWorkflowPendingAsync(context.Transaction, DurableDispatchRoutes.Request(visit), ct);
                        }
                    }
                    else if (visit.Visit is { WorkId: { } workId, Phase: DispatchPhase.AwaitingOutcome })
                    {
                        const string savepoint = "bifrost_cancel_visit";
                        await context.Transaction.SaveAsync(savepoint, ct);
                        var stopped = await allocator.RequestStopAsync(context.Transaction, run.Tenant, workId, decision, actor, reason, ct);
                        if (stopped is not { Status: OutcomeStatus.Applied, Receipt: { Outcome.Kind: AllocationOutcomeKind.Cancelled } receipt })
                        {
                            await context.Transaction.RollbackAsync(savepoint, ct);
                            return new(current, false);
                        }

                        await context.Transaction.ReleaseAsync(savepoint, ct);
                        revision = receipt.Revision;
                    }
                    else
                    {
                        return new(current, false);
                    }

                    context.Documents.Store(visit with
                    {
                        Visit = visit.Visit with { Phase = DispatchPhase.Completed, CancellationRequested = true, LastOutcomeRevision = revision },
                        WakeAt = null,
                        WakeToken = null,
                        PendingReserved = false,
                    });
                }
                else if (execution.Table.Nodes[current.NextNode].Kind is not (NodeKind.Sleep or NodeKind.Signal or NodeKind.Approval))
                {
                    return new(current, false);
                }

                var cancelling = current with
                {
                    Revision = checked(current.Revision + 1),
                    Rollback = new WorkflowRollbackState(decision, reason, actor, EdgeKind.Cancelled),
                };
                context.Record(run, "CancellationRequested", current.NextNode, now, decision);
                var (saved, _) = await this.AdvanceRollbackAsync(context, cancelling, execution, now, ct,
                    current.CurrentInvocation ?? current.LastTerminalInvocation);
                return new(saved, false);
            }, cancellationToken);
    }
}
