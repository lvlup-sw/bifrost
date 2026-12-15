using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Npgsql;

namespace Bifrost.Durable.Workflow;

public sealed partial class DurableCoordinator
{
    private const string FindOpenInvocationWorkIdSql = """
        SELECT work_id
        FROM bifrost_allocation.intent
        WHERE tenant = $1 AND scope = $2 AND generation = $3 AND invocation_id = $4 AND outcome_kind IS NULL
        LIMIT 1
        """;

    /// <remarks>
    /// RollbackWorkflowAsync also accepts completed runs. A consumer cancellation may only win
    /// while the cursor is live, so decide eligibility and advance the existing rollback under one lock.
    /// </remarks>
    internal async Task<RunPosition> CancelRunAsync(WorkflowRunIdentity run, string actor, bool compensate, CancellationToken cancellationToken)
    {
        var decision = Guid.NewGuid();
        const string reason = "Workflow cancellation requested.";
        bool notifyKernelCancelled = false;
        var result = await transactions.ExecuteScopedAsync<RunPosition>(ExecutionTransaction.Resume, decision, null,
            new RecoveryScope(run.Tenant, run.Scope), async (context, ct) =>
            {
                var active = await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, ct);
                if (active is null || active < run.Generation)
                {
                    throw new UnauthorizedAccessException("Workflow unavailable.");
                }

                var current = await WorkflowActivationStore.LoadRunWithCursorAsync(
                    context,
                    transactions.DataSource,
                    transactions.DocumentStore,
                    WorkflowRunDocument.Key(run),
                    ct);
                if (current is null)
                {
                    var kernelRow = await EmbeddedWorkflowKernelStore.CancelKernelRunAsync(
                        transactions.DataSource,
                        context.Transaction,
                        transactions.DocumentStore.Options.DatabaseSchemaName,
                        run,
                        active.Value,
                        decision,
                        actor,
                        reason,
                        ct);
                    if (kernelRow is null)
                    {
                        throw new UnauthorizedAccessException("Workflow unavailable.");
                    }

                    notifyKernelCancelled = string.Equals(kernelRow.Status, "Cancelled", StringComparison.Ordinal);
                    var kernelDoc = EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernelRow);
                    return new RunPosition(kernelDoc, RunPosition.Classify(kernelDoc, active.Value, false));
                }

                if (current.Run != run)
                {
                    throw new UnauthorizedAccessException("Workflow unavailable.");
                }

                var reviewing = await WorkflowRunStatus.AwaitingReviewAsync(context.Documents, current.CurrentInvocation, ct);
                var position = new RunPosition(current, RunPosition.Classify(current, active, reviewing));
                if (active != run.Generation || position.Status is not WorkflowRunStatus.Open || current.NextNode is null ||
                    current.ParentCallId.HasValue || current.Rollback is not null || (!compensate && HasPendingCompensations(current)))
                {
                    return position;
                }

                var now = await DatabaseNowAsync(context, ct);
                var execution = this.RestoreExecution(current, now);
                if (current.CurrentInvocation is { } invocation)
                {
                    var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(invocation, ct);
                    if (visit is null)
                    {
                        await using var findWork = new NpgsqlCommand(
                            FindOpenInvocationWorkIdSql,
                            context.Transaction.Connection,
                            context.Transaction);
                        findWork.Parameters.AddWithValue(run.Tenant);
                        findWork.Parameters.AddWithValue(run.Scope);
                        findWork.Parameters.AddWithValue(run.Generation);
                        findWork.Parameters.AddWithValue(invocation);
                        if (await findWork.ExecuteScalarAsync(ct) is Guid directWorkId)
                        {
                            var reconstructed = await WorkflowActivationStore.TryReconstructDirectVisitAsync(
                                transactions.DataSource,
                                context.Transaction,
                                context.Documents,
                                transactions.DocumentStore.Options.DatabaseSchemaName,
                                new DispatchAddress(run.Tenant, run.Scope, run.Generation, invocation),
                                directWorkId,
                                activations,
                                routes,
                                ct);
                            visit = reconstructed.Visit;
                        }
                    }

                    if (visit is null || visit.ForkArm is not null || visit.Visit.Intent.Run != run ||
                        visit.Visit.Intent.CursorId != current.CursorId || visit.Visit.Intent.Node != current.NextNode)
                    {
                        return position;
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
                            return position;
                        }

                        await context.Transaction.ReleaseAsync(savepoint, ct);
                        revision = receipt.Revision;
                    }
                    else
                    {
                        return position;
                    }

                    context.Documents.Store(visit with
                    {
                        Visit = visit.Visit with { Phase = DispatchPhase.Completed, CancellationRequested = true, LastOutcomeRevision = revision },
                        WakeAt = null,
                        WakeToken = null,
                        PendingReserved = false,
                    });
                }
                else if (execution.Table.Nodes[current.NextNode].Subworkflow?.MaxOutstanding is not null)
                {
                    var draining = await DrainChildWaitAsync(context, current,
                        new(decision, reason, actor, EdgeKind.Cancelled), now, ct);
                    return new(draining, RunPosition.Classify(draining, active, false));
                }
                else if (execution.Table.Nodes[current.NextNode].Kind is not (NodeKind.Sleep or NodeKind.Signal or NodeKind.Approval))
                {
                    return position;
                }

                var cancelling = current with
                {
                    Revision = checked(current.Revision + 1),
                    Rollback = new WorkflowRollbackState(decision, reason, actor, EdgeKind.Cancelled),
                };
                context.Record(run, "CancellationRequested", current.NextNode, now, decision);
                var (saved, _) = await this.AdvanceRollbackAsync(context, cancelling, execution, now, ct,
                    current.CurrentInvocation ?? current.LastTerminalInvocation);
                return new(saved, RunPosition.Classify(saved, active, false));
            }, cancellationToken);
        if (notifyKernelCancelled)
        {
            transactions.EmbeddedKernel?.NotifyRunCancelled(run);
        }

        return result;
    }
}
