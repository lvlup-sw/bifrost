using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

public sealed partial class DurableCoordinator
{
    /// <summary>Cancels a live workflow run on the shared workflow kernel, starting compensation when permitted.</summary>
    internal async Task<RunPosition> CancelRunAsync(WorkflowRunIdentity run, string actor, bool compensate, CancellationToken cancellationToken)
    {
        var decision = Guid.NewGuid();
        const string reason = "Workflow cancellation requested.";
        var (result, notifyKernelCancelled, rollbackOutcome) = await transactions.ExecuteScopedAsync(
            ExecutionTransaction.Resume, decision, null, new RecoveryScope(run.Tenant, run.Scope),
            (transactions, activations, routes, run, decision, actor, compensate), static async (state, context, ct) =>
            {
                var (transactions, activations, routes, run, decision, actor, compensate) = state;
                var active = await PostgresAllocator.LockGenerationAsync(context.Transaction, run.Tenant, run.Scope, ct);
                if (active is null || active < run.Generation)
                {
                    throw new UnauthorizedAccessException("Workflow unavailable.");
                }

                var (kernelRow, appliedRollback, cancelled) = await EmbeddedWorkflowKernelStore.CancelOrCompensateKernelRunAsync(
                    transactions,
                    activations,
                    routes,
                    context.Transaction,
                    transactions.DocumentStore.Options.DatabaseSchemaName,
                    run,
                    active.Value,
                    decision,
                    actor,
                    reason,
                    compensate,
                    ct);
                if (kernelRow is null)
                {
                    throw new UnauthorizedAccessException("Workflow unavailable.");
                }

                var kernelDoc = EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernelRow);
                var position = new RunPosition(kernelDoc, RunPosition.Classify(kernelDoc, active.Value, false));
                return (position, cancelled, appliedRollback);
            }, cancellationToken);
        if (notifyKernelCancelled)
        {
            transactions.EmbeddedKernel?.NotifyRunCancelled(run);
        }

        if (rollbackOutcome is { Applied: true } applied)
        {
            EmbeddedWorkflowKernelStore.NotifyKernelAfterTransitionCommit(transactions, applied);
        }

        return result;
    }
}
