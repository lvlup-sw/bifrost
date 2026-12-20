using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Npgsql;

namespace Bifrost.Durable.Workflow;

public sealed partial class DurableCoordinator
{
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
                var kernelDoc = EmbeddedWorkflowKernelStore.ToRunSnapshot(kernelRow);
                return new RunPosition(kernelDoc, RunPosition.Classify(kernelDoc, active.Value, false));
            }, cancellationToken);
        if (notifyKernelCancelled)
        {
            transactions.EmbeddedKernel?.NotifyRunCancelled(run);
        }

        return result;
    }
}
