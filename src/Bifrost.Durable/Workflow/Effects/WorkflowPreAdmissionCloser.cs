using Bifrost.Durable.Allocation;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Durable.Workflow.Effects;

/// <summary>Closes an exact suspended workflow cursor after the journal verifies there was no admission.</summary>
/// <remarks>The journal owns the generation lock and transaction for the allocation release and cursor update.</remarks>
public sealed class WorkflowPreAdmissionCloser(PostgresAllocator allocator) : IWorkflowPreAdmissionCloser
{
    /// <inheritdoc />
    public async ValueTask<long?> CloseAsync(WorkflowTransactionContext context, DispatchAddress address,
        WorkflowPreAdmissionClosure closure, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(address);
        ArgumentNullException.ThrowIfNull(closure);

        var tx = context.Transaction;
        var observed = await allocator.ObserveVisitAsync(tx, address.Tenant, address.Scope, address.InvocationId, cancellationToken);
        if (observed?.ActiveGeneration != address.Generation || observed.VisitGeneration != address.Generation ||
            observed.WorkId is not null)
        {
            return null;
        }

        var run = await EmbeddedWorkflowKernelStore.LockExpiredAdmissionAsync(context, address, cancellationToken);
        if (run is null || run.Revision != closure.ExpectedWorkflowRevision || run.CurrentInvocation != address.InvocationId ||
            run.CursorId != closure.CursorId || run.NextNode != closure.Node)
        {
            return null;
        }

        if (await EmbeddedWorkflowKernelStore.CheckManualAdmissionAsync(context, address, cancellationToken) != AdmissionStatus.Expired)
        {
            return null;
        }

        var store = context.Documents.DocumentStore;
        var cancelled = await EmbeddedWorkflowKernelStore.CancelKernelRunAsync(
            store.DataSource, tx, store.SchemaName, run.Run, address.Generation, address.InvocationId,
            "admission-review", "Verified no admission before expiry.", cancellationToken);
        if (cancelled?.Status != "Cancelled" || cancelled.Revision != checked(run.Revision + 1))
        {
            return null;
        }

        await context.ObserveWriteAsync("effect-pre-admission-close", cancellationToken);
        return cancelled.Revision;
    }
}
