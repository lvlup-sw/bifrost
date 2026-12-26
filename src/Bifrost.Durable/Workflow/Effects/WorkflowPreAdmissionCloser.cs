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

        var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken);
        if (visit?.Visit.Intent.Address != address || visit.Visit.WorkId is not null ||
            visit.Visit.Phase != DispatchPhase.AwaitingReview || visit.Visit.LastOutcomeRevision != 0 ||
            visit.Visit.Intent.CursorId != closure.CursorId || visit.Visit.Intent.Node != closure.Node)
        {
            return null;
        }

        var nextRevision = await EmbeddedWorkflowKernelStore.TryClosePreAdmissionAsync(
            context.Documents.DocumentStore.DataSource,
            context.Transaction,
            context.Documents.DocumentStore.SchemaName,
            visit.Visit.Intent.Run,
            address.InvocationId,
            closure,
            cancellationToken);
        if (nextRevision is null)
        {
            return null;
        }

        await allocator.CloseWorkflowPendingAsync(context.Transaction, DurableDispatchRoutes.Request(visit),
            cancellationToken);
        context.Documents.Store(visit with
        {
            Visit = visit.Visit with { Phase = DispatchPhase.Completed, CancellationRequested = true },
            WakeAt = null,
            WakeToken = null,
            PendingReserved = false,
        });
        await context.ObserveWriteAsync("effect-pre-admission-close", cancellationToken);
        return nextRevision;
    }
}
