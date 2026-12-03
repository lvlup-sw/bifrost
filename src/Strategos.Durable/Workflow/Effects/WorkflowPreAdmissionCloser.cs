using Strategos.Durable.Allocation;
using Strategos.Execution.Continuation;
using Strategos.Services;

namespace Strategos.Durable.Workflow.Effects;

/// <summary>Closes an exact suspended workflow cursor after the journal verifies there was no admission.</summary>
/// <remarks>The journal owns the generation lock and transaction for the allocation release and cursor update.</remarks>
public sealed class WorkflowPreAdmissionCloser(PostgresAllocator allocator) : IWorkflowPreAdmissionCloser
{
    /// <inheritdoc />
    public async ValueTask<long?> CloseAsync(WorkflowTransactionContext context, DispatchAddress address,
        WorkflowPreAdmissionClosure closure, CancellationToken cancellationToken)
    {
        var visit = await context.Documents.LoadAsync<WorkflowVisitDocument>(address.InvocationId, cancellationToken)
            .ConfigureAwait(false);
        if (visit?.Visit.Intent.Address != address || visit.Visit.WorkId is not null ||
            visit.Visit.Phase != DispatchPhase.AwaitingReview || visit.Visit.LastOutcomeRevision != 0 ||
            visit.Visit.Intent.CursorId != closure.CursorId || visit.Visit.Intent.Node != closure.Node)
        {
            return null;
        }

        var run = await context.Documents.LoadAsync<WorkflowRunDocument>(
            WorkflowRunDocument.Key(visit.Visit.Intent.Run), cancellationToken).ConfigureAwait(false);
        if (run?.Run != visit.Visit.Intent.Run || run.Revision != closure.ExpectedWorkflowRevision ||
            run.CurrentInvocation != address.InvocationId || run.CursorId != closure.CursorId || run.NextNode != closure.Node)
        {
            return null;
        }

        await allocator.CloseWorkflowPendingAsync(context.Transaction, DurableDispatchRoutes.Request(visit.Visit.Intent, visit.Route),
            cancellationToken).ConfigureAwait(false);
        var next = run with
        {
            Revision = checked(run.Revision + 1),
            NextNode = null,
            CurrentInvocation = null,
            CursorId = null,
            TerminalOutcome = EdgeKind.Cancelled,
            LastTerminalInvocation = address.InvocationId,
        };
        context.Documents.Store(visit with
        {
            Visit = visit.Visit with { Phase = DispatchPhase.Completed, CancellationRequested = true },
            WakeAt = null,
            WakeToken = null,
            PendingReserved = false,
        });
        context.Documents.Store(next);
        if (next.ParentCallId.HasValue)
        {
            var recordedAt = await DurableCoordinator.DatabaseNowAsync(context, cancellationToken).ConfigureAwait(false);
            await DurableCoordinator.StoreTerminalChildAsync(context, next, recordedAt, cancellationToken).ConfigureAwait(false);
        }

        await context.ObserveWriteAsync("effect-pre-admission-close", cancellationToken).ConfigureAwait(false);
        return next.Revision;
    }
}
