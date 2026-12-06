using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow;

// Internal until graph readers, activation preflight and retention support emitting ends.
internal sealed record WorkflowTerminalArrival(
    WorkflowRunDocument Run, string End, WorkflowApprovalDocument? Approval, string? Grant,
    OutcomeNotification? Dispatch, Guid? ChildCall);

internal interface IWorkflowTerminalWriter
{
    Task StageAsync(WorkflowTransactionContext context, WorkflowTerminalArrival arrival, CancellationToken cancellationToken);
}

public sealed partial class DurableCoordinator
{
    internal IWorkflowTerminalWriter? TerminalWriter { get; init; }

    private Task StageTerminalAsync(WorkflowTransactionContext context, CursorEntry entry, WorkflowRunDocument run,
        CancellationToken cancellationToken, WorkflowApprovalDocument? approval = null, string? grant = null,
        OutcomeNotification? dispatch = null, Guid? childCall = null) =>
        this.TerminalWriter is { } writer && entry.Cursor.End is { } end
            ? writer.StageAsync(context, new(run, end, approval, grant, dispatch, childCall), cancellationToken)
            : Task.CompletedTask;
}
