using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow;

internal sealed record WorkflowTerminalArrival(
    WorkflowRunDocument Run, string End, WorkflowApprovalDocument? Approval, string? Grant,
    OutcomeNotification? Dispatch, Guid? ChildCall);

public sealed partial class DurableCoordinator
{
    private Task StageTerminalAsync(WorkflowTransactionContext context, CoordinatorExecution execution, CursorEntry entry, WorkflowRunDocument run,
        CancellationToken cancellationToken, WorkflowApprovalDocument? approval = null, string? grant = null,
        OutcomeNotification? dispatch = null, Guid? childCall = null)
    {
        if (entry.Cursor.End is not { } end || execution.Table.Nodes[end].Emit is not { } emission)
        {
            return Task.CompletedTask;
        }

        var arrival = new WorkflowTerminalArrival(run, end, approval, grant, dispatch, childCall);
        return transactions.TerminalMessages.StageAsync(context, execution.Activation, execution.Bindings, emission, arrival, cancellationToken);
    }
}
