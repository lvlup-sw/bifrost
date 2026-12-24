using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Workflow;

internal sealed record WorkflowTerminalArrival(
    WorkflowRunDocument Run, string End, WorkflowApprovalDocument? Approval, string? Grant,
    OutcomeNotification? Dispatch, Guid? ChildCall, string? Arm = null);

public sealed partial class DurableCoordinator
{
    private async Task StageTerminalAsync(WorkflowTransactionContext context, CoordinatorExecution execution, CursorEntry entry, WorkflowRunDocument run,
        CancellationToken cancellationToken, WorkflowApprovalDocument? approval = null, string? grant = null,
        OutcomeNotification? dispatch = null, Guid? childCall = null)
    {
        if (!entry.ArmTerminals.IsDefaultOrEmpty)
        {
            foreach (var arm in entry.ArmTerminals)
            {
                if (arm.Cursor.End is { } armEnd)
                {
                    await this.StageEndAsync(context, execution, run with { State = arm.Cursor.State }, armEnd, cancellationToken, dispatch: dispatch, arm: arm.Label);
                }
            }
        }

        if (entry.Cursor.End is { } end)
        {
            await this.StageEndAsync(context, execution, run, end, cancellationToken, approval, grant, dispatch, childCall);
        }
    }

    private Task StageEndAsync(WorkflowTransactionContext context, CoordinatorExecution execution, WorkflowRunDocument run, string end,
        CancellationToken cancellationToken, WorkflowApprovalDocument? approval = null, string? grant = null,
        OutcomeNotification? dispatch = null, Guid? childCall = null, string? arm = null)
    {
        if (execution.Table.Nodes[end].Emit is not { } emission)
        {
            return Task.CompletedTask;
        }

        var arrival = new WorkflowTerminalArrival(run, end, approval, grant, dispatch, childCall, arm);
        return transactions.TerminalMessages.StageAsync(context, execution.Activation, execution.Bindings, emission, arrival, cancellationToken);
    }
}
