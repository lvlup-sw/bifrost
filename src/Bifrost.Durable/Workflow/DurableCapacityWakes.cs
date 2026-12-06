using Npgsql;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Workflow;

internal sealed class DurableCapacityWakes
{
    public async Task NotifyAsync(WorkflowTransactionContext context, DispatchAddress address, Guid workId, string pool,
        CancellationToken cancellationToken)
    {
        await using var pending = new NpgsqlCommand("""
            SELECT EXISTS (SELECT 1 FROM strategos_allocation.workflow_pending WHERE pool=$1)
            """, context.Transaction.Connection, context.Transaction);
        pending.Parameters.AddWithValue(pool);
        if (await pending.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not true) return;

        await context.Outbox.SendAsync(new DurableAdmissionMessage(address) { ReleasedWorkId = workId }).ConfigureAwait(false);
        await context.ObserveWriteAsync("capacity-wake", cancellationToken).ConfigureAwait(false);
    }
}
