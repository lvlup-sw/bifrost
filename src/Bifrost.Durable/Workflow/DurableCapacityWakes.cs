using Npgsql;
using NpgsqlTypes;
using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow.Recovery;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Durable.Workflow;

internal sealed class DurableCapacityWakes(IEnumerable<HostActivationCheck> registrations)
{
    private const string ExistsPoolPendingSql =
        "SELECT EXISTS (SELECT 1 FROM strategos_allocation.workflow_pending WHERE pool=$1)";

    private readonly HostActivationCheck[] dispatchers = registrations.Where(role => role.Role == ServiceRole.Dispatcher).ToArray();

    public async Task NotifyAsync(WorkflowTransactionContext context, WorkflowVisitDocument source, Guid workId, DurableDispatcher dispatcher,
        PostgresAllocator allocator, SupervisorRefillSlot? slot,
        CancellationToken cancellationToken)
    {
        await using var pending = new NpgsqlCommand(ExistsPoolPendingSql, context.Transaction.Connection, context.Transaction);
        pending.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = source.Route.Pool });
        if (await pending.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is not true)
        {
            return;
        }

        var address = source.Visit.Intent.Address;
        if (this.dispatchers.Length > 0)
        {
            bool reuse = slot?.ReleasingWork == workId &&
                (await PostgresAllocator.ReadSupervisionCandidatesAsync(context.Transaction, slot.Pools, Guid.Empty, 1, cancellationToken)
                    .ConfigureAwait(false)).Count == 0;
            try
            {
                var next = await dispatcher.GrantNextAsync(context, source, cancellationToken, visit =>
                    DurableDispatcher.CanDispatch(this.dispatchers, visit)).ConfigureAwait(false);
                if (next.Result.Receipt is { } receipt && next.Address is { } winner)
                {
                    if (reuse && slot is not null)
                    {
                        var lease = await allocator.ClaimAsync(context.Transaction, winner.Tenant, receipt.WorkId,
                            slot.Duration, cancellationToken).ConfigureAwait(false);
                        if (lease is not null)
                        {
                            context.StageRefill(slot, new(winner, receipt.WorkId, lease.LeaseId));
                        }
                    }

                    await context.ObserveWriteAsync("capacity-refill", cancellationToken).ConfigureAwait(false);
                    return;
                }
            }
            catch (RecoveryGateException)
            {
            }
        }

        await context.Outbox.SendAsync(new DurableAdmissionMessage(address) { ReleasedWorkId = workId }).ConfigureAwait(false);
        await context.ObserveWriteAsync("capacity-wake", cancellationToken).ConfigureAwait(false);
    }
}
