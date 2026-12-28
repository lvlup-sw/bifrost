using Npgsql;
using NpgsqlTypes;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Workflow;

internal sealed class DurableCapacityWakes(IEnumerable<HostActivationCheck> registrations, IEnumerable<DurableDispatchRoutes> routes)
{
    private const string ExistsPoolPendingSql =
        "SELECT EXISTS (SELECT 1 FROM bifrost_allocation.workflow_pending WHERE pool=$1)";

    private readonly DurableDispatchRoutes? routes = routes.FirstOrDefault();

    private readonly HostActivationCheck[] dispatchers = registrations.Where(role => role.Role == ServiceRole.Dispatcher).ToArray();

    public async Task NotifyAsync(WorkflowTransactionContext context, WorkflowVisitDocument source, Guid workId, DurableDispatcher dispatcher,
        PostgresAllocator allocator, SupervisorRefillSlot? slot,
        CancellationToken cancellationToken)
    {
        string pool = source.Route.Pool;
        if (context.PoolsWithoutPending?.Contains(pool) == true)
        {
            return;
        }

        await using (var pending = new NpgsqlCommand(ExistsPoolPendingSql, context.Transaction.Connection, context.Transaction))
        {
            pending.Parameters.Add(new NpgsqlParameter<string> { NpgsqlDbType = NpgsqlDbType.Text, TypedValue = pool });
            if (await pending.ExecuteScalarAsync(cancellationToken) is not true)
            {
                (context.PoolsWithoutPending ??= new HashSet<string>(StringComparer.Ordinal)).Add(pool);
                return;
            }
        }

        if (context.BatchDispatch && this.routes?.GetBatchLimits(source.Route.Pool) is not null)
        {
            context.StagePoolWake(source.Route.Pool);
            await context.ObserveWriteAsync("capacity-pulse", cancellationToken);
            return;
        }

        var address = source.Visit.Intent.Address;
        if (this.dispatchers.Length > 0)
        {
            bool reuse = slot?.ReleasingWork == workId &&
                (await PostgresAllocator.ReadSupervisionCandidatesAsync(context.Transaction, slot.Pools, Guid.Empty, 1, cancellationToken)).Count == 0;
            try
            {
                if (await ProcessDispatcherAsync(context, source, dispatcher, allocator, slot, cancellationToken, reuse))
                {
                    return;
                }
            }
            catch (RecoveryGateException)
            {
            }
        }

        await context.SendTracedAsync(new DurableAdmissionMessage(address) { ReleasedWorkId = workId });
        await context.ObserveWriteAsync("capacity-wake", cancellationToken);

        async ValueTask<bool> ProcessDispatcherAsync(
            WorkflowTransactionContext context,
            WorkflowVisitDocument source,
            DurableDispatcher dispatcher,
            PostgresAllocator allocator,
            SupervisorRefillSlot? slot,
            CancellationToken cancellationToken,
            bool reuse)
        {
            var next = await dispatcher.GrantNextAsync(context, source, cancellationToken, visit =>
                DurableDispatcher.CanDispatch(this.dispatchers, visit));
            if (!(next.Result.Receipt is { } receipt && next.Address is { } winner))
            {
                return false;
            }

            if (reuse && slot is not null)
            {
                var lease = await allocator.ClaimSupervisedAsync(context.Transaction, winner.Tenant, receipt.WorkId,
                    slot.Duration, cancellationToken);
                if (lease is not null)
                {
                    context.StageRefill(slot, new(winner, receipt.WorkId, lease.LeaseId));
                }
            }

            await context.ObserveWriteAsync("capacity-refill", cancellationToken);
            return true;
        }
    }
}
