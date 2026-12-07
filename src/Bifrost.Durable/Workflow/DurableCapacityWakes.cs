using Marten;
using Npgsql;

namespace Strategos.Durable.Workflow;

// Only the standard durable registration has both the admission route and its pool-aware handler.
internal sealed class DurableCapacityWakes
{
    public async Task NotifyAsync(WorkflowTransactionContext context, string pool, CancellationToken cancellationToken)
    {
        // Any current retry can wake the pool. The dispatcher chooses the fair winner under lock.
        // This read never locks another generation or changes a waiting visit.
        var wake = await context.Documents.Query<WorkflowVisitDocument>()
            .Where(v => v.Route.Pool == pool && v.CapacityRetry && v.WakeToken != null)
            .Select(v => new { v.Id, v.Visit.Intent.Run.Tenant, v.Visit.Intent.Run.Scope, v.Visit.Intent.Run.Generation, v.WakeAt, v.WakeToken })
            .FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false);
        if (wake?.WakeToken is not { } token) return;
        await context.Outbox.SendAsync(new DurableAdmissionMessage(new(wake.Tenant, wake.Scope, wake.Generation, wake.Id), wake.WakeAt, token)).ConfigureAwait(false);
        await context.ObserveWriteAsync("capacity-wake", cancellationToken).ConfigureAwait(false);
    }
}
