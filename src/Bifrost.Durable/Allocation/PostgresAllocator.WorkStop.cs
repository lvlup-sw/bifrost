using Npgsql;

namespace Strategos.Durable.Allocation;

public sealed partial class PostgresAllocator
{
    internal async Task<OutcomeResult> RequestStopAsync(
        NpgsqlTransaction transaction, string tenant, Guid workId, Guid decisionId, string actor, string reason, CancellationToken ct)
    {
        var scope = await LockWorkScopeAsync(transaction, tenant, workId, ct).ConfigureAwait(false);
        if (scope is null)
        {
            return new(OutcomeStatus.UnknownWork);
        }

        await using var query = Command(transaction, """
            SELECT ever_leased IS DISTINCT FROM false OR lease_id IS NOT NULL OR external_recheck_at IS NOT NULL FROM strategos_allocation.intent
            WHERE tenant = $1 AND work_id = $2 AND generation = $3 AND outcome_kind IS NULL
            """, tenant, workId, scope.Generation);
        if (await query.ExecuteScalarAsync(ct).ConfigureAwait(false) is not bool hasLease)
        {
            return new(OutcomeStatus.Stale);
        }

        var outcome = hasLease
            ? new AllocationOutcome(AllocationOutcomeKind.ReviewRequired, Reason: "An authorized stop requires review of the prior worker lease.")
            : new AllocationOutcome(AllocationOutcomeKind.Cancelled, Reason: "An authorized stop withdrew work before its first worker lease.");
        return await this.WriteOutcomeAsync(transaction, tenant, workId, Guid.Empty, outcome,
            new AllocationDecision(decisionId, 0, actor, reason, outcome), ct, stop: true).ConfigureAwait(false);
    }
}
