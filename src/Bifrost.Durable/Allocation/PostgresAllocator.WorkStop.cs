using Npgsql;

using Strategos.Execution;

namespace Strategos.Durable.Allocation;

public sealed partial class PostgresAllocator
{
    private const string RequestStopSql = """
        WITH timing AS MATERIALIZED (SELECT clock_timestamp() AS now),
        revised AS (
            UPDATE strategos_allocation.intent AS i
            SET external_recheck_at = NULL,
                outcome_kind = CASE
                    WHEN i.ever_leased IS DISTINCT FROM false OR i.lease_id IS NOT NULL OR i.external_recheck_at IS NOT NULL THEN 4::smallint
                    ELSE 3::smallint
                END,
                revision = i.revision + 1,
                lease_id = NULL,
                lease_expires_at = NULL
            FROM timing
            WHERE i.tenant = $1 AND i.work_id = $2 AND i.generation = $3 AND i.outcome_kind IS NULL AND i.revision = 0
                AND NOT EXISTS (
                    SELECT 1 FROM strategos_allocation.outcome AS prior
                    WHERE prior.tenant = $1 AND prior.work_id = $2 AND prior.decision_id = $4
                )
            RETURNING i.tenant, i.work_id, i.revision, i.outcome_kind, timing.now
        ),
        written AS (
            INSERT INTO strategos_allocation.outcome (
                tenant, work_id, revision, outcome_kind, result_reference, reason,
                lease_id, decision_id, expected_revision, actor, decision_reason, recorded_at)
            SELECT revised.tenant,
                   revised.work_id,
                   revised.revision,
                   revised.outcome_kind,
                   NULL,
                   CASE
                       WHEN revised.outcome_kind = 4 THEN 'An authorized stop requires review of the prior worker lease.'
                       ELSE 'An authorized stop withdrew work before its first worker lease.'
                   END,
                   NULL,
                   $4,
                   0,
                   $5,
                   $6,
                   revised.now
            FROM revised
            RETURNING revision, outcome_kind, result_reference, reason, recorded_at
        )
        SELECT revision, outcome_kind, result_reference, reason, recorded_at FROM written
        """;

    internal async Task<OutcomeResult> RequestStopAsync(
        NpgsqlTransaction transaction, string tenant, Guid workId, Guid decisionId, string actor, string reason, CancellationToken ct)
    {
        ValidateKey(tenant, nameof(tenant));
        ValidateId(workId, nameof(workId));
        ValidateId(decisionId, nameof(decisionId));
        ValidateKey(actor, nameof(actor));
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);

        if (await LockWorkScopeAsync(transaction, tenant, workId, ct).ConfigureAwait(false) is not { } scope)
        {
            return new(OutcomeStatus.UnknownWork);
        }

        await using var write = Command(transaction, RequestStopSql);
        AddTextParam(write, tenant);
        AddGuidParam(write, workId);
        AddLongParam(write, scope.Generation);
        AddGuidParam(write, decisionId);
        AddTextParam(write, actor);
        AddTextParam(write, reason);

        AllocationOutcomeReceipt receipt;
        await using (var reader = await write.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            if (!await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                return new(OutcomeStatus.Stale);
            }

            receipt = ReadOutcome(reader);
        }

        await this.ObserveWriteAsync(ExecutionTransaction.Outcome, scope.InvocationId, "outcome", ct)
            .ConfigureAwait(false);
        return new(OutcomeStatus.Applied, receipt);
    }
}
