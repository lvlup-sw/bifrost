using Npgsql;

using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Allocation;

internal sealed record AllocationActionAudit(AllocationReceipt Receipt, string Actor, string? DecisionReason,
    long ExpectedRevision, long CommittedRevision, AllocationOutcomeKind Outcome, DateTimeOffset RecordedAt);

public sealed partial class PostgresAllocator
{
    internal static async Task<AllocationActionAudit?> FindActionAuditAsync(
        NpgsqlTransaction transaction, DispatchIntent intent, string pool, Guid workId, Guid decisionId, CancellationToken cancellationToken)
    {
        await using var command = ReadCommand(transaction, """
            SELECT i.invocation_id, i.work_id, i.admitted_at, o.actor,
                   CASE WHEN octet_length(o.decision_reason) <= 1024 THEN o.decision_reason END,
                   o.expected_revision, o.revision, o.outcome_kind, o.recorded_at
            FROM bifrost_allocation.intent i
            JOIN bifrost_allocation.outcome o ON o.tenant = i.tenant AND o.work_id = i.work_id
            WHERE i.tenant = $1 AND i.scope = $2 AND i.generation = $3 AND i.invocation_id = $4
                AND i.pool = $5 AND i.operation_key = $6 AND i.work_id = $7 AND i.pruned_at IS NULL
                AND o.decision_id = $8
            """, intent.Run.Tenant, intent.Run.Scope, intent.Run.Generation, intent.InvocationId, pool, intent.OperationKey, workId, decisionId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        string? reason = await reader.IsDBNullAsync(4, cancellationToken) ? null : reader.GetString(4);
        return new(ReadReceipt(reader), reader.GetString(3), reason, reader.GetInt64(5), reader.GetInt64(6),
            (AllocationOutcomeKind)reader.GetInt16(7), AsUtc(reader.GetDateTime(8)));
    }
}
