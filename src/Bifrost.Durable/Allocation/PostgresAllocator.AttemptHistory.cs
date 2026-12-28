using Npgsql;

using Bifrost.Execution.Continuation;
using Bifrost.Postgres;

namespace Bifrost.Durable.Allocation;

internal sealed record AttemptHistoryEntry(long Sequence, long Attempt, short Kind, DateTimeOffset RecordedAt, long? OutcomeRevision);

internal sealed record AllocationAttemptHistory(AllocationReceipt Receipt, IReadOnlyList<AttemptHistoryEntry> Entries, long? NextAfter);

public sealed partial class PostgresAllocator
{
    // Read the retained receipt and its bounded projection in one database snapshot.
    internal static async Task<AllocationAttemptHistory?> FindAttemptHistoryAsync(
        NpgsqlTransaction transaction, DispatchIntent intent, string pool, Guid workId, long after, int limit,
        bool includeFinished, CancellationToken cancellationToken)
    {
        await using var command = Command(transaction, """
            SELECT i.invocation_id, i.work_id, i.admitted_at, o.sequence, o.attempt, o.kind, o.recorded_at, o.outcome_revision
            FROM bifrost_allocation.intent i
            LEFT JOIN LATERAL (
                SELECT j.sequence, j.attempt, j.kind, j.recorded_at, j.outcome_revision
                FROM bifrost_allocation.read_attempt_journal(i.tenant, i.work_id) AS j
                WHERE j.sequence > $8 AND ($10 OR j.kind <> 3)
                ORDER BY j.sequence
                LIMIT ($9 + 1)
            ) o ON true
            WHERE i.tenant = $1 AND i.scope = $2 AND i.generation = $3 AND i.invocation_id = $4
                AND i.pool = $5 AND i.operation_key = $6 AND i.work_id = $7 AND i.pruned_at IS NULL
            ORDER BY o.sequence
            """, intent.Run.Tenant, intent.Run.Scope, intent.Run.Generation, intent.InvocationId, pool, intent.OperationKey,
            workId, after, limit, includeFinished);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var receipt = ReadReceipt(reader);
        var entries = new List<AttemptHistoryEntry>(limit);
        do
        {
            var row = PgRowReader.Over(reader);
            if (row.IsNull(3))
            {
                break;
            }

            if (entries.Count == limit)
            {
                return new(receipt, entries, entries[^1].Sequence);
            }

            entries.Add(new(row.Int64(3), row.Int64(4), row.Int16(5), AsUtc(reader.GetDateTime(6)), row.Int64OrNull(7)));
        }
        while (await reader.ReadAsync(cancellationToken));

        return new(receipt, entries, null);
    }
}
