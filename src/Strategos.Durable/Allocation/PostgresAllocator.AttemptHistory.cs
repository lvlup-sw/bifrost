using Npgsql;

using Strategos.Execution.Continuation;

namespace Strategos.Durable.Allocation;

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
            FROM strategos_allocation.intent i
            LEFT JOIN LATERAL (
                SELECT sequence, attempt, kind, recorded_at, outcome_revision
                FROM strategos_allocation.attempt_event
                WHERE tenant = i.tenant AND work_id = i.work_id AND sequence > $8 AND ($10 OR kind <> 3)
                ORDER BY sequence
                LIMIT ($9 + 1)
            ) o ON true
            WHERE i.tenant = $1 AND i.scope = $2 AND i.generation = $3 AND i.invocation_id = $4
                AND i.pool = $5 AND i.operation_key = $6 AND i.work_id = $7 AND i.pruned_at IS NULL
            ORDER BY o.sequence
            """, intent.Run.Tenant, intent.Run.Scope, intent.Run.Generation, intent.InvocationId, pool, intent.OperationKey,
            workId, after, limit, includeFinished);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        var receipt = ReadReceipt(reader);
        var entries = new List<AttemptHistoryEntry>(limit);
        do
        {
            if (await reader.IsDBNullAsync(3, cancellationToken).ConfigureAwait(false))
            {
                break;
            }

            if (entries.Count == limit)
            {
                return new(receipt, entries, entries[^1].Sequence);
            }

            var revision = await reader.IsDBNullAsync(7, cancellationToken).ConfigureAwait(false) ? (long?)null : reader.GetInt64(7);
            entries.Add(new(reader.GetInt64(3), reader.GetInt64(4), reader.GetInt16(5), AsUtc(reader.GetDateTime(6)), revision));
        }
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false));

        return new(receipt, entries, null);
    }
}
