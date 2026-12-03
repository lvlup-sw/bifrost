using Npgsql;

using Strategos.Execution.Continuation;

namespace Strategos.Durable.Allocation;

internal sealed record OutcomeHistoryEntry(long Revision, AllocationOutcomeKind Kind, DateTimeOffset RecordedAt);

internal sealed record AllocationOutcomeHistory(AllocationReceipt Receipt, IReadOnlyList<OutcomeHistoryEntry> Entries, long? NextAfter);

public sealed partial class PostgresAllocator
{
    internal static async Task<AllocationOutcomeHistory?> FindOutcomeHistoryAsync(
        NpgsqlTransaction transaction, DispatchIntent intent, string pool, Guid workId, long after, int limit, CancellationToken cancellationToken)
    {
        // Read the retained receipt and its bounded projection in one database snapshot.
        await using var command = Command(transaction, """
            SELECT i.invocation_id, i.work_id, i.admitted_at, o.revision, o.outcome_kind, o.recorded_at
            FROM strategos_allocation.intent i
            LEFT JOIN LATERAL (
                SELECT revision, outcome_kind, recorded_at
                FROM strategos_allocation.outcome
                WHERE tenant = i.tenant AND work_id = i.work_id AND revision > $8
                ORDER BY revision
                LIMIT ($9 + 1)
            ) o ON true
            WHERE i.tenant = $1 AND i.scope = $2 AND i.generation = $3 AND i.invocation_id = $4
                AND i.pool = $5 AND i.operation_key = $6 AND i.work_id = $7 AND i.pruned_at IS NULL
            ORDER BY o.revision
            """, intent.Run.Tenant, intent.Run.Scope, intent.Run.Generation, intent.InvocationId, pool, intent.OperationKey,
            workId, after, limit);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        var receipt = ReadReceipt(reader);
        var entries = new List<OutcomeHistoryEntry>(limit);
        do
        {
            if (await reader.IsDBNullAsync(3, cancellationToken).ConfigureAwait(false))
            {
                break;
            }

            if (entries.Count == limit)
            {
                return new(receipt, entries, entries[^1].Revision);
            }

            entries.Add(new(reader.GetInt64(3), (AllocationOutcomeKind)reader.GetInt16(4), AsUtc(reader.GetDateTime(5))));
        }
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false));

        return new(receipt, entries, null);
    }
}
