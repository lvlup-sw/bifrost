using Npgsql;

namespace Strategos.Durable.Allocation;

public sealed partial class PostgresAllocator
{
    internal static async Task<IReadOnlyList<AllocationReceipt>> FindRetainedScopePageAsync(
        NpgsqlTransaction transaction, string tenant, string scope, long generation, DateTimeOffset from, DateTimeOffset before,
        AllocationReceipt? after, int limit, CancellationToken ct)
    {
        await using var command = Command(transaction, """
            SELECT invocation_id, work_id, admitted_at
            FROM strategos_allocation.intent
            WHERE tenant = $1 AND scope = $2 AND generation = $3 AND work_id IS NOT NULL AND pruned_at IS NULL
              AND admitted_at >= $4 AND admitted_at < $5 AND (admitted_at, work_id) > ($6, $7)
            ORDER BY admitted_at, work_id
            LIMIT $8
            """, tenant, scope, generation, from.ToUniversalTime(), before.ToUniversalTime(),
            after?.AdmittedAt ?? from.ToUniversalTime(), after?.WorkId ?? Guid.Empty, limit);
        await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
        var receipts = new List<AllocationReceipt>(limit);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            receipts.Add(ReadReceipt(reader));
        }

        return receipts;
    }
}
