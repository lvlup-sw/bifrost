using Npgsql;

namespace Bifrost.Durable.Allocation;

public sealed partial class PostgresAllocator
{
    internal static async Task<IReadOnlyList<AllocationReceipt>> FindRetainedScopePageAsync(
        NpgsqlTransaction transaction, string tenant, string scope, long generation, string[] forkScopes,
        DateTimeOffset from, DateTimeOffset before,
        AllocationReceipt? after, int limit, CancellationToken cancellationToken)
    {
        await using var command = Command(transaction, """
            SELECT invocation_id, work_id, admitted_at
            FROM bifrost_allocation.intent
            WHERE tenant = $1 AND ((scope = $2 AND generation = $3) OR (scope = ANY($9) AND generation = 1))
              AND work_id IS NOT NULL AND pruned_at IS NULL
              AND admitted_at >= $4 AND admitted_at < $5 AND (admitted_at, work_id) > ($6, $7)
            ORDER BY admitted_at, work_id
            LIMIT $8
            """, tenant, scope, generation, from.ToUniversalTime(), before.ToUniversalTime(),
            after?.AdmittedAt ?? from.ToUniversalTime(), after?.WorkId ?? Guid.Empty, limit, forkScopes);
        return await ReadSearchReceiptsAsync(command, limit, cancellationToken);
    }

    internal static async Task<IReadOnlyList<AllocationReceipt>> FindRetainedPoolPageAsync(
        NpgsqlTransaction transaction, string tenant, string pool, DateTimeOffset from, DateTimeOffset before,
        AllocationReceipt? after, int limit, CancellationToken cancellationToken)
    {
        var exclusiveEnd = CeilingToPostgresTime(before);
        await using var command = Command(transaction, """
            SELECT invocation_id, work_id, admitted_at
            FROM bifrost_allocation.intent
            WHERE tenant = $1 AND pool = $2 AND work_id IS NOT NULL AND pruned_at IS NULL
              AND admitted_at >= $3 AND admitted_at < $4 AND (admitted_at, work_id) < ($5, $6)
            ORDER BY admitted_at DESC, work_id DESC
            LIMIT $7
            """, tenant, pool, CeilingToPostgresTime(from), exclusiveEnd,
            after?.AdmittedAt ?? exclusiveEnd, after?.WorkId ?? Guid.Empty, limit);
        return await ReadSearchReceiptsAsync(command, limit, cancellationToken);
    }

    private static DateTimeOffset CeilingToPostgresTime(DateTimeOffset instant)
    {
        const long microsecond = TimeSpan.TicksPerMicrosecond;
        long ticks = instant.UtcTicks;
        long ceiling = ticks + ((microsecond - (ticks % microsecond)) % microsecond);
        return new(Math.Min(ceiling, DateTimeOffset.MaxValue.UtcTicks), TimeSpan.Zero);
    }

    private static async Task<IReadOnlyList<AllocationReceipt>> ReadSearchReceiptsAsync(NpgsqlCommand command, int limit, CancellationToken cancellationToken)
    {
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var receipts = new List<AllocationReceipt>(limit);
        while (await reader.ReadAsync(cancellationToken))
        {
            receipts.Add(ReadReceipt(reader));
        }

        return receipts;
    }
}
