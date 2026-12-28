using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Allocation;

/// <summary>The result of replacing the stored ordering offsets of a physical pool.</summary>
internal enum PoolOrderingChange
{
    Changed,
    Unchanged,
    NotConfigured,
    NotVirtual,
    ScopeChanged,
}

public sealed partial class PostgresAllocator
{
    private const string LockPoolOrderingSql = """
        SELECT virtual_policy FROM bifrost_allocation.pool WHERE pool = $1 FOR UPDATE
        """;

    private const string ChangePoolOrderingSql = "UPDATE bifrost_allocation.pool SET virtual_policy = $2 WHERE pool = $1";

    // Only the offsets may change. FIFO, absolute priorities and the PoolWide flag decide how stored rows rank against each
    // other, so a change of those would order old and new reservations on different scales.
    internal static async Task<PoolOrderingChange> ChangePoolOrderingAsync(
        NpgsqlTransaction transaction, string pool, DurableVirtualPriority replacement, CancellationToken cancellationToken)
    {
        string? stored;
        await using (var read = Command(transaction, LockPoolOrderingSql))
        {
            PgParamBuilder.For(read.Parameters).Text(pool);
            await using var reader = await read.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return PoolOrderingChange.NotConfigured;
            }

            stored = PgRowReader.Over(reader).StringOrNull(0);
        }

        string identity = replacement.Identity;
        if (stored == identity)
        {
            return PoolOrderingChange.Unchanged;
        }

        if (stored is null || !stored.StartsWith("v1:", StringComparison.Ordinal))
        {
            return PoolOrderingChange.NotVirtual;
        }

        if (stored[^1] != identity[^1])
        {
            return PoolOrderingChange.ScopeChanged;
        }

        await using var change = Command(transaction, ChangePoolOrderingSql);
        PgParamBuilder.For(change.Parameters)
            .Text(pool)
            .Text(identity);
        await change.ExecuteNonQueryAsync(cancellationToken);
        return PoolOrderingChange.Changed;
    }
}
