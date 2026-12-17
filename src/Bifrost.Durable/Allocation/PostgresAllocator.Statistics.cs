using Npgsql;

namespace Bifrost.Durable.Allocation;

public sealed partial class PostgresAllocator
{
    /// <summary>Refreshes allocator planner statistics after a committed bulk load, before warming a new worker.</summary>
    /// <remarks>Use a maintenance connection. Returns false for restricted roles without table ownership.
    /// The worker can still start. Ask the store owner to run ANALYZE or wait for automatic analysis.</remarks>
    public static async Task<bool> PrepareStatisticsAsync(NpgsqlConnection connection, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        await using var check = new NpgsqlCommand("""
            SELECT count(*) = 2 AND bool_and(pg_has_role(c.relowner, 'USAGE'))
            FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname='bifrost_allocation' AND c.relname IN ('intent','workflow_pending')
            """, connection);
        if (await check.ExecuteScalarAsync(cancellationToken) is not true) return false;
        await using var analyze = new NpgsqlCommand("ANALYZE bifrost_allocation.workflow_pending, bifrost_allocation.intent", connection);
        await analyze.ExecuteNonQueryAsync(cancellationToken);
        return true;
    }
}
