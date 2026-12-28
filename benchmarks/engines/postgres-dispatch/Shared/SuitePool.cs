using Bifrost.Postgres;
using Npgsql;

namespace PostgresDispatchBench;

/// <summary>Opens the connections of an engine before the clock, so that no cell measures the opening of a connection.</summary>
internal static class SuitePool
{
    /// <summary>
    /// The connections for the handler entries of one worker that the driver kills. All workers of such a cell are alive at the same time,
    /// one more than there are trials, so a connection for each run does not fit in the store. An insert is short.
    /// </summary>
    public const int EntryConnections = 16;

    /// <summary>The connections of the durability checks of one process. More handlers can enter a step at the same time, and those wait.</summary>
    public const int CheckConnections = 8;

    /// <summary>The checks of two processes, the counters of two databases, their monitor and one read.</summary>
    private const int HarnessConnections = (2 * CheckConnections) + 4;

    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    /// <summary>A pool that gives no connection in this time is full, or its store is slow. The number of the backends tells which one.</summary>
    private static readonly TimeSpan Blocked = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Holds connections of <paramref name="pool"/> until the store has as many of them as the pool allows, then returns them. An
    /// engine that already runs can keep some of them. A pool that does not get to its size fails the cell.
    /// </summary>
    /// <returns>The size of the pool.</returns>
    public static async Task<int> FillAsync(NpgsqlDataSource pool)
    {
        int size = new NpgsqlConnectionStringBuilder(pool.ConnectionString).MaxPoolSize;
        long end = Environment.TickCount64 + (long)Limit.TotalMilliseconds;
        List<NpgsqlConnection> held = [];
        try
        {
            await AcquireUntilFullAsync(pool, size, end, held);
            return size;
        }
        finally
        {
            foreach (NpgsqlConnection connection in held)
            {
                await connection.DisposeAsync();
            }
        }
    }

    private static async Task AcquireUntilFullAsync(NpgsqlDataSource pool, int size, long end, List<NpgsqlConnection> held)
    {
        while (held.Count < size)
        {
            if (await TryOpenAsync(pool) is { } connection)
            {
                held.Add(connection);
                continue;
            }

            if (held.Count > 0 && (await BackendsAsync(held[0])).Count >= size)
            {
                break;
            }

            if (Environment.TickCount64 > end)
            {
                throw new TimeoutException($"The pool did not get to its {size} connections in {Limit.TotalSeconds} s. It gave {held.Count}.");
            }
        }
    }

    /// <summary>The connections of a cell with <paramref name="pools"/> filled worker pools and <paramref name="killedWorkers"/> workers that write their entries to the store.</summary>
    public static int Needed(BenchProfile profile, int pools, int killedWorkers) =>
        (pools * profile.Int("contract.worker_db_connections")) + (killedWorkers * EntryConnections) + HarnessConnections;

    /// <summary>Fails a cell at its start if the store cannot give it <paramref name="needed"/> connections.</summary>
    public static async Task CheckStoreAsync(string connectionString, int needed)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand("SELECT current_setting('max_connections')::int - current_setting('superuser_reserved_connections')::int", connection);
        if (await command.ExecuteScalarAsync() is int has && has < needed)
        {
            throw new InvalidOperationException($"The cell needs {needed} connections and the store has {has}.");
        }
    }

    /// <summary>
    /// The pool for the handler entries of a worker that the driver kills. It opens all its connections now and sends no reset, so an
    /// insert adds one commit and no other statement.
    /// </summary>
    public static async Task<NpgsqlDataSource> OpenEntriesAsync(string connectionString)
    {
        var entries = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(connectionString)
        {
            Pooling = true, MaxPoolSize = EntryConnections, NoResetOnClose = true, ConnectionIdleLifetime = 3600,
        });
        try
        {
            await using var warm = await WorkflowConnectionScope.OpenBatchAsync(entries, EntryConnections);
            return entries;
        }
        catch
        {
            await entries.DisposeAsync();
            throw;
        }
    }

    /// <summary>The processes of all connections with the name and the database of this one. An engine can also have a few that are not in its pool.</summary>
    public static async Task<List<int>> BackendsAsync(NpgsqlConnection connection)
    {
        await using var command = new NpgsqlCommand(
            """
            SELECT pid FROM pg_stat_activity
            WHERE backend_type = 'client backend' AND datname = current_database() AND application_name = current_setting('application_name')
            """, connection);
        await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
        List<int> pids = [];
        while (await reader.ReadAsync())
        {
            pids.Add(reader.GetInt32(0));
        }

        return pids;
    }

    private static async Task<NpgsqlConnection?> TryOpenAsync(NpgsqlDataSource pool)
    {
        using var blocked = new CancellationTokenSource(Blocked);
        try
        {
            return await WorkflowConnectionScope.OpenRetainedAsync(pool, blocked.Token);
        }
        catch (OperationCanceledException) when (blocked.IsCancellationRequested)
        {
            return null;
        }
    }
}
