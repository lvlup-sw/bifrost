using Npgsql;

namespace Bifrost.Server.Tests;

/// <summary>
/// WAL positions and heap pruning depend on other sessions, even across databases.
/// Use the isolated CI instance for non-parallel measurements, or a quiet local server.
/// </summary>
internal static class ServerPerformanceDatabase
{
    internal static string GetConnectionString()
    {
        var connection = Environment.GetEnvironmentVariable("BIFROST_SERVER_PERF_TEST_CONN")
            ?? Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        Skip.When(string.IsNullOrEmpty(connection), "Set BIFROST_SERVER_PERF_TEST_CONN to a disposable PostgreSQL server.");
        return connection!;
    }

    /// <summary>
    /// A statistics flush affects only the calling backend. Wait outside the timed interval for
    /// the writers to publish their own updates. Otherwise a fast warmup can contribute every one
    /// of its updates to the measured run. Never retry a low HOT ratio.
    /// </summary>
    internal static async Task<(long SeqScan, long TupUpd, long TupHotUpd, long TupNewPageUpd)> AwaitMeasuredRunStatsAsync(
        NpgsqlConnection connection,
        long minimumUpdates)
    {
        (long SeqScan, long TupUpd, long TupHotUpd, long TupNewPageUpd) sample = default;
        var timeout = TimeSpan.FromSeconds(15);
        using var limit = new CancellationTokenSource(timeout);
        await DeterministicLatch.PollUntilAsync(
            async token =>
            {
                sample = await ReadWorkflowRunTableStatsAsync(connection, token);
                return sample.TupUpd >= minimumUpdates;
            },
            timeout,
            limit.Token);
        return sample;
    }

    internal static async Task<(long SeqScan, long TupUpd, long TupHotUpd, long TupNewPageUpd)> ReadWorkflowRunTableStatsAsync(
        NpgsqlConnection conn,
        CancellationToken cancellationToken = default)
    {
        await using (var flush = new NpgsqlCommand("SELECT pg_stat_force_next_flush(), pg_stat_clear_snapshot()", conn))
        {
            await flush.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var cmd = new NpgsqlCommand(
            """
            SELECT COALESCE(seq_scan, 0)::bigint,
                   COALESCE(n_tup_upd, 0)::bigint,
                   COALESCE(n_tup_hot_upd, 0)::bigint,
                   COALESCE(n_tup_newpage_upd, 0)::bigint
            FROM pg_stat_user_tables
            WHERE schemaname = 'bifrost_server'
              AND relname = 'workflow_run'
            """,
            conn);
        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (0L, 0L, 0L, 0L);
        }

        return (reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3));
    }
}
