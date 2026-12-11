using System.Globalization;

using Npgsql;

namespace PostgresDispatchBench;

/// <summary>
/// The physical WAL of one timed window, split by relation and record type, for diagnosis. It runs only when
/// <c>BIFROST_BENCH_WAL=1</c> and needs <c>pg_walinspect</c>.
/// </summary>
/// <remarks>
/// <c>pg_get_wal_block_info</c> gives one row for each block that a WAL record touches. The record header and main data
/// count once, against the first block of the record. Block data and full-page images count against their own block.
/// Records with no block (commits, for example) appear under <c>(none)</c>. Relation names resolve in the measured
/// database, so the connection string must name that database.
/// </remarks>
internal static class BenchWal
{
    private const string ProfileSql = """
        /* comparison-harness */
        WITH blocks AS (
            SELECT b.start_lsn, b.block_id, b.relfilenode, b.resource_manager, b.record_type,
                   b.record_length, b.block_data_length, b.block_fpi_length
            FROM pg_get_wal_block_info(@start::pg_lsn, @end::pg_lsn) AS b
        ),
        firsts AS (
            SELECT start_lsn, min(block_id) AS first_block FROM blocks GROUP BY start_lsn
        ),
        rows AS (
            SELECT coalesce(c.relname, '#' || b.relfilenode::text) AS rel,
                   b.resource_manager || '/' || b.record_type AS kind,
                   CASE WHEN b.block_id = f.first_block THEN 1 ELSE 0 END AS records,
                   CASE WHEN b.block_id = f.first_block THEN b.record_length - coalesce(b.block_fpi_length, 0) ELSE coalesce(b.block_data_length, 0) END AS data_bytes,
                   coalesce(b.block_fpi_length, 0) AS fpi_bytes
            FROM blocks AS b
            JOIN firsts AS f ON f.start_lsn = b.start_lsn
            LEFT JOIN pg_class AS c ON c.relfilenode = b.relfilenode AND b.relfilenode <> 0
        ),
        unblocked AS (
            SELECT '(none)' AS rel, s."resource_manager/record_type" AS kind, s.count AS records,
                   s.record_size AS data_bytes, s.fpi_size AS fpi_bytes
            FROM pg_get_wal_stats(@start::pg_lsn, @end::pg_lsn, per_record => true) AS s
            WHERE s."resource_manager/record_type" IN ('Transaction/COMMIT', 'Standby/RUNNING_XACTS', 'XLOG/CHECKPOINT_ONLINE')
        )
        SELECT rel, kind, sum(records)::bigint, sum(data_bytes)::bigint, sum(fpi_bytes)::bigint
        FROM (SELECT * FROM rows UNION ALL SELECT * FROM unblocked) AS a
        GROUP BY rel, kind
        ORDER BY sum(data_bytes) + sum(fpi_bytes) DESC
        LIMIT 30
        """;

    /// <summary>Gets whether the WAL profile is on.</summary>
    public static bool Enabled => Environment.GetEnvironmentVariable("BIFROST_BENCH_WAL") == "1";

    /// <summary>Reads the current WAL insert position, or <see langword="null"/> when the profile is off.</summary>
    public static async Task<string?> MarkAsync(string connection)
    {
        if (!Enabled)
        {
            return null;
        }

        await using var conn = new NpgsqlConnection(connection);
        await conn.OpenAsync();
        await using (var ext = new NpgsqlCommand("/* comparison-harness */ CREATE EXTENSION IF NOT EXISTS pg_walinspect", conn))
        {
            await ext.ExecuteNonQueryAsync();
        }

        await using var cmd = new NpgsqlCommand("/* comparison-harness */ SELECT pg_current_wal_insert_lsn()::text", conn);
        return (string)(await cmd.ExecuteScalarAsync())!;
    }

    /// <summary>Prints the WAL written since <paramref name="start"/> per unit of work to stderr, by relation and record type.</summary>
    public static async Task ReportAsync(string connection, string? start, int units, string label)
    {
        if (start is null)
        {
            return;
        }

        await using var conn = new NpgsqlConnection(connection);
        await conn.OpenAsync();
        string end;
        await using (var mark = new NpgsqlCommand("/* comparison-harness */ SELECT pg_current_wal_insert_lsn()::text", conn))
        {
            end = (string)(await mark.ExecuteScalarAsync())!;
        }

        await using var cmd = new NpgsqlCommand(ProfileSql, conn);
        cmd.Parameters.AddWithValue("start", start);
        cmd.Parameters.AddWithValue("end", end);
        await using var r = await cmd.ExecuteReaderAsync();
        await Console.Error.WriteLineAsync(string.Create(CultureInfo.InvariantCulture, $"--- wal {label} (per unit: records, data B, fpi B)"));
        long total = 0;
        while (await r.ReadAsync())
        {
            long data = r.GetInt64(3);
            long fpi = r.GetInt64(4);
            total += data + fpi;
            await Console.Error.WriteLineAsync(string.Create(
                CultureInfo.InvariantCulture,
                $"{r.GetString(0),-40} {r.GetString(1),-28} {r.GetInt64(2) / (double)units,7:F2} {data / (double)units,8:F0} {fpi / (double)units,8:F0}"));
        }

        await Console.Error.WriteLineAsync(string.Create(CultureInfo.InvariantCulture, $"--- wal {label} listed total {total / (double)units:F0} B/unit"));
    }
}
