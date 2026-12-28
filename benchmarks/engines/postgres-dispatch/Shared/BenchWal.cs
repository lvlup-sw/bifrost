using System.Globalization;

using Bifrost.Postgres;

using Npgsql;

namespace PostgresDispatchBench;

/// <summary>Opt-in diagnostics on an isolated PostgreSQL cluster. Only single-relation records are attributed.</summary>
internal static class BenchWal
{
    public static async Task<string?> PositionAsync(string connection)
    {
        if (Environment.GetEnvironmentVariable("BIFROST_BENCH_WAL") != "1")
        {
            return null;
        }

        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connection);
        var conn = connScope.Connection;
        await using var command = new NpgsqlCommand("/* comparison-harness */ SELECT pg_current_wal_insert_lsn()::text", conn);
        return (string)(await command.ExecuteScalarAsync())!;
    }

    /// <summary>
    /// Resolve database-local relation file nodes and count each record once across all forks
    /// and blocks. Record length already includes full-page images.
    /// </summary>
    public static async Task ReportAsync(string connection, string? start, string? end, int completed, long statementBytes)
    {
        if (start is null || end is null)
        {
            return;
        }

        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connection);
        var conn = connScope.Connection;
        await using (var extension = new NpgsqlCommand("CREATE EXTENSION IF NOT EXISTS pg_walinspect", conn))
        {
            await extension.ExecuteNonQueryAsync();
        }

        await using var command = new NpgsqlCommand("""
            WITH relations AS (
                SELECT d.oid AS db, COALESCE(NULLIF(c.reltablespace, 0), d.dattablespace) AS space,
                       pg_relation_filenode(c.oid) AS node, c.oid::regclass::text AS relation
                FROM pg_class c CROSS JOIN pg_database d
                WHERE d.datname = current_database() AND c.relkind IN ('r','i','t','S','m')
            )
            SELECT coalesce(r.relation, 'unattributed'), w.resource_manager, w.record_type,
                   count(*), sum(w.record_length), sum(w.fpi_length),
                   pg_wal_lsn_diff($2::pg_lsn, $1::pg_lsn)::bigint
            FROM pg_get_wal_records_info($1::pg_lsn, $2::pg_lsn) w
            LEFT JOIN LATERAL (
                SELECT min(m[1])::oid AS space, min(m[2])::oid AS db, min(m[3])::oid AS node
                FROM regexp_matches(w.block_ref, 'rel ([0-9]+)/([0-9]+)/([0-9]+)', 'g') AS m
                HAVING count(DISTINCT m) = 1
            ) b ON true
            LEFT JOIN relations r USING (space, db, node)
            GROUP BY 1, 2, 3 ORDER BY 5 DESC
            """, conn) { CommandTimeout = 300 };
        PgParamBuilder.For(command.Parameters).Text(start).Text(end);
        await using var reader = await command.ExecuteReaderAsync();
        long total = 0, unknown = 0, span = 0;
        while (await reader.ReadAsync())
        {
            string relation = reader.GetString(0);
            long bytes = reader.GetInt64(4);
            total += bytes;
            unknown += relation == "unattributed" ? bytes : 0;
            span = reader.GetInt64(6);
            await Console.Error.WriteLineAsync(string.Create(CultureInfo.InvariantCulture,
                $"wal-record,{relation},{reader.GetString(1)},{reader.GetString(2)},{reader.GetInt64(3)},{bytes},{reader.GetInt64(5)}"));
        }

        await Console.Error.WriteLineAsync(string.Create(CultureInfo.InvariantCulture,
            $"wal-window,start={start},end={end},completed={completed},span={span},records={total},unattributed={unknown},padding_and_headers={span - total},statements={statementBytes},delta={total - statementBytes}"));
    }
}
