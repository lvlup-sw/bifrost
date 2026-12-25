// =============================================================================
// <copyright file="Program.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;

using Npgsql;
using PostgresDispatchBench;

namespace BifrostSubsystemsBench;

internal readonly record struct PgCounters(long Commits, long Statements, long WalBytes, double DbMs, long WalSyncs);

internal static class Program
{
    internal const string HarnessTag = "comparison-harness";
    internal const string CommentPrefix = "/* " + HarnessTag + " */ ";
    internal const string CsvHeader =
        "mode,engine,jobs,drain_s,drain_per_s,handler_s,handler_per_s,event_s,event_per_s," +
        "commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,wal_syncs_per_job," +
        "store_cpu_ms_per_job,worker_cpu_ms_per_job,completed_workflows," +
        "payload_bytes,handler_delay_ms,p50_ms,p95_ms,p99_ms,quiet_tenant_p99_ms,recovery_takeover_ms";

    private static int databaseSequence;

    public static async Task Main(string[] args)
    {
        ArgumentNullException.ThrowIfNull(args);
        CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;

        string host = args.Length > 0 ? args[0] : "Host=127.0.0.1;Port=5432;Username=postgres;Password=postgres";
        string mode = "suite-d";
        int[] depths = [32];
        string? outputPath = null;
        bool barrierProbe = false;

        for (int i = 1; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--barrier-probe-suite-d":
                    barrierProbe = true;
                    break;
                case "--mode" when i + 1 < args.Length:
                    mode = args[++i];
                    break;
                case "--depths" when i + 1 < args.Length:
                    depths = args[++i]
                        .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                        .Select(x => int.Parse(x, CultureInfo.InvariantCulture))
                        .ToArray();
                    break;
                case "--out" when i + 1 < args.Length:
                    outputPath = args[++i];
                    break;
                default:
                    throw new ArgumentException($"Unknown argument '{args[i]}'.");
            }
        }

        string monitorConn = BuildHarnessConnection(host, "postgres");

        if (barrierProbe)
        {
            await RunBarrierProbeAsync(host, monitorConn);
            return;
        }

        await using StreamWriter? writer = outputPath is not null ? new StreamWriter(outputPath) : null;
        await EmitLineAsync(writer, CsvHeader);

        string[] subModes = string.Equals(mode, "suite-d", StringComparison.OrdinalIgnoreCase)
            ? ["agents-memo", "ontology-guardrails", "multicell-r14"]
            : mode.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

        foreach (string subMode in subModes)
        {
            foreach (int depth in depths)
            {
                IReadOnlyList<string> rows = subMode.ToLowerInvariant() switch
                {
                    "agents-memo" => await SuiteD1AgentsMemo.RunRowsAsync(host, monitorConn, depth),
                    "ontology-guardrails" => await SuiteD2OntologyGuardrails.RunRowsAsync(host, monitorConn, depth),
                    "multicell-r14" => await SuiteD3MultiCellR14.RunRowsAsync(host, monitorConn, depth),
                    _ => throw new ArgumentException($"Unknown Suite D mode '{subMode}'."),
                };

                foreach (string row in rows)
                {
                    await EmitLineAsync(writer, row);
                }
            }
        }
    }

    private static async Task RunBarrierProbeAsync(string host, string monitorConn)
    {
        var arms = new Dictionary<string, object>(StringComparer.Ordinal);
        bool allPassed = true;

        allPassed &= await SuiteD1AgentsMemo.RunBarrierProbeAsync(host, monitorConn, arms);
        allPassed &= await SuiteD2OntologyGuardrails.RunBarrierProbeAsync(host, monitorConn, arms);
        allPassed &= await SuiteD3MultiCellR14.RunBarrierProbeAsync(host, monitorConn, arms);

        Console.WriteLine(JsonSerializer.Serialize(new
        {
            suite = "suite-d",
            step_barrier_verified = allPassed,
            arms,
        }));

        if (!allPassed)
        {
            Environment.ExitCode = 2;
        }
    }

    internal static string BuildHarnessConnection(string host, string database) =>
        $"{host};Database={database};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";

    internal static string BuildWorkloadConnection(string host, string database, int maxPoolSize = 128) =>
        $"{host};Database={database};Maximum Pool Size={maxPoolSize};No Reset On Close=true;Max Auto Prepare=32";

    internal static string NextDatabaseName(string prefix)
    {
        int seq = Interlocked.Increment(ref databaseSequence);
        return $"{prefix}_{Environment.ProcessId}_{seq}";
    }

    internal static async Task CreateDatabaseAsync(string monitorConn, string databaseName)
    {
        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync();
        await using (var terminate = new NpgsqlCommand(
            CommentPrefix + "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            conn))
        {
            terminate.Parameters.AddWithValue(databaseName);
            await terminate.ExecuteNonQueryAsync();
        }

        await using (var drop = new NpgsqlCommand(CommentPrefix + $"DROP DATABASE IF EXISTS \"{databaseName}\"", conn))
        {
            await drop.ExecuteNonQueryAsync();
        }

        await using var create = new NpgsqlCommand(CommentPrefix + $"CREATE DATABASE \"{databaseName}\"", conn);
        await create.ExecuteNonQueryAsync();
    }

    // Cleanup of the disposable database is best effort so a teardown error cannot hide the benchmark result.
    internal static async Task DropDatabaseAsync(string monitorConn, string databaseName)
    {
        try
        {
            await using var conn = new NpgsqlConnection(monitorConn);
            await conn.OpenAsync();
            await using (var terminate = new NpgsqlCommand(
                CommentPrefix + "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
                conn))
            {
                terminate.Parameters.AddWithValue(databaseName);
                await terminate.ExecuteNonQueryAsync();
            }

            await using var drop = new NpgsqlCommand(CommentPrefix + $"DROP DATABASE IF EXISTS \"{databaseName}\"", conn);
            await drop.ExecuteNonQueryAsync();
        }
        catch
        {
        }
    }

    internal static async Task ExecAsync(string connectionString, string sql)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync();
    }

    internal static async Task<long> ScalarLongAsync(string connectionString, string sql)
    {
        await using var conn = new NpgsqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        object? val = await cmd.ExecuteScalarAsync();
        return val is null or DBNull ? 0L : Convert.ToInt64(val, CultureInfo.InvariantCulture);
    }

    // Local PostgreSQL installations can lack the optional pg_stat_statements extension.
    internal static async Task ResetPgStatStatementsAsync(string monitorConn)
    {
        try
        {
            await ExecAsync(monitorConn, CommentPrefix + "SELECT pg_stat_statements_reset()");
        }
        catch
        {
        }
    }

    // PostgreSQL 18 moved WAL sync counts from pg_stat_wal to pg_stat_io. Statement metrics are optional.
    internal static async Task<PgCounters> SnapshotPgAsync(string monitorConn, params string[] databaseNames)
    {
        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync();

        long commits = 0;
        if (databaseNames.Length > 0)
        {
            await using var dbCmd = new NpgsqlCommand(
                CommentPrefix + "SELECT coalesce(sum(xact_commit + xact_rollback), 0)::bigint FROM pg_stat_database WHERE datname = ANY($1)",
                conn);
            dbCmd.Parameters.AddWithValue(databaseNames);
            commits = Convert.ToInt64(await dbCmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
        }

        long walBytes = 0;
        long walSyncs = 0;
        await using (var walCmd = new NpgsqlCommand(
            CommentPrefix + "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint",
            conn))
        {
            walBytes = Convert.ToInt64(await walCmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
        }

        try
        {
            await using var syncCmd = new NpgsqlCommand(
                CommentPrefix + "SELECT wal_sync::bigint FROM pg_stat_wal",
                conn);
            walSyncs = Convert.ToInt64(await syncCmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
        }
        catch (PostgresException)
        {
            await using var ioCmd = new NpgsqlCommand(
                CommentPrefix + "SELECT coalesce(sum(fsyncs), 0)::bigint FROM pg_stat_io WHERE object = 'wal'",
                conn);
            walSyncs = Convert.ToInt64(await ioCmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
        }

        long stmts = 0;
        double dbMs = 0.0;
        if (databaseNames.Length > 0)
        {
            try
            {
                await using var stmtCmd = new NpgsqlCommand(
                    CommentPrefix + """
                    SELECT coalesce(sum(s.calls), 0)::bigint, coalesce(sum(s.total_exec_time), 0)::double precision
                    FROM pg_stat_statements s
                    JOIN pg_database d ON d.oid = s.dbid
                    WHERE d.datname = ANY($1)
                      AND s.query NOT LIKE '/* comparison-harness */%'
                    """,
                    conn);
                stmtCmd.Parameters.AddWithValue(databaseNames);
                await using var reader = await stmtCmd.ExecuteReaderAsync();
                if (await reader.ReadAsync())
                {
                    stmts = reader.GetInt64(0);
                    dbMs = reader.GetDouble(1);
                }
            }
            catch
            {
            }
        }

        return new PgCounters(commits, stmts, walBytes, dbMs, walSyncs);
    }

    internal static string FormatRow(
        string mode,
        string engine,
        int units,
        double elapsedS,
        PgCounters? beforePg,
        PgCounters? afterPg,
        CpuSnapshot? beforeCpu,
        CpuSnapshot? afterCpu,
        int payloadBytes,
        int handlerDelayMs,
        double? p50Ms = null,
        double? p95Ms = null,
        double? p99Ms = null,
        double? quietTenantP99Ms = null,
        double? recoveryTakeoverMs = null)
    {
        double rate = elapsedS > 0 ? units / elapsedS : 0.0;
        string commitsPer = beforePg is { } b1 && afterPg is { } a1 && units > 0
            ? ((double)(a1.Commits - b1.Commits) / units).ToString("F4", CultureInfo.InvariantCulture)
            : string.Empty;
        string stmtsPer = beforePg is { } b2 && afterPg is { } a2 && units > 0
            ? ((double)(a2.Statements - b2.Statements) / units).ToString("F3", CultureInfo.InvariantCulture)
            : string.Empty;
        string walPer = beforePg is { } b3 && afterPg is { } a3 && units > 0
            ? ((double)(a3.WalBytes - b3.WalBytes) / units).ToString("F1", CultureInfo.InvariantCulture)
            : string.Empty;
        string dbMsPer = beforePg is { } b4 && afterPg is { } a4 && units > 0
            ? ((a4.DbMs - b4.DbMs) / units).ToString("F3", CultureInfo.InvariantCulture)
            : string.Empty;
        string walSyncsPer = beforePg is { } b5 && afterPg is { } a5 && units > 0
            ? ((double)(a5.WalSyncs - b5.WalSyncs) / units).ToString("F4", CultureInfo.InvariantCulture)
            : string.Empty;
        string storeCpu = beforeCpu is { } c1 && afterCpu is { } c2
            ? BenchCpu.MsPerJob(c1.StoreNs, c2.StoreNs, units)
            : string.Empty;
        string workerCpu = beforeCpu is { } w1 && afterCpu is { } w2
            ? BenchCpu.MsPerJob(w1.WorkerNs, w2.WorkerNs, units)
            : string.Empty;

        static string FmtMs(double? val) => val is { } v ? v.ToString("F3", CultureInfo.InvariantCulture) : string.Empty;

        return string.Create(
            CultureInfo.InvariantCulture,
            $"{mode},{engine},{units},{elapsedS:F4},{rate:F1},0.0000,0.0,0.0000,0.0," +
            $"{commitsPer},{stmtsPer},{walPer},{dbMsPer},{walSyncsPer},{storeCpu},{workerCpu},{units}," +
            $"{payloadBytes},{handlerDelayMs},{FmtMs(p50Ms)},{FmtMs(p95Ms)},{FmtMs(p99Ms)},{FmtMs(quietTenantP99Ms)},{FmtMs(recoveryTakeoverMs)}");
    }

    internal static (double P50, double P95, double P99) Percentiles(IReadOnlyList<double> samples)
    {
        if (samples.Count == 0)
        {
            return (0.0, 0.0, 0.0);
        }

        double[] sorted = samples.ToArray();
        Array.Sort(sorted);
        return (Pick(sorted, 0.50), Pick(sorted, 0.95), Pick(sorted, 0.99));

        static double Pick(double[] arr, double q)
        {
            int idx = Math.Clamp((int)Math.Ceiling(q * arr.Length) - 1, 0, arr.Length - 1);
            return arr[idx];
        }
    }

    private static async Task EmitLineAsync(StreamWriter? writer, string line)
    {
        Console.WriteLine(line);
        if (writer is not null)
        {
            await writer.WriteLineAsync(line);
            await writer.FlushAsync();
        }
    }
}
