using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;

using Npgsql;

using Strategos.Durable.Allocation;
using Strategos.Execution;

namespace StrategosBench;

internal static class Program
{
    private const string HarnessTag = "comparison-harness";
    private const string CommentPrefix = "/* " + HarnessTag + " */ ";
    private static int databaseSequence;

    public static async Task Main(string[] args)
    {
        ArgumentNullException.ThrowIfNull(args);
        CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;

        string host = args.Length > 0 ? args[0] : "Host=127.0.0.1;Port=5432;Username=postgres;Password=postgres";
        string modeFilter = args.Length > 1 ? args[1] : "all";
        string policyFilter = args.Length > 2 ? args[2] : "all";
        int[] depths = args.Length > 3
            ? args[3]
                .Split(',', StringSplitOptions.RemoveEmptyEntries)
                .Select(x => int.Parse(x, CultureInfo.InvariantCulture))
                .ToArray()
            : [64, 2048, 20000];
        string? outputPath = args.Length > 4 ? args[4] : null;

        string monitorConn = $"{host};Database=postgres;Application Name={HarnessTag}";
        string[] allPolicies = ["Fifo", "Exact", "Relaxed", "Keyed", "KeyedExact", "KeyedRelaxed"];
        string[] allModes = ["default", "strict4", "window20", "window64"];

        string[] policies = allPolicies
            .Where(p => string.Equals(policyFilter, "all", StringComparison.OrdinalIgnoreCase)
                || policyFilter.Split(',').Any(f => string.Equals(p, f, StringComparison.OrdinalIgnoreCase)))
            .ToArray();
        string[] modes = allModes
            .Where(m => string.Equals(modeFilter, "all", StringComparison.OrdinalIgnoreCase)
                || modeFilter.Split(',').Any(f => string.Equals(m, f, StringComparison.OrdinalIgnoreCase)))
            .ToArray();

        await using StreamWriter? fileWriter = outputPath is not null ? new StreamWriter(outputPath) : null;
        await EmitLineAsync(
            fileWriter,
            "mode,policy,jobs,drain_s,drain_per_s,event_s,event_per_s,commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job")
            .ConfigureAwait(false);

        foreach (string mode in modes)
        {
            foreach (string policy in policies)
            {
                foreach (int jobs in depths)
                {
                    string row = await RunCellAsync(host, monitorConn, mode, policy, jobs).ConfigureAwait(false);
                    await EmitLineAsync(fileWriter, row).ConfigureAwait(false);
                }
            }
        }
    }

    private static async Task EmitLineAsync(StreamWriter? writer, string line)
    {
        Console.WriteLine(line);
        if (writer is not null)
        {
            await writer.WriteLineAsync(line).ConfigureAwait(false);
            await writer.FlushAsync().ConfigureAwait(false);
        }
    }

    private static async Task<string> RunCellAsync(string host, string monitorConn, string mode, string policy, int jobs)
    {
        int seq = Interlocked.Increment(ref databaseSequence);
        string dbName = string.Create(CultureInfo.InvariantCulture, $"swb_{mode}_{policy}_{jobs}_{seq}").ToLowerInvariant();
        await RecreateDatabaseAsync(monitorConn, dbName).ConfigureAwait(false);
        try
        {
            string benchConn = $"{host};Database={dbName};Application Name=strategos-worker;Max Auto Prepare=64;Auto Prepare Min Usages=2";
            string harnessConn = $"{host};Database={dbName};Application Name={HarnessTag}";

            await SeedAndWarmAsync(benchConn, harnessConn, mode, policy, jobs).ConfigureAwait(false);

            await ResetCountersAsync(monitorConn).ConfigureAwait(false);
            var before = await ReadCountersAsync(monitorConn, dbName).ConfigureAwait(false);

            var limits = BuildLimits(mode, policy, jobs);
            var options = BuildOptions(mode);
            var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded, "done");

            long startTick;
            double drainSeconds;
            await using (var ds = NpgsqlDataSource.Create(benchConn))
            {
                await using var dispatcher = new PostgresWorkDispatcher(
                    ds,
                    "bench-pool",
                    limits,
                    (_, _) => ValueTask.FromResult(success),
                    options);

                startTick = Stopwatch.GetTimestamp();
                long completed = await dispatcher.DrainAsync().ConfigureAwait(false);
                drainSeconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
                if (completed != jobs)
                {
                    throw new InvalidOperationException(
                        string.Create(CultureInfo.InvariantCulture, $"Expected {jobs} completions, got {completed}."));
                }
            }

            var after = await ReadCountersAsync(monitorConn, dbName).ConfigureAwait(false);
            double eventSeconds = await ReadOutcomeSpanAsync(harnessConn, "bench-pool", jobs).ConfigureAwait(false);

            long commits = Math.Max(0, after.Commits - before.Commits);
            long statements = Math.Max(0, after.Statements - before.Statements);
            long walBytes = Math.Max(0, after.WalBytes - before.WalBytes);
            double dbMs = Math.Max(0.0, after.DbMs - before.DbMs);

            double drainRate = jobs / drainSeconds;
            double eventRate = eventSeconds > 0 ? jobs / eventSeconds : drainRate;

            return string.Create(
                CultureInfo.InvariantCulture,
                $"{mode},{policy},{jobs},{drainSeconds:F4},{drainRate:F1},{eventSeconds:F4},{eventRate:F1},{(double)commits / jobs:F4},{(double)statements / jobs:F3},{(double)walBytes / jobs:F1},{dbMs / jobs:F3}");
        }
        finally
        {
            await DropDatabaseAsync(monitorConn, dbName).ConfigureAwait(false);
        }
    }

    private static AllocationLimits BuildLimits(string mode, string policy, int jobs)
    {
        int window = mode switch
        {
            "strict4" => 4,
            "window20" => 20,
            "window64" => 64,
            "default" => 128,
            _ => throw new ArgumentOutOfRangeException(nameof(mode)),
        };
        int keyConcurrency = mode switch
        {
            "strict4" => 1,
            "window20" => 4,
            "window64" => 16,
            "default" => 32,
            _ => 1,
        };

        return policy switch
        {
            "Fifo" => new(window, window) { FirstInFirstOut = true },
            "Exact" => new(window, window) { VirtualPriority = new(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1), PoolWide: true) },
            "Relaxed" => new(window, window) { RelaxedPriority = new(4, 16) },
            "Keyed" => new(window, window) { FairnessKey = new(Math.Max(jobs, 256), keyConcurrency) },
            "KeyedExact" => new(window, window)
            {
                FairnessKey = new(Math.Max(jobs, 256), keyConcurrency),
                VirtualPriority = new(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1)),
            },
            "KeyedRelaxed" => new(window, window)
            {
                FairnessKey = new(Math.Max(jobs, 256), keyConcurrency),
                RelaxedPriority = new(4, 16),
            },
            _ => throw new ArgumentOutOfRangeException(nameof(policy)),
        };
    }

    private static PostgresWorkDispatcherOptions? BuildOptions(string mode) => mode switch
    {
        "strict4" => new PostgresWorkDispatcherOptions
        {
            WorkerCount = 4,
            PrefetchPerWorker = 0,
            CompletionBatchSize = 4,
        },
        "window20" => new PostgresWorkDispatcherOptions
        {
            WorkerCount = 4,
            PrefetchPerWorker = 4,
            CompletionBatchSize = 20,
        },
        "window64" => new PostgresWorkDispatcherOptions
        {
            WorkerCount = 4,
            PrefetchPerWorker = 15,
            CompletionBatchSize = 64,
        },
        "default" => null,
        _ => throw new ArgumentOutOfRangeException(nameof(mode)),
    };

    private static async Task SeedAndWarmAsync(string benchConn, string harnessConn, string mode, string policy, int jobs)
    {
        var allocator = new PostgresAllocator();
        await using (var conn = new NpgsqlConnection(harnessConn))
        {
            await conn.OpenAsync().ConfigureAwait(false);
            await using var tx = await conn.BeginTransactionAsync().ConfigureAwait(false);
            await allocator.InitializeAsync(tx).ConfigureAwait(false);
            await tx.CommitAsync().ConfigureAwait(false);
        }

        await SeedPoolAsync(harnessConn, allocator, "warm-pool", BuildLimits(mode, policy, 200), policy, 200).ConfigureAwait(false);
        await using (var warmDs = NpgsqlDataSource.Create(benchConn))
        {
            await using var warmDispatcher = new PostgresWorkDispatcher(
                warmDs,
                "warm-pool",
                BuildLimits(mode, policy, 200),
                (_, _) => ValueTask.FromResult(new AllocationOutcome(AllocationOutcomeKind.Succeeded, "done")),
                BuildOptions(mode));
            long warmDone = await warmDispatcher.DrainAsync().ConfigureAwait(false);
            if (warmDone != 200)
            {
                throw new InvalidOperationException(
                    string.Create(CultureInfo.InvariantCulture, $"Warmup expected 200, got {warmDone}."));
            }
        }

        await SeedPoolAsync(harnessConn, allocator, "bench-pool", BuildLimits(mode, policy, jobs), policy, jobs).ConfigureAwait(false);
        await using (var vacuumConn = new NpgsqlConnection(harnessConn))
        {
            await vacuumConn.OpenAsync().ConfigureAwait(false);
            await using var analyze = new NpgsqlCommand(CommentPrefix + "VACUUM ANALYZE;", vacuumConn);
            await analyze.ExecuteNonQueryAsync().ConfigureAwait(false);
        }
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "CommentPrefix is a compile-time constant.")]
    private static async Task SeedPoolAsync(
        string harnessConn,
        PostgresAllocator allocator,
        string pool,
        AllocationLimits limits,
        string policy,
        int count)
    {
        bool keyed = policy.StartsWith("Keyed", StringComparison.Ordinal);
        bool virtualRank = limits.VirtualPriority is not null;
        bool usePriority = !limits.FirstInFirstOut && !virtualRank;
        byte[] fp = SHA256.HashData(Encoding.UTF8.GetBytes("{}"));
        var deadline = DateTimeOffset.UtcNow.AddHours(2);

        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync().ConfigureAwait(false);
        await using var tx = await conn.BeginTransactionAsync().ConfigureAwait(false);
        await allocator.SetGenerationAsync(tx, "tenant", $"scope-{pool}", 1).ConfigureAwait(false);

        var firstReq = new AllocationRequest("tenant", $"scope-{pool}", 1, Guid.NewGuid(), pool, "op-0", "{}", deadline)
        {
            FairnessKey = keyed ? "k0" : null,
        };
        var status = await allocator
            .RecordWorkflowIntentAsync(tx, firstReq, new WorkflowPendingLimits(count + 16, count + 16), 0, limits, default)
            .ConfigureAwait(false);
        if (status != IntentStatus.Recorded)
        {
            throw new InvalidOperationException($"Seed first intent failed: {status}");
        }

        if (count > 1)
        {
            string sql = CommentPrefix + """
                WITH gen AS MATERIALIZED (
                    SELECT gs AS idx, gen_random_uuid() AS vid
                    FROM generate_series(1, $1) AS gs
                ), ins_intent AS (
                    INSERT INTO strategos_allocation.intent
                        (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline, fairness_key)
                    SELECT 'tenant', g.vid, $2, 1, $3, 'op-' || g.idx::text, $4, $9, $5,
                           CASE WHEN $6 THEN 'k' || (g.idx % 8)::text END
                    FROM gen AS g
                    RETURNING invocation_id, fairness_key
                )
                INSERT INTO strategos_allocation.workflow_pending
                    (tenant, invocation_id, pool, priority, virtual_time)
                SELECT 'tenant', g.vid, $3,
                       CASE WHEN $7 THEN (g.idx % 5)::integer ELSE 0 END,
                       CASE WHEN $8 THEN (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint + ((g.idx % 3) * 1000000)::bigint END
                FROM gen AS g
                JOIN ins_intent AS ii ON ii.invocation_id = g.vid
                ORDER BY g.idx
                """;
            await using var bulk = new NpgsqlCommand(sql, conn, tx);
            bulk.Parameters.AddWithValue(count - 1);
            bulk.Parameters.AddWithValue($"scope-{pool}");
            bulk.Parameters.AddWithValue(pool);
            bulk.Parameters.AddWithValue(fp);
            bulk.Parameters.AddWithValue(deadline.ToUniversalTime());
            bulk.Parameters.AddWithValue(keyed);
            bulk.Parameters.AddWithValue(usePriority);
            bulk.Parameters.AddWithValue(virtualRank);
            bulk.Parameters.AddWithValue("{}");
            await bulk.ExecuteNonQueryAsync().ConfigureAwait(false);
        }

        await tx.CommitAsync().ConfigureAwait(false);
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "CommentPrefix is a compile-time constant.")]
    private static async Task<double> ReadOutcomeSpanAsync(string harnessConn, string pool, int expected)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync().ConfigureAwait(false);
        string sql = CommentPrefix + """
            SELECT count(*), coalesce(extract(epoch FROM max(o.recorded_at) - min(o.recorded_at))::float8, 0)
            FROM strategos_allocation.outcome AS o
            JOIN strategos_allocation.intent AS i USING (tenant, work_id)
            WHERE i.pool = $1
            """;
        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue(pool);
        await using var r = await cmd.ExecuteReaderAsync().ConfigureAwait(false);
        await r.ReadAsync().ConfigureAwait(false);
        long actual = r.GetInt64(0);
        if (actual != expected)
        {
            throw new InvalidOperationException(
                string.Create(CultureInfo.InvariantCulture, $"Outcome census mismatch: expected {expected}, got {actual}."));
        }

        return r.GetDouble(1);
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "dbName is generated internally by RunCellAsync.")]
    private static async Task RecreateDatabaseAsync(string monitorConn, string dbName)
    {
        await DropDatabaseAsync(monitorConn, dbName).ConfigureAwait(false);
        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync().ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand($"CREATE DATABASE \"{dbName}\"", conn);
        await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "dbName is generated internally by RunCellAsync.")]
    private static async Task DropDatabaseAsync(string monitorConn, string dbName)
    {
        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync().ConfigureAwait(false);
        await using (var term = new NpgsqlCommand(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = @db AND pid <> pg_backend_pid()",
            conn))
        {
            term.Parameters.AddWithValue("db", dbName);
            await term.ExecuteNonQueryAsync().ConfigureAwait(false);
        }

        await using var cmd = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{dbName}\"", conn);
        await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
    }

    private static async Task ResetCountersAsync(string monitorConn)
    {
        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync().ConfigureAwait(false);
        await using var cmd = new NpgsqlCommand("SELECT pg_stat_statements_reset()", conn);
        await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "HarnessTag is a compile-time constant.")]
    private static async Task<(long Statements, long WalBytes, double DbMs, long Commits)> ReadCountersAsync(string monitorConn, string dbName)
    {
        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync().ConfigureAwait(false);
        await using (var flush = new NpgsqlCommand("SELECT pg_stat_force_next_flush()", conn))
        {
            await flush.ExecuteNonQueryAsync().ConfigureAwait(false);
        }

        string sql = $"""
            SELECT
                (SELECT coalesce(sum(calls), 0)::bigint FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
                 WHERE d.datname = @db AND s.query NOT LIKE '%{HarnessTag}%'),
                (SELECT coalesce(sum(wal_bytes), 0)::bigint FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
                 WHERE d.datname = @db AND s.query NOT LIKE '%{HarnessTag}%'),
                (SELECT coalesce(sum(total_exec_time + total_plan_time), 0)::float8 FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
                 WHERE d.datname = @db AND s.query NOT LIKE '%{HarnessTag}%'),
                (SELECT xact_commit::bigint FROM pg_stat_database WHERE datname = @db)
            """;
        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("db", dbName);
        await using var r = await cmd.ExecuteReaderAsync().ConfigureAwait(false);
        await r.ReadAsync().ConfigureAwait(false);
        return (r.GetInt64(0), r.GetInt64(1), r.GetDouble(2), r.GetInt64(3));
    }
}
