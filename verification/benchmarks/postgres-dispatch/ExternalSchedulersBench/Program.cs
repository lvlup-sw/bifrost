using System.Diagnostics;
using System.Globalization;

using Hangfire;
using Hangfire.PostgreSql;
using Hangfire.PostgreSql.Factories;

using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using TickerQ.DependencyInjection;
using TickerQ.EntityFrameworkCore.DbContextFactory;
using TickerQ.EntityFrameworkCore.DependencyInjection;
using TickerQ.Utilities;
using TickerQ.Utilities.Entities;
using TickerQ.Utilities.Interfaces.Managers;

namespace ExternalSchedulersBench;

internal static class Program
{
    private const string HarnessTag = "comparison-harness";
    private const string CommentPrefix = "/* " + HarnessTag + " */ ";
    private static int databaseSequence;

    public static async Task Main(string[] args)
    {
        ArgumentNullException.ThrowIfNull(args);
        CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
        TickerFunctionProvider.Build();

        if (args.Length > 0 && args[0] == "--child-tickerq")
        {
            await RunChildTickerQAsync(
                args[1],
                args[2],
                args[3],
                int.Parse(args[4], CultureInfo.InvariantCulture),
                args[5] == "seed");
            return;
        }

        if (args.Length > 0 && args[0] == "--child-hangfire")
        {
            await RunChildHangfireAsync(
                args[1],
                args[2],
                int.Parse(args[3], CultureInfo.InvariantCulture),
                int.Parse(args[4], CultureInfo.InvariantCulture));
            return;
        }

        if (args.Length > 0 && args[0] == "--restate")
        {
            await RunRestateSuiteAsync(
                args[1],
                args[2],
                args[3],
                args[4],
                args.Length > 5 ? args[5] : null,
                args.Length > 6 ? Math.Max(1, int.Parse(args[6], CultureInfo.InvariantCulture)) : 1);
            return;
        }

        string pgHost = args.Length > 0 ? args[0] : "Host=127.0.0.1;Port=5432;Username=postgres;Password=postgres";
        string modeFilter = args.Length > 1 ? args[1] : "all";
        int[] depths = args.Length > 2
            ? args[2]
                .Split(',', StringSplitOptions.RemoveEmptyEntries)
                .Select(x => int.Parse(x, CultureInfo.InvariantCulture))
                .ToArray()
            : [64, 2048, 20000];
        string? outputPath = args.Length > 3 ? args[3] : null;

        string monitorConn = $"{pgHost};Database=postgres;Application Name={HarnessTag}";
        await DropStaleBenchDatabasesAsync(monitorConn);

        string[] allModes =
        [
            "tickerq-strict4",
            "tickerq-default",
            "tickerq-tuned64",
            "tickerq-unpaced64",
            "hangfire-strict4",
            "hangfire-w32",
        ];
        string[] modes = allModes
            .Where(m => string.Equals(modeFilter, "all", StringComparison.OrdinalIgnoreCase)
                || modeFilter.Split(',').Any(f => string.Equals(m, f, StringComparison.OrdinalIgnoreCase)))
            .ToArray();

        await using StreamWriter? fileWriter = outputPath is not null ? new StreamWriter(outputPath) : null;
        await EmitLineAsync(
            fileWriter,
            "mode,engine,jobs,drain_s,drain_per_s,handler_s,handler_per_s,event_s,event_per_s,commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job");

        string selfExe = Environment.ProcessPath ?? throw new InvalidOperationException("ProcessPath unavailable.");
        string selfDll = Path.Combine(AppContext.BaseDirectory, "ExternalSchedulersBench.dll");

        foreach (string mode in modes)
        {
            foreach (int jobs in depths)
            {
                string row = mode.StartsWith("hangfire-", StringComparison.Ordinal)
                    ? await OrchestrateHangfireAsync(selfExe, selfDll, pgHost, monitorConn, mode, jobs)
                    : await OrchestrateTickerQAsync(selfExe, selfDll, pgHost, monitorConn, mode, jobs);
                await EmitLineAsync(fileWriter, row);
            }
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

    private static async Task RunRestateSuiteAsync(
        string containerEngine,
        string restateImage,
        string modeFilter,
        string depthsCsv,
        string? outputPath,
        int repeats)
    {
        int[] depths = depthsCsv
            .Split(',', StringSplitOptions.RemoveEmptyEntries)
            .Select(x => int.Parse(x, CultureInfo.InvariantCulture))
            .ToArray();
        string[] modes = RestateBenchRunner.AllModes
            .Where(m => string.Equals(modeFilter, "all", StringComparison.OrdinalIgnoreCase)
                || modeFilter.Split(',').Any(f => string.Equals(m, f, StringComparison.OrdinalIgnoreCase)))
            .ToArray();

        await using StreamWriter? fileWriter = outputPath is not null ? new StreamWriter(outputPath) : null;
        await EmitLineAsync(
            fileWriter,
            "mode,engine,jobs,drain_s,drain_per_s,handler_s,handler_per_s,event_s,event_per_s,commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,run");

        foreach (string mode in modes)
        {
            foreach (int jobs in depths)
            {
                for (int run = 1; run <= repeats; run++)
                {
                    string row = await RestateBenchRunner
                        .RunCellInFreshContainerAsync(containerEngine, restateImage, mode, jobs);
                    await EmitLineAsync(fileWriter, string.Create(CultureInfo.InvariantCulture, $"{row},{run}"));
                }
            }
        }
    }

    private static async Task<string> OrchestrateTickerQAsync(
        string selfExe,
        string selfDll,
        string pgHost,
        string monitorConn,
        string mode,
        int jobs)
    {
        int seq = Interlocked.Increment(ref databaseSequence);
        string dbName = string.Create(CultureInfo.InvariantCulture, $"tqb_{mode.Replace('-', '_')}_{jobs}_{seq}").ToLowerInvariant();
        await RecreateDatabaseAsync(monitorConn, dbName);
        try
        {
            string workerConn = $"{pgHost};Database={dbName};Application Name=tickerq-worker;Maximum Pool Size=128";
            string harnessConn = $"{pgHost};Database={dbName};Application Name={HarnessTag}";

            string warmOut = await RunSubprocessAsync(
                selfExe,
                selfDll,
                ["--child-tickerq", workerConn, harnessConn, mode, "200", "seed"],
                TimeSpan.FromMinutes(2));
            string tableSql = ParseTaggedLine(warmOut, "TABLE:");

            await ClearJobsAsync(harnessConn, tableSql);
            bool unpaced = mode.Contains("unpaced", StringComparison.Ordinal);
            if (!unpaced)
            {
                await SeedTickerQJobsDirectAsync(harnessConn, jobs);
            }

            await VacuumAnalyzeAsync(harnessConn);
            await ResetCountersAsync(monitorConn);
            var before = await ReadCountersAsync(monitorConn, dbName);

            string runOut = await RunSubprocessAsync(
                selfExe,
                selfDll,
                ["--child-tickerq", workerConn, harnessConn, mode, jobs.ToString(CultureInfo.InvariantCulture), unpaced ? "live" : "preloaded"],
                TimeSpan.FromMinutes(6));

            string[] timing = ParseTaggedLine(runOut, "TIMING:").Split(',');
            double drainSeconds = double.Parse(timing[0], CultureInfo.InvariantCulture);
            double handlerSeconds = double.Parse(timing[1], CultureInfo.InvariantCulture);

            var after = await ReadCountersAsync(monitorConn, dbName);
            double eventSeconds = await ReadTickerQEventSpanAsync(harnessConn, tableSql, jobs);

            long commits = Math.Max(0, after.Commits - before.Commits);
            long statements = Math.Max(0, after.Statements - before.Statements);
            long walBytes = Math.Max(0, after.WalBytes - before.WalBytes);
            double dbMs = Math.Max(0.0, after.DbMs - before.DbMs);

            double drainRate = jobs / drainSeconds;
            double handlerRate = jobs / handlerSeconds;
            double eventRate = eventSeconds > 0 ? jobs / eventSeconds : drainRate;

            return string.Create(
                CultureInfo.InvariantCulture,
                $"{mode},TickerQ-10.3.0,{jobs},{drainSeconds:F4},{drainRate:F1},{handlerSeconds:F4},{handlerRate:F1},{eventSeconds:F4},{eventRate:F1},{(double)commits / jobs:F4},{(double)statements / jobs:F3},{(double)walBytes / jobs:F1},{dbMs / jobs:F3}");
        }
        finally
        {
            await DropDatabaseAsync(monitorConn, dbName);
        }
    }

    private static async Task RunChildTickerQAsync(string workerConn, string harnessConn, string mode, int jobs, bool seedFirst)
    {
        string tableSql;
        await using (var schemaCtx = CreateStandaloneTickerQContext(harnessConn))
        {
            await schemaCtx.Database.EnsureCreatedAsync();
            var et = schemaCtx.Model.FindEntityType(typeof(TimeTickerEntity))
                ?? throw new InvalidOperationException("TimeTickerEntity metadata not found.");
            string? schema = et.GetSchema();
            string table = et.GetTableName() ?? throw new InvalidOperationException("Table name not found.");
            tableSql = string.IsNullOrEmpty(schema) ? $"\"{table}\"" : $"\"{schema}\".\"{table}\"";
        }

        Console.WriteLine("TABLE:" + tableSql);

        if (seedFirst)
        {
            await SeedTickerQJobsDirectAsync(harnessConn, jobs);
        }

        bool liveEnqueue = !seedFirst && mode.Contains("unpaced", StringComparison.Ordinal);

        using var workerHost = BuildTickerQHost(workerConn, mode, enableWorkers: true);
        BenchJobs.Reset(jobs);
        long startTick = Stopwatch.GetTimestamp();
        workerHost.UseTickerQ();
        await workerHost.StartAsync();

        if (liveEnqueue)
        {
            BenchJobs.Reset(jobs);
            startTick = Stopwatch.GetTimestamp();
            await EnqueueLiveInHostAsync(workerHost.Services, jobs);
        }

        await WaitTickerQDurableDoneAsync(harnessConn, tableSql, jobs, TimeSpan.FromMinutes(5));
        double drainSeconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
        double handlerSeconds = BenchJobs.ElapsedSecondsFrom(startTick, drainSeconds);

        Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"TIMING:{drainSeconds:F6},{handlerSeconds:F6}"));
        await workerHost.StopAsync();
    }

    private static async Task<string> OrchestrateHangfireAsync(
        string selfExe,
        string selfDll,
        string pgHost,
        string monitorConn,
        string mode,
        int jobs)
    {
        int workers = mode == "hangfire-strict4" ? 4 : 32;
        int seq = Interlocked.Increment(ref databaseSequence);
        string dbName = string.Create(CultureInfo.InvariantCulture, $"hfb_{workers}_{jobs}_{seq}").ToLowerInvariant();
        await RecreateDatabaseAsync(monitorConn, dbName);
        try
        {
            string workerConn = $"{pgHost};Database={dbName};Application Name=hangfire-worker;Maximum Pool Size=128";
            string harnessConn = $"{pgHost};Database={dbName};Application Name={HarnessTag}";

            string runOut = await RunSubprocessAsync(
                selfExe,
                selfDll,
                ["--child-hangfire", workerConn, harnessConn, workers.ToString(CultureInfo.InvariantCulture), jobs.ToString(CultureInfo.InvariantCulture)],
                TimeSpan.FromMinutes(10));

            string[] timing = ParseTaggedLine(runOut, "TIMING:").Split(',');
            double drainSeconds = double.Parse(timing[0], CultureInfo.InvariantCulture);
            double handlerSeconds = double.Parse(timing[1], CultureInfo.InvariantCulture);
            long commits = long.Parse(timing[2], CultureInfo.InvariantCulture);
            long statements = long.Parse(timing[3], CultureInfo.InvariantCulture);
            long walBytes = long.Parse(timing[4], CultureInfo.InvariantCulture);
            double dbMs = double.Parse(timing[5], CultureInfo.InvariantCulture);
            double eventSeconds = double.Parse(timing[6], CultureInfo.InvariantCulture);

            double drainRate = jobs / drainSeconds;
            double handlerRate = jobs / handlerSeconds;
            double eventRate = eventSeconds > 0 ? jobs / eventSeconds : drainRate;

            return string.Create(
                CultureInfo.InvariantCulture,
                $"{mode},Hangfire-1.8.25,{jobs},{drainSeconds:F4},{drainRate:F1},{handlerSeconds:F4},{handlerRate:F1},{eventSeconds:F4},{eventRate:F1},{(double)commits / jobs:F4},{(double)statements / jobs:F3},{(double)walBytes / jobs:F1},{dbMs / jobs:F3}");
        }
        finally
        {
            await DropDatabaseAsync(monitorConn, dbName);
        }
    }

    private static async Task RunChildHangfireAsync(string workerConn, string harnessConn, int workers, int jobs)
    {
        var csb = new NpgsqlConnectionStringBuilder(harnessConn);
        string dbName = csb.Database ?? throw new InvalidOperationException("Missing dbName");
        csb.Database = "postgres";
        string monitorConn = csb.ConnectionString;

        GlobalConfiguration.Configuration
            .SetDataCompatibilityLevel(CompatibilityLevel.Version_180)
            .UseSimpleAssemblyNameTypeSerializer()
            .UseRecommendedSerializerSettings();

        var storage = new PostgreSqlStorage(
            new NpgsqlConnectionFactory(workerConn, new PostgreSqlStorageOptions
            {
                SchemaName = "hangfire",
                PrepareSchemaIfNecessary = true,
                QueuePollInterval = TimeSpan.FromSeconds(1),
            }),
            new PostgreSqlStorageOptions
            {
                SchemaName = "hangfire",
                PrepareSchemaIfNecessary = true,
                QueuePollInterval = TimeSpan.FromSeconds(1),
            });
        JobStorage.Current = storage;
        using (var initConn = storage.GetConnection())
        {
        }

        await PreloadHangfireAsync(storage, 200);
        BenchJobs.Reset(200);
        using (var warmServer = new BackgroundJobServer(
            new BackgroundJobServerOptions { WorkerCount = workers, ServerName = "warm-hf" },
            storage))
        {
            await WaitHangfireSucceededAsync(harnessConn, 200, TimeSpan.FromMinutes(2));
            warmServer.SendStop();
        }

        await ClearHangfireTablesAsync(harnessConn);
        await PreloadHangfireAsync(storage, jobs);
        await VacuumAnalyzeAsync(harnessConn);

        await ResetCountersAsync(monitorConn);
        var before = await ReadCountersAsync(monitorConn, dbName);

        BenchJobs.Reset(jobs);
        long startTick = Stopwatch.GetTimestamp();
        double drainSeconds;
        double handlerSeconds;

        using (var server = new BackgroundJobServer(
            new BackgroundJobServerOptions { WorkerCount = workers, ServerName = $"bench-hf-{workers}" },
            storage))
        {
            await WaitHangfireSucceededAsync(harnessConn, jobs, TimeSpan.FromMinutes(8));
            drainSeconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
            handlerSeconds = BenchJobs.ElapsedSecondsFrom(startTick, drainSeconds);
            server.SendStop();
        }

        var after = await ReadCountersAsync(monitorConn, dbName);
        double eventSeconds = await ReadHangfireEventSpanAsync(harnessConn, jobs);

        long commits = Math.Max(0, after.Commits - before.Commits);
        long statements = Math.Max(0, after.Statements - before.Statements);
        long walBytes = Math.Max(0, after.WalBytes - before.WalBytes);
        double dbMs = Math.Max(0.0, after.DbMs - before.DbMs);

        Console.WriteLine(string.Create(
            CultureInfo.InvariantCulture,
            $"TIMING:{drainSeconds:F6},{handlerSeconds:F6},{commits},{statements},{walBytes},{dbMs:F3},{eventSeconds:F6}"));
    }

    private static TickerQDbContext CreateStandaloneTickerQContext(string connString)
    {
        var opts = new DbContextOptionsBuilder<TickerQDbContext>()
            .UseNpgsql(connString)
            .Options;
        return new TickerQDbContext(opts);
    }

    private static async Task SeedTickerQJobsDirectAsync(string harnessConn, int jobs)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        string sql = CommentPrefix + """
            INSERT INTO ticker."TimeTickers"
                ("Id", "Function", "Status", "ExecutionTime", "CreatedAt", "UpdatedAt", "ElapsedTime", "Retries", "RetryCount")
            SELECT
                gen_random_uuid(),
                'Noop',
                0,
                now() - interval '5 seconds',
                now(),
                now(),
                0,
                0,
                0
            FROM generate_series(1, $1)
            """;
        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue(jobs);
        await cmd.ExecuteNonQueryAsync();
    }

    private static IHost BuildTickerQHost(string connString, string mode, bool enableWorkers)
    {
        return Host.CreateDefaultBuilder()
            .ConfigureLogging(l =>
            {
                l.ClearProviders();
                l.SetMinimumLevel(LogLevel.Error);
            })
            .ConfigureServices(services =>
            {
                services.AddTickerQ(opt =>
                {
                    opt.IgnoreSeedDefinedCronTickers();
                    if (!enableWorkers)
                    {
                        opt.DisableBackgroundServices();
                    }

                    ApplyTickerQModeOptions(opt, mode);
                    opt.AddOperationalStore(ef =>
                    {
                        ef.UseTickerQDbContext<TickerQDbContext>(db => db.UseNpgsql(connString));
                    });
                });
            })
            .Build();
    }

    private static void ApplyTickerQModeOptions(TickerOptionsBuilder<TimeTickerEntity, CronTickerEntity> opt, string mode)
    {
        if (mode == "tickerq-default")
        {
            return;
        }

        if (mode == "tickerq-strict4")
        {
            opt.ConfigureScheduler(s =>
            {
                s.MaxConcurrency = 4;
                s.MinPollingInterval = TimeSpan.FromMilliseconds(50);
                s.FallbackIntervalChecker = TimeSpan.FromMilliseconds(250);
            });
            return;
        }

        opt.ConfigureScheduler(s =>
        {
            s.MaxConcurrency = 64;
            s.MinPollingInterval = TimeSpan.FromMilliseconds(20);
            s.FallbackIntervalChecker = TimeSpan.FromMilliseconds(200);
        });
    }

    private static async Task EnqueueLiveInHostAsync(IServiceProvider services, int jobs)
    {
        DateTime due = DateTime.UtcNow.AddSeconds(-1);
        for (int offset = 0; offset < jobs; offset += 500)
        {
            int batchCount = Math.Min(500, jobs - offset);
            var batch = new List<TimeTickerEntity>(batchCount);
            for (int i = 0; i < batchCount; i++)
            {
                batch.Add(new TimeTickerEntity
                {
                    Id = Guid.NewGuid(),
                    Function = "Noop",
                    ExecutionTime = due,
                });
            }

            using var scope = services.CreateScope();
            var manager = scope.ServiceProvider.GetRequiredService<ITimeTickerManager<TimeTickerEntity>>();
            var res = await manager.AddBatchAsync(batch, CancellationToken.None);
            if (!res.IsSucceeded)
            {
                throw res.Exception ?? new InvalidOperationException("TickerQ AddBatchAsync failed.");
            }
        }
    }

    private static async Task PreloadHangfireAsync(JobStorage storage, int jobs)
    {
        int next = 0;
        await Parallel.ForEachAsync(
            Enumerable.Range(0, 8),
            new ParallelOptions { MaxDegreeOfParallelism = 8 },
            (_, _) =>
            {
                var client = new BackgroundJobClient(storage);
                int idx;
                while ((idx = Interlocked.Increment(ref next)) <= jobs)
                {
                    client.Enqueue(() => HangfireBenchJobs.Noop());
                }

                return ValueTask.CompletedTask;
            });
    }

    private static async Task ClearHangfireTablesAsync(string harnessConn)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            CommentPrefix + "TRUNCATE TABLE hangfire.job, hangfire.jobqueue, hangfire.state, hangfire.jobparameter, hangfire.counter, hangfire.aggregatedcounter RESTART IDENTITY CASCADE;",
            conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task WaitHangfireSucceededAsync(string harnessConn, int expected, TimeSpan timeout)
    {
        long start = Stopwatch.GetTimestamp();
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        while (true)
        {
            await using var cmd = new NpgsqlCommand(
                CommentPrefix + "SELECT count(*)::bigint FROM hangfire.job WHERE statename = 'Succeeded'",
                conn);
            long done = Convert.ToInt64(await cmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
            if (done >= expected)
            {
                return;
            }

            if (Stopwatch.GetElapsedTime(start) > timeout)
            {
                throw new TimeoutException($"Hangfire timed out waiting for Succeeded: {done}/{expected}.");
            }

            await Task.Delay(5);
        }
    }

    private static async Task<double> ReadHangfireEventSpanAsync(string harnessConn, int expected)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        string sql = CommentPrefix + """
            SELECT count(*)::bigint, coalesce(extract(epoch FROM max(createdat) - min(createdat))::float8, 0)
            FROM hangfire.state
            WHERE name = 'Succeeded'
            """;
        await using var cmd = new NpgsqlCommand(sql, conn);
        await using var r = await cmd.ExecuteReaderAsync();
        await r.ReadAsync();
        long count = r.GetInt64(0);
        if (count < expected)
        {
            throw new InvalidOperationException($"Expected {expected} Hangfire Succeeded states, got {count}.");
        }

        return r.GetDouble(1);
    }

    private static async Task WaitTickerQDurableDoneAsync(string harnessConn, string tableSql, int expected, TimeSpan timeout)
    {
        long start = Stopwatch.GetTimestamp();
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        while (true)
        {
            await using var cmd = new NpgsqlCommand(
                CommentPrefix + $"SELECT count(*)::bigint, count(*) FILTER (WHERE \"Status\" = 5)::bigint FROM {tableSql} WHERE \"Status\" IN (3, 4, 5)",
                conn);
            await using var r = await cmd.ExecuteReaderAsync();
            await r.ReadAsync();
            long terminal = r.GetInt64(0);
            long failed = r.GetInt64(1);
            await r.CloseAsync();

            if (failed > 0)
            {
                throw new InvalidOperationException($"TickerQ recorded {failed} failed jobs.");
            }

            if (terminal >= expected)
            {
                return;
            }

            if (Stopwatch.GetElapsedTime(start) > timeout)
            {
                throw new TimeoutException($"Timed out waiting for durable Done status: {terminal}/{expected}.");
            }

            await Task.Delay(5);
        }
    }

    private static async Task<double> ReadTickerQEventSpanAsync(string harnessConn, string tableSql, int expected)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        string sql = CommentPrefix + $"""
            SELECT count(*)::bigint, coalesce(extract(epoch FROM max("ExecutedAt") - min("ExecutedAt"))::float8, 0)
            FROM {tableSql}
            WHERE "Status" IN (3, 4)
            """;
        await using var cmd = new NpgsqlCommand(sql, conn);
        await using var r = await cmd.ExecuteReaderAsync();
        await r.ReadAsync();
        long count = r.GetInt64(0);
        if (count != expected)
        {
            throw new InvalidOperationException($"Expected {expected} Done rows, got {count}.");
        }

        return r.GetDouble(1);
    }

    private static async Task<string> RunSubprocessAsync(string selfExe, string selfDll, string[] childArgs, TimeSpan timeout)
    {
        var psi = new ProcessStartInfo
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        if (selfExe.EndsWith("dotnet", StringComparison.OrdinalIgnoreCase))
        {
            psi.FileName = selfExe;
            psi.ArgumentList.Add(selfDll);
        }
        else
        {
            psi.FileName = selfExe;
        }

        foreach (string a in childArgs)
        {
            psi.ArgumentList.Add(a);
        }

        psi.Environment["DOTNET_PROCESSOR_COUNT"] = Environment.GetEnvironmentVariable("DOTNET_PROCESSOR_COUNT") ?? "4";

        using var proc = Process.Start(psi) ?? throw new InvalidOperationException("Failed to start child process.");
        using var cts = new CancellationTokenSource(timeout);
        Task<string> stdoutTask = proc.StandardOutput.ReadToEndAsync(cts.Token);
        Task<string> stderrTask = proc.StandardError.ReadToEndAsync(cts.Token);
        await proc.WaitForExitAsync(cts.Token);
        string stdout = await stdoutTask;
        string stderr = await stderrTask;
        if (proc.ExitCode != 0)
        {
            throw new InvalidOperationException($"Child failed ({proc.ExitCode}):\nSTDOUT:\n{stdout}\nSTDERR:\n{stderr}");
        }

        return stdout;
    }

    private static string ParseTaggedLine(string output, string prefix)
    {
        foreach (string line in output.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            if (line.StartsWith(prefix, StringComparison.Ordinal))
            {
                return line[prefix.Length..];
            }
        }

        throw new InvalidOperationException($"Missing '{prefix}' in output:\n{output}");
    }

    private static async Task ClearJobsAsync(string harnessConn, string tableSql)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(CommentPrefix + $"TRUNCATE TABLE {tableSql} CASCADE;", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task VacuumAnalyzeAsync(string harnessConn)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(CommentPrefix + "VACUUM ANALYZE;", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task DropStaleBenchDatabasesAsync(string monitorConn)
    {
        var dbs = new List<string>();
        await using (var conn = new NpgsqlConnection(monitorConn))
        {
            await conn.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                "SELECT datname FROM pg_database WHERE datname LIKE 'tqb_%' OR datname LIKE 'hfb_%'",
                conn);
            await using var r = await cmd.ExecuteReaderAsync();
            while (await r.ReadAsync())
            {
                dbs.Add(r.GetString(0));
            }
        }

        foreach (string db in dbs)
        {
            await DropDatabaseAsync(monitorConn, db);
        }
    }

    private static async Task RecreateDatabaseAsync(string monitorConn, string dbName)
    {
        await DropDatabaseAsync(monitorConn, dbName);
        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand($"CREATE DATABASE \"{dbName}\"", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task DropDatabaseAsync(string monitorConn, string dbName)
    {
        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync();
        await using (var term = new NpgsqlCommand(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = @db AND pid <> pg_backend_pid()",
            conn))
        {
            term.Parameters.AddWithValue("db", dbName);
            await term.ExecuteNonQueryAsync();
        }

        await using var cmd = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{dbName}\"", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task ResetCountersAsync(string monitorConn)
    {
        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand("SELECT pg_stat_statements_reset()", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<(long Statements, long WalBytes, double DbMs, long Commits)> ReadCountersAsync(string monitorConn, string dbName)
    {
        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync();
        await using (var flush = new NpgsqlCommand("SELECT pg_stat_force_next_flush()", conn))
        {
            await flush.ExecuteNonQueryAsync();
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
        await using var r = await cmd.ExecuteReaderAsync();
        await r.ReadAsync();
        return (r.GetInt64(0), r.GetInt64(1), r.GetDouble(2), r.GetInt64(3));
    }
}
