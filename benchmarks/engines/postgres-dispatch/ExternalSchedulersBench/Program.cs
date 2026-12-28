using System.Diagnostics;
using System.Globalization;

using Bifrost.Postgres;
using Hangfire;
using Hangfire.PostgreSql;
using Hangfire.PostgreSql.Factories;

using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using PostgresDispatchBench;

using TickerQ.DependencyInjection;
using TickerQ.EntityFrameworkCore.DbContextFactory;
using TickerQ.EntityFrameworkCore.DependencyInjection;
using TickerQ.Utilities;
using TickerQ.Utilities.Entities;
using TickerQ.Utilities.Interfaces;
using TickerQ.Utilities.Interfaces.Managers;

namespace ExternalSchedulersBench;

/// <remarks>
/// Every TickerQ and Hangfire cell follows the suite's shared clock contract: one worker process starts its engine,
/// drains a 200-job warm-up through the same configuration, then parks the measured backlog where the engine cannot
/// see it. The clock starts at the commit of the single transaction that makes the whole backlog eligible, and stops
/// when every job is durably terminal. The harness waits on the in-process handler count first and polls the
/// database only for the tail, so its own reads stay out of the drain.
/// </remarks>
internal static class Program
{
    private const string HarnessTag = "comparison-harness";
    private const string CommentPrefix = "/* " + HarnessTag + " */ ";
    private const int WarmupJobs = 200;
    private static int databaseSequence;

    public static async Task Main(string[] args)
    {
        ArgumentNullException.ThrowIfNull(args);
        CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
        if (SuiteCommand.Matches(args))
        {
            Environment.ExitCode = await SuiteCommand.RunAsync(args, RestateSuite.Arms, RestateSuite.Effective);
            return;
        }

        TickerFunctionProvider.Build();

        if (args.Length > 0 && args[0] == "--child-tickerq")
        {
            await RunChildTickerQAsync(args[1], args[2], args[3], int.Parse(args[4], CultureInfo.InvariantCulture));
            return;
        }

        if (args.Length > 0 && args[0] == "--child-hangfire")
        {
            await RunChildHangfireAsync(args[1], args[2], args[3], int.Parse(args[4], CultureInfo.InvariantCulture));
            return;
        }

        if (args.Length > 1 && args[0] == "--restate-env")
        {
            foreach (string variable in RestateBenchRunner.ServerEnvironment(args[1]))
            {
                Console.WriteLine(variable);
            }

            return;
        }

        if (args.Length > 4 && args[0] == "--restate-preflight")
        {
            bool allowUnverified = args.Length > 5 && string.Equals(args[5], "--allow-unverified-barrier", StringComparison.Ordinal);
            string verdict = await RestateBenchRunner.RunPreflightAsync(
                args[1],
                args[2],
                args[3],
                args[4],
                allowUnverified);
            Console.WriteLine(verdict);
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
                args.Length > 6 ? Math.Max(1, int.Parse(args[6], CultureInfo.InvariantCulture)) : 1,
                args.Length > 7 ? args[7] : string.Empty);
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

        string monitorConn = $"{pgHost};Database=postgres;Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
        await DropStaleBenchDatabasesAsync(monitorConn);

        string[] allModes =
        [
            "tickerq-default",
            "tickerq-strict4",
            "tickerq-w32",
            "tickerq-w128",
            "tickerq-live",
            "hangfire-default",
            "hangfire-strict4",
            "hangfire-w32",
            "hangfire-w128",
            "tickerq-latency",
            "hangfire-latency",
        ];
        string[] modes = allModes
            .Where(m => (string.Equals(modeFilter, "all", StringComparison.OrdinalIgnoreCase) && !m.EndsWith("-latency", StringComparison.Ordinal))
                || modeFilter.Split(',').Any(f => string.Equals(m, f, StringComparison.OrdinalIgnoreCase)))
            .ToArray();

        await using StreamWriter? fileWriter = outputPath is not null ? new StreamWriter(outputPath) : null;
        await EmitLineAsync(
            fileWriter,
            "mode,engine,jobs,drain_s,drain_per_s,handler_s,handler_per_s,event_s,event_per_s,commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,wal_syncs_per_job,store_cpu_ms_per_job,worker_cpu_ms_per_job");

        string selfExe = Environment.ProcessPath ?? throw new InvalidOperationException("ProcessPath unavailable.");
        string selfDll = Path.Combine(AppContext.BaseDirectory, "ExternalSchedulersBench.dll");

        foreach (string mode in modes)
        {
            await RunPostgresSchedulerModeAsync(selfExe, selfDll, pgHost, monitorConn, mode, depths, fileWriter);
        }
    }

    private static async Task RunPostgresSchedulerModeAsync(
        string selfExe,
        string selfDll,
        string pgHost,
        string monitorConn,
        string mode,
        int[] depths,
        StreamWriter? fileWriter)
    {
        if (mode.EndsWith("-latency", StringComparison.Ordinal))
        {
            foreach (int rate in BenchLatency.Rates())
            {
                await OrchestrateCellAsync(selfExe, selfDll, pgHost, monitorConn, mode, rate);
            }

            return;
        }

        foreach (int jobs in depths)
        {
            string row = await OrchestrateCellAsync(selfExe, selfDll, pgHost, monitorConn, mode, jobs);
            await EmitLineAsync(fileWriter, row);
        }
    }

    private static async Task EmitLineAsync(StreamWriter? writer, string line)
    {
        Console.WriteLine(line);
        if (writer is null)
        {
            return;
        }

        await writer.WriteLineAsync(line);
        await writer.FlushAsync();
    }

    private static async Task RunRestateSuiteAsync(
        string containerEngine,
        string restateImage,
        string modeFilter,
        string depthsCsv,
        string? outputPath,
        int repeats,
        string storeCpuset)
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
            "mode,engine,jobs,drain_s,drain_per_s,handler_s,handler_per_s,event_s,event_per_s,commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,wal_syncs_per_job,store_cpu_ms_per_job,worker_cpu_ms_per_job,completed_workflows,run");

        foreach (string mode in modes)
        {
            await RunRestateModeAsync(containerEngine, restateImage, mode, depths, repeats, storeCpuset, fileWriter);
        }
    }

    private static async Task RunRestateModeAsync(
        string containerEngine,
        string restateImage,
        string mode,
        int[] depths,
        int repeats,
        string storeCpuset,
        StreamWriter? fileWriter)
    {
        if (mode.EndsWith("-latency", StringComparison.Ordinal))
        {
            foreach (int rate in BenchLatency.Rates())
            {
                await RestateBenchRunner.RunCellInFreshContainerAsync(containerEngine, restateImage, mode, rate, storeCpuset);
            }

            return;
        }

        foreach (int jobs in depths)
        {
            for (int run = 1; run <= repeats; run++)
            {
                string row = await RestateBenchRunner
                    .RunCellInFreshContainerAsync(containerEngine, restateImage, mode, jobs, storeCpuset);
                string completed = mode.EndsWith("-workflow", StringComparison.Ordinal)
                    ? jobs.ToString(CultureInfo.InvariantCulture)
                    : string.Empty;
                await EmitLineAsync(fileWriter, string.Create(CultureInfo.InvariantCulture, $"{row},{completed},{run}"));
            }
        }
    }

    private static async Task<string> OrchestrateCellAsync(
        string selfExe,
        string selfDll,
        string pgHost,
        string monitorConn,
        string mode,
        int jobs)
    {
        bool hangfire = mode.StartsWith("hangfire-", StringComparison.Ordinal);
        int seq = Interlocked.Increment(ref databaseSequence);
        string prefix = hangfire ? "hfb" : "tqb";
        string dbName = string.Create(CultureInfo.InvariantCulture, $"{prefix}_{mode.Replace('-', '_')}_{jobs}_{seq}").ToLowerInvariant();
        await RecreateDatabaseAsync(monitorConn, dbName);
        try
        {
            string app = hangfire ? "hangfire-worker" : "tickerq-worker";
            string workerConn = $"{pgHost};Database={dbName};Application Name={app};Maximum Pool Size=128";
            string harnessConn = $"{pgHost};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";

            string runOut = await RunSubprocessAsync(
                selfExe,
                selfDll,
                [hangfire ? "--child-hangfire" : "--child-tickerq", workerConn, harnessConn, mode, jobs.ToString(CultureInfo.InvariantCulture)],
                TimeSpan.FromMinutes(15));

            if (mode.EndsWith("-latency", StringComparison.Ordinal))
            {
                return string.Empty;
            }

            string[] timing = ParseTaggedLine(runOut, "TIMING:").Split(',');
            double drainSeconds = double.Parse(timing[0], CultureInfo.InvariantCulture);
            double handlerSeconds = double.Parse(timing[1], CultureInfo.InvariantCulture);
            long commits = long.Parse(timing[2], CultureInfo.InvariantCulture);
            long statements = long.Parse(timing[3], CultureInfo.InvariantCulture);
            long walBytes = long.Parse(timing[4], CultureInfo.InvariantCulture);
            double dbMs = double.Parse(timing[5], CultureInfo.InvariantCulture);
            double eventSeconds = double.Parse(timing[6], CultureInfo.InvariantCulture);
            long walSyncs = long.Parse(timing[7], CultureInfo.InvariantCulture);
            long storeCpuNs = long.Parse(timing[8], CultureInfo.InvariantCulture);
            long workerCpuNs = long.Parse(timing[9], CultureInfo.InvariantCulture);

            double drainRate = jobs / drainSeconds;
            double handlerRate = jobs / handlerSeconds;
            double eventRate = eventSeconds > 0 ? jobs / eventSeconds : drainRate;
            string engine = hangfire ? "Hangfire-1.8.25" : "TickerQ-10.3.0";

            return string.Create(
                CultureInfo.InvariantCulture,
                $"{mode},{engine},{jobs},{drainSeconds:F4},{drainRate:F1},{handlerSeconds:F4},{handlerRate:F1},{eventSeconds:F4},{eventRate:F1},{(double)commits / jobs:F4},{(double)statements / jobs:F3},{(double)walBytes / jobs:F1},{dbMs / jobs:F3},{(double)walSyncs / jobs:F4},{BenchCpu.MsPerJob(storeCpuNs < 0 ? -1 : 0, storeCpuNs, jobs)},{BenchCpu.MsPerJob(0, workerCpuNs, jobs)}");
        }
        finally
        {
            await DropDatabaseAsync(monitorConn, dbName);
        }
    }

    /// <summary>
    /// Runs one TickerQ cell in this process. Preloaded arms park the backlog with a null execution time, then make it
    /// due in one committed UPDATE and wake the scheduler, so TickerQ claims it through its main batch-acquire path
    /// (the path <c>AddBatchAsync</c> uses) instead of the one-row-at-a-time missed-job fallback. The live arm enqueues
    /// through <c>AddBatchAsync</c> inside the clock.
    /// </summary>
    private static async Task RunChildTickerQAsync(string workerConn, string harnessConn, string mode, int jobs)
    {
        string monitorConn = MonitorConnFor(harnessConn, out string dbName);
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

        using var workerHost = BuildTickerQHost(workerConn, mode);
        workerHost.UseTickerQ();
        await workerHost.StartAsync();

        BenchJobs.Reset(WarmupJobs);
        await EnqueueLiveInHostAsync(workerHost.Services, WarmupJobs);
        await BenchJobs.WaitHandledAsync(TimeSpan.FromMinutes(2));
        await WaitTickerQDurableDoneAsync(harnessConn, tableSql, WarmupJobs, TimeSpan.FromMinutes(2));
        await ClearJobsAsync(harnessConn, tableSql);

        if (mode == "tickerq-latency")
        {
            await RunTickerQLatencyAsync(workerHost, harnessConn, tableSql, rate: jobs);
            await workerHost.StopAsync();
            return;
        }

        bool live = mode == "tickerq-live";
        if (!live)
        {
            await SeedTickerQParkedAsync(harnessConn, tableSql, jobs);
        }

        await VacuumAnalyzeAsync(harnessConn);
        await Task.Delay(TimeSpan.FromMilliseconds(1200));
        await CheckpointAndResetCountersAsync(monitorConn);
        var before = await ReadCountersAsync(monitorConn, dbName);
        var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);

        BenchJobs.Reset(jobs);
        long startTick;
        if (live)
        {
            startTick = Stopwatch.GetTimestamp();
            await EnqueueLiveInHostAsync(workerHost.Services, jobs);
        }
        else
        {
            var scheduler = workerHost.Services.GetRequiredService<ITickerQHostScheduler>();
            await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn);
            var conn = connScope.Connection;
            await using var tx = await conn.BeginTransactionAsync();
            DateTime due = DateTime.UtcNow;
            await using (var release = new NpgsqlCommand(
                CommentPrefix + $"UPDATE {tableSql} SET \"ExecutionTime\" = $1 WHERE \"ExecutionTime\" IS NULL",
                conn,
                tx))
            {
                Bifrost.Postgres.PgParamBuilder.For(release.Parameters).TimestampTz(due);
                await release.ExecuteNonQueryAsync();
            }

            startTick = Stopwatch.GetTimestamp();
            await FencedCommit.CommitOnceAsync(tx);
            scheduler.RestartIfNeeded(due);
        }

        await BenchJobs.WaitHandledAsync(TimeSpan.FromMinutes(10));
        await WaitTickerQDurableDoneAsync(harnessConn, tableSql, jobs, TimeSpan.FromMinutes(5));
        double drainSeconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
        double handlerSeconds = BenchJobs.ElapsedSecondsFrom(startTick, drainSeconds);
        var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
        await workerHost.StopAsync();

        var after = await ReadCountersAsync(monitorConn, dbName);
        double eventSeconds = await ReadTickerQEventSpanAsync(harnessConn, tableSql, jobs);
        WriteTiming(drainSeconds, handlerSeconds, before, after, eventSeconds, cpuBefore, cpuAfter);
    }

    /// <summary>
    /// Runs one Hangfire cell in this process. One <see cref="BackgroundJobServer"/> starts, drains the warm-up, and
    /// stays up; the backlog is enqueued into a queue the server does not watch and moved onto its queue in one
    /// committed UPDATE when the clock starts.
    /// </summary>
    /// <remarks>
    /// <c>QueuePollInterval</c> is 50 ms (default 15 s): workers poll only while their queue is empty, so the value
    /// bounds how long the server takes to notice the released backlog, not its drain rate.
    /// </remarks>
    private static async Task RunChildHangfireAsync(string workerConn, string harnessConn, string mode, int jobs)
    {
        string monitorConn = MonitorConnFor(harnessConn, out string dbName);
        int? workers = mode switch
        {
            "hangfire-default" or "hangfire-latency" => null,
            "hangfire-strict4" => 4,
            "hangfire-w32" => 32,
            "hangfire-w128" => 128,
            _ => throw new ArgumentOutOfRangeException(nameof(mode)),
        };

        GlobalConfiguration.Configuration
            .SetDataCompatibilityLevel(CompatibilityLevel.Version_180)
            .UseSimpleAssemblyNameTypeSerializer()
            .UseRecommendedSerializerSettings();

        var storageOptions = new PostgreSqlStorageOptions
        {
            SchemaName = "hangfire",
            PrepareSchemaIfNecessary = true,
            QueuePollInterval = TimeSpan.FromMilliseconds(50),
        };
        var storage = new PostgreSqlStorage(new NpgsqlConnectionFactory(workerConn, storageOptions), storageOptions);
        JobStorage.Current = storage;
        using (var initConn = storage.GetConnection())
        {
        }

        var serverOptions = new BackgroundJobServerOptions { ServerName = $"bench-{mode}", Queues = ["default"] };
        if (workers is int count)
        {
            serverOptions.WorkerCount = count;
        }

        using var server = new BackgroundJobServer(serverOptions, storage);

        BenchJobs.Reset(WarmupJobs);
        await PreloadHangfireAsync(storage, WarmupJobs, "default");
        await BenchJobs.WaitHandledAsync(TimeSpan.FromMinutes(2));
        await WaitHangfireSucceededAsync(harnessConn, WarmupJobs, TimeSpan.FromMinutes(2));
        await ClearHangfireJobsAsync(harnessConn);
        if (mode == "hangfire-latency")
        {
            await RunHangfireLatencyAsync(storage, harnessConn, rate: jobs);
            server.SendStop();
            return;
        }

        await PreloadHangfireAsync(storage, jobs, "parked");
        await VacuumAnalyzeAsync(harnessConn);
        await Task.Delay(TimeSpan.FromMilliseconds(1200));
        await CheckpointAndResetCountersAsync(monitorConn);
        var before = await ReadCountersAsync(monitorConn, dbName);
        var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);

        BenchJobs.Reset(jobs);
        long startTick;
        await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn))
        {
            var conn = connScope.Connection;
            await using var tx = await conn.BeginTransactionAsync();
            await using (var release = new NpgsqlCommand(
                CommentPrefix + "UPDATE hangfire.jobqueue SET queue = 'default' WHERE queue = 'parked'",
                conn,
                tx))
            {
                await release.ExecuteNonQueryAsync();
            }

            startTick = Stopwatch.GetTimestamp();
            await FencedCommit.CommitOnceAsync(tx);
        }

        await BenchJobs.WaitHandledAsync(TimeSpan.FromMinutes(10));
        await WaitHangfireSucceededAsync(harnessConn, jobs, TimeSpan.FromMinutes(5));
        double drainSeconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
        double handlerSeconds = BenchJobs.ElapsedSecondsFrom(startTick, drainSeconds);
        var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
        server.SendStop();

        var after = await ReadCountersAsync(monitorConn, dbName);
        double eventSeconds = await ReadHangfireEventSpanAsync(harnessConn, jobs);
        WriteTiming(drainSeconds, handlerSeconds, before, after, eventSeconds, cpuBefore, cpuAfter);
    }

    private static void WriteTiming(double drainSeconds, double handlerSeconds, Counters before, Counters after, double eventSeconds, CpuSnapshot cpuBefore, CpuSnapshot cpuAfter)
    {
        long commits = Math.Max(0, after.Commits - before.Commits);
        long statements = Math.Max(0, after.Statements - before.Statements);
        long walBytes = Math.Max(0, after.WalBytes - before.WalBytes);
        double dbMs = Math.Max(0.0, after.DbMs - before.DbMs);
        long walSyncs = Math.Max(0, after.WalSyncs - before.WalSyncs);
        Console.WriteLine(string.Create(
            CultureInfo.InvariantCulture,
            $"TIMING:{drainSeconds:F6},{handlerSeconds:F6},{commits},{statements},{walBytes},{dbMs:F3},{eventSeconds:F6},{walSyncs},{(cpuBefore.StoreNs < 0 || cpuAfter.StoreNs < 0 ? -1 : cpuAfter.StoreNs - cpuBefore.StoreNs)},{cpuAfter.WorkerNs - cpuBefore.WorkerNs}"));
    }

    private static string MonitorConnFor(string harnessConn, out string dbName)
    {
        var csb = new NpgsqlConnectionStringBuilder(harnessConn);
        dbName = csb.Database ?? throw new InvalidOperationException("Missing database name.");
        csb.Database = "postgres";
        return csb.ConnectionString;
    }

    private static TickerQDbContext CreateStandaloneTickerQContext(string connString)
    {
        var opts = new DbContextOptionsBuilder<TickerQDbContext>()
            .UseNpgsql(connString)
            .Options;
        return new TickerQDbContext(opts);
    }

    /// <summary>Seeds idle TickerQ rows with no execution time, which neither the scheduler nor its fallback selects.</summary>
    private static async Task SeedTickerQParkedAsync(string harnessConn, string tableSql, int jobs)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn);
        var conn = connScope.Connection;
        string sql = CommentPrefix + $"""
            INSERT INTO {tableSql}
                ("Id", "Function", "Status", "ExecutionTime", "CreatedAt", "UpdatedAt", "ElapsedTime", "Retries", "RetryCount")
            SELECT gen_random_uuid(), 'Noop', 0, NULL, now(), now(), 0, 0, 0
            FROM generate_series(1, $1)
            """;
        await using var cmd = new NpgsqlCommand(sql, conn);
        Bifrost.Postgres.PgParamBuilder.For(cmd.Parameters).Int(jobs);
        await cmd.ExecuteNonQueryAsync();
    }

    private static IHost BuildTickerQHost(string connString, string mode)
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
                    ApplyTickerQModeOptions(opt, mode);
                    opt.AddOperationalStore(ef =>
                    {
                        ef.UseTickerQDbContext<TickerQDbContext>(db => db.UseNpgsql(connString));
                    });
                });
            })
            .Build();
    }

    /// <summary>Default and live arms keep every TickerQ default; the matched arms change only <c>MaxConcurrency</c>.</summary>
    private static void ApplyTickerQModeOptions(TickerOptionsBuilder<TimeTickerEntity, CronTickerEntity> opt, string mode)
    {
        int? concurrency = mode switch
        {
            "tickerq-default" or "tickerq-live" or "tickerq-latency" => null,
            "tickerq-strict4" => 4,
            "tickerq-w32" => 32,
            "tickerq-w128" => 128,
            _ => throw new ArgumentOutOfRangeException(nameof(mode)),
        };
        if (concurrency is int max)
        {
            opt.ConfigureScheduler(s => s.MaxConcurrency = max);
        }
    }

    private static async Task EnqueueLiveInHostAsync(IServiceProvider services, int jobs)
    {
        DateTime due = DateTime.UtcNow;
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

    /// <summary>Paced latency through <c>AddBatchAsync</c>, each arrival batch due immediately; completion is the row's <c>ExecutedAt</c>.</summary>
    private static async Task RunTickerQLatencyAsync(IHost host, string harnessConn, string tableSql, int rate)
    {
        var plan = BenchLatency.Plan(rate);
        var ids = new Guid[plan.TotalJobs];
        var index = new Dictionary<Guid, int>(plan.TotalJobs);
        for (int i = 0; i < ids.Length; i++)
        {
            ids[i] = Guid.NewGuid();
            index[ids[i]] = i;
        }

        BenchJobs.Reset(plan.TotalJobs);
        long startNs = await BenchLatency.RunProducerAsync(
            plan,
            async (first, count) =>
            {
                DateTime due = DateTime.UtcNow;
                var batch = new List<TimeTickerEntity>(count);
                for (int i = first; i < first + count; i++)
                {
                    batch.Add(new TimeTickerEntity { Id = ids[i], Function = "Noop", ExecutionTime = due });
                }

                using var scope = host.Services.CreateScope();
                var manager = scope.ServiceProvider.GetRequiredService<ITimeTickerManager<TimeTickerEntity>>();
                var res = await manager.AddBatchAsync(batch, CancellationToken.None);
                if (!res.IsSucceeded)
                {
                    throw res.Exception ?? new InvalidOperationException("TickerQ AddBatchAsync failed.");
                }
            },
            CancellationToken.None);
        await BenchJobs.WaitHandledAsync(TimeSpan.FromMinutes(10));
        await WaitTickerQDurableDoneAsync(harnessConn, tableSql, plan.TotalJobs, TimeSpan.FromMinutes(5));
        long[] completeNs = await ReadLatencyCompletionsAsync(
            harnessConn,
            CommentPrefix + $"SELECT \"Id\"::text, (extract(epoch FROM \"ExecutedAt\") * 1000000)::bigint FROM {tableSql} WHERE \"Status\" IN (3, 4)",
            id => index.TryGetValue(Guid.Parse(id), out int i) ? i : -1,
            plan.TotalJobs);
        await BenchLatency.WriteAsync(BenchLatency.PathFor("TickerQ", "tickerq-latency", rate), plan, startNs, null, completeNs);
    }

    /// <summary>
    /// Paced latency through <c>BackgroundJobClient.Create</c> onto the watched queue, eight creates at a time; completion is
    /// the job's <c>Succeeded</c> state row.
    /// </summary>
    private static async Task RunHangfireLatencyAsync(JobStorage storage, string harnessConn, int rate)
    {
        var plan = BenchLatency.Plan(rate);
        var jobIds = new string[plan.TotalJobs];
        var client = new BackgroundJobClient(storage);
        BenchJobs.Reset(plan.TotalJobs);
        long startNs = await BenchLatency.RunProducerAsync(
            plan,
            (first, count) => Parallel.ForAsync(first, first + count, new ParallelOptions { MaxDegreeOfParallelism = 8 }, (i, _) =>
            {
                jobIds[i] = client.Create(() => HangfireBenchJobs.Noop(), new Hangfire.States.EnqueuedState("default"));
                return ValueTask.CompletedTask;
            }),
            CancellationToken.None);
        await BenchJobs.WaitHandledAsync(TimeSpan.FromMinutes(10));
        await WaitHangfireSucceededAsync(harnessConn, plan.TotalJobs, TimeSpan.FromMinutes(5));
        var index = new Dictionary<string, int>(plan.TotalJobs, StringComparer.Ordinal);
        for (int i = 0; i < jobIds.Length; i++)
        {
            index[jobIds[i]] = i;
        }

        long[] completeNs = await ReadLatencyCompletionsAsync(
            harnessConn,
            CommentPrefix + "SELECT jobid::text, (extract(epoch FROM createdat) * 1000000)::bigint FROM hangfire.state WHERE name = 'Succeeded'",
            id => index.TryGetValue(id, out int i) ? i : -1,
            plan.TotalJobs);
        await BenchLatency.WriteAsync(BenchLatency.PathFor("Hangfire", "hangfire-latency", rate), plan, startNs, null, completeNs);
    }

    /// <summary>Reads (id, completion microseconds since the epoch) rows into per-job Unix nanoseconds.</summary>
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "Harness-built SQL.")]
    private static async Task<long[]> ReadLatencyCompletionsAsync(string harnessConn, string sql, Func<string, int> indexOf, int total)
    {
        long[] completeNs = new long[total];
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(sql, conn);
        await using var r = await cmd.ExecuteReaderAsync();
        while (await r.ReadAsync())
        {
            int i = indexOf(r.GetString(0));
            if (i >= 0)
            {
                completeNs[i] = r.GetInt64(1) * 1000;
            }
        }

        return completeNs;
    }

    private static async Task PreloadHangfireAsync(JobStorage storage, int jobs, string queue)
    {
        int next = 0;
        await Parallel.ForEachAsync(
            Enumerable.Range(0, 8),
            new ParallelOptions { MaxDegreeOfParallelism = 8 },
            (_, _) =>
            {
                var client = new BackgroundJobClient(storage);
                while (Interlocked.Increment(ref next) <= jobs)
                {
                    client.Create(() => HangfireBenchJobs.Noop(), new Hangfire.States.EnqueuedState(queue));
                }

                return ValueTask.CompletedTask;
            });
    }

    private static async Task ClearHangfireJobsAsync(string harnessConn)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(
            CommentPrefix + "TRUNCATE TABLE hangfire.job, hangfire.jobqueue, hangfire.state, hangfire.jobparameter RESTART IDENTITY CASCADE;",
            conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task WaitHangfireSucceededAsync(string harnessConn, int expected, TimeSpan timeout)
    {
        long start = Stopwatch.GetTimestamp();
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn);
        var conn = connScope.Connection;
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
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn);
        var conn = connScope.Connection;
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
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn);
        var conn = connScope.Connection;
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
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn);
        var conn = connScope.Connection;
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
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(CommentPrefix + $"TRUNCATE TABLE {tableSql} CASCADE;", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task VacuumAnalyzeAsync(string harnessConn)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(CommentPrefix + "VACUUM ANALYZE;", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task DropStaleBenchDatabasesAsync(string monitorConn)
    {
        var dbs = new List<string>();
        await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(monitorConn))
        {
            var conn = connScope.Connection;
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
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(monitorConn);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand($"CREATE DATABASE {PgIdentifier.Quote(dbName)}", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task DropDatabaseAsync(string monitorConn, string dbName)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(monitorConn);
        var conn = connScope.Connection;
        await using (var term = new NpgsqlCommand(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = @db AND pid <> pg_backend_pid()",
            conn))
        {
            Bifrost.Postgres.PgParamBuilder.For(term.Parameters).Text("db", dbName);
            await term.ExecuteNonQueryAsync();
        }

        await using var cmd = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(dbName)}", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>Forces a checkpoint so no cell inherits another cell's checkpoint phase, then resets statement counters.</summary>
    private static async Task CheckpointAndResetCountersAsync(string monitorConn)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(monitorConn);
        var conn = connScope.Connection;
        await using (var checkpoint = new NpgsqlCommand("CHECKPOINT", conn))
        {
            await checkpoint.ExecuteNonQueryAsync();
        }

        await using var cmd = new NpgsqlCommand("SELECT pg_stat_statements_reset()", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<Counters> ReadCountersAsync(string monitorConn, string dbName)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(monitorConn);
        var conn = connScope.Connection;
        await using (var flush = new NpgsqlCommand("SELECT pg_stat_force_next_flush()", conn))
        {
            await flush.ExecuteNonQueryAsync();
        }

        string walSyncExpr = conn.PostgreSqlVersion.Major >= 18
            ? "(SELECT coalesce(sum(fsyncs), 0)::bigint FROM pg_stat_io WHERE object = 'wal' AND context = 'normal')"
            : "(SELECT wal_sync::bigint FROM pg_stat_wal)";
        string sql = $"""
            SELECT
                (SELECT coalesce(sum(calls), 0)::bigint FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
                 WHERE d.datname = @db AND s.query NOT LIKE '%{HarnessTag}%'),
                (SELECT coalesce(sum(wal_bytes), 0)::bigint FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
                 WHERE d.datname = @db AND s.query NOT LIKE '%{HarnessTag}%'),
                (SELECT coalesce(sum(total_exec_time + total_plan_time), 0)::float8 FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
                 WHERE d.datname = @db AND s.query NOT LIKE '%{HarnessTag}%'),
                (SELECT xact_commit::bigint FROM pg_stat_database WHERE datname = @db),
                {walSyncExpr}
            """;
        await using var cmd = new NpgsqlCommand(sql, conn);
        Bifrost.Postgres.PgParamBuilder.For(cmd.Parameters).Text("db", dbName);
        await using var r = await cmd.ExecuteReaderAsync();
        await r.ReadAsync();
        return new Counters(r.GetInt64(0), r.GetInt64(1), r.GetDouble(2), r.GetInt64(3), r.GetInt64(4));
    }

    private readonly record struct Counters(long Statements, long WalBytes, double DbMs, long Commits, long WalSyncs);
}
