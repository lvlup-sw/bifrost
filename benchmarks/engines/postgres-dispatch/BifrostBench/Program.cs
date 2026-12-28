using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;

using PostgresDispatchBench;

namespace BifrostBench;

internal static partial class Program
{
    private const string HarnessTag = "comparison-harness";
    private const string CommentPrefix = "/* " + HarnessTag + " */ ";
    /// <summary>
    /// Jobs the hosted arm's continuous loop drains through the measured pool before the backlog commits in one
    /// transaction, the same eligibility gate the TickerQ, Hangfire and DBOS arms use.
    /// </summary>
    private const int HostedWarmupJobs = 200;
    private static int databaseSequence;

    private static readonly string[] HostedModes =
        ["hosted", "hostedDI", "hosted2x31", "hosted4x15", "hosted2x63", "hosted128", "sweep128", "sweep192", "sweep256"];

    public static async Task Main(string[] args)
    {
        ArgumentNullException.ThrowIfNull(args);
        CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
        if (args is ["idle", var databases, var variant, var phase, var report])
        {
            await IdleAsync(int.Parse(databases, CultureInfo.InvariantCulture), variant == "B", phase == "screen", report);
            return;
        }

        if (args is ["endurance", var id, var kind, var path])
        {
            await EnduranceAsync(id, kind == "screen", path);
            return;
        }

        if (args is ["short-jobs", var count, var duration, var output])
        {
            await ShortJobsAsync(int.Parse(count, CultureInfo.InvariantCulture), int.Parse(duration, CultureInfo.InvariantCulture), output);
            return;
        }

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
        int repeats = args.Length > 5 ? Math.Max(1, int.Parse(args[5], CultureInfo.InvariantCulture)) : 1;

        string monitorConn = $"{host};Database=postgres;Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
        string[] allPolicies = ["Fifo", "Exact", "Relaxed", "Keyed", "KeyedExact", "KeyedRelaxed"];
        string[] allModes = ["default", "cold", .. HostedModes, "strict4", "window20", "window32", "window64", "asyncgrant", "latency"];

        string[] policies = allPolicies
            .Where(p => string.Equals(policyFilter, "all", StringComparison.OrdinalIgnoreCase)
                || policyFilter.Split(',').Any(f => string.Equals(p, f, StringComparison.OrdinalIgnoreCase)))
            .ToArray();
        string[] modes = string.Equals(modeFilter, "all", StringComparison.OrdinalIgnoreCase)
            ? allModes.Where(m => m is not "asyncgrant" and not "latency" && (m == "hosted" || !HostedModes.Contains(m))).ToArray()
            : RequestedModes(modeFilter, allModes);

        await using StreamWriter? fileWriter = outputPath is not null ? new StreamWriter(outputPath) : null;
        await EmitLineAsync(
            fileWriter,
            "mode,policy,jobs,drain_s,drain_per_s,event_s,event_per_s,commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,first_handler_s,wal_syncs_per_job,store_cpu_ms_per_job,worker_cpu_ms_per_job,inflight,workers,prefetch,pool_capacity,observed_peak,run");

        foreach (string mode in modes)
        {
            await RunSuiteModeAsync(host, monitorConn, mode, policies, depths, repeats, fileWriter);
        }
    }

    private static async Task RunSuiteModeAsync(
        string host,
        string monitorConn,
        string mode,
        string[] policies,
        int[] depths,
        int repeats,
        StreamWriter? fileWriter)
    {
        if (mode == "latency")
        {
            await RunLatencyModesAsync(host, monitorConn, policies);
            return;
        }

        foreach (string policy in policies)
        {
            await RunPolicyCellsAsync(host, monitorConn, mode, policy, depths, repeats, fileWriter);
        }
    }

    private static async Task RunLatencyModesAsync(string host, string monitorConn, string[] policies)
    {
        string requested = Environment.GetEnvironmentVariable("BENCH_HOSTED_MODES") ?? "hosted";
        foreach (string pacedMode in requested.Split(','))
        {
            if (!HostedModes.Contains(pacedMode))
            {
                throw new ArgumentException($"Unknown paced mode {pacedMode}.");
            }

            await RunLatencyPoliciesAsync(host, monitorConn, pacedMode, policies);
        }
    }

    private static async Task RunLatencyPoliciesAsync(string host, string monitorConn, string pacedMode, string[] policies)
    {
        foreach (string policy in policies)
        {
            foreach (int rate in BenchLatency.Rates())
            {
                await RunLatencyCellAsync(host, monitorConn, policy, rate, pacedMode);
            }
        }
    }

    private static async Task RunPolicyCellsAsync(
        string host,
        string monitorConn,
        string mode,
        string policy,
        int[] depths,
        int repeats,
        StreamWriter? fileWriter)
    {
        foreach (int jobs in depths)
        {
            for (int run = 1; run <= repeats; run++)
            {
                string row = await RunCellAsync(host, monitorConn, mode, policy, jobs);
                await EmitLineAsync(fileWriter, string.Create(CultureInfo.InvariantCulture, $"{row},{run}"));
            }
        }
    }

    /// <summary>Preserve the caller's order so alternating the arms also reverses their storage history.</summary>
    private static string[] RequestedModes(string filter, string[] supported)
    {
        var names = supported.ToDictionary(m => m, StringComparer.OrdinalIgnoreCase);
        return filter.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries)
            .Select(m => names.TryGetValue(m, out string? name) ? name : throw new ArgumentException($"Unknown mode '{m}'.", nameof(filter)))
            .Distinct(StringComparer.Ordinal)
            .ToArray();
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

    private readonly record struct CellTimingResult(
        long Completed,
        long StartTick,
        long FirstHandlerTick,
        double DrainSeconds,
        Counters Before,
        CpuSnapshot CpuBefore,
        CpuSnapshot CpuAfter,
        string? WalStart);

    /// <remarks>
    /// <para>
    /// A warm cell matches Restate's clock, which starts with its deployment registered and its HTTP/2
    /// connections warm: the timed drain reuses the warmed pool instead of opening cold connections, and the
    /// dispatcher opens and prepares its sessions before any work arrives, as a hosted dispatcher does at start-up.
    /// </para>
    /// <para>
    /// Pooled backends report their transaction counters to pg_stat_database only after they idle for about a
    /// second, so the cell waits for the warm-up's counters to land before the "before" snapshot. Closing the
    /// pooled connections makes each backend flush its counters before the "after" snapshot.
    /// </para>
    /// </remarks>
    private static async Task<string> RunCellAsync(string host, string monitorConn, string mode, string policy, int jobs)
    {
        int seq = Interlocked.Increment(ref databaseSequence);
        string dbName = string.Create(CultureInfo.InvariantCulture, $"swb_{mode}_{policy}_{jobs}_{seq}").ToLowerInvariant();
        await RecreateDatabaseAsync(monitorConn, dbName);
        try
        {
            string benchConn = $"{host};Database={dbName};Application Name=bifrost-worker;No Reset On Close=true;Max Auto Prepare=64;Auto Prepare Min Usages=2";
            string harnessConn = $"{host};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none;Pooling=false";

            bool cold = mode == "cold";
            bool hosted = HostedModes.Contains(mode);
            await using var warmDataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(benchConn);
            await SeedAndWarmAsync(warmDataSource, harnessConn, mode, policy, jobs, seedBench: !hosted && !cold);
            if (!cold)
            {
                await PrewarmConnectionsAsync(warmDataSource, connections: 3);
            }

            var limits = BuildLimits(mode, policy, jobs);
            var options = BuildOptions(mode);
            var timing = cold
                ? await ExecuteColdCellTimingAsync(benchConn, harnessConn, monitorConn, dbName, limits, policy, jobs)
                : await ExecuteWarmCellTimingAsync(warmDataSource, harnessConn, monitorConn, dbName, mode, hosted, limits, options, policy, jobs);

            if (timing.Completed != jobs)
            {
                throw new InvalidOperationException(
                    string.Create(CultureInfo.InvariantCulture, $"Expected {jobs} completions, got {timing.Completed}."));
            }

            long startTick = timing.StartTick;
            long firstHandlerTick = timing.FirstHandlerTick;
            double drainSeconds = timing.DrainSeconds;
            Counters before = timing.Before;
            CpuSnapshot cpuBefore = timing.CpuBefore;
            CpuSnapshot cpuAfter = timing.CpuAfter;
            string? walStart = timing.WalStart;

            warmDataSource.Clear();
            await Task.Delay(TimeSpan.FromMilliseconds(300));

            double firstHandlerSeconds = firstHandlerTick > startTick
                ? Stopwatch.GetElapsedTime(startTick, firstHandlerTick).TotalSeconds
                : 0.0;
            await TraceStatementsAsync(monitorConn, dbName, mode, policy, jobs);
            string? walEnd = await BenchWal.PositionAsync(harnessConn);

            var after = await ReadCountersAsync(monitorConn, dbName);
            await VerifyDispatchAsync(harnessConn, jobs + (hosted ? HostedWarmupJobs : 0));
            var (eventSeconds, observedPeak) = await ReadOutcomeSpanAsync(harnessConn, "bench-pool", jobs);

            long commits = Math.Max(0, after.Commits - before.Commits);
            long statements = Math.Max(0, after.Statements - before.Statements);
            long walBytes = Math.Max(0, after.WalBytes - before.WalBytes);
            await BenchWal.ReportAsync(harnessConn, walStart, walEnd, jobs, walBytes);
            double dbMs = Math.Max(0.0, after.DbMs - before.DbMs);
            long walSyncs = Math.Max(0, after.WalSyncs - before.WalSyncs);

            var resolved = options ?? new PostgresWorkDispatcherOptions();
            long inflight = Math.Min(limits.Pool, resolved.WorkerCount * (1L + resolved.PrefetchPerWorker));
            double drainRate = jobs / drainSeconds;
            double eventRate = eventSeconds > 0 ? jobs / eventSeconds : drainRate;

            return string.Create(
                CultureInfo.InvariantCulture,
                $"{mode},{policy},{jobs},{drainSeconds:F4},{drainRate:F1},{eventSeconds:F4},{eventRate:F1},{(double)commits / jobs:F4},{(double)statements / jobs:F3},{(double)walBytes / jobs:F1},{dbMs / jobs:F3},{firstHandlerSeconds:F4},{(double)walSyncs / jobs:F4},{BenchCpu.MsPerJob(cpuBefore.StoreNs, cpuAfter.StoreNs, jobs)},{BenchCpu.MsPerJob(cpuBefore.WorkerNs, cpuAfter.WorkerNs, jobs)},{inflight},{resolved.WorkerCount},{resolved.PrefetchPerWorker},{limits.Pool},{observedPeak}");
        }
        finally
        {
            await DropDatabaseAsync(monitorConn, dbName);
        }
    }

    private static void RecordFirstHandlerTick(ref long firstHandlerTick)
    {
        if (Volatile.Read(ref firstHandlerTick) != 0)
        {
            return;
        }

        Interlocked.CompareExchange(ref firstHandlerTick, Stopwatch.GetTimestamp(), 0);
    }

    private static async Task<CellTimingResult> ExecuteColdCellTimingAsync(
        string benchConn,
        string harnessConn,
        string monitorConn,
        string dbName,
        AllocationLimits limits,
        string policy,
        int jobs)
    {
        await ConfigureEmptyPoolRowAsync(harnessConn, "bench-pool", limits, jobs + 16);
        await using var coldDataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(benchConn);
        long firstHandlerTick = 0;
        var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded, "done");
        using var coldHost = Host.CreateDefaultBuilder()
            .ConfigureLogging(static logging => logging.ClearProviders())
            .ConfigureServices(services =>
            {
                services.AddSingleton(coldDataSource);
                services.AddBifrostPostgresWorkDispatcher(
                    "bench-pool",
                    limits,
                    (_, _, _) =>
                    {
                        RecordFirstHandlerTick(ref firstHandlerTick);
                        return ValueTask.FromResult(success);
                    });
            })
            .Build();
        await coldHost.StartAsync();
        return await RunColdHostWindowAsync(
            coldHost,
            coldDataSource,
            harnessConn,
            monitorConn,
            dbName,
            limits,
            policy,
            jobs,
            () => Volatile.Write(ref firstHandlerTick, 0),
            () => Volatile.Read(ref firstHandlerTick));
    }

    private static async Task<CellTimingResult> RunColdHostWindowAsync(
        IHost coldHost,
        NpgsqlDataSource coldDataSource,
        string harnessConn,
        string monitorConn,
        string dbName,
        AllocationLimits limits,
        string policy,
        int jobs,
        Action resetFirstHandlerTick,
        Func<long> readFirstHandlerTick)
    {
        try
        {
            var dispatcher = coldHost.Services.GetRequiredKeyedService<PostgresWorkDispatcher>("bench-pool");
            await Task.Delay(TimeSpan.FromMilliseconds(1200));
            await CheckpointAndResetCountersAsync(monitorConn);
            var before = await ReadCountersAsync(monitorConn, dbName);
            var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);
            string? walStart = await BenchWal.PositionAsync(harnessConn);
            long startTick = 0;
            await SeedPoolAsync(
                harnessConn,
                new PostgresAllocator(),
                "bench-pool",
                limits,
                policy,
                jobs,
                onCommit: () =>
                {
                    resetFirstHandlerTick();
                    startTick = Stopwatch.GetTimestamp();
                });
            using var waitCts = new CancellationTokenSource(TimeSpan.FromMinutes(10));
            long completed = await dispatcher.WaitForCompletedCountAsync(jobs, waitCts.Token);
            double drainSeconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
            var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
            return new CellTimingResult(completed, startTick, readFirstHandlerTick(), drainSeconds, before, cpuBefore, cpuAfter, walStart);
        }
        finally
        {
            await coldHost.StopAsync();
            await PostgresWakeNotifier.SharedFor(coldDataSource).DisposeAsync();
            coldDataSource.Clear();
        }
    }

    private static async Task<CellTimingResult> ExecuteWarmCellTimingAsync(
        NpgsqlDataSource warmDataSource,
        string harnessConn,
        string monitorConn,
        string dbName,
        string mode,
        bool hosted,
        AllocationLimits limits,
        PostgresWorkDispatcherOptions? options,
        string policy,
        int jobs)
    {
        long firstHandlerTick = 0;
        var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded, "done");
        ValueTask<AllocationOutcome> Handle(AllocatedWorkGrant grant, CancellationToken cancellationToken)
        {
            RecordFirstHandlerTick(ref firstHandlerTick);
            return ValueTask.FromResult(success);
        }

        await using var provider = CreateProvider(mode, warmDataSource, limits, Handle);
        await using var direct = provider is null
            ? new PostgresWorkDispatcher(warmDataSource, "bench-pool", limits, Handle, options)
            : null;
        var dispatcher = direct ?? (provider ?? throw new InvalidOperationException("Missing provider."))
            .GetRequiredKeyedService<PostgresWorkDispatcher>("bench-pool");
        await dispatcher.WarmAsync();
        try
        {
            return hosted
                ? await RunHostedWarmAndTimedWindowAsync(
                    dispatcher,
                    harnessConn,
                    monitorConn,
                    dbName,
                    limits,
                    policy,
                    jobs,
                    () => Volatile.Write(ref firstHandlerTick, 0),
                    () => Volatile.Read(ref firstHandlerTick))
                : await RunPreseededDrainWindowAsync(
                    dispatcher,
                    harnessConn,
                    monitorConn,
                    dbName,
                    () => Volatile.Write(ref firstHandlerTick, 0),
                    () => Volatile.Read(ref firstHandlerTick));
        }
        finally
        {
            await PostgresWakeNotifier.SharedFor(warmDataSource).DisposeAsync();
        }
    }

    private static async Task<CellTimingResult> RunHostedWarmAndTimedWindowAsync(
        PostgresWorkDispatcher dispatcher,
        string harnessConn,
        string monitorConn,
        string dbName,
        AllocationLimits limits,
        string policy,
        int jobs,
        Action resetFirstHandlerTick,
        Func<long> readFirstHandlerTick)
    {
        using var runCts = new CancellationTokenSource(TimeSpan.FromMinutes(10));
        Task<long> runTask = dispatcher.RunUntilCompletedAsync(HostedWarmupJobs + jobs, runCts.Token);
        int capacity = HostedWarmupJobs + jobs + 16;
        await SeedPoolAsync(
            harnessConn,
            new PostgresAllocator(),
            "bench-pool",
            limits,
            policy,
            HostedWarmupJobs,
            opPrefix: "warm-",
            pendingCapacity: capacity);
        await WaitForHostedWarmupAsync(dispatcher, runTask);
        await Task.Delay(TimeSpan.FromMilliseconds(1200));
        await CheckpointAndResetCountersAsync(monitorConn);
        var before = await ReadCountersAsync(monitorConn, dbName);
        var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);
        string? walStart = await BenchWal.PositionAsync(harnessConn);
        long startTick = 0;
        await SeedPoolAsync(
            harnessConn,
            new PostgresAllocator(),
            "bench-pool",
            limits,
            policy,
            jobs,
            onCommit: () =>
            {
                resetFirstHandlerTick();
                startTick = Stopwatch.GetTimestamp();
            },
            pendingCapacity: capacity);
        long totalCompleted = await runTask;
        double drainSeconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
        var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
        return new CellTimingResult(totalCompleted - HostedWarmupJobs, startTick, readFirstHandlerTick(), drainSeconds, before, cpuBefore, cpuAfter, walStart);
    }

    private static async Task WaitForHostedWarmupAsync(PostgresWorkDispatcher dispatcher, Task<long> runTask)
    {
        while (dispatcher.CompletedCount < HostedWarmupJobs)
        {
            if (runTask.IsCompleted)
            {
                Task[] warmupTasks = [runTask];
                await Task.WhenAll(warmupTasks);
                return;
            }

            await Task.Delay(5);
        }
    }

    private static async Task<CellTimingResult> RunPreseededDrainWindowAsync(
        PostgresWorkDispatcher dispatcher,
        string harnessConn,
        string monitorConn,
        string dbName,
        Action resetFirstHandlerTick,
        Func<long> readFirstHandlerTick)
    {
        await Task.Delay(TimeSpan.FromMilliseconds(1200));
        await CheckpointAndResetCountersAsync(monitorConn);
        var before = await ReadCountersAsync(monitorConn, dbName);
        var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);
        string? walStart = await BenchWal.PositionAsync(harnessConn);
        resetFirstHandlerTick();
        long startTick = Stopwatch.GetTimestamp();
        long completed = await dispatcher.DrainAsync();
        double drainSeconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
        var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
        return new CellTimingResult(completed, startTick, readFirstHandlerTick(), drainSeconds, before, cpuBefore, cpuAfter, walStart);
    }

    private static AllocationLimits BuildLimits(string mode, string policy, int jobs)
    {
        int window = mode switch
        {
            "strict4" => 4,
            "window20" => 20,
            "window32" => 32,
            "window64" => 64,
            "sweep128" or "sweep192" or "sweep256" => 256,
            "default" or "cold" or "asyncgrant" => 128,
            _ when HostedModes.Contains(mode) => 128,
            _ => throw new ArgumentOutOfRangeException(nameof(mode)),
        };
        int keyConcurrency = mode switch
        {
            "strict4" => 1,
            "window20" => 4,
            "window32" => 8,
            "window64" => 16,
            "default" or "cold" or "asyncgrant" => 32,
            _ when HostedModes.Contains(mode) => 32,
            _ => 1,
        };

        return policy switch
        {
            "Fifo" => new() { Pool = window, PerTenant = window, FirstInFirstOut = true },
            "Exact" => new() { Pool = window, PerTenant = window, VirtualPriority = new(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1), PoolWide: true) },
            "Relaxed" => new() { Pool = window, PerTenant = window, RelaxedPriority = new(4, 16) },
            "Keyed" => new() { Pool = window, PerTenant = window, FairnessKey = new() { Pending = Math.Max(jobs, 256), Concurrency = keyConcurrency } },
            "KeyedExact" => new()
            {
                Pool = window,
                PerTenant = window,
                FairnessKey = new() { Pending = Math.Max(jobs, 256), Concurrency = keyConcurrency },
                VirtualPriority = new(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1)),
            },
            "KeyedRelaxed" => new()
            {
                Pool = window,
                PerTenant = window,
                FairnessKey = new() { Pending = Math.Max(jobs, 256), Concurrency = keyConcurrency },
                RelaxedPriority = new(4, 16),
            },
            _ => throw new ArgumentOutOfRangeException(nameof(policy)),
        };
    }

    private static ServiceProvider? CreateProvider(
        string mode,
        NpgsqlDataSource source,
        AllocationLimits limits,
        Func<AllocatedWorkGrant, CancellationToken, ValueTask<AllocationOutcome>> handler) =>
        mode == "hostedDI"
            ? new ServiceCollection()
                .AddSingleton(source)
                .AddBifrostPostgresWorkDispatcher("bench-pool", limits, (_, grant, token) => handler(grant, token))
                .BuildServiceProvider()
            : null;

    private static PostgresWorkDispatcherOptions? BuildOptions(string mode) => mode switch
    {
        "hosted2x31" => new PostgresWorkDispatcherOptions { WorkerCount = 2, PrefetchPerWorker = 31 },
        "hosted4x15" => new PostgresWorkDispatcherOptions { WorkerCount = 4, PrefetchPerWorker = 15 },
        "hosted2x63" => new PostgresWorkDispatcherOptions { WorkerCount = 2, PrefetchPerWorker = 63 },
        "sweep192" => new PostgresWorkDispatcherOptions { WorkerCount = 4, PrefetchPerWorker = 47 },
        "sweep256" => new PostgresWorkDispatcherOptions { WorkerCount = 4, PrefetchPerWorker = 63 },
        "hosted128" or "sweep128" => new PostgresWorkDispatcherOptions { WorkerCount = 4, PrefetchPerWorker = 31 },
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
        "window32" => new PostgresWorkDispatcherOptions
        {
            WorkerCount = 4,
            PrefetchPerWorker = 7,
            CompletionBatchSize = 32,
        },
        "window64" => new PostgresWorkDispatcherOptions
        {
            WorkerCount = 4,
            PrefetchPerWorker = 15,
            CompletionBatchSize = 64,
        },
        "default" or "cold" or "hosted" or "hostedDI" => null,
        "asyncgrant" => new PostgresWorkDispatcherOptions { AsynchronousGrantCommit = true },
        _ => throw new ArgumentOutOfRangeException(nameof(mode)),
    };

    private static async Task SeedAndWarmAsync(NpgsqlDataSource warmDs, string harnessConn, string mode, string policy, int jobs, bool seedBench)
    {
        var allocator = new PostgresAllocator();
        await using (var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn))
        {
            var conn = connScope.Connection;
            await using var tx = await conn.BeginTransactionAsync();
            await allocator.InitializeAsync(tx);
            await FencedCommit.CommitOnceAsync(tx);
        }

        await SeedPoolAsync(harnessConn, allocator, "warm-pool", BuildLimits(mode, policy, 200), policy, 200);
        {
            await using var warmDispatcher = new PostgresWorkDispatcher(
                warmDs,
                "warm-pool",
                BuildLimits(mode, policy, 200),
                (_, _) => ValueTask.FromResult(new AllocationOutcome(AllocationOutcomeKind.Succeeded, "done")),
                BuildOptions(mode));
            long warmDone = await warmDispatcher.DrainAsync();
            if (warmDone != 200)
            {
                throw new InvalidOperationException(
                    string.Create(CultureInfo.InvariantCulture, $"Warmup expected 200, got {warmDone}."));
            }
        }

        if (seedBench)
        {
            await SeedPoolAsync(harnessConn, allocator, "bench-pool", BuildLimits(mode, policy, jobs), policy, jobs);
        }

        await using (var vacuumConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn))
        {
            var vacuumConn = vacuumConnScope.Connection;
            await using var analyze = new NpgsqlCommand(CommentPrefix + "VACUUM ANALYZE;", vacuumConn);
            await analyze.ExecuteNonQueryAsync();
        }
    }

    private static async Task PrewarmConnectionsAsync(NpgsqlDataSource dataSource, int connections)
    {
        var open = new NpgsqlConnection[connections];
        try
        {
            for (int i = 0; i < connections; i++)
            {
                open[i] = await dataSource.OpenConnectionAsync();
                await using var ping = new NpgsqlCommand(CommentPrefix + "SELECT 1", open[i]);
                await ping.ExecuteScalarAsync();
            }
        }
        finally
        {
            await DisposeConnectionsAsync(open);
        }
    }

    private static async Task DisposeConnectionsAsync(NpgsqlConnection?[] open)
    {
        foreach (var connection in open)
        {
            if (connection is not null)
            {
                await connection.DisposeAsync();
            }
        }
    }

    /// <summary>Prints per-statement call counts for the timed window to stderr when BIFROST_BENCH_TRACE=1.</summary>
    private static async Task TraceStatementsAsync(string monitorConn, string dbName, string mode, string policy, int jobs)
    {
        if (Environment.GetEnvironmentVariable("BIFROST_BENCH_TRACE") != "1")
        {
            return;
        }

        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(monitorConn);
        var conn = connScope.Connection;
        string sql = $"""
            SELECT s.calls, round(s.total_exec_time::numeric, 2), round(s.total_plan_time::numeric, 2), s.wal_bytes, left(regexp_replace(s.query, '\s+', ' ', 'g'), 110)
            FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
            WHERE d.datname = @db AND s.query NOT LIKE '%{HarnessTag}%' AND (s.toplevel OR @inner)
            ORDER BY s.total_exec_time + s.total_plan_time DESC LIMIT 25
            """;
        await using var cmd = new NpgsqlCommand(sql, conn);
        var traceParams = Bifrost.Postgres.PgParamBuilder.For(cmd.Parameters);
        traceParams.Text("db", dbName);
        traceParams.Bool("inner", Environment.GetEnvironmentVariable("BIFROST_BENCH_TRACE_INNER") == "1");
        await using var r = await cmd.ExecuteReaderAsync();
        await Console.Error.WriteLineAsync(string.Create(CultureInfo.InvariantCulture, $"--- trace {mode}/{policy}/{jobs}"));
        while (await r.ReadAsync())
        {
            await Console.Error.WriteLineAsync(string.Create(
                CultureInfo.InvariantCulture,
                $"{r.GetInt64(0),6} calls {r.GetDecimal(1),9} exec-ms {r.GetDecimal(2),8} plan-ms {r.GetDecimal(3),10} walB  {r.GetString(4)}"));
        }
    }

    /// <summary>
    /// Seeds <paramref name="count"/> jobs in one transaction. With <paramref name="onCommit"/> set, the transaction runs
    /// ANALYZE before it commits, so the hosted loop plans against statistics that include the rows it inserted, as the
    /// other engines analyze with their parked backlog in place.
    /// </summary>
    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "CommentPrefix is a compile-time constant.")]
    private static async Task SeedPoolAsync(
        string harnessConn,
        PostgresAllocator allocator,
        string pool,
        AllocationLimits limits,
        string policy,
        int count,
        Action? onCommit = null,
        string opPrefix = "op-",
        int? pendingCapacity = null)
    {
        int capacity = pendingCapacity ?? count + 16;
        bool keyed = policy.StartsWith("Keyed", StringComparison.Ordinal);
        bool virtualRank = limits.VirtualPriority is not null;
        bool usePriority = !limits.FirstInFirstOut && !virtualRank;
        byte[] fp = SHA256.HashData(Encoding.UTF8.GetBytes("{}"));
        var deadline = DateTimeOffset.UtcNow.AddHours(2);

        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn);
        var conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync();
        await allocator.SetGenerationAsync(tx, "tenant", $"scope-{pool}", 1);

        var firstReq = new AllocationRequest("tenant", $"scope-{pool}", 1, Guid.NewGuid(), pool, opPrefix + "0", "{}", deadline)
        {
            FairnessKey = keyed ? "k0" : null,
        };
        var status = await allocator
            .RecordWorkflowIntentAsync(tx, firstReq, new WorkflowPendingLimits { Pool = capacity, PerTenant = capacity }, 0, limits, default);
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
                    INSERT INTO bifrost_allocation.intent
                        (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline, fairness_key)
                    SELECT 'tenant', g.vid, $2, 1, $3, $10 || g.idx::text, $4, $9, $5,
                           CASE WHEN $6 THEN 'k' || (g.idx % 8)::text END
                    FROM gen AS g
                    RETURNING invocation_id, fairness_key
                )
                INSERT INTO bifrost_allocation.workflow_pending
                    (tenant, invocation_id, pool, priority, virtual_time)
                SELECT 'tenant', g.vid, $3,
                       CASE WHEN $7 THEN (g.idx % 5)::integer ELSE 0 END,
                       CASE WHEN $8 THEN (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint + ((g.idx % 3) * 1000000)::bigint END
                FROM gen AS g
                JOIN ins_intent AS ii ON ii.invocation_id = g.vid
                ORDER BY g.idx
                """;
            await using var bulk = new NpgsqlCommand(sql, conn, tx);
            Bifrost.Postgres.PgParamBuilder.For(bulk.Parameters)
                .Int(count - 1)
                .Text($"scope-{pool}")
                .Text(pool)
                .Bytea(fp)
                .TimestampTz(deadline.ToUniversalTime())
                .Bool(keyed)
                .Bool(usePriority)
                .Bool(virtualRank)
                .Text("{}")
                .Text(opPrefix);
            await bulk.ExecuteNonQueryAsync();
        }

        await PostgresWakeNotifier.NotifyInTransactionAsync(tx, pool);
        if (onCommit is not null)
        {
            await using (var analyze = new NpgsqlCommand(
                CommentPrefix + "ANALYZE bifrost_allocation.intent, bifrost_allocation.workflow_pending",
                conn,
                tx))
            {
                await analyze.ExecuteNonQueryAsync();
            }

            onCommit();
        }

        await FencedCommit.CommitOnceAsync(tx);
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "CommentPrefix is a compile-time constant.")]
    private static async Task ConfigureEmptyPoolRowAsync(
        string harnessConn,
        string pool,
        AllocationLimits limits,
        int pendingCapacity)
    {
        var topology = limits.RelaxedPriority?.Bind();
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(
            CommentPrefix + """
            INSERT INTO bifrost_allocation.pool
                (pool, workflow_capacity, workflow_tenant_capacity, virtual_policy, fairness_pending, fairness_concurrency,
                 relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes)
            VALUES ($1, $2, $2, $3, $4, $5, $6, $7, $8, $9)
            ON CONFLICT (pool) DO NOTHING
            """,
            conn);
        Bifrost.Postgres.PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Int(pendingCapacity)
            .Text(string.IsNullOrEmpty(limits.OrderingIdentity) ? null : limits.OrderingIdentity)
            .Int(limits.FairnessKey?.Pending)
            .Int(limits.FairnessKey?.Concurrency)
            .Int(topology is null ? 0 : 1)
            .Int(topology?.SizingInput ?? 0)
            .Bool(topology?.ExplicitSizing ?? false)
            .Int(topology?.StripeCount ?? 0);
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>Check the measured pool after timing. Hosted warm-ups use this pool, preparation uses a different one.</summary>
    /// <remarks>The untimed census scans more than 21 million rows in the 90-minute diagnostic.</remarks>
    private static async Task VerifyDispatchAsync(string harnessConn, int expected)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn);
        var conn = connScope.Connection;
        await using var check = new NpgsqlCommand(CommentPrefix + """
            SELECT count(*) AS intents,
                   count(*) FILTER (WHERE outcome_kind IS DISTINCT FROM 1 OR work_id IS NULL OR lease_id IS NOT NULL) AS unfinished,
                   (SELECT count(*) FROM bifrost_allocation.workflow_pending) AS pending,
                   (SELECT count(*) FROM bifrost_allocation.open_work) AS open,
                   (SELECT count(*) FROM bifrost_allocation.shard_held_work) AS held,
                   (SELECT count(*) FROM bifrost_allocation.pool WHERE active_count <> 0) AS pools,
                   (SELECT count(*) FROM bifrost_allocation.pool_tenant_active WHERE active_count <> 0) AS tenants,
                   (SELECT count(*) FROM bifrost_allocation.pool_shard WHERE active_count <> 0) AS shards,
                   (SELECT count(*) FROM bifrost_allocation.pool_shard_key WHERE active_count <> 0) AS keys
            FROM bifrost_allocation.intent WHERE pool = 'bench-pool'
            """, conn);
        if (Environment.GetEnvironmentVariable("BIFROST_BENCH_SUSTAIN") == "1")
        {
            check.CommandTimeout = 600;
        }

        await using var reader = await check.ExecuteReaderAsync();
        await reader.ReadAsync();
        for (int column = 0; column < reader.FieldCount; column++)
        {
            long count = reader.GetInt64(column);
            int wanted = column == 0 ? expected : 0;
            if (count != wanted)
            {
                throw new InvalidOperationException($"Dispatch check failed for {reader.GetName(column)}. Expected {wanted}, got {count}.");
            }
        }

        await Console.Error.WriteLineAsync($"Verified {expected} successful bench-pool intents and zero outstanding leases or reservations.");
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "CommentPrefix is a compile-time constant.")]
    private static async Task<(double Span, long Peak)> ReadOutcomeSpanAsync(string harnessConn, string pool, int expected)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn);
        var conn = connScope.Connection;
        string sql = CommentPrefix + """
            WITH outcomes AS MATERIALIZED (
                SELECT i.invocation_id, i.admitted_at, o.recorded_at, o.outcome_kind
                FROM bifrost_allocation.intent AS i
                CROSS JOIN LATERAL bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) AS o
                WHERE i.pool = $1 AND i.operation_key NOT LIKE 'warm-%' AND i.work_id IS NOT NULL
            ), changes AS (
                SELECT admitted_at AS at, 1 AS delta FROM outcomes
                UNION ALL SELECT recorded_at, -1 FROM outcomes
            ), occupancy AS (
                SELECT sum(sum(delta)) OVER (ORDER BY at) AS outstanding FROM changes GROUP BY at
            )
            SELECT count(*), coalesce(extract(epoch FROM max(recorded_at) - min(recorded_at))::float8, 0),
                   (SELECT max(outstanding)::bigint FROM occupancy),
                   count(DISTINCT invocation_id) FILTER (WHERE outcome_kind = 1 AND recorded_at IS NOT NULL)
            FROM outcomes
            """;
        await using var cmd = new NpgsqlCommand(sql, conn);
        Bifrost.Postgres.PgParamBuilder.For(cmd.Parameters).Text(pool);
        await using var r = await cmd.ExecuteReaderAsync();
        await r.ReadAsync();
        long actual = r.GetInt64(0);
        long successes = r.GetInt64(3);
        if (actual != expected || successes != expected)
        {
            throw new InvalidOperationException(
                string.Create(CultureInfo.InvariantCulture, $"Expected {expected} successful jobs, got {actual} outcomes for {successes} successful jobs."));
        }

        return (r.GetDouble(1), r.GetInt64(2));
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "dbName is generated internally by RunCellAsync.")]
    private static async Task RecreateDatabaseAsync(string monitorConn, string dbName)
    {
        await DropDatabaseAsync(monitorConn, dbName);
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(monitorConn);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand($"CREATE DATABASE \"{dbName}\"", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "dbName is generated internally by RunCellAsync.")]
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

        await using var cmd = new NpgsqlCommand($"DROP DATABASE IF EXISTS \"{dbName}\"", conn);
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

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "HarnessTag is a compile-time constant.")]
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
