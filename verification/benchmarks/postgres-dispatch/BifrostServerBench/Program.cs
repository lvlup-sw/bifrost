// =============================================================================
// <copyright file="Program.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Server;
using Bifrost.Server.Sdk;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using PostgresDispatchBench;

namespace BifrostServerBench;

/// <summary>
/// HTTP/2 loopback server-mode benchmark runner driving <c>Bifrost.Server</c> and a separate Kestrel
/// <c>Bifrost.Server.Sdk</c> worker over PostgreSQL across drain, three-step workflow, and paced-latency cells.
/// </summary>
internal static partial class Program
{
    private const string HarnessTag = "comparison-harness";
    private const string CommentPrefix = "/* " + HarnessTag + " */ ";
    internal const string BenchTenant = "bench-tenant";
    internal const string DeploymentId = "bench-v1";
    internal const int PoolWindow = 128;
    private const int KeyConcurrency = 32;
    private const int KeyCount = 8;
    private const int PendingCapacity = 131_072;
    private const int DrainWarmupJobs = 200;
    private const int WorkflowWarmupRuns = 64;
    private const int WorkflowProducers = 16;
    private const int WorkflowSteps = 3;

    internal static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options)
    {
        WriteIndented = false,
    };

    private static readonly byte[] DrainGrantPayloadBytes = Encoding.UTF8.GetBytes(
        """{"kind":"job","deploymentId":"bench-v1","graphDigest":"0000000000000000000000000000000000000000000000000000000000000000","workflowScope":"jobs:default","jobName":"bench-job","jobVersion":1,"operationKey":"op","effectScope":"00000000000000000000000000000000","input":{"index":0}}""");

    private static readonly string DrainGrantPayloadJson = Encoding.UTF8.GetString(DrainGrantPayloadBytes);
    private static readonly byte[] DrainGrantFingerprint = SHA256.HashData(DrainGrantPayloadBytes);

    private static int databaseSequence;

    public static async Task Main(string[] args)
    {
        ArgumentNullException.ThrowIfNull(args);
        CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;

        if (int.TryParse(Environment.GetEnvironmentVariable("BIFROST_BENCH_PACE_QUIET_US"), CultureInfo.InvariantCulture, out int paceQuiet))
        {
            ServerWorkflowRuntime.LanePaceQuietMicroseconds = paceQuiet;
        }

        if (int.TryParse(Environment.GetEnvironmentVariable("BIFROST_BENCH_PACE_CAP_US"), CultureInfo.InvariantCulture, out int paceCap))
        {
            ServerWorkflowRuntime.LanePaceCapMicroseconds = paceCap;
        }

        if (int.TryParse(Environment.GetEnvironmentVariable("BIFROST_BENCH_ROUND_MIN_STARTS"), CultureInfo.InvariantCulture, out int roundStarts))
        {
            ServerWorkflowRuntime.LaneRoundMinimumStarts = roundStarts;
        }

        string host = args.Length > 0 ? args[0] : "Host=127.0.0.1;Port=5432;Username=postgres;Password=postgres";
        string mode = args.Length > 1 ? args[1] : "drain";
        int[] depths = args.Length > 2
            ? args[2].Split(',', StringSplitOptions.RemoveEmptyEntries).Select(x => int.Parse(x, CultureInfo.InvariantCulture)).ToArray()
            : [64, 2048, 20000];
        string? outputPath = args.Length > 3 ? args[3] : null;
        string monitorConn = $"{host};Database=postgres;Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";

        if (string.Equals(mode, "barrier-probe", StringComparison.OrdinalIgnoreCase))
        {
            await RunWorkflowBarrierProbeAsync(host, monitorConn);
            return;
        }

        if (string.Equals(mode, "suite-a-barrier-probe", StringComparison.OrdinalIgnoreCase))
        {
            await SuiteAServer.RunBarrierProbeAsync(host, monitorConn);
            return;
        }

        if (string.Equals(mode, "suite-b-barrier-probe", StringComparison.OrdinalIgnoreCase))
        {
            await SuiteBServer.RunBarrierProbeAsync(host, monitorConn);
            return;
        }

        if (string.Equals(mode, "suite-c-barrier-probe", StringComparison.OrdinalIgnoreCase))
        {
            await SuiteCServer.RunBarrierProbeAsync(host, monitorConn);
            return;
        }

        if (string.Equals(mode, "latency", StringComparison.OrdinalIgnoreCase))
        {
            foreach (int rate in BenchLatency.Rates())
            {
                await RunLatencyCellAsync(host, monitorConn, rate);
            }

            return;
        }

        await using StreamWriter? writer = outputPath is not null ? new StreamWriter(outputPath) : null;
        if (IsPortableArm(mode))
        {
            await EmitLineAsync(writer, PortableHeader);
            foreach (int runs in depths)
            {
                await EmitLineAsync(writer, await RunPortableCellAsync(host, monitorConn, mode.ToLowerInvariant(), runs));
            }

            return;
        }

        if (SuiteCServer.IsSuiteCMode(mode))
        {
            await EmitLineAsync(writer, SuiteCServer.CsvHeader);
            foreach (string subMode in SuiteCServer.ExpandModes(mode))
            {
                foreach (int runs in depths)
                {
                    foreach (string row in await SuiteCServer.RunModeRowsAsync(host, monitorConn, subMode, runs))
                    {
                        await EmitLineAsync(writer, row);
                    }
                }
            }

            return;
        }

        bool suiteA = SuiteAServer.IsSuiteAMode(mode);
        bool suiteB = SuiteBServer.IsSuiteBMode(mode);
        bool workflow = suiteA || suiteB || string.Equals(mode, "workflow", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(mode, "workflow-inproc", StringComparison.OrdinalIgnoreCase);
        await EmitLineAsync(
            writer,
            "mode,engine,jobs,drain_s,drain_per_s,handler_s,handler_per_s,event_s,event_per_s,commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,wal_syncs_per_job,store_cpu_ms_per_job,worker_cpu_ms_per_job" +
            (workflow ? ",completed_workflows" : string.Empty) +
            (suiteB ? ",p50_ms,p95_ms,p99_ms,wake_lag_p99_ms" : string.Empty));

        if (suiteA)
        {
            foreach (string subMode in SuiteAServer.ExpandModes(mode))
            {
                foreach (int runs in depths)
                {
                    await EmitLineAsync(writer, await SuiteAServer.RunCellAsync(host, monitorConn, subMode, runs));
                }
            }

            return;
        }

        if (suiteB)
        {
            foreach (string subMode in SuiteBServer.ExpandModes(mode))
            {
                foreach (int runs in depths)
                {
                    await EmitLineAsync(writer, await SuiteBServer.RunCellAsync(host, monitorConn, subMode, runs));
                }
            }

            return;
        }

        if (workflow)
        {
            bool inProcess = string.Equals(mode, "workflow-inproc", StringComparison.OrdinalIgnoreCase);
            foreach (int runs in depths)
            {
                await EmitLineAsync(writer, await RunWorkflowCellAsync(host, monitorConn, runs, inProcess));
            }

            return;
        }

        bool keyed = string.Equals(mode, "keyed", StringComparison.OrdinalIgnoreCase);
        if (!keyed && !string.Equals(mode, "drain", StringComparison.OrdinalIgnoreCase))
        {
            throw new ArgumentException($"Unknown server mode '{mode}'.");
        }

        foreach (int jobs in depths)
        {
            await EmitLineAsync(writer, await RunDrainCellAsync(host, monitorConn, jobs, keyed));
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

    private static async Task<string> RunDrainCellAsync(string host, string monitorConn, int jobs, bool keyed)
    {
        int seq = Interlocked.Increment(ref databaseSequence);
        string dbName = string.Create(CultureInfo.InvariantCulture, $"bsrv_drain_{jobs}_{seq}");
        await RecreateDatabaseAsync(monitorConn, dbName);
        try
        {
            string serverConn = $"{host};Database={dbName};Application Name=bifrost-server";
            string harnessConn = $"{host};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none;Pooling=false";

            await using var worker = await StartSdkWorkerAsync(onJobHandlerEnter: null, keyed);
            await using var server = await StartServerAsync(serverConn, pendingCapacity: DrainWarmupJobs + jobs + 1024, keyed);
            using var http = CreateHttp2Client(server.BaseUri);

            await RegisterDeploymentAsync(http, worker.BaseUri);
            var dispatcher = server.App.Services.GetRequiredKeyedService<PostgresWorkDispatcher>("default");

            await SubmitWarmupJobsAsync(http, DrainWarmupJobs, keyed);
            using var warmCts = new CancellationTokenSource(TimeSpan.FromMinutes(2));
            await WaitDispatcherCompletedAsync(dispatcher, DrainWarmupJobs, warmCts.Token);
            await VacuumAnalyzeAsync(harnessConn);

            await Task.Delay(TimeSpan.FromMilliseconds(1200));
            await CheckpointAndResetCountersAsync(monitorConn);
            var before = await ReadCountersAsync(monitorConn, dbName);

            long startTick = 0;
            await SeedServerJobsAsync(
                harnessConn,
                jobs,
                keyed,
                onCommit: () => startTick = Stopwatch.GetTimestamp());
            var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);

            using var runCts = new CancellationTokenSource(TimeSpan.FromMinutes(10));
            await WaitDispatcherCompletedAsync(dispatcher, DrainWarmupJobs + jobs, runCts.Token);
            double drainSeconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
            var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);

            await Task.Delay(TimeSpan.FromMilliseconds(300));
            await TraceStatementsAsync(monitorConn, dbName, $"drain/{jobs}");
            var after = await ReadCountersAsync(monitorConn, dbName);
            double eventSeconds = await ReadOutcomeSpanAsync(harnessConn, "default", "op-%", jobs);
            if (keyed)
            {
                await VerifyKeyedDrainAsync(harnessConn, jobs);
            }

            string arm = keyed ? "bifrost-server-keyed" : "bifrost-server";

            long commits = Math.Max(0, after.Commits - before.Commits);
            long statements = Math.Max(0, after.Statements - before.Statements);
            long walBytes = Math.Max(0, after.WalBytes - before.WalBytes);
            double dbMs = Math.Max(0.0, after.DbMs - before.DbMs);
            long walSyncs = Math.Max(0, after.WalSyncs - before.WalSyncs);

            double drainRate = jobs / drainSeconds;
            double eventRate = eventSeconds > 0 ? jobs / eventSeconds : drainRate;

            return string.Create(
                CultureInfo.InvariantCulture,
                $"{arm},Bifrost-server,{jobs},{drainSeconds:F4},{drainRate:F1},{drainSeconds:F4},{drainRate:F1},{eventSeconds:F4},{eventRate:F1}," +
                $"{(double)commits / jobs:F4},{(double)statements / jobs:F3},{(double)walBytes / jobs:F1},{dbMs / jobs:F3},{(double)walSyncs / jobs:F4}," +
                $"{BenchCpu.MsPerJob(cpuBefore.StoreNs, cpuAfter.StoreNs, jobs)},{BenchCpu.MsPerJob(cpuBefore.WorkerNs, cpuAfter.WorkerNs, jobs)}");
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropCellDatabaseAsync(monitorConn, dbName);
        }
    }

    /// <summary>
    /// Runs one three-step workflow cell. With <paramref name="inProcess"/> the producers call
    /// <see cref="ServerWorkflowRuntime.StartWorkflowAsync"/> directly with a precomputed start, and each step runs through
    /// <see cref="HttpStepExecutor.InProcessHandler"/>: the same persistence kernel with no HTTP hop (#533 T-00).
    /// </summary>
    private static Func<string, ValueTask>? workflowStepBarrierCheck;

    private static async Task RunWorkflowBarrierProbeAsync(string host, string monitorConn)
    {
        int seq = Interlocked.Increment(ref databaseSequence);
        string dbName = string.Create(CultureInfo.InvariantCulture, $"bsrv_probe_{seq}");
        await RecreateDatabaseAsync(monitorConn, dbName);
        try
        {
            string serverConn = $"{host};Database={dbName};Application Name=bifrost-server";
            string harnessConn = $"{host};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none;Pooling=false";

            long step1DurableCount = -1;
            workflowStepBarrierCheck = async node =>
            {
                if (string.Equals(node, "step2", StringComparison.Ordinal))
                {
                    await using var conn = new NpgsqlConnection(harnessConn);
                    await conn.OpenAsync();
                    await using var cmd = new NpgsqlCommand(
                        CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE revision >= 2",
                        conn);
                    Volatile.Write(ref step1DurableCount, Convert.ToInt64(await cmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture));
                }
            };
            try
            {
                await using var worker = await StartSdkWorkerAsync(onJobHandlerEnter: null);
                await using var server = await StartServerAsync(serverConn, pendingCapacity: 1024);
                using var http = CreateHttp2Client(server.BaseUri);

                await RegisterDeploymentAsync(http, worker.BaseUri);
                await ApplyWhatIfAsync(harnessConn);
                await StartWorkflowRunsOverHttp2Async(http, "probe", 1);
                using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(1));
                await WaitWorkflowsSucceededAsync(harnessConn, 1, cts.Token);
            }
            finally
            {
                workflowStepBarrierCheck = null;
            }

            long observed = Volatile.Read(ref step1DurableCount);
            bool verified = observed >= 1;
            int cpus = int.TryParse(Environment.GetEnvironmentVariable("DOTNET_PROCESSOR_COUNT"), CultureInfo.InvariantCulture, out int c) && c > 0 ? c : Environment.ProcessorCount;
            Console.WriteLine(JsonSerializer.Serialize(new
            {
                arm = "bifrost-server-workflow",
                step_barrier_verified = verified,
                worker_cpus = cpus,
                log_mode = "clear",
                detail = $"bifrost_server.workflow_run revision>=2 count at step2 entry={observed}",
            }));
            if (!verified)
            {
                throw new InvalidOperationException($"Bifrost.Server step1 was not durably committed before step2 ran (observed={observed}).");
            }
        }
        finally
        {
            await DropDatabaseAsync(monitorConn, dbName);
        }
    }

    private static async Task<string> RunWorkflowCellAsync(string host, string monitorConn, int runs, bool inProcess = false)
    {
        int seq = Interlocked.Increment(ref databaseSequence);
        string dbName = string.Create(CultureInfo.InvariantCulture, $"bsrv_wf_{runs}_{seq}");
        await RecreateDatabaseAsync(monitorConn, dbName);
        try
        {
            string serverConn = $"{host};Database={dbName};Application Name=bifrost-server";
            string harnessConn = $"{host};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none;Pooling=false";

            await using var worker = await StartSdkWorkerAsync(onJobHandlerEnter: null);
            await using var server = await StartServerAsync(serverConn, pendingCapacity: (WorkflowWarmupRuns + runs) * WorkflowSteps + 1024);
            using var http = CreateHttp2Client(server.BaseUri);

            await RegisterDeploymentAsync(http, worker.BaseUri);
            await ApplyWhatIfAsync(harnessConn);
            var dispatcher = server.App.Services.GetRequiredKeyedService<PostgresWorkDispatcher>("default");
            var runtime = server.App.Services.GetRequiredService<ServerWorkflowRuntime>();
            if (inProcess)
            {
                server.App.Services.GetRequiredService<HttpStepExecutor>().InProcessHandler = ExecuteStepInProcess;
            }

            Func<string, int, Task> startRuns = inProcess
                ? (prefix, count) => StartWorkflowRunsInProcessAsync(runtime, prefix, count)
                : (prefix, count) => StartWorkflowRunsOverHttp2Async(http, prefix, count);

            await startRuns("warm", WorkflowWarmupRuns);
            using (var warmCts = new CancellationTokenSource(TimeSpan.FromMinutes(2)))
            {
                await WaitDispatcherCompletedAsync(dispatcher, WorkflowWarmupRuns * WorkflowSteps, warmCts.Token);
                await WaitWorkflowsSucceededAsync(harnessConn, WorkflowWarmupRuns, warmCts.Token);
            }

            await VacuumAnalyzeAsync(harnessConn);
            await Task.Delay(TimeSpan.FromMilliseconds(1200));
            await CheckpointAndResetCountersAsync(monitorConn);
            var before = await ReadCountersAsync(monitorConn, dbName);
            var walStart = await BenchWal.PositionAsync(harnessConn);
            var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);

            long startTick = Stopwatch.GetTimestamp();
            await startRuns("run", runs);
            long completed = 0;
            using (var runCts = new CancellationTokenSource(TimeSpan.FromMinutes(15)))
            {
                await WaitDispatcherCompletedAsync(dispatcher, (WorkflowWarmupRuns + runs) * WorkflowSteps, runCts.Token);
#if HISTORICAL_SERVER
                completed = await WaitWorkflowsSucceededAsync(harnessConn, WorkflowWarmupRuns + runs, runCts.Token);
#else
                _ = await runtime.WaitForSettledWorkflowCountAsync(WorkflowWarmupRuns + runs, runCts.Token);
#endif
            }

            double seconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
            var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
            var walEnd = await BenchWal.PositionAsync(harnessConn);

            await Task.Delay(TimeSpan.FromMilliseconds(300));
            await TraceStatementsAsync(monitorConn, dbName, $"workflow/{runs}");
            var after = await ReadCountersAsync(monitorConn, dbName);
#if !HISTORICAL_SERVER
            using (var censusCts = new CancellationTokenSource(TimeSpan.FromMinutes(2)))
            {
                completed = await WaitWorkflowsSucceededAsync(harnessConn, WorkflowWarmupRuns + runs, censusCts.Token);
            }
#endif
            await BenchWal.ReportAsync(harnessConn, walStart, walEnd, runs, after.WalBytes - before.WalBytes);
            await WorkflowCensus.VerifyAsync(harnessConn, WorkflowWarmupRuns + runs, WorkflowSteps, embedded: false);
            double n = runs;

            return string.Create(
                CultureInfo.InvariantCulture,
                $"{(inProcess ? "bifrost-kernel-inproc,Bifrost-kernel-inproc" : "bifrost-server-workflow,Bifrost-server-workflow")},{runs},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1}," +
                $"{Math.Max(0, after.Commits - before.Commits) / n:F4},{Math.Max(0, after.Statements - before.Statements) / n:F3},{Math.Max(0, after.WalBytes - before.WalBytes) / n:F1}," +
                $"{Math.Max(0.0, after.DbMs - before.DbMs) / n:F3},{Math.Max(0, after.WalSyncs - before.WalSyncs) / n:F4}," +
                $"{BenchCpu.MsPerJob(cpuBefore.StoreNs, cpuAfter.StoreNs, runs)},{BenchCpu.MsPerJob(cpuBefore.WorkerNs, cpuAfter.WorkerNs, runs)},{completed - WorkflowWarmupRuns}");
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropCellDatabaseAsync(monitorConn, dbName);
        }
    }

    private static async Task RunLatencyCellAsync(string host, string monitorConn, int rate)
    {
        var plan = BenchLatency.Plan(rate);
        int seq = Interlocked.Increment(ref databaseSequence);
        string dbName = string.Create(CultureInfo.InvariantCulture, $"bsrv_lat_{rate}_{seq}");
        await RecreateDatabaseAsync(monitorConn, dbName);
        try
        {
            string serverConn = $"{host};Database={dbName};Application Name=bifrost-server";
            string harnessConn = $"{host};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none;Pooling=false";

            long[] handlerNs = new long[plan.TotalJobs];
            await using var worker = await StartSdkWorkerAsync(idx =>
            {
                if ((uint)idx < (uint)handlerNs.Length)
                {
                    handlerNs[idx] = BenchLatency.NowUnixNs();
                }
            });
            await using var server = await StartServerAsync(serverConn, pendingCapacity: DrainWarmupJobs + plan.TotalJobs + 1024);
            using var http = CreateHttp2Client(server.BaseUri);

            await RegisterDeploymentAsync(http, worker.BaseUri);
            var dispatcher = server.App.Services.GetRequiredKeyedService<PostgresWorkDispatcher>("default");

            await SubmitWarmupJobsAsync(http, DrainWarmupJobs);
            using (var warmCts = new CancellationTokenSource(TimeSpan.FromMinutes(2)))
            {
                await WaitDispatcherCompletedAsync(dispatcher, DrainWarmupJobs, warmCts.Token);
            }

            await VacuumAnalyzeAsync(harnessConn);
            await Task.Delay(TimeSpan.FromMilliseconds(1200));
            await CheckpointAndResetCountersAsync(monitorConn);

            var invocations = new Guid[plan.TotalJobs];
            using var runCts = new CancellationTokenSource(TimeSpan.FromMinutes(10));
            long startNs = await BenchLatency.RunProducerAsync(
                plan,
                (first, count) => Task.WhenAll(Enumerable.Range(first, count).Select(async i =>
                    invocations[i] = await SendSingleJobOverHttp2Async(http, i, runCts.Token))),
                runCts.Token);

            await WaitDispatcherCompletedAsync(dispatcher, DrainWarmupJobs + plan.TotalJobs, runCts.Token);
            await TraceStatementsAsync(monitorConn, dbName, $"latency/{rate}");

            var index = new Dictionary<Guid, int>(plan.TotalJobs);
            for (int i = 0; i < invocations.Length; i++)
            {
                if (invocations[i] != Guid.Empty)
                {
                    index[invocations[i]] = i;
                }
            }

            long[] completeNs = await ReadCompletionTimesAsync(harnessConn, index, plan.TotalJobs);
            await BenchLatency.WriteAsync(BenchLatency.PathFor("BifrostServer", "bifrost-server", rate), plan, startNs, handlerNs, completeNs);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropCellDatabaseAsync(monitorConn, dbName);
        }
    }

    private static async Task<Guid> SendSingleJobOverHttp2Async(HttpClient http, int index, CancellationToken cancellationToken)
    {
        var reqBody = new ServerJobStartRequest
        {
            JobName = "bench-job",
            JobVersion = 1,
            OperationKey = string.Create(CultureInfo.InvariantCulture, $"lat-{index}"),
            DeploymentId = DeploymentId,
            Input = new BenchJobInput(index),
        };
        using var req = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/jobs:start")
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = JsonContent(reqBody),
        };
        using var resp = await http.SendAsync(req, cancellationToken);
        resp.EnsureSuccessStatusCode();
        byte[] respBytes = await resp.Content.ReadAsByteArrayAsync(cancellationToken);
        var receipt = JsonSerializer.Deserialize<ServerJobStatusReceipt>(respBytes, WireOptions);
        return receipt!.InvocationId;
    }

    private static async Task SubmitWarmupJobsAsync(HttpClient http, int count, bool keyed = false)
    {
        int singleWarm = Math.Min(16, count);
        int batchCount = count - singleWarm;
        if (batchCount > 0)
        {
            var batch = new ServerJobStartRequest[batchCount];
            for (int i = 0; i < batchCount; i++)
            {
                batch[i] = new ServerJobStartRequest
                {
                    JobName = "bench-job",
                    JobVersion = 1,
                    FairnessKey = keyed ? $"k{i % KeyCount}" : null,
                    OperationKey = string.Create(CultureInfo.InvariantCulture, $"warm-{i}"),
                    DeploymentId = DeploymentId,
                    Input = new BenchJobInput(-1),
                };
            }

            using var req = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/jobs:start-batch")
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                Content = JsonContent(batch),
            };
            using var resp = await http.SendAsync(req);
            resp.EnsureSuccessStatusCode();
        }

        for (int i = 0; i < singleWarm; i++)
        {
            var singleBody = new ServerJobStartRequest
            {
                JobName = "bench-job",
                JobVersion = 1,
                FairnessKey = keyed ? $"k{i % KeyCount}" : null,
                OperationKey = string.Create(CultureInfo.InvariantCulture, $"warm-single-{i}"),
                DeploymentId = DeploymentId,
                Input = new BenchJobInput(-1),
            };
            using var singleReq = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/jobs:start")
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                Content = JsonContent(singleBody),
            };
            using var singleResp = await http.SendAsync(singleReq);
            singleResp.EnsureSuccessStatusCode();
        }
    }

    private static async Task StartWorkflowRunsOverHttp2Async(HttpClient http, string prefix, int count)
    {
        int next = -1;
        await Task.WhenAll(Enumerable.Range(0, WorkflowProducers).Select(async _ =>
        {
            for (int i = Interlocked.Increment(ref next); i < count; i = Interlocked.Increment(ref next))
            {
                JsonElement payload = JsonSerializer.SerializeToElement(new BenchFlowState(i, 0), WireOptions);
                var startReq = new ServerWorkflowStartRequest
                {
                    WorkflowName = "three-steps",
                    WorkflowVersion = 1,
                    Scope = string.Create(CultureInfo.InvariantCulture, $"{prefix}-{i}"),
                    DeploymentId = DeploymentId,
                    InitialState = MakeStateEnvelope(payload),
                };
                using var httpReq = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/workflows:start")
                {
                    Version = HttpVersion.Version20,
                    VersionPolicy = HttpVersionPolicy.RequestVersionExact,
                    Content = JsonContent(startReq),
                };
                using var resp = await http.SendAsync(httpReq);
                resp.EnsureSuccessStatusCode();
            }
        }));
    }

    private static readonly string InProcessDeadlineUtc = DateTimeOffset.UtcNow.AddHours(2).ToString("O", CultureInfo.InvariantCulture);

    /// <summary>Starts runs from <see cref="WorkflowProducers"/> producers by direct calls, with the start continuation precomputed.</summary>
    private static async Task StartWorkflowRunsInProcessAsync(ServerWorkflowRuntime runtime, string prefix, int count)
    {
        int next = -1;
        await Task.WhenAll(Enumerable.Range(0, WorkflowProducers).Select(_ => Task.Run(async () =>
        {
            for (int i = Interlocked.Increment(ref next); i < count; i = Interlocked.Increment(ref next))
            {
                JsonElement payload = JsonSerializer.SerializeToElement(new BenchFlowState(i, 0), WireOptions);
                var state = MakeStateEnvelope(payload);
                await runtime.StartWorkflowAsync(BenchTenant, new ServerWorkflowStartRequest
                {
                    WorkflowName = "three-steps",
                    WorkflowVersion = 1,
                    Scope = string.Create(CultureInfo.InvariantCulture, $"{prefix}-{i}"),
                    DeploymentId = DeploymentId,
                    InitialState = state,
                    PrecomputedStart = new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = 0,
                        NextState = state,
                        NextNode = "step1",
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        NextDispatch = StageStep(1),
                    },
                });
            }
        })));
    }

    /// <summary>The in-process twin of the SDK worker's <c>wf-step-job</c> handler: the same state work, no transport.</summary>
    private static (JsonElement Result, SpeculativeContinuationV1? Continuation) ExecuteStepInProcess(
        StepExecutionRequest request,
        StepContinuationContextV1? cont,
        JsonElement? input)
    {
        int ordinal = input is { ValueKind: JsonValueKind.Object } el && el.TryGetProperty("stepOrdinal", out var ord) ? ord.GetInt32() : 0;
        JsonElement result = JsonSerializer.SerializeToElement(new BenchStepOutput(ordinal), WireOptions);
        if (cont is null)
        {
            return (result, null);
        }

        var current = cont.CurrentState.Payload is JsonElement statePayload
            ? JsonSerializer.Deserialize<BenchFlowState>(statePayload.GetRawText(), WireOptions)!
            : new BenchFlowState(0, 0);
        var nextEnvelope = MakeStateEnvelope(JsonSerializer.SerializeToElement(new BenchFlowState(current.RunIndex, current.CompletedSteps + 1), WireOptions));
        string? nextNode = cont.CurrentNode switch
        {
            "step1" => "step2",
            "step2" => "step3",
            _ => null,
        };
        return (result, new SpeculativeContinuationV1
        {
            ExpectedRunRevision = cont.ExpectedRunRevision,
            NextState = nextEnvelope,
            NextNode = nextNode,
            LoopIterations = cont.LoopIterations,
            NextDispatch = nextNode switch
            {
                "step2" => StageStep(2),
                "step3" => StageStep(3),
                _ => null,
            },
        });
    }

    private static StagedDispatchIntentV1 StageStep(int ordinal) => new()
    {
        JobName = "wf-step-job",
        JobVersion = 1,
        Request = new BenchStepRequest(ordinal),
        RequestSchemaId = "bench.req",
        OperationKey = string.Create(CultureInfo.InvariantCulture, $"step-{ordinal}"),
        DeadlineUtc = InProcessDeadlineUtc,
    };

    internal static async Task RegisterDeploymentAsync(HttpClient http, Uri workerBaseUri)
    {
        using var req = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/deployments")
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = JsonContent(new ServerRegisterDeploymentRequest
            {
                DeploymentId = DeploymentId,
                BaseUri = workerBaseUri,
            }),
        };
        using var resp = await http.SendAsync(req);
        resp.EnsureSuccessStatusCode();
    }

    /// <remarks>Set BIFROST_BENCH_SERVER_LOG to 1 to report server warnings during diagnostics.</remarks>
    internal static async Task<RunningApp> StartServerAsync(string connectionString, int pendingCapacity, bool keyed = false)
    {
        _ = pendingCapacity;
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        if (Environment.GetEnvironmentVariable("BIFROST_BENCH_SERVER_LOG") == "1")
        {
            builder.Logging.AddSimpleConsole().SetMinimumLevel(LogLevel.Warning);
        }

        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Limits.Http2.MaxStreamsPerConnection = 128;
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddBifrostServer(connectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
        });
        if (keyed)
        {
#if HISTORICAL_SERVER
            throw new NotSupportedException("This server revision has no configurable keyed dispatcher.");
#else
            await ConfigureKeyedPoolAsync(builder.Services, connectionString);
#endif
        }

        var app = builder.Build();
        app.MapBifrostServer();
        await app.StartAsync();
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static async Task<RunningApp> StartSdkWorkerAsync(Action<int>? onJobHandlerEnter, bool keyed = false)
    {
        string portableJson = BuildPortableServiceJson(keyed);
        string deadlineUtc = DateTimeOffset.UtcNow.AddHours(2).ToString("O", CultureInfo.InvariantCulture);

        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Limits.Http2.MaxStreamsPerConnection = 128;
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddBifrostHandlerSdk(
            opts =>
            {
                opts.DeploymentName = "bench-worker";
                opts.HeartbeatInterval = TimeSpan.FromSeconds(30);
            },
            registry =>
            {
                registry
                    .AddPortableServiceJson(portableJson)
                    .AddJobHandler<BenchJobInput, BenchJobOutput>(
                        "bench-job",
                        1,
                        (_, input, _) =>
                        {
                            if (input.Index >= 0)
                            {
                                onJobHandlerEnter?.Invoke(input.Index);
                            }

                            return ValueTask.FromResult(new BenchJobOutput(input.Index + 1));
                        })
                    .AddWorkflowStartDescriptor(new HandlerWorkflowStartDescriptorV1
                    {
                        WorkflowName = "three-steps",
                        WorkflowVersion = 1,
                        StateSchemaId = "bench.state",
                        StateSchemaVersion = 1,
                        EntryNode = "step1",
                        JobName = "wf-step-job",
                        JobVersion = 1,
                        RequestSchemaId = "bench.req",
                        OperationKey = "step-1",
                        ConstantInput = JsonSerializer.SerializeToElement(new BenchStepRequest(1), WireOptions),
                        DefaultDeadlineSeconds = 7200,
                    })
                    .AddWorkflowEvaluator("three-steps", 1, "bench.state", 1, (item, _) =>
                    {
                        if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                        {
                            var state = item.CurrentState!;
                            return ValueTask.FromResult(new BindingEvaluateResultV1
                            {
                                ItemId = item.ItemId,
                                Succeeded = true,
                                Continuation = new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = 0,
                                    NextState = state,
                                    NextNode = "step1",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = new StagedDispatchIntentV1
                                    {
                                        JobName = "wf-step-job",
                                        JobVersion = 1,
                                        Request = new BenchStepRequest(1),
                                        RequestSchemaId = "bench.req",
                                        OperationKey = "step-1",
                                        DeadlineUtc = deadlineUtc,
                                    },
                                },
                            });
                        }

                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = false,
                        });
                    })
                    .AddJobHandler<BenchStepRequest, BenchStepOutput>(
                        "wf-step-job",
                        1,
                        async (ctx, req, _) =>
                        {
                            if (ctx.ContinuationContext is { } cont)
                            {
                                if (workflowStepBarrierCheck is { } check)
                                {
                                    await check(cont.CurrentNode).ConfigureAwait(false);
                                }

                                var current = cont.CurrentState.Payload is JsonElement el
                                    ? JsonSerializer.Deserialize<BenchFlowState>(el.GetRawText(), WireOptions)!
                                    : new BenchFlowState(0, 0);
                                var nextFlowState = new BenchFlowState(current.RunIndex, current.CompletedSteps + 1);
                                var nextEnvelope = MakeStateEnvelope(JsonSerializer.SerializeToElement(nextFlowState, WireOptions));

                                string? nextNode = cont.CurrentNode switch
                                {
                                    "step1" => "step2",
                                    "step2" => "step3",
                                    _ => null,
                                };
                                StagedDispatchIntentV1? nextDispatch = nextNode switch
                                {
                                    "step2" => new StagedDispatchIntentV1
                                    {
                                        JobName = "wf-step-job",
                                        JobVersion = 1,
                                        Request = new BenchStepRequest(2),
                                        RequestSchemaId = "bench.req",
                                        OperationKey = "step-2",
                                        DeadlineUtc = deadlineUtc,
                                    },
                                    "step3" => new StagedDispatchIntentV1
                                    {
                                        JobName = "wf-step-job",
                                        JobVersion = 1,
                                        Request = new BenchStepRequest(3),
                                        RequestSchemaId = "bench.req",
                                        OperationKey = "step-3",
                                        DeadlineUtc = deadlineUtc,
                                    },
                                    _ => null,
                                };

                                ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = cont.ExpectedRunRevision,
                                    NextState = nextEnvelope,
                                    NextNode = nextNode,
                                    LoopIterations = cont.LoopIterations,
                                    NextDispatch = nextDispatch,
                                });
                            }

                            return new BenchStepOutput(req.StepOrdinal);
                        });
            });
        var app = builder.Build();
        app.MapBifrostHandlerSdk();
        await app.StartAsync();
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static string BuildPortableServiceJson(bool keyed) =>
        ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "bench-server-svc",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", keyed ? PoolOrdering.TenantRotation : PoolOrdering.FirstInFirstOut, PoolWindow, PoolWindow, 1, PoolWindow)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("three-steps", 1),
                    "bench.state",
                    "step1",
                    [
                        new NodeDefinition(
                            "step1",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "step2")],
                            Function: new BindingReference("bench.step1", ["bench.state"], "bench.state")),
                        new NodeDefinition(
                            "step2",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "step3")],
                            Function: new BindingReference("bench.step2", ["bench.state"], "bench.state")),
                        new NodeDefinition(
                            "step3",
                            NodeKind.Step,
                            [new EdgeDefinition(EdgeKind.Next, "next", "done")],
                            Function: new BindingReference("bench.step3", ["bench.state"], "bench.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        }).Service!.PortableJson;

    internal static StateEnvelopeV1 MakeStateEnvelope(JsonElement payload, string schemaId = "bench.state") =>
        new()
        {
            SchemaId = schemaId,
            SchemaVersion = 1,
            Digest = ServerStepStore.ComputePrefixedSha256(payload),
            Encoding = "inline",
            MaxInlineBytes = 262_144,
            Payload = payload,
        };

    internal static ByteArrayContent JsonContent<T>(T value)
    {
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(value, WireOptions);
        var content = new ByteArrayContent(bytes);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        return content;
    }

    internal static HttpClient CreateHttp2Client(Uri baseUri)
    {
        var handler = new SocketsHttpHandler
        {
            EnableMultipleHttp2Connections = true,
            MaxConnectionsPerServer = 256,
            PooledConnectionIdleTimeout = TimeSpan.FromMinutes(2),
        };
        var client = new HttpClient(handler, disposeHandler: true)
        {
            BaseAddress = baseUri,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Timeout = TimeSpan.FromMinutes(5),
        };
        client.DefaultRequestHeaders.Add("X-Bifrost-Tenant", BenchTenant);
        return client;
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "CommentPrefix is a compile-time constant.")]
    private static async Task SeedServerJobsAsync(string harnessConn, int count, bool keyed, Action onCommit)
    {
        var deadline = DateTimeOffset.UtcNow.AddHours(2).ToUniversalTime();
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var tx = await conn.BeginTransactionAsync();

        await using (var gen = new NpgsqlCommand(
            CommentPrefix + """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES ($1, 'jobs:default', 1)
            ON CONFLICT (tenant, scope) DO NOTHING
            """,
            conn,
            tx))
        {
            gen.Parameters.AddWithValue(BenchTenant);
            await gen.ExecuteNonQueryAsync();
        }

        string sql = CommentPrefix + """
            WITH gen AS MATERIALIZED (
                SELECT gs AS idx, gen_random_uuid() AS vid
                FROM generate_series(1, $1) AS gs
            ), ins_intent AS (
                INSERT INTO bifrost_allocation.intent
                    (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline, fairness_key)
                SELECT $2, g.vid, 'jobs:default', 1, 'default', 'op-' || g.idx::text, $3, $4, $5,
                       CASE WHEN $6 THEN 'k' || ((g.idx - 1) % 8)::text END
                FROM gen AS g
                RETURNING invocation_id
            )
            INSERT INTO bifrost_allocation.workflow_pending
                (tenant, invocation_id, pool, priority, dispatch_key, dispatch_stripe, dispatch_rank, dispatch_scope, dispatch_generation, dispatch_deadline)
            SELECT $2, g.vid, 'default', 0,
                   CASE WHEN $6 THEN 'k' || ((g.idx - 1) % 8)::text ELSE '' END,
                   CASE WHEN $6 THEN -16 ELSE -10002 END, 0, 'jobs:default', 1, $5
            FROM gen AS g
            JOIN ins_intent AS ii ON ii.invocation_id = g.vid
            ORDER BY g.idx
            """;
        await using (var bulk = new NpgsqlCommand(sql, conn, tx))
        {
            bulk.Parameters.AddWithValue(count);
            bulk.Parameters.AddWithValue(BenchTenant);
            bulk.Parameters.AddWithValue(DrainGrantFingerprint);
            bulk.Parameters.AddWithValue(DrainGrantPayloadJson);
            bulk.Parameters.AddWithValue(deadline);
            bulk.Parameters.AddWithValue(keyed);
            await bulk.ExecuteNonQueryAsync();
        }

        await PostgresWakeNotifier.NotifyInTransactionAsync(tx, "default");
        await using (var analyze = new NpgsqlCommand(
            CommentPrefix + "ANALYZE bifrost_allocation.intent, bifrost_allocation.workflow_pending",
            conn,
            tx))
        {
            await analyze.ExecuteNonQueryAsync();
        }

        onCommit();
        await tx.CommitAsync();
    }

#if !HISTORICAL_SERVER
    private static Task ConfigureKeyedPoolAsync(IServiceCollection services, string connectionString)
    {
        _ = connectionString;
        var limits = new AllocationLimits
        {
            Pool = PoolWindow,
            PerTenant = PoolWindow,
            FairnessKey = new() { Pending = PendingCapacity, Concurrency = KeyConcurrency },
            RelaxedPriority = new(2, 16),
        };
        var original = services.Single(d => d.ServiceType == typeof(PostgresWorkDispatcher) && Equals(d.ServiceKey, "default"));
        services.Remove(original);
        services.AddKeyedSingleton("default", (provider, _) =>
        {
            ServerWorkflowRuntime? cachedRuntime = null;
            return new PostgresWorkDispatcher(
                provider.GetRequiredService<NpgsqlDataSource>(),
                "default",
                limits,
                (grant, cancellationToken) =>
                    (cachedRuntime ??= provider.GetRequiredService<ServerWorkflowRuntime>()).ExecuteDispatchedGrantAsync(grant, cancellationToken),
                new PostgresWorkDispatcherOptions
                {
                    WorkerCount = 64,
                    PrefetchPerWorker = 1,
                    MaxShardSessions = 2,
                    LeaseDuration = TimeSpan.FromSeconds(30),
                    RequireCommittedLease = true,
                    WakeNotifier = provider.GetRequiredService<IPoolWakeNotifier>(),
                });
        });
        return Task.CompletedTask;
    }
#endif

    private static async Task VerifyKeyedDrainAsync(string harnessConn, int jobs)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            CommentPrefix + """
            WITH measured AS MATERIALIZED (
                SELECT fairness_key, operation_key, admitted_at, o.recorded_at, o.outcome_kind
                FROM bifrost_allocation.intent i
                CROSS JOIN LATERAL bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) o
                WHERE pool = 'default' AND operation_key LIKE 'op-%'
            ), changes AS (
                SELECT fairness_key, admitted_at AS at, 1 AS delta FROM measured
                UNION ALL SELECT fairness_key, recorded_at, -1 FROM measured
            ), occupancy AS (
                SELECT sum(delta) OVER (PARTITION BY fairness_key ORDER BY at) AS per_key,
                       sum(delta) OVER (ORDER BY at) AS overall FROM changes
            )
            SELECT count(DISTINCT operation_key), count(DISTINCT fairness_key),
                   bool_and(outcome_kind IS NOT DISTINCT FROM 1 AND admitted_at IS NOT NULL AND recorded_at IS NOT NULL AND recorded_at >= admitted_at
                        AND fairness_key IS NOT DISTINCT FROM 'k' || ((substring(operation_key from 4)::int - 1) % 8)::text),
                   (SELECT max(per_key) FROM occupancy), (SELECT max(overall) FROM occupancy)
            FROM measured
            """, conn);
        await using var reader = await cmd.ExecuteReaderAsync();
        await reader.ReadAsync();
        if (reader.GetInt64(0) != jobs || reader.GetInt64(1) != Math.Min(jobs, KeyCount) ||
            !reader.GetBoolean(2) || reader.GetInt64(3) > KeyConcurrency || reader.GetInt64(4) > PoolWindow)
        {
            throw new InvalidOperationException("Keyed drain failed the terminal, distribution or concurrency check.");
        }

        await Console.Error.WriteLineAsync($"Verified {jobs} successes. Peak per key {reader.GetInt64(3)}, pool {reader.GetInt64(4)}.");
    }

    private static Task WaitDispatcherCompletedAsync(PostgresWorkDispatcher dispatcher, long target, CancellationToken cancellationToken) =>
        dispatcher.WaitForCompletedCountAsync(target, cancellationToken);

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "CommentPrefix is a compile-time constant.")]
    private static async Task<long> WaitWorkflowsSucceededAsync(string harnessConn, int expectedRuns, CancellationToken cancellationToken)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync(cancellationToken);
        while (true)
        {
            await using var cmd = new NpgsqlCommand(
                CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE status = 'Succeeded'",
                conn);
            long done = (long)(await cmd.ExecuteScalarAsync(cancellationToken))!;
            if (done > expectedRuns)
            {
                throw new InvalidOperationException($"Expected {expectedRuns} successful workflows, saw {done}.");
            }

            if (done == expectedRuns)
            {
                return done;
            }

            await Task.Delay(5, cancellationToken);
        }
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "CommentPrefix is a compile-time constant.")]
    private static async Task<double> ReadOutcomeSpanAsync(string harnessConn, string pool, string opPattern, int expected)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        string sql = CommentPrefix + """
            SELECT count(*), coalesce(extract(epoch FROM max(o.recorded_at) - min(o.recorded_at))::float8, 0)
            FROM bifrost_allocation.intent AS i
            CROSS JOIN LATERAL bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) AS o
            WHERE i.pool = $1 AND i.operation_key LIKE $2 AND i.work_id IS NOT NULL
            """;
        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue(pool);
        cmd.Parameters.AddWithValue(opPattern);
        await using var r = await cmd.ExecuteReaderAsync();
        await r.ReadAsync();
        long actual = r.GetInt64(0);
        if (actual != expected)
        {
            throw new InvalidOperationException(
                string.Create(CultureInfo.InvariantCulture, $"Outcome census mismatch: expected {expected}, got {actual}."));
        }

        return r.GetDouble(1);
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "CommentPrefix is a compile-time constant.")]
    private static async Task<long[]> ReadCompletionTimesAsync(string harnessConn, Dictionary<Guid, int> index, int total)
    {
        long[] completeNs = new long[total];
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            CommentPrefix + """
            SELECT i.invocation_id, (extract(epoch FROM o.recorded_at) * 1000000)::bigint
            FROM bifrost_allocation.intent AS i
            CROSS JOIN LATERAL bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) AS o
            WHERE i.pool = 'default' AND i.operation_key LIKE 'lat-%' AND i.work_id IS NOT NULL
            """,
            conn);
        await using var r = await cmd.ExecuteReaderAsync();
        while (await r.ReadAsync())
        {
            if (index.TryGetValue(r.GetGuid(0), out int i))
            {
                completeNs[i] = r.GetInt64(1) * 1000;
            }
        }

        return completeNs;
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "dbName is generated internally.")]
    internal static async Task RecreateDatabaseAsync(string monitorConn, string dbName)
    {
        await DropDatabaseAsync(monitorConn, dbName);
        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand($"CREATE DATABASE \"{dbName}\"", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    // Opt-in: keep a finished cell's database so its per-table statistics and WAL can be inspected afterwards.
    private static async Task DropCellDatabaseAsync(string monitorConn, string dbName)
    {
        if (Environment.GetEnvironmentVariable("BIFROST_BENCH_KEEP_DB") == "1")
        {
            await Console.Error.WriteLineAsync($"kept database {dbName}");
            return;
        }

        await DropDatabaseAsync(monitorConn, dbName);
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "dbName is generated internally.")]
    internal static async Task DropDatabaseAsync(string monitorConn, string dbName)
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

    /// <summary>
    /// Applies a named what-if change to the cell's database (<c>BIFROST_BENCH_WHATIF</c>). A what-if measures the most
    /// that a redesign could save; it is not a valid configuration, and its rows never count as results.
    /// </summary>
    /// <remarks>
    /// <c>nocounters</c> removes the statement triggers on <c>intent</c>, so no pool counter is kept: the upper bound for
    /// cheaper counters. <c>nocounters-nofk</c> also removes the foreign key from <c>intent</c> to <c>generation</c>.
    /// <c>fastexit</c> keeps the triggers and their transition rows but makes the functions do nothing: the upper bound
    /// for a trigger that leaves at once for kernel statements. <c>bare-carrier</c> removes the CHECK constraints, the
    /// foreign key and every trigger from <c>intent</c> and keeps its indexes: the least that a kernel-owned lease would
    /// save. <c>no-checkpoints</c> skips every insert into <c>workflow_checkpoint</c>.
    /// <c>bare-carrier-no-checkpoints</c> does both. Since the kernel-owned lease (#533 DR-10) a fused run writes no
    /// <c>intent</c> row, so the presets that change <c>intent</c> now bear only on work that enters through the
    /// allocator.
    /// </remarks>
    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "The statements are compile-time constants.")]
    private static async Task ApplyWhatIfAsync(string harnessConn)
    {
        string? sql = Environment.GetEnvironmentVariable("BIFROST_BENCH_WHATIF") switch
        {
            "nocounters" => """
                ALTER TABLE bifrost_allocation.intent DISABLE TRIGGER log_inserted_work;
                ALTER TABLE bifrost_allocation.intent DISABLE TRIGGER log_admitted_work;
                """,
            "nocounters-nofk" => """
                ALTER TABLE bifrost_allocation.intent DISABLE TRIGGER log_inserted_work;
                ALTER TABLE bifrost_allocation.intent DISABLE TRIGGER log_admitted_work;
                ALTER TABLE bifrost_allocation.intent DROP CONSTRAINT intent_tenant_scope_fkey;
                """,
            "fastexit" => """
                CREATE OR REPLACE FUNCTION bifrost_allocation.log_inserted_work() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN RETURN NULL; END $f$;
                CREATE OR REPLACE FUNCTION bifrost_allocation.log_admitted_work() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN RETURN NULL; END $f$;
                """,
            "bare-carrier" => """
                DO $w$
                DECLARE r record;
                BEGIN
                    FOR r IN SELECT conname FROM pg_constraint
                             WHERE conrelid = 'bifrost_allocation.intent'::regclass AND contype = 'c' LOOP
                        EXECUTE format('ALTER TABLE bifrost_allocation.intent DROP CONSTRAINT %I', r.conname);
                    END LOOP;
                    ALTER TABLE bifrost_allocation.intent DROP CONSTRAINT intent_tenant_scope_fkey;
                    FOR r IN SELECT tgname FROM pg_trigger
                             WHERE tgrelid = 'bifrost_allocation.intent'::regclass AND NOT tgisinternal LOOP
                        EXECUTE format('DROP TRIGGER %I ON bifrost_allocation.intent', r.tgname);
                    END LOOP;
                END
                $w$;
                """,
            "no-checkpoints" => """
                CREATE FUNCTION bifrost_server.whatif_skip_row() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN RETURN NULL; END $f$;
                CREATE TRIGGER whatif_skip BEFORE INSERT ON bifrost_server.workflow_checkpoint
                    FOR EACH ROW EXECUTE FUNCTION bifrost_server.whatif_skip_row();
                """,
            "bare-carrier-no-checkpoints" => """
                DO $w$
                DECLARE r record;
                BEGIN
                    FOR r IN SELECT conname FROM pg_constraint
                             WHERE conrelid = 'bifrost_allocation.intent'::regclass AND contype = 'c' LOOP
                        EXECUTE format('ALTER TABLE bifrost_allocation.intent DROP CONSTRAINT %I', r.conname);
                    END LOOP;
                    ALTER TABLE bifrost_allocation.intent DROP CONSTRAINT intent_tenant_scope_fkey;
                    FOR r IN SELECT tgname FROM pg_trigger
                             WHERE tgrelid = 'bifrost_allocation.intent'::regclass AND NOT tgisinternal LOOP
                        EXECUTE format('DROP TRIGGER %I ON bifrost_allocation.intent', r.tgname);
                    END LOOP;
                END
                $w$;

                CREATE FUNCTION bifrost_server.whatif_skip_row() RETURNS trigger LANGUAGE plpgsql AS $f$ BEGIN RETURN NULL; END $f$;
                CREATE TRIGGER whatif_skip BEFORE INSERT ON bifrost_server.workflow_checkpoint
                    FOR EACH ROW EXECUTE FUNCTION bifrost_server.whatif_skip_row();
                """,
            _ => null,
        };
        if (sql is null)
        {
            return;
        }

        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(CommentPrefix + sql, conn);
        await cmd.ExecuteNonQueryAsync();
        await Console.Error.WriteLineAsync("what-if applied: " + Environment.GetEnvironmentVariable("BIFROST_BENCH_WHATIF"));
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "CommentPrefix is a compile-time constant.")]
    internal static async Task VacuumAnalyzeAsync(string harnessConn)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(CommentPrefix + "VACUUM ANALYZE;", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    internal static async Task CheckpointAndResetCountersAsync(string monitorConn)
    {
        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync();
        await using (var checkpoint = new NpgsqlCommand("CHECKPOINT", conn))
        {
            await checkpoint.ExecuteNonQueryAsync();
        }

        await using var cmd = new NpgsqlCommand("SELECT pg_stat_statements_reset()", conn);
        await cmd.ExecuteNonQueryAsync();
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "HarnessTag is a compile-time constant.")]
    internal static async Task TraceStatementsAsync(string monitorConn, string dbName, string label)
    {
        if (Environment.GetEnvironmentVariable("BIFROST_BENCH_TRACE") != "1")
        {
            return;
        }

        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync();
        string sql = $"""
            SELECT s.calls, round(s.total_exec_time::numeric, 2), round(s.mean_exec_time::numeric, 3), s.wal_bytes, left(regexp_replace(s.query, '\s+', ' ', 'g'), 120)
            FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
            WHERE d.datname = @db AND s.query NOT LIKE '%{HarnessTag}%'
            ORDER BY s.total_exec_time DESC LIMIT 15
            """;
        await using var cmd = new NpgsqlCommand(sql, conn);
        cmd.Parameters.AddWithValue("db", dbName);
        await using var r = await cmd.ExecuteReaderAsync();
        await Console.Error.WriteLineAsync(string.Create(CultureInfo.InvariantCulture, $"--- trace {label}"));
        while (await r.ReadAsync())
        {
            await Console.Error.WriteLineAsync(string.Create(
                CultureInfo.InvariantCulture,
                $"{r.GetInt64(0),6} calls {r.GetDecimal(1),9} exec-ms {r.GetDecimal(2),8} mean-ms {r.GetDecimal(3),10} walB  {r.GetString(4)}"));
        }
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "HarnessTag is a compile-time constant.")]
    internal static async Task<Counters> ReadCountersAsync(string monitorConn, string dbName)
    {
        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync();
        await using (var flush = new NpgsqlCommand("SELECT pg_stat_force_next_flush()", conn))
        {
            await flush.ExecuteNonQueryAsync();
        }

        string walSyncExpr = conn.PostgreSqlVersion.Major >= 18
            ? "(SELECT coalesce(sum(fsyncs), 0)::bigint FROM pg_stat_io WHERE object = 'wal')"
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
        cmd.Parameters.AddWithValue("db", dbName);
        await using var r = await cmd.ExecuteReaderAsync();
        await r.ReadAsync();
        return new Counters(r.GetInt64(0), r.GetInt64(1), r.GetDouble(2), r.GetInt64(3), r.GetInt64(4));
    }

    internal readonly record struct Counters(long Statements, long WalBytes, double DbMs, long Commits, long WalSyncs);

    private sealed record BenchJobInput(int Index);

    private sealed record BenchJobOutput(int Value);

    private sealed record BenchFlowState(int RunIndex, int CompletedSteps);

    private sealed record BenchStepRequest(int StepOrdinal);

    private sealed record BenchStepOutput(int StepOrdinal);

    internal sealed record RunningApp(WebApplication App, Uri BaseUri) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await this.App.StopAsync();
            await this.App.DisposeAsync();
        }
    }
}
