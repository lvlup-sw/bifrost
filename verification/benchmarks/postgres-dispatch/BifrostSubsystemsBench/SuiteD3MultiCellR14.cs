// =============================================================================
// <copyright file="SuiteD3MultiCellR14.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Server;
using Bifrost.Server.Sdk;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Logging;
using Npgsql;
using PostgresDispatchBench;

namespace BifrostSubsystemsBench;

internal sealed record D3CellState(int RunIndex, string Scope, string OriginCell, int DelayMs = 0, int Value = 0, int ReplyValue = 0);

internal sealed record D3StepInput(int RunIndex, string Scope, string OriginCell, int DelayMs, int Value);

internal sealed record D3StepOutput(int Value);

internal static class SuiteD3MultiCellR14
{
    private const string BenchTenant = "bench-tenant";
    private const string DeploymentId = "d3-cell-v1";
    private static readonly JsonSerializerOptions WireOptions = new(ContractsJson.Options) { WriteIndented = false };

    // The probe repeats the same reply to check for duplicate wakeups, saturates cell A to exercise
    // peer borrowing and verifies that a stale writer cannot commit after cutover.
    internal static async Task<bool> RunBarrierProbeAsync(
        string host,
        string monitorConn,
        Dictionary<string, object> arms)
    {
        bool allOk = true;
        {
            int finalizeCalls = 0;
            long cellACompleted = 0;
            long cellBCompleted = 0;
            long cellAOrphanSignals = -1;
            await WithTwoCellsAsync(
                host,
                monitorConn,
                "bench_d3_probe_fwd",
                cellAPool: 64,
                cellBPool: 64,
                onFinalize: () => Interlocked.Increment(ref finalizeCalls),
                async (cellA, cellB) =>
                {
                    string scope = "d3-probe-fwd-0";
                    await StartWorkflowAsync(cellA.Http, "d3-parent", scope, new D3CellState(0, scope, "cell-a", Value: 7));
                    await WaitSucceededAsync(cellA.HarnessConn, "d3-parent", 1, TimeSpan.FromSeconds(30));
                    await WaitSucceededAsync(cellB.HarnessConn, "d3-child", 1, TimeSpan.FromSeconds(30));

                    await SendSignalAsync(cellA.Http, "d3-parent", scope, "cell-b.reply", $"reply:{scope}", 71);
                    await Task.Delay(50);

                    cellACompleted = await Program.ScalarLongAsync(cellA.HarnessConn, Program.CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = 'd3-parent' AND status = 'Succeeded'");
                    cellBCompleted = await Program.ScalarLongAsync(cellB.HarnessConn, Program.CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = 'd3-child' AND status = 'Succeeded'");
                    cellAOrphanSignals = await Program.ScalarLongAsync(cellA.HarnessConn, Program.CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_signal WHERE NOT consumed");
                });

            bool ok = cellACompleted == 1 && cellBCompleted == 1 && Volatile.Read(ref finalizeCalls) == 1 && cellAOrphanSignals == 0;
            allOk &= ok;
            arms["bifrost-multicell-forward-reply-multicell-r14"] = new
            {
                step_barrier_verified = ok,
                detail = $"cell_a_succeeded={cellACompleted}, cell_b_succeeded={cellBCompleted}, finalize_calls={Volatile.Read(ref finalizeCalls)}, orphan_signals={cellAOrphanSignals}",
            };
        }

        {
            long localCompleted = 0;
            long borrowedCompleted = 0;
            await WithTwoCellsAsync(
                host,
                monitorConn,
                "bench_d3_probe_escrow",
                cellAPool: 4,
                cellBPool: 16,
                onFinalize: null,
                async (cellA, cellB) =>
                {
                    var (_, localCount, borrowedCount) = await ExecuteEscrowBatchAsync(cellA, cellB, count: 16, localCap: 4, delayMs: 25);
                    localCompleted = localCount;
                    borrowedCompleted = borrowedCount;
                });

            bool ok = localCompleted > 0 && borrowedCompleted > 0 && (localCompleted + borrowedCompleted) == 16;
            allOk &= ok;
            arms["bifrost-multicell-escrow-borrow-multicell-r14"] = new
            {
                step_barrier_verified = ok,
                detail = $"local_cell_a={localCompleted}, borrowed_cell_b={borrowedCompleted}, total={localCompleted + borrowedCompleted}",
            };
        }

        {
            bool staleRejected = false;
            long preCutover = 0;
            long postCutover = 0;
            double cutoverMs = -1;
            await WithTwoCellsAsync(
                host,
                monitorConn,
                "bench_d3_probe_cutover",
                cellAPool: 64,
                cellBPool: 64,
                onFinalize: null,
                async (cellA, cellB) =>
                {
                    var res = await ExecuteBucketCutoverAsync(cellA, cellB, totalRuns: 8);
                    staleRejected = res.StaleWriteRejected;
                    preCutover = res.PreCutoverCompleted;
                    postCutover = res.PostCutoverCompleted;
                    cutoverMs = res.CutoverPauseMs;
                });

            bool ok = staleRejected && preCutover == 4 && postCutover == 4 && cutoverMs >= 0;
            allOk &= ok;
            arms["bifrost-multicell-bucket-cutover-multicell-r14"] = new
            {
                step_barrier_verified = ok,
                detail = $"pre_cutover_cell_a={preCutover}, post_cutover_cell_b={postCutover}, stale_write_fenced={staleRejected}, cutover_ms={cutoverMs:F2}",
            };
        }

        return allOk;
    }

    internal static async Task<IReadOnlyList<string>> RunRowsAsync(string host, string monitorConn, int depth)
    {
        var rows = new List<string>
        {
            await RunForwardReplyAsync(host, monitorConn, depth),
            await RunEscrowBorrowAsync(host, monitorConn, Math.Max(32, depth)),
            await RunBucketCutoverAsync(host, monitorConn, Math.Max(16, depth)),
        };
        return rows;
    }

    private static async Task<string> RunForwardReplyAsync(string host, string monitorConn, int runs)
    {
        string resultRow = string.Empty;
        await WithTwoCellsAsync(
            host,
            monitorConn,
            "bench_d3_fwd",
            cellAPool: 128,
            cellBPool: 128,
            onFinalize: null,
            async (cellA, cellB) =>
            {
                for (int w = 0; w < 8; w++)
                {
                    string sc = $"d3-warm-{w}";
                    await StartWorkflowAsync(cellA.Http, "d3-parent", sc, new D3CellState(w, sc, "cell-a", Value: w));
                }

                await WaitSucceededAsync(cellA.HarnessConn, "d3-parent", 8, TimeSpan.FromSeconds(30));
                await WaitSucceededAsync(cellB.HarnessConn, "d3-child", 8, TimeSpan.FromSeconds(30));

                await Program.ResetPgStatStatementsAsync(monitorConn);
                PgCounters pgBefore = await Program.SnapshotPgAsync(monitorConn, cellA.Database, cellB.Database);
                CpuSnapshot cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);

                var latencies = new double[runs];
                long startTs = Stopwatch.GetTimestamp();

                await Parallel.ForEachAsync(
                    Enumerable.Range(0, runs),
                    new ParallelOptions { MaxDegreeOfParallelism = 16 },
                    async (idx, ct) =>
                    {
                        string sc = $"d3-run-{idx:D5}";
                        long runTs = Stopwatch.GetTimestamp();
                        await StartWorkflowAsync(cellA.Http, "d3-parent", sc, new D3CellState(idx, sc, "cell-a", Value: idx), ct);
                        await WaitSingleSucceededAsync(cellA.HarnessConn, "d3-parent", sc, TimeSpan.FromSeconds(30), ct);
                        latencies[idx] = Stopwatch.GetElapsedTime(runTs).TotalMilliseconds;
                    });

                await WaitSucceededAsync(cellB.HarnessConn, "d3-child", 8 + runs, TimeSpan.FromSeconds(30));
                double elapsedS = Stopwatch.GetElapsedTime(startTs).TotalSeconds;
                PgCounters pgAfter = await Program.SnapshotPgAsync(monitorConn, cellA.Database, cellB.Database);
                CpuSnapshot cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);

                long orphanSignals = await Program.ScalarLongAsync(cellA.HarnessConn, Program.CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_signal WHERE NOT consumed");
                if (orphanSignals != 0)
                {
                    throw new InvalidOperationException($"D3a forward-reply left {orphanSignals} unconsumed reply signals.");
                }

                var (p50, p95, p99) = Program.Percentiles(latencies);
                resultRow = Program.FormatRow(
                    mode: "bifrost-multicell-forward-reply-multicell-r14",
                    engine: "Bifrost-multicell-r14",
                    units: runs,
                    elapsedS: elapsedS,
                    beforePg: pgBefore,
                    afterPg: pgAfter,
                    beforeCpu: cpuBefore,
                    afterCpu: cpuAfter,
                    payloadBytes: 64,
                    handlerDelayMs: 0,
                    p50Ms: p50,
                    p95Ms: p95,
                    p99Ms: p99);
            });
        return resultRow;
    }

    private static async Task<string> RunEscrowBorrowAsync(string host, string monitorConn, int runs)
    {
        string resultRow = string.Empty;
        const int localCap = 8;
        const int delayMs = 20;
        await WithTwoCellsAsync(
            host,
            monitorConn,
            "bench_d3_escrow",
            cellAPool: localCap,
            cellBPool: 64,
            onFinalize: null,
            async (cellA, cellB) =>
            {
                await ExecuteEscrowBatchAsync(cellA, cellB, count: 8, localCap: 4, delayMs: 5, prefix: "warm");

                await Program.ResetPgStatStatementsAsync(monitorConn);
                PgCounters pgBefore = await Program.SnapshotPgAsync(monitorConn, cellA.Database, cellB.Database);
                CpuSnapshot cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);

                long startTs = Stopwatch.GetTimestamp();
                var (latencies, localCount, borrowedCount) = await ExecuteEscrowBatchAsync(cellA, cellB, count: runs, localCap: localCap, delayMs: delayMs, prefix: "escrow");
                double elapsedS = Stopwatch.GetElapsedTime(startTs).TotalSeconds;
                PgCounters pgAfter = await Program.SnapshotPgAsync(monitorConn, cellA.Database, cellB.Database);
                CpuSnapshot cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);

                if (localCount + borrowedCount != runs || borrowedCount == 0)
                {
                    throw new InvalidOperationException($"D3b escrow census failed: local={localCount}, borrowed={borrowedCount}, expected={runs}.");
                }

                var (p50, p95, p99) = Program.Percentiles(latencies);
                await Console.Error.WriteLineAsync(string.Create(
                    CultureInfo.InvariantCulture,
                    $"[suite-d3] escrow-borrow runs={runs} local_cell_a={localCount} borrowed_cell_b={borrowedCount} p99_ms={p99:F3}"));

                resultRow = Program.FormatRow(
                    mode: "bifrost-multicell-escrow-borrow-multicell-r14",
                    engine: "Bifrost-multicell-r14",
                    units: runs,
                    elapsedS: elapsedS,
                    beforePg: pgBefore,
                    afterPg: pgAfter,
                    beforeCpu: cpuBefore,
                    afterCpu: cpuAfter,
                    payloadBytes: 64,
                    handlerDelayMs: delayMs,
                    p50Ms: p50,
                    p95Ms: p95,
                    p99Ms: p99);
            });
        return resultRow;
    }

    private static async Task<string> RunBucketCutoverAsync(string host, string monitorConn, int runs)
    {
        string resultRow = string.Empty;
        await WithTwoCellsAsync(
            host,
            monitorConn,
            "bench_d3_cutover",
            cellAPool: 128,
            cellBPool: 128,
            onFinalize: null,
            async (cellA, cellB) =>
            {
                await Program.ResetPgStatStatementsAsync(monitorConn);
                PgCounters pgBefore = await Program.SnapshotPgAsync(monitorConn, cellA.Database, cellB.Database);
                CpuSnapshot cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);

                long startTs = Stopwatch.GetTimestamp();
                var res = await ExecuteBucketCutoverAsync(cellA, cellB, totalRuns: runs);
                double elapsedS = Stopwatch.GetElapsedTime(startTs).TotalSeconds;
                PgCounters pgAfter = await Program.SnapshotPgAsync(monitorConn, cellA.Database, cellB.Database);
                CpuSnapshot cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);

                if (!res.StaleWriteRejected || (res.PreCutoverCompleted + res.PostCutoverCompleted) != runs)
                {
                    throw new InvalidOperationException(
                        $"D3c bucket-cutover invariant failed: stale_rejected={res.StaleWriteRejected}, pre={res.PreCutoverCompleted}, post={res.PostCutoverCompleted}, expected={runs}.");
                }

                var (p50, p95, p99) = Program.Percentiles(res.LatenciesMs);
                await Console.Error.WriteLineAsync(string.Create(
                    CultureInfo.InvariantCulture,
                    $"[suite-d3] bucket-cutover runs={runs} pre={res.PreCutoverCompleted} post={res.PostCutoverCompleted} stale_fenced={res.StaleWriteRejected} cutover_pause_ms={res.CutoverPauseMs:F3}"));

                resultRow = Program.FormatRow(
                    mode: "bifrost-multicell-bucket-cutover-multicell-r14",
                    engine: "Bifrost-multicell-r14",
                    units: runs,
                    elapsedS: elapsedS,
                    beforePg: pgBefore,
                    afterPg: pgAfter,
                    beforeCpu: cpuBefore,
                    afterCpu: cpuAfter,
                    payloadBytes: 64,
                    handlerDelayMs: 0,
                    p50Ms: p50,
                    p95Ms: p95,
                    p99Ms: p99,
                    recoveryTakeoverMs: res.CutoverPauseMs);
            });
        return resultRow;
    }

    private static async Task<(double[] Latencies, long LocalCompleted, long BorrowedCompleted)> ExecuteEscrowBatchAsync(
        CellHandle cellA,
        CellHandle cellB,
        int count,
        int localCap,
        int delayMs,
        string prefix = "probe")
    {
        var latencies = new double[count];
        int localActive = 0;
        long localUsed = 0;
        long borrowedUsed = 0;
        using var escrowGate = new SemaphoreSlim(32, 32);

        await Parallel.ForEachAsync(
            Enumerable.Range(0, count),
            new ParallelOptions { MaxDegreeOfParallelism = 32 },
            async (idx, ct) =>
            {
                long itemTs = Stopwatch.GetTimestamp();
                string scope = $"d3-{prefix}-{idx:D5}";
                int slot = Interlocked.Increment(ref localActive);
                if (slot <= localCap)
                {
                    try
                    {
                        await StartWorkflowAsync(cellA.Http, "d3-unit", scope, new D3CellState(idx, scope, "cell-a", DelayMs: delayMs, Value: idx), ct);
                        await WaitSingleSucceededAsync(cellA.HarnessConn, "d3-unit", scope, TimeSpan.FromSeconds(30), ct);
                        Interlocked.Increment(ref localUsed);
                    }
                    finally
                    {
                        Interlocked.Decrement(ref localActive);
                    }
                }
                else
                {
                    Interlocked.Decrement(ref localActive);
                    await escrowGate.WaitAsync(ct);
                    try
                    {
                        await StartWorkflowAsync(cellB.Http, "d3-unit", scope, new D3CellState(idx, scope, "cell-b-escrow", DelayMs: delayMs, Value: idx), ct);
                        await WaitSingleSucceededAsync(cellB.HarnessConn, "d3-unit", scope, TimeSpan.FromSeconds(30), ct);
                        Interlocked.Increment(ref borrowedUsed);
                    }
                    finally
                    {
                        escrowGate.Release();
                    }
                }

                latencies[idx] = Stopwatch.GetElapsedTime(itemTs).TotalMilliseconds;
            });

        return (latencies, Volatile.Read(ref localUsed), Volatile.Read(ref borrowedUsed));
    }

    private sealed record CutoverOutcome(
        long PreCutoverCompleted,
        long PostCutoverCompleted,
        bool StaleWriteRejected,
        double CutoverPauseMs,
        double[] LatenciesMs);

    // The pause starts when generation 2 fences cell A and ends at the first commit on cell B.
    // A replay on cell A with generation 1 must fail as superseded.
    private static async Task<CutoverOutcome> ExecuteBucketCutoverAsync(
        CellHandle cellA,
        CellHandle cellB,
        int totalRuns)
    {
        int preCount = totalRuns / 2;
        int postCount = totalRuns - preCount;
        var latencies = new double[totalRuns];
        const string bucketScope = "bucket:tenant-alpha:00";
        var allocator = new PostgresAllocator();

        await using (var conn = new NpgsqlConnection(cellA.WorkloadConn))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await allocator.SetGenerationAsync(tx, BenchTenant, bucketScope, 1);
            await tx.CommitAsync();
        }

        await Parallel.ForEachAsync(
            Enumerable.Range(0, preCount),
            new ParallelOptions { MaxDegreeOfParallelism = 16 },
            async (idx, ct) =>
            {
                long t = Stopwatch.GetTimestamp();
                string sc = $"d3-cut-pre-{idx:D4}";
                await StartWorkflowAsync(cellA.Http, "d3-unit", sc, new D3CellState(idx, sc, "cell-a", Value: idx), ct);
                await WaitSingleSucceededAsync(cellA.HarnessConn, "d3-unit", sc, TimeSpan.FromSeconds(30), ct);
                latencies[idx] = Stopwatch.GetElapsedTime(t).TotalMilliseconds;
            });

        long cutoverStart = Stopwatch.GetTimestamp();
        await using (var connA = new NpgsqlConnection(cellA.WorkloadConn))
        {
            await connA.OpenAsync();
            await using var txA = await connA.BeginTransactionAsync();
            await allocator.SetGenerationAsync(txA, BenchTenant, bucketScope, 2);
            await txA.CommitAsync();
        }

        await using (var connB = new NpgsqlConnection(cellB.WorkloadConn))
        {
            await connB.OpenAsync();
            await using var txB = await connB.BeginTransactionAsync();
            await allocator.SetGenerationAsync(txB, BenchTenant, bucketScope, 2);
            await txB.CommitAsync();
        }

        string firstPostScope = $"d3-cut-post-{0:D4}";
        long firstPostTs = Stopwatch.GetTimestamp();
        await StartWorkflowAsync(cellB.Http, "d3-unit", firstPostScope, new D3CellState(preCount, firstPostScope, "cell-b", Value: preCount));
        await WaitSingleSucceededAsync(cellB.HarnessConn, "d3-unit", firstPostScope, TimeSpan.FromSeconds(30));
        double cutoverPauseMs = Stopwatch.GetElapsedTime(cutoverStart).TotalMilliseconds;
        latencies[preCount] = Stopwatch.GetElapsedTime(firstPostTs).TotalMilliseconds;

        bool staleRejected;
        await using (var connStale = new NpgsqlConnection(cellA.WorkloadConn))
        {
            await connStale.OpenAsync();
            await using var txStale = await connStale.BeginTransactionAsync();
            var staleReq = new AllocationRequest(
                Tenant: BenchTenant,
                Scope: bucketScope,
                Generation: 1,
                InvocationId: Guid.NewGuid(),
                Pool: "default",
                OperationKey: "stale-write-probe",
                Payload: """{"stale":true}""",
                Deadline: DateTimeOffset.UtcNow.AddMinutes(5));
            var limits = new AllocationLimits { Pool = 128, PerTenant = 128, FirstInFirstOut = true };
            var pending = new WorkflowPendingLimits { Pool = 65536, PerTenant = 65536 };
            IntentStatus status = await allocator.RecordWorkflowIntentAsync(txStale, staleReq, pending, priority: 0, limits);
            staleRejected = status == IntentStatus.Superseded;
            await txStale.CommitAsync();
        }

        if (postCount > 1)
        {
            await Parallel.ForEachAsync(
                Enumerable.Range(1, postCount - 1),
                new ParallelOptions { MaxDegreeOfParallelism = 16 },
                async (offset, ct) =>
                {
                    int idx = preCount + offset;
                    long t = Stopwatch.GetTimestamp();
                    string sc = $"d3-cut-post-{offset:D4}";
                    await StartWorkflowAsync(cellB.Http, "d3-unit", sc, new D3CellState(idx, sc, "cell-b", Value: idx), ct);
                    await WaitSingleSucceededAsync(cellB.HarnessConn, "d3-unit", sc, TimeSpan.FromSeconds(30), ct);
                    latencies[idx] = Stopwatch.GetElapsedTime(t).TotalMilliseconds;
                });
        }

        long preCompleted = await Program.ScalarLongAsync(cellA.HarnessConn, Program.CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = 'd3-unit' AND status = 'Succeeded'");
        long postCompleted = await Program.ScalarLongAsync(cellB.HarnessConn, Program.CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = 'd3-unit' AND status = 'Succeeded'");

        return new CutoverOutcome(preCompleted, postCompleted, staleRejected, cutoverPauseMs, latencies);
    }

    private sealed record CellHandle(
        string Name,
        string Database,
        string WorkloadConn,
        string HarnessConn,
        RunningApp Server,
        RunningApp Worker,
        HttpClient Http);

    private sealed class RunningApp(WebApplication app, Uri address) : IAsyncDisposable
    {
        public Uri Address { get; } = address;

        // A slow graceful stop after measurement must not prevent disposal.
        public async ValueTask DisposeAsync()
        {
            using var stopCts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            try
            {
                await app.StopAsync(stopCts.Token);
            }
            catch (OperationCanceledException)
            {
            }

            await app.DisposeAsync();
        }
    }

    private static async Task WithTwoCellsAsync(
        string host,
        string monitorConn,
        string dbPrefix,
        int cellAPool,
        int cellBPool,
        Action? onFinalize,
        Func<CellHandle, CellHandle, Task> body)
    {
        string dbA = Program.NextDatabaseName($"{dbPrefix}_a");
        string dbB = Program.NextDatabaseName($"{dbPrefix}_b");
        await Program.CreateDatabaseAsync(monitorConn, dbA);
        await Program.CreateDatabaseAsync(monitorConn, dbB);

        HttpClient? httpA = null;
        HttpClient? httpB = null;
        RunningApp? srvA = null;
        RunningApp? srvB = null;
        RunningApp? wrkA = null;
        RunningApp? wrkB = null;

        try
        {
            string connA = Program.BuildWorkloadConnection(host, dbA);
            string connB = Program.BuildWorkloadConnection(host, dbB);
            string harnessA = Program.BuildHarnessConnection(host, dbA);
            string harnessB = Program.BuildHarnessConnection(host, dbB);

            srvA = await StartCellServerAsync(connA, cellAPool);
            srvB = await StartCellServerAsync(connB, cellBPool);
            httpA = CreateHttp2Client(srvA.Address);
            httpB = CreateHttp2Client(srvB.Address);

            wrkA = await StartCellWorkerAsync("cell-a", cellAPool, peerHttp: httpB, onFinalize: onFinalize);
            wrkB = await StartCellWorkerAsync("cell-b", cellBPool, peerHttp: httpA, onFinalize: null);

            await RegisterDeploymentAsync(httpA, wrkA.Address);
            await RegisterDeploymentAsync(httpB, wrkB.Address);

            var handleA = new CellHandle("cell-a", dbA, connA, harnessA, srvA, wrkA, httpA);
            var handleB = new CellHandle("cell-b", dbB, connB, harnessB, srvB, wrkB, httpB);
            await body(handleA, handleB);
        }
        finally
        {
            httpA?.Dispose();
            httpB?.Dispose();
            if (wrkA is not null) await wrkA.DisposeAsync();
            if (wrkB is not null) await wrkB.DisposeAsync();
            if (srvA is not null) await srvA.DisposeAsync();
            if (srvB is not null) await srvB.DisposeAsync();
            await Program.DropDatabaseAsync(monitorConn, dbA);
            await Program.DropDatabaseAsync(monitorConn, dbB);
        }
    }

    private static int ResolveMaxHttp2Streams() =>
        int.TryParse(Environment.GetEnvironmentVariable("BENCH_HTTP2_MAX_STREAMS"), CultureInfo.InvariantCulture, out int v) && v > 0
            ? v
            : 1024;

    private static async Task<RunningApp> StartCellServerAsync(string connectionString, int poolCapacity)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        int maxStreams = ResolveMaxHttp2Streams();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Limits.Http2.MaxStreamsPerConnection = maxStreams;
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });
        builder.Services.AddBifrostServer(connectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.DefaultPoolCapacity = poolCapacity;
        });

        var app = builder.Build();
        app.MapBifrostServer();
        await app.StartAsync();
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    // Cell A forwards the child start over HTTP/2. Cell B sends a deduplicated reply to cell A.
    // Signal delivery can supply a raw payload or an envelope as its first argument.
    private static async Task<RunningApp> StartCellWorkerAsync(string cellName, int poolCapacity, HttpClient peerHttp, Action? onFinalize)
    {
        string portableJson = BuildD3PortableServiceJson(poolCapacity);
        string deadlineUtc = DateTimeOffset.UtcNow.AddHours(2).ToString("O", CultureInfo.InvariantCulture);

        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        int maxStreams = ResolveMaxHttp2Streams();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Limits.Http2.MaxStreamsPerConnection = maxStreams;
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });

        builder.Services.AddBifrostHandlerSdk(
            opts =>
            {
                opts.DeploymentName = $"d3-worker-{cellName}";
                opts.HeartbeatInterval = TimeSpan.FromSeconds(30);
            },
            registry =>
            {
                registry
                    .AddPortableServiceJson(portableJson)
                    .AddWorkflowEvaluator("d3-parent", 1, "bench.d3.state", 1, (item, _) =>
                    {
                        var st = ReadState(item.CurrentState!);
                        if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                        {
                            return ValueTask.FromResult(DispatchNext(item, st, expectedRev: item.ExpectedRunRevision ?? 0, node: "forward-to-cell-b", job: "d3-forward-job", opKey: "d3-fwd", deadlineUtc));
                        }

                        int replyVal = 1;
                        if (item.Arguments is { Count: > 0 } evalArgs && evalArgs[0] is JsonElement arg0)
                        {
                            if (arg0.ValueKind == JsonValueKind.Object && arg0.TryGetProperty("payload", out JsonElement payloadEl))
                            {
                                replyVal = payloadEl.ValueKind == JsonValueKind.Number
                                    ? payloadEl.GetInt32()
                                    : int.Parse(payloadEl.GetRawText(), CultureInfo.InvariantCulture);
                            }
                            else if (arg0.ValueKind == JsonValueKind.Number)
                            {
                                replyVal = arg0.GetInt32();
                            }
                        }

                        var next = st with { ReplyValue = replyVal };
                        return ValueTask.FromResult(DispatchNext(item, next, expectedRev: item.ExpectedRunRevision ?? 2, node: "finalize-reply", job: "d3-finalize-job", opKey: "d3-fin", deadlineUtc));
                    })
                    .AddWorkflowEvaluator("d3-child", 1, "bench.d3.state", 1, (item, _) =>
                    {
                        var st = ReadState(item.CurrentState!);
                        if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                        {
                            return ValueTask.FromResult(DispatchNext(item, st, expectedRev: item.ExpectedRunRevision ?? 0, node: "remote-work", job: "d3-remote-job", opKey: "d3-rem", deadlineUtc));
                        }

                        return ValueTask.FromResult(TerminalEval(item, st));
                    })
                    .AddWorkflowEvaluator("d3-unit", 1, "bench.d3.state", 1, (item, _) =>
                    {
                        var st = ReadState(item.CurrentState!);
                        if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                        {
                            return ValueTask.FromResult(DispatchNext(item, st, expectedRev: item.ExpectedRunRevision ?? 0, node: "unit-work", job: "d3-unit-job", opKey: "d3-unit", deadlineUtc));
                        }

                        return ValueTask.FromResult(TerminalEval(item, st));
                    })
                    .AddJobHandler<D3StepInput, D3StepOutput>("d3-forward-job", 1, async (ctx, input, ct) =>
                    {
                        await StartWorkflowAsync(peerHttp, "d3-child", input.Scope, new D3CellState(input.RunIndex, input.Scope, "cell-b", Value: input.Value), ct);
                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState(cont.CurrentState);
                            ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = cont.ExpectedRunRevision,
                                NextState = MakeStateEnvelope(st),
                                NextNode = "wait-reply",
                                LoopIterations = cont.LoopIterations,
                                NextDispatch = null,
                            });
                        }

                        return new D3StepOutput(input.Value);
                    })
                    .AddJobHandler<D3StepInput, D3StepOutput>("d3-remote-job", 1, async (ctx, input, ct) =>
                    {
                        int replyVal = (input.Value * 10) + 1;
                        await SendSignalAsync(peerHttp, "d3-parent", input.Scope, "cell-b.reply", $"reply:{input.Scope}", replyVal, ct);
                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState(cont.CurrentState) with { ReplyValue = replyVal };
                            ctx.SetSpeculativeContinuation(TerminalContinuation(cont, st));
                        }

                        return new D3StepOutput(replyVal);
                    })
                    .AddJobHandler<D3StepInput, D3StepOutput>("d3-finalize-job", 1, (ctx, input, _) =>
                    {
                        onFinalize?.Invoke();
                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState(cont.CurrentState) with { Value = input.Value + 1 };
                            ctx.SetSpeculativeContinuation(TerminalContinuation(cont, st));
                        }

                        return ValueTask.FromResult(new D3StepOutput(input.Value + 1));
                    })
                    .AddJobHandler<D3StepInput, D3StepOutput>("d3-unit-job", 1, async (ctx, input, ct) =>
                    {
                        if (input.DelayMs > 0)
                        {
                            await Task.Delay(input.DelayMs, ct);
                        }

                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState(cont.CurrentState) with { Value = input.Value + 1 };
                            ctx.SetSpeculativeContinuation(TerminalContinuation(cont, st));
                        }

                        return new D3StepOutput(input.Value + 1);
                    });
            });

        var app = builder.Build();
        app.MapBifrostHandlerSdk();
        await app.StartAsync();
        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    private static string BuildD3PortableServiceJson(int poolCapacity)
    {
        var compiled = ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "bench-d3-multicell",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, poolCapacity, poolCapacity, 1, poolCapacity)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("d3-parent", 1),
                    "bench.d3.state",
                    "forward-to-cell-b",
                    [
                        new NodeDefinition("forward-to-cell-b", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "wait-reply")], Function: new BindingReference("d3.forward", ["bench.d3.state"], "bench.d3.state")),
                        new NodeDefinition(
                            "wait-reply",
                            NodeKind.Signal,
                            [
                                new EdgeDefinition(EdgeKind.Signaled, "signaled", "finalize-reply", new BindingReference("d3.reply", ["bench.d3.state", "bench.d3.number.v1"], "bench.d3.state")),
                                new EdgeDefinition(EdgeKind.TimedOut, "timedout", "done"),
                            ])
                        {
                            Signal = new SignalDefinition("cell-b.reply", "bench.d3.number.v1"),
                        },
                        new NodeDefinition("finalize-reply", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "done")], Function: new BindingReference("d3.finalize", ["bench.d3.state"], "bench.d3.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
                new WorkflowDefinition(
                    new VersionedKey("d3-child", 1),
                    "bench.d3.state",
                    "remote-work",
                    [
                        new NodeDefinition("remote-work", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "done")], Function: new BindingReference("d3.remote", ["bench.d3.state"], "bench.d3.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
                new WorkflowDefinition(
                    new VersionedKey("d3-unit", 1),
                    "bench.d3.state",
                    "unit-work",
                    [
                        new NodeDefinition("unit-work", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "done")], Function: new BindingReference("d3.unit", ["bench.d3.state"], "bench.d3.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        });

        if (compiled.Service is null)
        {
            string diags = string.Join("; ", compiled.Diagnostics.Select(d => $"{d.Code} {d.Path}: {d.Message}"));
            throw new InvalidOperationException($"Suite D3 portable service compilation failed: {diags}");
        }

        return compiled.Service.PortableJson;
    }

    private static BindingEvaluateResultV1 DispatchNext(
        BindingEvaluateItemV1 item,
        D3CellState st,
        int expectedRev,
        string node,
        string job,
        string opKey,
        string deadlineUtc) =>
        new()
        {
            ItemId = item.ItemId,
            Succeeded = true,
            Continuation = new SpeculativeContinuationV1
            {
                ExpectedRunRevision = expectedRev,
                NextState = MakeStateEnvelope(st),
                NextNode = node,
                LoopIterations = item.LoopIterations ?? new Dictionary<string, int>(StringComparer.Ordinal),
                NextDispatch = new StagedDispatchIntentV1
                {
                    JobName = job,
                    JobVersion = 1,
                    OperationKey = opKey,
                    RequestSchemaId = "bench.d3.req",
                    Request = new D3StepInput(st.RunIndex, st.Scope, st.OriginCell, st.DelayMs, st.Value),
                    DeadlineUtc = deadlineUtc,
                },
            },
        };

    private static BindingEvaluateResultV1 TerminalEval(BindingEvaluateItemV1 item, D3CellState st) =>
        new()
        {
            ItemId = item.ItemId,
            Succeeded = true,
            Continuation = new SpeculativeContinuationV1
            {
                ExpectedRunRevision = item.ExpectedRunRevision ?? 0,
                NextState = MakeStateEnvelope(st),
                NextNode = null,
                LoopIterations = item.LoopIterations ?? new Dictionary<string, int>(StringComparer.Ordinal),
                NextDispatch = null,
            },
        };

    private static SpeculativeContinuationV1 TerminalContinuation(StepContinuationContextV1 cont, D3CellState st) =>
        new()
        {
            ExpectedRunRevision = cont.ExpectedRunRevision,
            NextState = MakeStateEnvelope(st),
            NextNode = null,
            LoopIterations = cont.LoopIterations,
            NextDispatch = null,
        };

    private static StateEnvelopeV1 MakeStateEnvelope(D3CellState st)
    {
        JsonElement payload = JsonSerializer.SerializeToElement(st, WireOptions);
        return new StateEnvelopeV1
        {
            SchemaId = "bench.d3.state",
            SchemaVersion = 1,
            Digest = ServerStepStore.ComputePrefixedSha256(payload),
            Encoding = "inline",
            MaxInlineBytes = 262_144,
            Payload = payload,
        };
    }

    private static D3CellState ReadState(StateEnvelopeV1 envelope)
    {
        if (envelope.Payload is JsonElement el)
        {
            return el.Deserialize<D3CellState>(WireOptions)!;
        }

        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(envelope.Payload, WireOptions);
        return JsonSerializer.Deserialize<D3CellState>(bytes, WireOptions)!;
    }

    private static HttpClient CreateHttp2Client(Uri baseAddress)
    {
        var handler = new SocketsHttpHandler
        {
            EnableMultipleHttp2Connections = true,
            PooledConnectionLifetime = TimeSpan.FromMinutes(10),
        };
        var client = new HttpClient(handler)
        {
            BaseAddress = baseAddress,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Timeout = TimeSpan.FromSeconds(60),
        };
        client.DefaultRequestHeaders.Add("X-Bifrost-Tenant", BenchTenant);
        return client;
    }

    private static ByteArrayContent JsonContent<T>(T payload)
    {
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(payload, WireOptions);
        var content = new ByteArrayContent(bytes);
        content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        return content;
    }

    private static async Task RegisterDeploymentAsync(HttpClient serverHttp, Uri workerAddress)
    {
        using var req = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/deployments")
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = JsonContent(new ServerRegisterDeploymentRequest
            {
                DeploymentId = DeploymentId,
                BaseUri = workerAddress,
            }),
        };
        using var resp = await serverHttp.SendAsync(req);
        if (!resp.IsSuccessStatusCode)
        {
            string body = await resp.Content.ReadAsStringAsync();
            throw new HttpRequestException($"Deployment register failed ({(int)resp.StatusCode}): {body}");
        }
    }

    private static async Task StartWorkflowAsync(
        HttpClient http,
        string workflowName,
        string scope,
        D3CellState state,
        CancellationToken ct = default)
    {
        var req = new ServerWorkflowStartRequest
        {
            WorkflowName = workflowName,
            WorkflowVersion = 1,
            Scope = scope,
            DeploymentId = DeploymentId,
            InitialState = MakeStateEnvelope(state with { Scope = scope }),
        };
        using var httpReq = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/workflows:start")
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = JsonContent(req),
        };
        using var resp = await http.SendAsync(httpReq, ct);
        if (!resp.IsSuccessStatusCode)
        {
            string body = await resp.Content.ReadAsStringAsync(ct);
            throw new HttpRequestException($"StartWorkflow '{workflowName}' failed ({(int)resp.StatusCode}): {body}");
        }
    }

    private static async Task SendSignalAsync(
        HttpClient http,
        string workflowName,
        string scope,
        string signalName,
        string dedupId,
        int payload,
        CancellationToken ct = default)
    {
        var req = new ServerWorkflowSignalRequest
        {
            WorkflowName = workflowName,
            WorkflowVersion = 1,
            Scope = scope,
            SignalName = signalName,
            DeduplicationId = dedupId,
            Payload = payload,
        };
        using var httpReq = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/workflows:signal")
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = JsonContent(req),
        };
        using var resp = await http.SendAsync(httpReq, ct);
        if (!resp.IsSuccessStatusCode)
        {
            string body = await resp.Content.ReadAsStringAsync(ct);
            throw new HttpRequestException($"SendSignal '{workflowName}/{signalName}' failed ({(int)resp.StatusCode}): {body}");
        }
    }

    private static async Task WaitSucceededAsync(string harnessConn, string workflowName, long expected, TimeSpan timeout)
    {
        long start = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(start) < timeout)
        {
            await using var conn = new NpgsqlConnection(harnessConn);
            await conn.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                Program.CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = @wf AND status = 'Succeeded'",
                conn);
            cmd.Parameters.AddWithValue("wf", workflowName);
            long done = Convert.ToInt64(await cmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
            if (done >= expected)
            {
                return;
            }

            await Task.Delay(5);
        }

        throw new TimeoutException($"Timed out waiting for {expected} '{workflowName}' runs to reach Succeeded.");
    }

    private static async Task WaitSingleSucceededAsync(
        string harnessConn,
        string workflowName,
        string scope,
        TimeSpan timeout,
        CancellationToken ct = default)
    {
        long start = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(start) < timeout)
        {
            await using var conn = new NpgsqlConnection(harnessConn);
            await conn.OpenAsync(ct);
            await using var cmd = new NpgsqlCommand(
                Program.CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = @wf AND scope = @sc AND status = 'Succeeded'",
                conn);
            cmd.Parameters.AddWithValue("wf", workflowName);
            cmd.Parameters.AddWithValue("sc", scope);
            if (Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) >= 1)
            {
                return;
            }

            await Task.Delay(5, ct);
        }

        throw new TimeoutException($"Timed out waiting for '{workflowName}' scope '{scope}' to reach Succeeded.");
    }
}
