using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Contracts.Generated;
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

internal static class SuiteCServer
{
    private const string HarnessTag = "comparison-harness";
    private const string CommentPrefix = "/* comparison-harness */ ";
    private const int QuietTenantCount = 10;
    private const int QuietRatePerTenant = 20;
    private const int DefaultC1Seconds = 6;

    internal static readonly string[] SuiteCModes =
    [
        "noisy-neighbor",
        "payload-io-matrix",
    ];

    internal static bool IsSuiteCMode(string mode) =>
        mode is "noisy-neighbor" or "payload-io-matrix" or "suite-c";

    internal static string[] ExpandModes(string mode) =>
        string.Equals(mode, "suite-c", StringComparison.OrdinalIgnoreCase)
            ? SuiteCModes
            : [mode];

    internal static string CsvHeader =>
        "mode,engine,jobs,drain_s,drain_per_s,handler_s,handler_per_s,event_s,event_per_s," +
        "commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,wal_syncs_per_job," +
        "store_cpu_ms_per_job,worker_cpu_ms_per_job,completed_workflows," +
        "payload_bytes,handler_delay_ms,p50_ms,p95_ms,p99_ms,quiet_tenant_p99_ms,recovery_takeover_ms,jain_fairness";

    private sealed record ServerC1State(int RunIndex, string Tenant, string Scope);

    private sealed record ServerC2State(int RunIndex, string Payload, int DelayMs, int StepCount, int Checksum, string Scope);

    private sealed record ServerC2Input(int RunIndex, string Payload, int DelayMs, int StepIndex, string Scope);

    private sealed record ServerC2Output(string Payload, int Checksum);

    // The probe checks tenant isolation in PostgreSQL and verifies the 32 KiB payload after three durable steps.
    internal static async Task RunBarrierProbeAsync(string host, string monitorConn)
    {
        var results = new Dictionary<string, object>(StringComparer.Ordinal);
        bool allPassed = true;
        {
            long distinctTenants = 0;
            await WithServerSuiteCAsync(
                host,
                monitorConn,
                "bsrv_probe_c1",
                pendingCapacity: 2048,
                keyed: true,
                onC1Completed: null,
                async (baseUri, harnessConn, _) =>
                {
                    using var noisyHttp = CreateTenantHttp2Client(baseUri, "noisy-0");
                    using var quietHttp = CreateTenantHttp2Client(baseUri, "quiet-0");
                    await StartWorkflowOverHttp2Async(noisyHttp, "server-c1-work", "probe-noisy-0", new ServerC1State(0, "noisy-0", "probe-noisy-0"));
                    await StartWorkflowOverHttp2Async(quietHttp, "server-c1-work", "probe-quiet-0", new ServerC1State(0, "quiet-0", "probe-quiet-0"));
                    await WaitWorkflowSucceededAsync(harnessConn, "server-c1-work", 2, TimeSpan.FromSeconds(30));
                    distinctTenants = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(DISTINCT tenant) FROM bifrost_server.workflow_run WHERE workflow_name = 'server-c1-work' AND status = 'Succeeded'");
                });

            bool ok = distinctTenants == 2;
            allPassed &= ok;
            results["bifrost-server-c1-keyed-noisy-neighbor"] = new
            {
                step_barrier_verified = ok,
                detail = $"distinct_succeeded_tenants={distinctTenants}",
            };
        }

        {
            long checkpoints = 0;
            int finalChecksum = 0;
            int expected = ComputeExpectedC2Checksum(0, 32768);
            await WithServerSuiteCAsync(
                host,
                monitorConn,
                "bsrv_probe_c2",
                pendingCapacity: 2048,
                keyed: false,
                onC1Completed: null,
                async (baseUri, harnessConn, _) =>
                {
                    using var http = CreateTenantHttp2Client(baseUri, Program.BenchTenant);
                    string payload = BuildPayload(0, 32768);
                    await StartWorkflowOverHttp2Async(http, "server-c2-payload", "probe-c2-0", new ServerC2State(0, payload, 10, 0, 0, "probe-c2-0"));
                    await WaitWorkflowSucceededAsync(harnessConn, "server-c2-payload", 1, TimeSpan.FromSeconds(30));
                    checkpoints = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_checkpoint");
                    finalChecksum = await ReadFinalC2ChecksumAsync(harnessConn, "probe-c2-0");
                });

            bool ok = checkpoints >= 3 && finalChecksum == expected;
            allPassed &= ok;
            results["bifrost-server-wf-payload-io-matrix"] = new
            {
                step_barrier_verified = ok,
                detail = $"checkpoints={checkpoints}>=3, checksum_match={finalChecksum == expected}",
            };
        }

        Console.WriteLine(JsonSerializer.Serialize(new
        {
            suite = "suite-c",
            passed = allPassed,
            arms = results,
        }));
        if (!allPassed)
        {
            throw new InvalidOperationException("One or more Bifrost.Server Suite C barrier probes failed.");
        }
    }

    internal static async Task<List<string>> RunModeRowsAsync(string host, string monitorConn, string mode, int depth) =>
        mode switch
        {
            "noisy-neighbor" => [await RunC1KeyedNoisyNeighborAsync(host, monitorConn, depth)],
            "payload-io-matrix" => await RunC2PayloadIoMatrixAsync(host, monitorConn, depth),
            _ => throw new ArgumentException($"Unsupported server Suite C mode '{mode}'."),
        };

    // Each quiet tenant offers half the embedded rate over HTTP/2, for 100 requests per second in total.
    private static async Task<string> RunC1KeyedNoisyNeighborAsync(string host, string monitorConn, int depth)
    {
        int windowSeconds = int.TryParse(Environment.GetEnvironmentVariable("BENCH_C1_SECONDS"), NumberStyles.Integer, CultureInfo.InvariantCulture, out int s) && s > 0
            ? s
            : DefaultC1Seconds;
        int quietPerTenant = Math.Max(8, (QuietRatePerTenant / 2) * windowSeconds);
        int totalQuiet = QuietTenantCount * quietPerTenant;
        int noisyInitial = Math.Max(depth * 4, 256);

        var quietSentStamps = new ConcurrentDictionary<string, long>(StringComparer.Ordinal);
        var quietLatenciesMs = new ConcurrentBag<double>();
        var completedByTenant = new ConcurrentDictionary<string, long>(StringComparer.Ordinal);
        long totalCompleted = 0;
        bool measuring = false;
        string resultRow = string.Empty;

        await WithServerSuiteCAsync(
            host,
            monitorConn,
            "bsrv_c1_keyed",
            pendingCapacity: (noisyInitial * 2) + totalQuiet + 2048,
            keyed: true,
            onC1Completed: (tenant, scope) =>
            {
                if (!Volatile.Read(ref measuring))
                {
                    return;
                }

                completedByTenant.AddOrUpdate(tenant, 1, static (_, c) => c + 1);
                Interlocked.Increment(ref totalCompleted);
                if (tenant.StartsWith("quiet-", StringComparison.Ordinal) &&
                    quietSentStamps.TryRemove(scope, out long sent))
                {
                    quietLatenciesMs.Add(Stopwatch.GetElapsedTime(sent).TotalMilliseconds);
                }
            },
            async (baseUri, harnessConn, dbName) =>
            {
                using var warmHttp = CreateTenantHttp2Client(baseUri, "warm-tenant");
                for (int i = 0; i < 16; i++)
                {
                    await StartWorkflowOverHttp2Async(warmHttp, "server-c1-work", $"warm-{i}", new ServerC1State(i, "warm-tenant", $"warm-{i}"));
                }

                await WaitWorkflowSucceededAsync(harnessConn, "server-c1-work", 16, TimeSpan.FromMinutes(1));

                await ExecAsync(harnessConn, CommentPrefix + "VACUUM ANALYZE");
                await Task.Delay(300);
                await Program.CheckpointAndResetCountersAsync(monitorConn);

                var before = await Program.ReadCountersAsync(monitorConn, dbName);
                var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);
                Volatile.Write(ref measuring, true);
                long started = Stopwatch.GetTimestamp();

                using var windowCts = new CancellationTokenSource(TimeSpan.FromSeconds(windowSeconds));
                using var noisyHttp = CreateTenantHttp2Client(baseUri, "noisy-0");
                Task noisyTask = Task.Run(async () =>
                {
                    int seq = 0;
                    await Task.WhenAll(Enumerable.Range(0, 8).Select(async _ =>
                    {
                        while (seq < noisyInitial)
                        {
                            int i = Interlocked.Increment(ref seq) - 1;
                            if (i >= noisyInitial)
                            {
                                break;
                            }

                            string sc = string.Create(CultureInfo.InvariantCulture, $"noisy-init-{i}");
                            await StartWorkflowOverHttp2Async(noisyHttp, "server-c1-work", sc, new ServerC1State(i, "noisy-0", sc));
                        }
                    }));

                    int wave = 0;
                    while (!windowCts.Token.IsCancellationRequested)
                    {
                        try
                        {
                            for (int k = 0; k < 16 && !windowCts.Token.IsCancellationRequested; k++)
                            {
                                string sc = string.Create(CultureInfo.InvariantCulture, $"noisy-w{wave}-{k}");
                                await StartWorkflowOverHttp2Async(noisyHttp, "server-c1-work", sc, new ServerC1State(k, "noisy-0", sc));
                            }

                            wave++;
                            await Task.Delay(150, windowCts.Token);
                        }
                        catch (OperationCanceledException)
                        {
                            break;
                        }
                    }
                }, CancellationToken.None);

                Task[] quietTasks = Enumerable.Range(0, QuietTenantCount).Select(t => Task.Run(async () =>
                {
                    string tenant = string.Create(CultureInfo.InvariantCulture, $"quiet-{t}");
                    using var qHttp = CreateTenantHttp2Client(baseUri, tenant);
                    long tStart = Stopwatch.GetTimestamp();
                    int rate = Math.Max(1, quietPerTenant / windowSeconds);
                    for (int i = 0; i < quietPerTenant; i++)
                    {
                        double targetMs = (i * 1000.0) / rate;
                        double waitMs = targetMs - Stopwatch.GetElapsedTime(tStart).TotalMilliseconds;
                        if (waitMs > 1.0)
                        {
                            await Task.Delay(TimeSpan.FromMilliseconds(waitMs));
                        }

                        string sc = string.Create(CultureInfo.InvariantCulture, $"q-{t}-{i}");
                        quietSentStamps[sc] = Stopwatch.GetTimestamp();
                        await StartWorkflowOverHttp2Async(qHttp, "server-c1-work", sc, new ServerC1State(i, tenant, sc));
                    }
                })).ToArray();

                await Task.WhenAll(quietTasks);
                await noisyTask;

                long waitStart = Stopwatch.GetTimestamp();
                while (quietLatenciesMs.Count < totalQuiet)
                {
                    if (Stopwatch.GetElapsedTime(waitStart) > TimeSpan.FromMinutes(3))
                    {
                        throw new TimeoutException($"Server C1 timed out waiting for quiet completions ({quietLatenciesMs.Count}/{totalQuiet}).");
                    }

                    await Task.Delay(10);
                }

                double seconds = Stopwatch.GetElapsedTime(started).TotalSeconds;
                long measuredDone = Volatile.Read(ref totalCompleted);
                Volatile.Write(ref measuring, false);

                var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
                var after = await Program.ReadCountersAsync(monitorConn, dbName);

                double[] sortedLat = quietLatenciesMs.OrderBy(static x => x).ToArray();
                if (sortedLat.Length != totalQuiet)
                {
                    throw new InvalidOperationException($"Server C1 census mismatch: expected {totalQuiet}, saw {sortedLat.Length}.");
                }

                double p50 = Percentile(sortedLat, 0.50);
                double p95 = Percentile(sortedLat, 0.95);
                double p99 = Percentile(sortedLat, 0.99);

                double[] shares = new double[QuietTenantCount + 1];
                for (int t = 0; t < QuietTenantCount; t++)
                {
                    shares[t] = (double)completedByTenant.GetValueOrDefault($"quiet-{t}", 0) / quietPerTenant;
                }

                long noisyDone = completedByTenant.GetValueOrDefault("noisy-0", 0);
                shares[QuietTenantCount] = Math.Min(1.0, (double)noisyDone / noisyInitial);
                double jain = ComputeJainIndex(shares);

                double n = Math.Max(1, measuredDone);
                resultRow = string.Create(
                    CultureInfo.InvariantCulture,
                    $"bifrost-server-c1-keyed-noisy-neighbor,Bifrost-server,{depth},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1}," +
                    $"{(after.Commits - before.Commits) / n:F4},{(after.Statements - before.Statements) / n:F3},{(after.WalBytes - before.WalBytes) / n:F1}," +
                    $"{(after.DbMs - before.DbMs) / n:F3},{(after.WalSyncs - before.WalSyncs) / n:F4}," +
                    $"{BenchCpu.MsPerJob(cpuBefore.StoreNs, cpuAfter.StoreNs, (int)n)},{BenchCpu.MsPerJob(cpuBefore.WorkerNs, cpuAfter.WorkerNs, (int)n)},{measuredDone}," +
                    $"64,2,{p50:F3},{p95:F3},{p99:F3},{p99:F3},,{jain:F4}");
                await Console.Error.WriteLineAsync($"Server Suite C1 census OK: quiet={sortedLat.Length}, noisy_done={noisyDone}, quiet_p99={p99:F1}ms, jain={jain:F4}.");
            });

        return resultRow;
    }

    private static async Task<List<string>> RunC2PayloadIoMatrixAsync(string host, string monitorConn, int depth)
    {
        int[] payloadSizes = ParseIntList(Environment.GetEnvironmentVariable("BENCH_C2_PAYLOADS"), [64, 4096, 32768]);
        int[] delaysMs = ParseIntList(Environment.GetEnvironmentVariable("BENCH_C2_DELAYS"), [0, 10, 50]);
        int warmup = Math.Min(16, Math.Max(4, depth / 4));
        var rows = new List<string>();

        foreach (int payloadBytes in payloadSizes)
        {
            foreach (int delayMs in delaysMs)
            {
                string dbPrefix = string.Create(CultureInfo.InvariantCulture, $"bsrv_c2_{payloadBytes}_{delayMs}");
                await WithServerSuiteCAsync(
                    host,
                    monitorConn,
                    dbPrefix,
                    pendingCapacity: ((warmup + depth) * 4) + 1024,
                    keyed: false,
                    onC1Completed: null,
                    async (baseUri, harnessConn, dbName) =>
                    {
                        using var http = CreateTenantHttp2Client(baseUri, Program.BenchTenant);
                        await StartC2BatchAsync(http, "warm", warmup, 100_000, payloadBytes, delayMs);
                        await WaitWorkflowSucceededAsync(harnessConn, "server-c2-payload", warmup, TimeSpan.FromMinutes(3));

                        await ExecAsync(harnessConn, CommentPrefix + "VACUUM ANALYZE");
                        await Task.Delay(300);
                        await Program.CheckpointAndResetCountersAsync(monitorConn);

                        var before = await Program.ReadCountersAsync(monitorConn, dbName);
                        var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);
                        long started = Stopwatch.GetTimestamp();

                        await StartC2BatchAsync(http, "run", depth, 0, payloadBytes, delayMs);
                        await WaitWorkflowSucceededAsync(harnessConn, "server-c2-payload", warmup + depth, TimeSpan.FromMinutes(5));

                        double seconds = Stopwatch.GetElapsedTime(started).TotalSeconds;
                        var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
                        var after = await Program.ReadCountersAsync(monitorConn, dbName);

                        await VerifyC2CensusAsync(harnessConn, depth, payloadBytes);

                        double n = depth;
                        rows.Add(string.Create(
                            CultureInfo.InvariantCulture,
                            $"bifrost-server-wf-payload-io-matrix,Bifrost-server,{depth},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1}," +
                            $"{(after.Commits - before.Commits) / n:F4},{(after.Statements - before.Statements) / n:F3},{(after.WalBytes - before.WalBytes) / n:F1}," +
                            $"{(after.DbMs - before.DbMs) / n:F3},{(after.WalSyncs - before.WalSyncs) / n:F4}," +
                            $"{BenchCpu.MsPerJob(cpuBefore.StoreNs, cpuAfter.StoreNs, depth)},{BenchCpu.MsPerJob(cpuBefore.WorkerNs, cpuAfter.WorkerNs, depth)},{depth}," +
                            $"{payloadBytes},{delayMs},,,,,,"));
                        await Console.Error.WriteLineAsync($"Server Suite C2 census OK (payload={payloadBytes}B, delay={delayMs}ms): runs={depth}, rps={n / seconds:F1}.");
                    });
            }
        }

        return rows;
    }

    private static async Task WithServerSuiteCAsync(
        string host,
        string monitorConn,
        string dbPrefix,
        int pendingCapacity,
        bool keyed,
        Action<string, string>? onC1Completed,
        Func<Uri, string, string, Task> body)
    {
        string dbName = string.Create(CultureInfo.InvariantCulture, $"{dbPrefix}_{Environment.TickCount64}");
        await Program.RecreateDatabaseAsync(monitorConn, dbName);
        try
        {
            string serverConn = $"{host};Database={dbName};Application Name=bifrost-server;Maximum Pool Size=128";
            string harnessConn = $"{host};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";

            await using var worker = await StartSuiteCWorkerAsync(keyed, onC1Completed);
            await using var server = await Program.StartServerAsync(serverConn, pendingCapacity, keyed);
            using var regHttp = Program.CreateHttp2Client(server.BaseUri);
            await Program.RegisterDeploymentAsync(regHttp, worker.BaseUri);
            if (keyed)
            {
                foreach (string tenant in new[] { "warm-tenant", "noisy-0" }.Concat(Enumerable.Range(0, QuietTenantCount).Select(static t => string.Create(CultureInfo.InvariantCulture, $"quiet-{t}"))))
                {
                    using var tenantHttp = CreateTenantHttp2Client(server.BaseUri, tenant);
                    await Program.RegisterDeploymentAsync(tenantHttp, worker.BaseUri);
                }
            }

            await body(server.BaseUri, harnessConn, dbName);
        }
        finally
        {
            await Program.DropDatabaseAsync(monitorConn, dbName);
        }
    }

    // The fairness workload uses one short job. The payload workload runs three durable steps with simulated I/O.
    private static async Task<Program.RunningApp> StartSuiteCWorkerAsync(bool keyed, Action<string, string>? onC1Completed)
    {
        string portableJson = BuildSuiteCPortableServiceJson(keyed);
        string deadlineUtc = DateTimeOffset.UtcNow.AddHours(2).ToString("O", CultureInfo.InvariantCulture);

        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Limits.Http2.MaxStreamsPerConnection = 1024;
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
        });

        builder.Services.AddBifrostHandlerSdk(
            opts =>
            {
                opts.DeploymentName = "bench-worker";
                opts.HeartbeatInterval = TimeSpan.FromSeconds(30);
            },
            handlers =>
            {
                handlers
                    .AddPortableServiceJson(portableJson)
                    .AddWorkflowEvaluator("server-c1-work", 1, "bench.suitec.c1state", 1, (item, _) =>
                    {
                        var st = ReadState<ServerC1State>(item.CurrentState!);
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = item.ExpectedRunRevision ?? 0,
                                NextState = item.CurrentState!,
                                NextNode = "work",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                NextDispatch = new StagedDispatchIntentV1
                                {
                                    JobName = "sc-c1-job",
                                    JobVersion = 1,
                                    Request = st,
                                    RequestSchemaId = "bench.suitec.c1req",
                                    OperationKey = "work",
                                    FairnessKey = keyed ? st.Tenant : null,
                                    DeadlineUtc = deadlineUtc,
                                },
                            },
                        });
                    })
                    .AddJobHandler<ServerC1State, int>("sc-c1-job", 1, async (ctx, req, ct) =>
                    {
                        await Task.Delay(2, ct);
                        if (ctx.ContinuationContext is { } cont)
                        {
                            ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = cont.ExpectedRunRevision,
                                NextState = cont.CurrentState,
                                NextNode = null,
                                LoopIterations = cont.LoopIterations,
                                NextDispatch = null,
                            });
                        }

                        onC1Completed?.Invoke(req.Tenant, req.Scope);
                        return 1;
                    })
                    .AddWorkflowEvaluator("server-c2-payload", 1, "bench.suitec.c2state", 1, (item, _) =>
                    {
                        var st = ReadState<ServerC2State>(item.CurrentState!);
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = item.ExpectedRunRevision ?? 0,
                                NextState = item.CurrentState!,
                                NextNode = "step-1",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                NextDispatch = new StagedDispatchIntentV1
                                {
                                    JobName = "sc-c2-job",
                                    JobVersion = 1,
                                    Request = new ServerC2Input(st.RunIndex, st.Payload, st.DelayMs, 1, st.Scope),
                                    RequestSchemaId = "bench.suitec.c2req",
                                    OperationKey = "step-1",
                                    DeadlineUtc = deadlineUtc,
                                },
                            },
                        });
                    })
                    .AddJobHandler<ServerC2Input, ServerC2Output>("sc-c2-job", 1, async (ctx, req, ct) =>
                    {
                        if (req.DelayMs > 0)
                        {
                            await Task.Delay(req.DelayMs, ct);
                        }

                        int sum = ComputePayloadChecksum(req.Payload, req.RunIndex, req.StepIndex);
                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState<ServerC2State>(cont.CurrentState) with
                            {
                                Payload = req.Payload,
                                StepCount = req.StepIndex,
                                Checksum = sum,
                            };
                            var env = Program.MakeStateEnvelope(JsonSerializer.SerializeToElement(st, Program.WireOptions), "bench.suitec.c2state");
                            if (req.StepIndex < 3)
                            {
                                string nextNode = string.Create(CultureInfo.InvariantCulture, $"step-{req.StepIndex + 1}");
                                ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = cont.ExpectedRunRevision,
                                    NextState = env,
                                    NextNode = nextNode,
                                    LoopIterations = cont.LoopIterations,
                                    NextDispatch = new StagedDispatchIntentV1
                                    {
                                        JobName = "sc-c2-job",
                                        JobVersion = 1,
                                        Request = new ServerC2Input(req.RunIndex, req.Payload, req.DelayMs, req.StepIndex + 1, req.Scope),
                                        RequestSchemaId = "bench.suitec.c2req",
                                        OperationKey = nextNode,
                                        DeadlineUtc = deadlineUtc,
                                    },
                                });
                            }
                            else
                            {
                                ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = cont.ExpectedRunRevision,
                                    NextState = env,
                                    NextNode = null,
                                    LoopIterations = cont.LoopIterations,
                                    NextDispatch = null,
                                });
                            }
                        }

                        return new ServerC2Output(req.Payload, sum);
                    });
            });

        var app = builder.Build();
        app.MapBifrostHandlerSdk();
        await app.StartAsync();
        return new Program.RunningApp(app, new Uri(app.Urls.First()));
    }

    private static string BuildSuiteCPortableServiceJson(bool keyed) =>
        ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "bench-server-suite-c",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", keyed ? PoolOrdering.TenantRotation : PoolOrdering.FirstInFirstOut, Program.PoolWindow, Program.PoolWindow, 1, Program.PoolWindow)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("server-c1-work", 1),
                    "bench.suitec.c1state",
                    "work",
                    [
                        new NodeDefinition("work", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "done")], Function: new BindingReference("sc.c1", ["bench.suitec.c1state"], "bench.suitec.c1state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
                new WorkflowDefinition(
                    new VersionedKey("server-c2-payload", 1),
                    "bench.suitec.c2state",
                    "step-1",
                    [
                        new NodeDefinition("step-1", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "step-2")], Function: new BindingReference("sc.s1", ["bench.suitec.c2state"], "bench.suitec.c2state")),
                        new NodeDefinition("step-2", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "step-3")], Function: new BindingReference("sc.s2", ["bench.suitec.c2state"], "bench.suitec.c2state")),
                        new NodeDefinition("step-3", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "done")], Function: new BindingReference("sc.s3", ["bench.suitec.c2state"], "bench.suitec.c2state")),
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

    private static HttpClient CreateTenantHttp2Client(Uri baseUri, string tenant)
    {
        var handler = new SocketsHttpHandler
        {
            EnableMultipleHttp2Connections = true,
            PooledConnectionLifetime = TimeSpan.FromMinutes(10),
        };
        var client = new HttpClient(handler)
        {
            BaseAddress = baseUri,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Timeout = TimeSpan.FromMinutes(5),
        };
        client.DefaultRequestHeaders.Add("X-Bifrost-Tenant", tenant);
        return client;
    }

    private static async Task StartWorkflowOverHttp2Async<TState>(HttpClient http, string workflowName, string scope, TState state)
    {
        string schema = typeof(TState) == typeof(ServerC1State) ? "bench.suitec.c1state" : "bench.suitec.c2state";
        var req = new ServerWorkflowStartRequest
        {
            WorkflowName = workflowName,
            WorkflowVersion = 1,
            Scope = scope,
            DeploymentId = Program.DeploymentId,
            InitialState = Program.MakeStateEnvelope(JsonSerializer.SerializeToElement(state, Program.WireOptions), schema),
        };
        using var httpReq = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/workflows:start")
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = Program.JsonContent(req),
        };
        using var resp = await http.SendAsync(httpReq);
        if (!resp.IsSuccessStatusCode)
        {
            string body = await resp.Content.ReadAsStringAsync();
            throw new InvalidOperationException($"StartWorkflowOverHttp2Async({workflowName}/{scope}) failed {(int)resp.StatusCode}: {body}");
        }
    }

    private static async Task StartC2BatchAsync(HttpClient http, string prefix, int count, int offset, int payloadBytes, int delayMs)
    {
        int next = -1;
        await Task.WhenAll(Enumerable.Range(0, 16).Select(async _ =>
        {
            for (int i = Interlocked.Increment(ref next); i < count; i = Interlocked.Increment(ref next))
            {
                int runId = offset + i;
                string scope = string.Create(CultureInfo.InvariantCulture, $"{prefix}-{i}");
                string payload = BuildPayload(runId, payloadBytes);
                await StartWorkflowOverHttp2Async(http, "server-c2-payload", scope, new ServerC2State(runId, payload, delayMs, 0, 0, scope));
            }
        }));
    }

    private static async Task WaitWorkflowSucceededAsync(string harnessConn, string workflowName, int expected, TimeSpan timeout)
    {
        long start = Stopwatch.GetTimestamp();
        while (true)
        {
            long done = await ScalarAsync(harnessConn, CommentPrefix + $"SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = '{workflowName}' AND status = 'Succeeded' AND lease_id IS NULL");
            if (done >= expected)
            {
                long openSlots = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_slot");
                if (openSlots == 0)
                {
                    return;
                }
            }

            if (Stopwatch.GetElapsedTime(start) > timeout)
            {
                throw new TimeoutException($"Timed out waiting for {expected} server {workflowName} runs (observed {done}).");
            }

            await Task.Delay(5);
        }
    }

    private static async Task<int> ReadFinalC2ChecksumAsync(string harnessConn, string scope)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            CommentPrefix + """
            SELECT CASE
                WHEN jsonb_typeof(cp.state_envelope->'payload') = 'object' THEN (cp.state_envelope->'payload')::text
                WHEN jsonb_typeof(cp.state_envelope->'p') = 'object' THEN (cp.state_envelope->'p')::text
                ELSE cp.state_envelope::text
            END
            FROM bifrost_server.workflow_run wr
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope FROM bifrost_server.workflow_checkpoint wc
                WHERE wc.run_id = wr.run_id ORDER BY wc.revision DESC LIMIT 1
            ) cp ON true
            WHERE wr.workflow_name = 'server-c2-payload' AND wr.scope = $1
            """,
            conn);
        cmd.Parameters.AddWithValue(scope);
        string json = (string)(await cmd.ExecuteScalarAsync())!;
        var st = JsonSerializer.Deserialize<ServerC2State>(json, Program.WireOptions)!;
        return st.Checksum;
    }

    private static async Task VerifyC2CensusAsync(string harnessConn, int measuredRuns, int payloadBytes)
    {
        long openSlots = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_slot");
        if (openSlots != 0)
        {
            throw new InvalidOperationException($"Server Suite C2 left {openSlots} held workflow_slot rows.");
        }

        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            CommentPrefix + """
            SELECT wr.scope, wr.status, CASE
                WHEN jsonb_typeof(cp.state_envelope->'payload') = 'object' THEN (cp.state_envelope->'payload')::text
                WHEN jsonb_typeof(cp.state_envelope->'p') = 'object' THEN (cp.state_envelope->'p')::text
                ELSE cp.state_envelope::text
            END
            FROM bifrost_server.workflow_run wr
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope FROM bifrost_server.workflow_checkpoint wc
                WHERE wc.run_id = wr.run_id ORDER BY wc.revision DESC LIMIT 1
            ) cp ON true
            WHERE wr.workflow_name = 'server-c2-payload' AND wr.scope LIKE 'run-%'
            """,
            conn);
        int seen = 0;
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            seen++;
            string scope = reader.GetString(0);
            string status = reader.GetString(1);
            int idx = int.Parse(scope.AsSpan("run-".Length), CultureInfo.InvariantCulture);
            var st = JsonSerializer.Deserialize<ServerC2State>(reader.GetString(2), Program.WireOptions)!;
            int expected = ComputeExpectedC2Checksum(idx, payloadBytes);
            if (status != "Succeeded" || st.StepCount != 3 || st.Checksum != expected)
            {
                throw new InvalidOperationException($"Server Suite C2 census mismatch for {scope}: status={status}, steps={st.StepCount}, checksum={st.Checksum}, expected={expected}.");
            }
        }

        if (seen != measuredRuns)
        {
            throw new InvalidOperationException($"Server Suite C2 census expected {measuredRuns}, saw {seen}.");
        }
    }

    private static T ReadState<T>(StateEnvelopeV1 envelope) =>
        envelope.Payload is JsonElement el
            ? JsonSerializer.Deserialize<T>(el.GetRawText(), Program.WireOptions)!
            : throw new InvalidOperationException($"Missing state payload for {typeof(T).Name}.");

    private static string BuildPayload(int runId, int targetBytes)
    {
        string prefix = string.Create(CultureInfo.InvariantCulture, $"run:{runId:D8}:");
        if (targetBytes <= prefix.Length)
        {
            return prefix[..targetBytes];
        }

        char fill = (char)('a' + (runId % 26));
        return prefix + new string(fill, targetBytes - prefix.Length);
    }

    private static int ComputePayloadChecksum(string payload, int runId, int stepIndex)
    {
        byte[] hash = SHA256.HashData(Encoding.UTF8.GetBytes(payload));
        int h = BitConverter.ToInt32(hash, 0) & 0x0FFFFFFF;
        return (h % 1_000_000) + (runId * 7) + stepIndex;
    }

    private static int ComputeExpectedC2Checksum(int runId, int payloadBytes) =>
        ComputePayloadChecksum(BuildPayload(runId, payloadBytes), runId, 3);

    private static double ComputeJainIndex(double[] values)
    {
        if (values.Length == 0)
        {
            return 1.0;
        }

        double sum = 0;
        double sumSq = 0;
        foreach (double v in values)
        {
            sum += v;
            sumSq += v * v;
        }

        return sumSq <= 0 ? 1.0 : (sum * sum) / (values.Length * sumSq);
    }

    private static double Percentile(double[] sorted, double q)
    {
        int index = Math.Clamp((int)Math.Ceiling(q * sorted.Length) - 1, 0, sorted.Length - 1);
        return sorted[index];
    }

    private static int[] ParseIntList(string? raw, int[] fallback) =>
        string.IsNullOrWhiteSpace(raw)
            ? fallback
            : raw.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                .Select(s => int.Parse(s, CultureInfo.InvariantCulture))
                .ToArray();

    private static async Task ExecAsync(string connStr, string sql)
    {
        await using var conn = new NpgsqlConnection(connStr);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<long> ScalarAsync(string connStr, string sql)
    {
        await using var conn = new NpgsqlConnection(connStr);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
    }
}
