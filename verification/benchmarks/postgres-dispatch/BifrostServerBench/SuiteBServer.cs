using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Contracts.Generated;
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

namespace BifrostServerBench;

internal sealed record SuiteBWorkflowState(int RunIndex, int DelayMs = 0, int Value = 0, int SignalValue = 0, string Scope = "");

internal sealed record SuiteBStepInput(int RunIndex, int Value, string Scope = "");

internal sealed record SuiteBStepOutput(int Value);

internal sealed record SuiteBOrderCompleted(int RunIndex, int Amount);

internal static class SuiteBServer
{
    private const string HarnessTag = "comparison-harness";
    private const string CommentPrefix = "/* " + HarnessTag + " */ ";
    private const int WarmupRuns = 32;
    private const int Producers = 16;

    internal static readonly string[] SuiteBModes =
    [
        "sleep-timers",
        "signal-late",
        "signal-early",
        "tx-admit-emit",
    ];

    internal static bool IsSuiteBMode(string mode) =>
        string.Equals(mode, "suite-b", StringComparison.OrdinalIgnoreCase) ||
        SuiteBModes.Contains(mode, StringComparer.OrdinalIgnoreCase);

    internal static string[] ExpandModes(string modeArg) =>
        string.Equals(modeArg, "suite-b", StringComparison.OrdinalIgnoreCase)
            ? SuiteBModes
            : modeArg.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

    // The wait probes check slot release and signal consumption. The transaction probe first rolls back
    // an order and its workflow together, then checks the emission receipt for a committed order.
    internal static async Task RunBarrierProbeAsync(string host, string monitorConn)
    {
        var results = new Dictionary<string, object>(StringComparer.Ordinal);
        bool allPassed = true;
        {
            long parkedQueueRows = -1;
            long heldSlotsWhileSleeping = -1;
            await WithServerSuiteBAsync(
                host,
                monitorConn,
                "bsrv_probe_b1",
                pendingCapacity: 2048,
                onAfterWakeEnter: null,
                onApplyEnter: null,
                async (http, harnessConn, _, _) =>
                {
                    await StartWorkflowOverHttp2Async(http, "server-b1-sleep", "probe-sleep-0", new SuiteBWorkflowState(0, DelayMs: 250, Value: 1, Scope: "probe-sleep-0"));
                    long waitStart = Stopwatch.GetTimestamp();
                    while (Stopwatch.GetElapsedTime(waitStart) < TimeSpan.FromSeconds(10))
                    {
                        long waiting = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = 'server-b1-sleep' AND status = 'Waiting'");
                        if (waiting >= 1)
                        {
                            long qRows = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_queue WHERE workflow_name = 'server-b1-sleep' AND not_before IS NOT NULL");
                            long slots = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_slot");
                            Volatile.Write(ref parkedQueueRows, qRows);
                            Volatile.Write(ref heldSlotsWhileSleeping, slots);
                            break;
                        }

                        await Task.Delay(5);
                    }

                    await WaitWorkflowSucceededAsync(harnessConn, "server-b1-sleep", 1, TimeSpan.FromSeconds(30));
                });
            bool ok = Volatile.Read(ref parkedQueueRows) >= 1 && Volatile.Read(ref heldSlotsWhileSleeping) == 0;
            allPassed &= ok;
            results["bifrost-server-wf-sleep-timers"] = new
            {
                step_barrier_verified = ok,
                detail = $"parked_timer_rows={Volatile.Read(ref parkedQueueRows)}, held_slots_while_sleeping={Volatile.Read(ref heldSlotsWhileSleeping)}",
            };
        }

        {
            long consumedBeforeApply = -1;
            long orphanedSignals = -1;
            await WithServerSuiteBAsync(
                host,
                monitorConn,
                "bsrv_probe_b2",
                pendingCapacity: 2048,
                onAfterWakeEnter: null,
                onApplyEnter: async (harnessConn, _) =>
                {
                    long count = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_signal WHERE workflow_name = 'server-b2-signal' AND consumed = true");
                    Volatile.Write(ref consumedBeforeApply, count);
                },
                async (http, harnessConn, _, _) =>
                {
                    await StartWorkflowOverHttp2Async(http, "server-b2-signal", "probe-sig-0", new SuiteBWorkflowState(0, Scope: "probe-sig-0"));
                    await WaitUntilWaitingAsync(harnessConn, "server-b2-signal", "probe-sig-0", TimeSpan.FromSeconds(10));
                    await SendSignalOverHttp2Async(http, "server-b2-signal", "probe-sig-0", "bench.ready", "probe-sig-dedup-0", 77);
                    await WaitWorkflowSucceededAsync(harnessConn, "server-b2-signal", 1, TimeSpan.FromSeconds(30));
                    long orphan = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_signal WHERE NOT consumed");
                    Volatile.Write(ref orphanedSignals, orphan);
                });
            bool ok = Volatile.Read(ref consumedBeforeApply) >= 1 && Volatile.Read(ref orphanedSignals) == 0;
            allPassed &= ok;
            results["bifrost-server-wf-signal-late"] = new
            {
                step_barrier_verified = ok,
                detail = $"consumed_signals_before_apply={Volatile.Read(ref consumedBeforeApply)}, orphan_mailbox_rows={Volatile.Read(ref orphanedSignals)}",
            };
            results["bifrost-server-wf-signal-early"] = new
            {
                step_barrier_verified = ok,
                detail = $"inherits server signal mailbox barrier; orphan_mailbox_rows={Volatile.Read(ref orphanedSignals)}",
            };
        }

        {
            long rolledBackOrders = -1;
            long rolledBackIntents = -1;
            long committedOrders = -1;
            long emittedReceipts = -1;
            await WithServerSuiteBAsync(
                host,
                monitorConn,
                "bsrv_probe_b3",
                pendingCapacity: 2048,
                onAfterWakeEnter: null,
                onApplyEnter: null,
                async (_, harnessConn, serverConn, _) =>
                {
                    await ExecAsync(harnessConn, CommentPrefix + "CREATE TABLE IF NOT EXISTS bench_orders (order_id integer PRIMARY KEY, status text NOT NULL, amount integer NOT NULL)");
                    await ExecAsync(harnessConn, CommentPrefix + "CREATE TABLE IF NOT EXISTS bench_order_emissions (order_id integer PRIMARY KEY, scope text NOT NULL, amount integer NOT NULL, digest text NOT NULL)");
                    var admission = new BifrostServerSharedDatabaseAdmission("default");

                    await using (var conn = new NpgsqlConnection(serverConn))
                    {
                        await conn.OpenAsync();
                        await using var tx = await conn.BeginTransactionAsync();
                        await using (var ins = new NpgsqlCommand("INSERT INTO bench_orders(order_id, status, amount) VALUES (-1, 'rolled_back', 999)", conn, tx))
                        {
                            await ins.ExecuteNonQueryAsync();
                        }

                        var rbReq = new ServerWorkflowStartRequest
                        {
                            WorkflowName = "server-b3-tx-emit",
                            WorkflowVersion = 1,
                            Scope = "probe-rollback-1",
                            DeploymentId = Program.DeploymentId,
                            InitialState = Program.MakeStateEnvelope(JsonSerializer.SerializeToElement(new SuiteBWorkflowState(-1, Scope: "probe-rollback-1"), Program.WireOptions), "bench.suiteb.state"),
                        };
                        _ = await admission.AdmitWorkflowStartAsync(tx, Program.BenchTenant, rbReq);
                        await tx.RollbackAsync();
                    }

                    rolledBackOrders = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bench_orders WHERE order_id = -1");
                    rolledBackIntents = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_allocation.intent WHERE scope LIKE '%probe-rollback-1%'");

                    await AdmitOrderAtomicAsync(serverConn, admission, 1, "probe-commit-1");
                    await WaitWorkflowSucceededAsync(harnessConn, "server-b3-tx-emit", 1, TimeSpan.FromSeconds(30));

                    committedOrders = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bench_orders WHERE order_id = 1");
                    emittedReceipts = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bench_order_emissions WHERE scope = 'probe-commit-1'");
                });
            bool ok = rolledBackOrders == 0 && rolledBackIntents == 0 && committedOrders == 1 && emittedReceipts == 1;
            allPassed &= ok;
            results["bifrost-server-wf-tx-admit-emit"] = new
            {
                step_barrier_verified = ok,
                detail = $"rollback_orders={rolledBackOrders}, rollback_intents={rolledBackIntents}, committed_orders={committedOrders}, emission_receipts={emittedReceipts}",
            };
        }

        Console.WriteLine(JsonSerializer.Serialize(new
        {
            suite = "suite-b",
            passed = allPassed,
            arms = results,
        }));
        if (!allPassed)
        {
            throw new InvalidOperationException("One or more Bifrost.Server Suite B durability barrier probes failed.");
        }
    }

    // The slot sampler runs during the timed window and tolerates shutdown while a sample is in flight.
    internal static async Task<string> RunCellAsync(string host, string monitorConn, string mode, int runs)
    {
        string workflowName = mode switch
        {
            "sleep-timers" => "server-b1-sleep",
            "signal-late" or "signal-early" => "server-b2-signal",
            "tx-admit-emit" => "server-b3-tx-emit",
            _ => throw new ArgumentException($"Unknown Bifrost.Server Suite B mode '{mode}'."),
        };

        string arm = $"bifrost-server-wf-{mode}";
        string resultRow = string.Empty;
        int pendingCapacity = Math.Max(8192, (runs + WarmupRuns) * 2);

        var scheduledWakeUtcByScope = new ConcurrentDictionary<string, long>(StringComparer.Ordinal);
        var wakeLagSamplesMs = new ConcurrentBag<double>();
        var signalSentTickByScope = new ConcurrentDictionary<string, long>(StringComparer.Ordinal);
        var wakeLatencySamplesMs = new ConcurrentBag<double>();
        bool measuring = false;

        await WithServerSuiteBAsync(
            host,
            monitorConn,
            $"bsrvb_{mode.Replace('-', '_')}_{runs}",
            pendingCapacity,
            onAfterWakeEnter: (_, scope) =>
            {
                if (Volatile.Read(ref measuring) && scheduledWakeUtcByScope.TryRemove(scope, out long schedTicks))
                {
                    double lagMs = Math.Max(0.0, (DateTimeOffset.UtcNow.UtcTicks - schedTicks) / (double)TimeSpan.TicksPerMillisecond);
                    wakeLagSamplesMs.Add(lagMs);
                }

                return Task.CompletedTask;
            },
            onApplyEnter: (_, scope) =>
            {
                if (Volatile.Read(ref measuring) && signalSentTickByScope.TryRemove(scope, out long sentStamp))
                {
                    wakeLatencySamplesMs.Add(Stopwatch.GetElapsedTime(sentStamp).TotalMilliseconds);
                }

                return Task.CompletedTask;
            },
            async (http, harnessConn, serverConn, dbName) =>
            {
                if (mode == "tx-admit-emit")
                {
                    await ExecAsync(harnessConn, CommentPrefix + "CREATE TABLE IF NOT EXISTS bench_orders (order_id integer PRIMARY KEY, status text NOT NULL, amount integer NOT NULL)");
                    await ExecAsync(harnessConn, CommentPrefix + "CREATE TABLE IF NOT EXISTS bench_order_emissions (order_id integer PRIMARY KEY, scope text NOT NULL, amount integer NOT NULL, digest text NOT NULL)");
                }

                await ExecuteBatchAsync(http, harnessConn, serverConn, mode, "warm", WarmupRuns, warmupOffset: 1_000_000, scheduledWakeUtcByScope, signalSentTickByScope);
                await WaitWorkflowSucceededAsync(harnessConn, workflowName, WarmupRuns, TimeSpan.FromMinutes(3));

                await ExecAsync(harnessConn, CommentPrefix + "VACUUM ANALYZE");
                await Task.Delay(500);
                await Program.CheckpointAndResetCountersAsync(monitorConn);

                var before = await Program.ReadCountersAsync(monitorConn, dbName);
                var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);

                long peakObservedSlots = 0;
                using var slotMonitorCts = new CancellationTokenSource();
                Task slotMonitorTask = mode == "sleep-timers"
                    ? Task.Run(async () =>
                    {
                        while (!slotMonitorCts.Token.IsCancellationRequested)
                        {
                            try
                            {
                                long held = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_slot");
                                long prev;
                                do
                                {
                                    prev = Volatile.Read(ref peakObservedSlots);
                                }
                                while (held > prev && Interlocked.CompareExchange(ref peakObservedSlots, held, prev) != prev);
                            }
                            catch
                            {
                            }

                            try
                            {
                                await Task.Delay(10, slotMonitorCts.Token);
                            }
                            catch (OperationCanceledException)
                            {
                                break;
                            }
                        }
                    }, CancellationToken.None)
                    : Task.CompletedTask;

                Volatile.Write(ref measuring, true);
                long startTick = Stopwatch.GetTimestamp();
                await ExecuteBatchAsync(http, harnessConn, serverConn, mode, "run", runs, warmupOffset: 0, scheduledWakeUtcByScope, signalSentTickByScope);
                await WaitWorkflowSucceededAsync(harnessConn, workflowName, WarmupRuns + runs, TimeSpan.FromMinutes(10));
                double seconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;
                Volatile.Write(ref measuring, false);

                await slotMonitorCts.CancelAsync();
                await slotMonitorTask;

                var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
                await Task.Delay(TimeSpan.FromMilliseconds(300));
                await Program.TraceStatementsAsync(monitorConn, dbName, $"{arm}/{runs}");
                var after = await Program.ReadCountersAsync(monitorConn, dbName);

                if (mode == "sleep-timers" && Volatile.Read(ref peakObservedSlots) > Program.PoolWindow)
                {
                    throw new InvalidOperationException($"Server sleep slot-release invariant violated: peak active workflow_slot={peakObservedSlots} > {Program.PoolWindow}.");
                }

                await VerifyServerSuiteBCensusAsync(harnessConn, mode, workflowName, WarmupRuns, runs);

                double[] latSamples = mode == "sleep-timers"
                    ? wakeLagSamplesMs.OrderBy(static x => x).ToArray()
                    : wakeLatencySamplesMs.OrderBy(static x => x).ToArray();
                string p50 = latSamples.Length > 0 ? Percentile(latSamples, 0.50).ToString("F3", CultureInfo.InvariantCulture) : string.Empty;
                string p95 = latSamples.Length > 0 ? Percentile(latSamples, 0.95).ToString("F3", CultureInfo.InvariantCulture) : string.Empty;
                string p99 = latSamples.Length > 0 ? Percentile(latSamples, 0.99).ToString("F3", CultureInfo.InvariantCulture) : string.Empty;
                string wakeLagP99 = mode == "sleep-timers" && latSamples.Length > 0
                    ? Percentile(latSamples, 0.99).ToString("F3", CultureInfo.InvariantCulture)
                    : string.Empty;

                double n = runs;
                resultRow = string.Create(
                    CultureInfo.InvariantCulture,
                    $"{arm},Bifrost-server,{runs},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1}," +
                    $"{Math.Max(0, after.Commits - before.Commits) / n:F4},{Math.Max(0, after.Statements - before.Statements) / n:F3}," +
                    $"{Math.Max(0, after.WalBytes - before.WalBytes) / n:F1},{Math.Max(0.0, after.DbMs - before.DbMs) / n:F3}," +
                    $"{Math.Max(0, after.WalSyncs - before.WalSyncs) / n:F4}," +
                    $"{BenchCpu.MsPerJob(cpuBefore.StoreNs, cpuAfter.StoreNs, runs)},{BenchCpu.MsPerJob(cpuBefore.WorkerNs, cpuAfter.WorkerNs, runs)},{runs},{p50},{p95},{p99},{wakeLagP99}");
            });

        return resultRow;
    }

    private static async Task ExecuteBatchAsync(
        HttpClient http,
        string harnessConn,
        string serverConn,
        string mode,
        string prefix,
        int count,
        int warmupOffset,
        ConcurrentDictionary<string, long> scheduledWakeUtcByScope,
        ConcurrentDictionary<string, long> signalSentTickByScope)
    {
        switch (mode)
        {
            case "sleep-timers":
            {
                int next = -1;
                await Task.WhenAll(Enumerable.Range(0, Producers).Select(async _ =>
                {
                    for (int i = Interlocked.Increment(ref next); i < count; i = Interlocked.Increment(ref next))
                    {
                        int delayMs = 50 + ((i % 10) * 20);
                        int runId = warmupOffset + i;
                        string scope = $"{prefix}-{i}";
                        scheduledWakeUtcByScope[scope] = DateTimeOffset.UtcNow.AddMilliseconds(delayMs).UtcTicks;
                        await StartWorkflowOverHttp2Async(http, "server-b1-sleep", scope, new SuiteBWorkflowState(runId, DelayMs: delayMs, Value: runId + 1, Scope: scope));
                    }
                }));
                break;
            }

            case "signal-late":
            {
                int next = -1;
                await Task.WhenAll(Enumerable.Range(0, Producers).Select(async _ =>
                {
                    for (int i = Interlocked.Increment(ref next); i < count; i = Interlocked.Increment(ref next))
                    {
                        int runId = warmupOffset + i;
                        string scope = $"{prefix}-{i}";
                        await StartWorkflowOverHttp2Async(http, "server-b2-signal", scope, new SuiteBWorkflowState(runId, Scope: scope));
                    }
                }));

                var sentScopes = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
                long waitStart = Stopwatch.GetTimestamp();
                while (sentScopes.Count < count)
                {
                    var waiting = await ReadWaitingScopesAsync(harnessConn, "server-b2-signal", $"{prefix}-%");
                    var toSend = waiting.Where(s => sentScopes.TryAdd(s, 0)).ToArray();
                    if (toSend.Length > 0)
                    {
                        await Task.WhenAll(toSend.Select(async scope =>
                        {
                            int idx = int.Parse(scope.AsSpan(prefix.Length + 1), CultureInfo.InvariantCulture);
                            signalSentTickByScope[scope] = Stopwatch.GetTimestamp();
                            await SendSignalOverHttp2Async(http, "server-b2-signal", scope, "bench.ready", $"sig-{scope}", 100 + idx);
                        }));
                    }
                    else
                    {
                        if (Stopwatch.GetElapsedTime(waitStart) > TimeSpan.FromMinutes(3))
                        {
                            throw new TimeoutException($"Timed out waiting for server-b2-signal waiting runs ({sentScopes.Count}/{count}).");
                        }

                        await Task.Delay(5);
                    }
                }

                break;
            }

            case "signal-early":
            {
                int next = -1;
                await Task.WhenAll(Enumerable.Range(0, Producers).Select(async _ =>
                {
                    for (int i = Interlocked.Increment(ref next); i < count; i = Interlocked.Increment(ref next))
                    {
                        int runId = warmupOffset + i;
                        string scope = $"{prefix}-{i}";
                        await StartWorkflowOverHttp2Async(http, "server-b2-signal", scope, new SuiteBWorkflowState(runId, Scope: scope));
                        signalSentTickByScope[scope] = Stopwatch.GetTimestamp();
                        await SendSignalOverHttp2Async(http, "server-b2-signal", scope, "bench.ready", $"sig-early-{scope}", 100 + i);
                    }
                }));
                break;
            }

            case "tx-admit-emit":
            {
                var admission = new BifrostServerSharedDatabaseAdmission("default");
                int next = -1;
                await Task.WhenAll(Enumerable.Range(0, Producers).Select(async _ =>
                {
                    for (int i = Interlocked.Increment(ref next); i < count; i = Interlocked.Increment(ref next))
                    {
                        int orderId = warmupOffset + i + 1;
                        await AdmitOrderAtomicAsync(serverConn, admission, orderId, $"{prefix}-{i}");
                    }
                }));
                break;
            }

            default:
                throw new ArgumentException($"Unsupported server Suite B mode '{mode}'.");
        }
    }

    private static async Task WithServerSuiteBAsync(
        string host,
        string monitorConn,
        string dbPrefix,
        int pendingCapacity,
        Func<string, string, Task>? onAfterWakeEnter,
        Func<string, string, Task>? onApplyEnter,
        Func<HttpClient, string, string, string, Task> body)
    {
        string dbName = string.Create(CultureInfo.InvariantCulture, $"{dbPrefix}_{Environment.TickCount64}");
        await Program.RecreateDatabaseAsync(monitorConn, dbName);
        try
        {
            string serverConn = $"{host};Database={dbName};Application Name=bifrost-server";
            string harnessConn = $"{host};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none;Pooling=false";

            await using var worker = await StartSuiteBWorkerAsync(harnessConn, onAfterWakeEnter, onApplyEnter);
            await using var server = await Program.StartServerAsync(serverConn, pendingCapacity, keyed: false);
            using var http = Program.CreateHttp2Client(server.BaseUri);

            await Program.RegisterDeploymentAsync(http, worker.BaseUri);
            await body(http, harnessConn, serverConn, dbName);
        }
        finally
        {
            await Program.DropDatabaseAsync(monitorConn, dbName);
        }
    }

    // The signal handler accepts either the delivered payload or a signal envelope in the first argument.
    // The transaction handler stages the terminal emission with the workflow result.
    private static async Task<Program.RunningApp> StartSuiteBWorkerAsync(
        string harnessConn,
        Func<string, string, Task>? onAfterWakeEnter,
        Func<string, string, Task>? onApplyEnter)
    {
        string portableJson = BuildSuiteBPortableServiceJson();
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
                    .AddWorkflowEvaluator("server-b1-sleep", 1, "bench.suiteb.state", 1, (item, _) =>
                    {
                        var st = ReadState(item.CurrentState!);
                        if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                        {
                            return ValueTask.FromResult(new BindingEvaluateResultV1
                            {
                                ItemId = item.ItemId,
                                Succeeded = true,
                                Continuation = new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = item.ExpectedRunRevision ?? 0,
                                    NextState = item.CurrentState!,
                                    NextNode = "sleep-timer",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    SleepDurationMs = st.DelayMs > 0 ? st.DelayMs : 50,
                                },
                            });
                        }

                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = item.ExpectedRunRevision ?? 1,
                                NextState = item.CurrentState!,
                                NextNode = "after-wake",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                NextDispatch = new StagedDispatchIntentV1
                                {
                                    JobName = "sb-after-wake-job",
                                    JobVersion = 1,
                                    Request = new SuiteBStepInput(st.RunIndex, st.Value, st.Scope),
                                    RequestSchemaId = "bench.suiteb.req",
                                    OperationKey = "after-wake",
                                    DeadlineUtc = deadlineUtc,
                                },
                            },
                        });
                    })
                    .AddJobHandler<SuiteBStepInput, SuiteBStepOutput>("sb-after-wake-job", 1, async (ctx, req, _) =>
                    {
                        if (onAfterWakeEnter is not null)
                        {
                            await onAfterWakeEnter(harnessConn, req.Scope);
                        }

                        int finalVal = req.Value * 2;
                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState(cont.CurrentState) with { Value = finalVal };
                            ctx.SetSpeculativeContinuation(TerminalContinuation(cont, st));
                        }

                        return new SuiteBStepOutput(finalVal);
                    })
                    .AddWorkflowEvaluator("server-b2-signal", 1, "bench.suiteb.state", 1, (item, _) =>
                    {
                        var st = ReadState(item.CurrentState!);
                        if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                        {
                            return ValueTask.FromResult(new BindingEvaluateResultV1
                            {
                                ItemId = item.ItemId,
                                Succeeded = true,
                                Continuation = new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = item.ExpectedRunRevision ?? 0,
                                    NextState = item.CurrentState!,
                                    NextNode = "request",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = new StagedDispatchIntentV1
                                    {
                                        JobName = "sb-request-job",
                                        JobVersion = 1,
                                        Request = new SuiteBStepInput(st.RunIndex, st.RunIndex, st.Scope),
                                        RequestSchemaId = "bench.suiteb.req",
                                        OperationKey = "request",
                                        DeadlineUtc = deadlineUtc,
                                    },
                                },
                            });
                        }

                        int payload = 0;
                        if (item.Arguments is { Count: > 0 } args && args[0] is JsonElement arg0)
                        {
                            if (arg0.ValueKind == JsonValueKind.Object && arg0.TryGetProperty("payload", out var payloadEl))
                            {
                                payload = payloadEl.ValueKind == JsonValueKind.Number
                                    ? payloadEl.GetInt32()
                                    : int.Parse(payloadEl.GetRawText(), CultureInfo.InvariantCulture);
                            }
                            else if (arg0.ValueKind == JsonValueKind.Number)
                            {
                                payload = arg0.GetInt32();
                            }
                        }

                        var nextSt = st with { SignalValue = payload };
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = item.ExpectedRunRevision ?? 2,
                                NextState = Program.MakeStateEnvelope(JsonSerializer.SerializeToElement(nextSt, Program.WireOptions), "bench.suiteb.state"),
                                NextNode = "apply",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                NextDispatch = new StagedDispatchIntentV1
                                {
                                    JobName = "sb-apply-job",
                                    JobVersion = 1,
                                    Request = new SuiteBStepInput(st.RunIndex, nextSt.Value + payload, st.Scope),
                                    RequestSchemaId = "bench.suiteb.req",
                                    OperationKey = "apply",
                                    DeadlineUtc = deadlineUtc,
                                },
                            },
                        });
                    })
                    .AddJobHandler<SuiteBStepInput, SuiteBStepOutput>("sb-request-job", 1, (ctx, req, _) =>
                    {
                        int reqVal = req.RunIndex + 10;
                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState(cont.CurrentState) with { Value = reqVal };
                            ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = cont.ExpectedRunRevision,
                                NextState = Program.MakeStateEnvelope(JsonSerializer.SerializeToElement(st, Program.WireOptions), "bench.suiteb.state"),
                                NextNode = "wait-signal",
                                LoopIterations = cont.LoopIterations,
                                NextDispatch = null,
                                SleepDurationMs = null,
                            });
                        }

                        return ValueTask.FromResult(new SuiteBStepOutput(reqVal));
                    })
                    .AddJobHandler<SuiteBStepInput, SuiteBStepOutput>("sb-apply-job", 1, async (ctx, req, _) =>
                    {
                        if (onApplyEnter is not null)
                        {
                            await onApplyEnter(harnessConn, req.Scope);
                        }

                        int finalVal = req.Value + 1;
                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState(cont.CurrentState) with { Value = finalVal };
                            ctx.SetSpeculativeContinuation(TerminalContinuation(cont, st));
                        }

                        return new SuiteBStepOutput(finalVal);
                    })
                    .AddWorkflowEvaluator("server-b3-tx-emit", 1, "bench.suiteb.state", 1, (item, _) =>
                    {
                        var st = ReadState(item.CurrentState!);
                        return ValueTask.FromResult(new BindingEvaluateResultV1
                        {
                            ItemId = item.ItemId,
                            Succeeded = true,
                            Continuation = new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = item.ExpectedRunRevision ?? 0,
                                NextState = item.CurrentState!,
                                NextNode = "process",
                                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                NextDispatch = new StagedDispatchIntentV1
                                {
                                    JobName = "sb-process-job",
                                    JobVersion = 1,
                                    Request = new SuiteBStepInput(st.RunIndex, st.RunIndex, st.Scope),
                                    RequestSchemaId = "bench.suiteb.req",
                                    OperationKey = "process",
                                    DeadlineUtc = deadlineUtc,
                                },
                            },
                        });
                    })
                    .AddJobHandler<SuiteBStepInput, SuiteBStepOutput>("sb-process-job", 1, async (ctx, req, ct) =>
                    {
                        int amount = req.RunIndex * 100;
                        var emitted = new SuiteBOrderCompleted(req.RunIndex, amount);
                        byte[] payloadBytes = JsonSerializer.SerializeToUtf8Bytes(emitted, Program.WireOptions);
                        string digest = "sha256:" + Convert.ToHexStringLower(SHA256.HashData(payloadBytes));

                        await using (var emitConn = new NpgsqlConnection(harnessConn))
                        {
                            await emitConn.OpenAsync(ct);
                            await using var emitCmd = new NpgsqlCommand(
                                "INSERT INTO bench_order_emissions (order_id, scope, amount, digest) VALUES ($1, $2, $3, $4) ON CONFLICT (order_id) DO NOTHING",
                                emitConn);
                            emitCmd.Parameters.AddWithValue(req.RunIndex);
                            emitCmd.Parameters.AddWithValue(req.Scope);
                            emitCmd.Parameters.AddWithValue(amount);
                            emitCmd.Parameters.AddWithValue(digest);
                            await emitCmd.ExecuteNonQueryAsync(ct);
                        }

                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState(cont.CurrentState) with { Value = amount };
                            ctx.SetSpeculativeContinuation(new SpeculativeContinuationV1
                            {
                                ExpectedRunRevision = cont.ExpectedRunRevision,
                                NextState = Program.MakeStateEnvelope(JsonSerializer.SerializeToElement(st, Program.WireOptions), "bench.suiteb.state"),
                                NextNode = null,
                                LoopIterations = cont.LoopIterations,
                                NextDispatch = null,
                                TerminalEmission = new StagedTerminalEmissionV1
                                {
                                    TerminalKey = "emitted",
                                    SchemaId = "bench.suiteb.order-completed.v1",
                                    MessageVersion = 1,
                                    Digest = digest,
                                    Payload = JsonSerializer.SerializeToElement(emitted, Program.WireOptions),
                                },
                            });
                        }

                        return new SuiteBStepOutput(amount);
                    });
            });

        var app = builder.Build();
        app.MapBifrostHandlerSdk();
        await app.StartAsync();
        return new Program.RunningApp(app, new Uri(app.Urls.First()));
    }

    private static string BuildSuiteBPortableServiceJson()
    {
        var compiled = ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "bench-server-suite-b",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, Program.PoolWindow, Program.PoolWindow, 1, Program.PoolWindow)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("server-b1-sleep", 1),
                    "bench.suiteb.state",
                    "sleep-timer",
                    [
                        new NodeDefinition("sleep-timer", NodeKind.Sleep, [new EdgeDefinition(EdgeKind.Next, "next", "after-wake")], Timeout: TimeSpan.FromMilliseconds(50)),
                        new NodeDefinition("after-wake", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "done")], Function: new BindingReference("sb.afterwake", ["bench.suiteb.state"], "bench.suiteb.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
                new WorkflowDefinition(
                    new VersionedKey("server-b2-signal", 1),
                    "bench.suiteb.state",
                    "request",
                    [
                        new NodeDefinition("request", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "wait-signal")], Function: new BindingReference("sb.request", ["bench.suiteb.state"], "bench.suiteb.state")),
                        new NodeDefinition(
                            "wait-signal",
                            NodeKind.Signal,
                            [
                                new EdgeDefinition(EdgeKind.Signaled, "signaled", "apply", new BindingReference("sb.signal", ["bench.suiteb.state", "bench.suiteb.number.v1"], "bench.suiteb.state")),
                                new EdgeDefinition(EdgeKind.TimedOut, "timedout", "done"),
                            ])
                        {
                            Signal = new SignalDefinition("bench.ready", "bench.suiteb.number.v1"),
                        },
                        new NodeDefinition("apply", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "done")], Function: new BindingReference("sb.apply", ["bench.suiteb.state"], "bench.suiteb.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
                new WorkflowDefinition(
                    new VersionedKey("server-b3-tx-emit", 1),
                    "bench.suiteb.state",
                    "process",
                    [
                        new NodeDefinition("process", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "emitted")], Function: new BindingReference("sb.process", ["bench.suiteb.state"], "bench.suiteb.state")),
                        new NodeDefinition("emitted", NodeKind.End, []),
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
            throw new InvalidOperationException($"Suite B portable service compilation failed: {diags}");
        }

        return compiled.Service.PortableJson;
    }

    private static SuiteBWorkflowState ReadState(StateEnvelopeV1 envelope)
    {
        if (envelope.Payload is JsonElement el)
        {
            return el.Deserialize<SuiteBWorkflowState>(Program.WireOptions)!;
        }

        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(envelope.Payload, Program.WireOptions);
        return JsonSerializer.Deserialize<SuiteBWorkflowState>(bytes, Program.WireOptions)!;
    }

    private static SpeculativeContinuationV1 TerminalContinuation(StepContinuationContextV1 cont, SuiteBWorkflowState nextState) =>
        new()
        {
            ExpectedRunRevision = cont.ExpectedRunRevision,
            NextState = Program.MakeStateEnvelope(JsonSerializer.SerializeToElement(nextState, Program.WireOptions), "bench.suiteb.state"),
            NextNode = null,
            LoopIterations = cont.LoopIterations,
            NextDispatch = null,
        };

    private static async Task StartWorkflowOverHttp2Async(HttpClient http, string workflowName, string scope, SuiteBWorkflowState state)
    {
        var req = new ServerWorkflowStartRequest
        {
            WorkflowName = workflowName,
            WorkflowVersion = 1,
            Scope = scope,
            DeploymentId = Program.DeploymentId,
            InitialState = Program.MakeStateEnvelope(JsonSerializer.SerializeToElement(state with { Scope = scope }, Program.WireOptions), "bench.suiteb.state"),
        };
        using var httpReq = new HttpRequestMessage(HttpMethod.Post, "/bifrost/v1/workflows:start")
        {
            Version = HttpVersion.Version20,
            VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            Content = Program.JsonContent(req),
        };
        using var resp = await http.SendAsync(httpReq);
        resp.EnsureSuccessStatusCode();
    }

    private static async Task SendSignalOverHttp2Async(HttpClient http, string workflowName, string scope, string signalName, string dedupId, int payload)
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
            Content = Program.JsonContent(req),
        };
        using var resp = await http.SendAsync(httpReq);
        resp.EnsureSuccessStatusCode();
    }

    private static async Task AdmitOrderAtomicAsync(string serverConn, BifrostServerSharedDatabaseAdmission admission, int orderId, string scope)
    {
        await using var conn = new NpgsqlConnection(serverConn);
        await conn.OpenAsync();
        await using var tx = await conn.BeginTransactionAsync();
        await using (var ins = new NpgsqlCommand("INSERT INTO bench_orders(order_id, status, amount) VALUES (@id, 'created', @amt)", conn, tx))
        {
            ins.Parameters.AddWithValue("id", orderId);
            ins.Parameters.AddWithValue("amt", orderId * 10);
            await ins.ExecuteNonQueryAsync();
        }

        var req = new ServerWorkflowStartRequest
        {
            WorkflowName = "server-b3-tx-emit",
            WorkflowVersion = 1,
            Scope = scope,
            DeploymentId = Program.DeploymentId,
            InitialState = Program.MakeStateEnvelope(JsonSerializer.SerializeToElement(new SuiteBWorkflowState(orderId, Scope: scope), Program.WireOptions), "bench.suiteb.state"),
        };
        _ = await admission.AdmitWorkflowStartAsync(tx, Program.BenchTenant, req);
        await tx.CommitAsync();
    }

    private static async Task WaitUntilWaitingAsync(string harnessConn, string workflowName, string scope, TimeSpan timeout)
    {
        long start = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(start) < timeout)
        {
            await using var conn = new NpgsqlConnection(harnessConn);
            await conn.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = @wf AND scope = @sc AND status = 'Waiting'",
                conn);
            cmd.Parameters.AddWithValue("wf", workflowName);
            cmd.Parameters.AddWithValue("sc", scope);
            if (Convert.ToInt64(await cmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture) >= 1)
            {
                return;
            }

            await Task.Delay(5);
        }

        throw new TimeoutException($"Timed out waiting for {workflowName}/{scope} to enter Waiting.");
    }

    private static async Task<List<string>> ReadWaitingScopesAsync(string harnessConn, string workflowName, string scopeLike)
    {
        var list = new List<string>();
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            CommentPrefix + "SELECT scope FROM bifrost_server.workflow_run WHERE workflow_name = @wf AND status = 'Waiting' AND scope LIKE @pat",
            conn);
        cmd.Parameters.AddWithValue("wf", workflowName);
        cmd.Parameters.AddWithValue("pat", scopeLike);
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            list.Add(reader.GetString(0));
        }

        return list;
    }

    private static async Task WaitWorkflowSucceededAsync(string harnessConn, string workflowName, int expected, TimeSpan timeout)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = @wf AND status = 'Succeeded' AND lease_id IS NULL",
            conn);
        cmd.Parameters.AddWithValue("wf", workflowName);
        long start = Stopwatch.GetTimestamp();
        while (true)
        {
            long count = Convert.ToInt64(await cmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
            if (count >= expected)
            {
                long openSlots = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_slot");
                if (openSlots == 0)
                {
                    return;
                }
            }

            if (Stopwatch.GetElapsedTime(start) > timeout)
            {
                throw new TimeoutException($"Timed out waiting for {expected} succeeded {workflowName} runs (observed {count}).");
            }

            await Task.Delay(5);
        }
    }

    private static async Task VerifyServerSuiteBCensusAsync(string harnessConn, string mode, string workflowName, int warmupRuns, int measuredRuns)
    {
        long openSlots = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_slot");
        if (openSlots != 0)
        {
            throw new InvalidOperationException($"Server Suite B {mode} left {openSlots} held workflow_slot rows.");
        }

        if (mode is "signal-late" or "signal-early")
        {
            long orphan = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_signal WHERE NOT consumed");
            if (orphan != 0)
            {
                throw new InvalidOperationException($"Server Suite B {mode} left {orphan} unconsumed signal rows.");
            }
        }
        else if (mode == "tx-admit-emit")
        {
            long orders = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bench_orders");
            long emissions = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bench_order_emissions");
            if (orders != warmupRuns + measuredRuns || emissions != warmupRuns + measuredRuns)
            {
                throw new InvalidOperationException($"Server Suite B tx-admit-emit mismatch: orders={orders}, emissions={emissions}, expected={warmupRuns + measuredRuns}.");
            }
        }

        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            CommentPrefix + """
            SELECT wr.scope, wr.status, COALESCE(cp.state_envelope->'payload', cp.state_envelope->'p', cp.state_envelope)::text
            FROM bifrost_server.workflow_run wr
            LEFT JOIN LATERAL (
                SELECT wc.state_envelope
                FROM bifrost_server.workflow_checkpoint wc
                WHERE wc.run_id = wr.run_id
                ORDER BY wc.revision DESC
                LIMIT 1
            ) cp ON true
            WHERE wr.workflow_name = @wf AND wr.scope LIKE 'run-%'
            """,
            conn);
        cmd.Parameters.AddWithValue("wf", workflowName);

        int seen = 0;
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            seen++;
            string scope = reader.GetString(0);
            string status = reader.GetString(1);
            var st = JsonSerializer.Deserialize<SuiteBWorkflowState>(reader.GetString(2), Program.WireOptions)!;
            int idx = int.Parse(scope.AsSpan("run-".Length), CultureInfo.InvariantCulture);
            int expectedVal = mode switch
            {
                "sleep-timers" => (idx + 1) * 2,
                "signal-late" or "signal-early" => (idx + 10) + (100 + idx) + 1,
                "tx-admit-emit" => (idx + 1) * 100,
                _ => 0,
            };

            if (status != "Succeeded" || st.Value != expectedVal)
            {
                throw new InvalidOperationException($"Server Suite B {mode} census mismatch for {scope}: status={status}, value={st.Value}, expected={expectedVal}.");
            }
        }

        if (seen != measuredRuns)
        {
            throw new InvalidOperationException($"Server Suite B {mode} expected {measuredRuns} measured runs, saw {seen}.");
        }

        await Console.Error.WriteLineAsync($"Server Suite B census OK ({mode}): measured={seen}.");
    }

    private static double Percentile(double[] sorted, double q)
    {
        int index = Math.Clamp((int)Math.Ceiling(q * sorted.Length) - 1, 0, sorted.Length - 1);
        return sorted[index];
    }

    private static async Task ExecAsync(string connString, string sql)
    {
        await using var conn = new NpgsqlConnection(connString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<long> ScalarAsync(string connString, string sql)
    {
        await using var conn = new NpgsqlConnection(connString);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
    }
}
