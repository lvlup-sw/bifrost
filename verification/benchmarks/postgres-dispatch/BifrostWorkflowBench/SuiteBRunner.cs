using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using PostgresDispatchBench;

namespace BifrostWorkflowBench;

internal static class SuiteBRunner
{
    private const string HarnessTag = "comparison-harness";
    private const int WarmupRuns = 32;
    private const int Producers = 16;
    private const int Slots = 128;

    internal static readonly string[] SuiteBModes =
    [
        "sleep-timers",
        "signal-late",
        "signal-early",
        "approval",
        "tx-admit-emit",
    ];

    internal static bool IsSuiteBMode(string mode) =>
        string.Equals(mode, "suite-b", StringComparison.OrdinalIgnoreCase) ||
        SuiteBModes.Contains(mode, StringComparer.OrdinalIgnoreCase);

    internal static string[] ExpandModes(string modeArg) =>
        string.Equals(modeArg, "suite-b", StringComparison.OrdinalIgnoreCase)
            ? SuiteBModes
            : modeArg.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

    // A parked timer must release its slot. Signal and approval delivery must leave no pending work.
    // The transaction probe checks both rollback and the emission receipt after commit.
    internal static async Task RunBarrierProbeAsync(string hostConn)
    {
        var results = new Dictionary<string, object>(StringComparer.Ordinal);
        bool allPassed = true;
        {
            long parkedSlotsObserved = -1;
            long parkedQueueRowsObserved = -1;
            await WithSuiteBHostAsync(
                hostConn,
                "bwf_probe_b1",
                capacity: 256,
                onAfterWakeEnter: null,
                onApplyEnter: null,
                async (app, harnessConn, _) =>
                {
                    var deadline = DateTimeOffset.UtcNow.AddHours(1);
                    await StartSingleAsync(app.Services, SuiteBService.Workflows.B1SleepV1, new SleepState(0, deadline, 500, 0), "probe-sleep-0");

                    long waitStart = Stopwatch.GetTimestamp();
                    while (Stopwatch.GetElapsedTime(waitStart) < TimeSpan.FromSeconds(10))
                    {
                        long qRows = await Program.ScalarAsync(
                            harnessConn,
                            $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_queue WHERE workflow_name = 'b1-sleep' AND not_before IS NOT NULL");
                        if (qRows >= 1)
                        {
                            long held = await Program.ScalarAsync(
                                harnessConn,
                                $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_slot");
                            Volatile.Write(ref parkedQueueRowsObserved, qRows);
                            Volatile.Write(ref parkedSlotsObserved, held);
                            break;
                        }

                        await Task.Delay(5);
                    }

                    await WaitTerminalAsync(harnessConn, "b1-sleep", 1, TimeSpan.FromSeconds(30));
                });

            bool ok = Volatile.Read(ref parkedQueueRowsObserved) >= 1 && Volatile.Read(ref parkedSlotsObserved) == 0;
            allPassed &= ok;
            results["bifrost-wf-sleep-timers"] = new
            {
                step_barrier_verified = ok,
                detail = $"parked_timer_rows={Volatile.Read(ref parkedQueueRowsObserved)}, held_slots_while_sleeping={Volatile.Read(ref parkedSlotsObserved)}",
            };
        }

        {
            long consumedBeforeApply = -1;
            long orphanedSignals = -1;
            await WithSuiteBHostAsync(
                hostConn,
                "bwf_probe_b2s",
                capacity: 256,
                onAfterWakeEnter: null,
                onApplyEnter: async (harnessConn, _) =>
                {
                    long count = await Program.ScalarAsync(
                        harnessConn,
                        $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_signal_cursor WHERE workflow_name = 'b2-signal' AND status <> 'Pending'");
                    Volatile.Write(ref consumedBeforeApply, count);
                },
                async (app, harnessConn, _) =>
                {
                    var deadline = DateTimeOffset.UtcNow.AddHours(1);
                    await StartSingleAsync(app.Services, SuiteBService.Workflows.B2SignalV1, new SignalState(0, deadline, 0, 0), "probe-sig-0");
                    await WaitUntilWaitingAsync(harnessConn, "b2-signal", "probe-sig-0", TimeSpan.FromSeconds(10));
                    await SendSignalAsync(app.Services, SuiteBService.CompiledService.Digest, "b2-signal", "probe-sig-0", 77, "probe-sig-key-0");
                    await WaitTerminalAsync(harnessConn, "b2-signal", 1, TimeSpan.FromSeconds(30));
                    long orphan = await Program.ScalarAsync(
                        harnessConn,
                        $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_signal WHERE NOT consumed");
                    Volatile.Write(ref orphanedSignals, orphan);
                });

            bool ok = Volatile.Read(ref consumedBeforeApply) >= 1 && Volatile.Read(ref orphanedSignals) == 0;
            allPassed &= ok;
            results["bifrost-wf-signal-late"] = new
            {
                step_barrier_verified = ok,
                detail = $"resolved_signal_cursors_before_apply={Volatile.Read(ref consumedBeforeApply)}, orphan_mailbox_rows={Volatile.Read(ref orphanedSignals)}",
            };
            results["bifrost-wf-signal-early"] = new
            {
                step_barrier_verified = ok,
                detail = $"inherits signal mailbox barrier; orphan_mailbox_rows={Volatile.Read(ref orphanedSignals)}",
            };
        }

        {
            long decidedBeforeApply = -1;
            await WithSuiteBHostAsync(
                hostConn,
                "bwf_probe_b2a",
                capacity: 256,
                onAfterWakeEnter: null,
                onApplyEnter: async (harnessConn, _) =>
                {
                    long count = await Program.ScalarAsync(
                        harnessConn,
                        $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_approval WHERE workflow_name = 'b2-approval' AND status = 'Approved'");
                    Volatile.Write(ref decidedBeforeApply, count);
                },
                async (app, harnessConn, _) =>
                {
                    var deadline = DateTimeOffset.UtcNow.AddHours(1);
                    await StartSingleAsync(app.Services, SuiteBService.Workflows.B2ApprovalV1, new ApprovalState(0, deadline, 0, false), "probe-app-0");
                    Guid approvalId = await WaitPendingApprovalAsync(harnessConn, "b2-approval", "probe-app-0", TimeSpan.FromSeconds(10));
                    await ApproveRunAsync(app.Services, SuiteBService.CompiledService.Digest, "b2-approval", "probe-app-0", approvalId);
                    await WaitTerminalAsync(harnessConn, "b2-approval", 1, TimeSpan.FromSeconds(30));
                });

            bool ok = Volatile.Read(ref decidedBeforeApply) >= 1;
            allPassed &= ok;
            results["bifrost-wf-approval"] = new
            {
                step_barrier_verified = ok,
                detail = $"approved_rows_before_apply={Volatile.Read(ref decidedBeforeApply)}",
            };
        }

        {
            long rolledBackOrders = -1;
            long rolledBackRuns = -1;
            long committedOrders = -1;
            long emittedReceipts = -1;
            await WithSuiteBHostAsync(
                hostConn,
                "bwf_probe_b3",
                capacity: 256,
                onAfterWakeEnter: null,
                onApplyEnter: null,
                async (app, harnessConn, _) =>
                {
                    await Program.ExecAsync(
                        harnessConn,
                        $"/* {HarnessTag} */ CREATE TABLE IF NOT EXISTS bench_orders (order_id integer PRIMARY KEY, status text NOT NULL, amount integer NOT NULL)");

                    var dataSource = app.Services.GetRequiredService<NpgsqlDataSource>();
                    var deadline = DateTimeOffset.UtcNow.AddHours(1);

                    await using (var conn = await dataSource.OpenConnectionAsync())
                    await using (var tx = await conn.BeginTransactionAsync())
                    {
                        await using (var ins = new NpgsqlCommand("INSERT INTO bench_orders(order_id, status, amount) VALUES (-1, 'rolled_back', 999)", conn, tx))
                        {
                            await ins.ExecuteNonQueryAsync();
                        }

                        await using var diScope = app.Services.CreateAsyncScope();
                        var client = diScope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
                        var (_, _) = await client.StartWorkflowAsync(SuiteBService.Workflows.B3TxEmitV1, new TxEmitState(-1, deadline, 0), "probe-rollback-1", tx);
                        await tx.RollbackAsync();
                    }

                    rolledBackOrders = await Program.ScalarAsync(harnessConn, $"/* {HarnessTag} */ SELECT count(*) FROM bench_orders WHERE order_id = -1");
                    rolledBackRuns = await Program.ScalarAsync(harnessConn, $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_run WHERE scope = 'probe-rollback-1'");

                    await StartOrderAtomicAsync(app.Services, dataSource, 1, deadline, "probe-commit-1");
                    await WaitTerminalAsync(harnessConn, "b3-tx-emit", 1, TimeSpan.FromSeconds(30));

                    committedOrders = await Program.ScalarAsync(harnessConn, $"/* {HarnessTag} */ SELECT count(*) FROM bench_orders WHERE order_id = 1");
                    emittedReceipts = await Program.ScalarAsync(harnessConn, $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_emission_receipt WHERE scope = 'probe-commit-1'");
                });

            bool ok = rolledBackOrders == 0 && rolledBackRuns == 0 && committedOrders == 1 && emittedReceipts == 1;
            allPassed &= ok;
            results["bifrost-wf-tx-admit-emit"] = new
            {
                step_barrier_verified = ok,
                detail = $"rollback_orders={rolledBackOrders}, rollback_runs={rolledBackRuns}, committed_orders={committedOrders}, emission_receipts={emittedReceipts}",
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
            throw new InvalidOperationException("One or more Suite B durability barrier probes failed.");
        }
    }

    // The cell tracks timer lag separately from signal and approval latency. Sampling ends at shutdown.
    internal static async Task<string> RunCellAsync(string hostConn, string mode, int runs)
    {
        string workflowName = mode switch
        {
            "sleep-timers" => "b1-sleep",
            "signal-late" or "signal-early" => "b2-signal",
            "approval" => "b2-approval",
            "tx-admit-emit" => "b3-tx-emit",
            _ => throw new ArgumentException($"Unknown Suite B mode '{mode}'."),
        };

        string arm = $"bifrost-wf-{mode}";
        string resultRow = string.Empty;
        int capacity = Math.Max(4096, (runs + WarmupRuns) * 2);

        var scheduledWakeUtcByInput = new ConcurrentDictionary<int, long>();
        var wakeLagSamplesMs = new ConcurrentBag<double>();
        var signalSentTickByValue = new ConcurrentDictionary<int, long>();
        var wakeLatencySamplesMs = new ConcurrentBag<double>();
        bool measuring = false;

        await WithSuiteBHostAsync(
            hostConn,
            $"bwfb_{mode.Replace('-', '_')}_{runs}",
            capacity,
            onAfterWakeEnter: (_, input) =>
            {
                if (Volatile.Read(ref measuring) && scheduledWakeUtcByInput.TryRemove(input, out long schedTicks))
                {
                    double lagMs = Math.Max(0.0, (DateTimeOffset.UtcNow.UtcTicks - schedTicks) / (double)TimeSpan.TicksPerMillisecond);
                    wakeLagSamplesMs.Add(lagMs);
                }

                return Task.CompletedTask;
            },
            onApplyEnter: (_, input) =>
            {
                if (Volatile.Read(ref measuring) && signalSentTickByValue.TryRemove(input, out long sentStamp))
                {
                    wakeLatencySamplesMs.Add(Stopwatch.GetElapsedTime(sentStamp).TotalMilliseconds);
                }

                return Task.CompletedTask;
            },
            async (app, harnessConn, dbName) =>
            {
                string monitorConn = $"{hostConn};Database=postgres;Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
                if (mode == "tx-admit-emit")
                {
                    await Program.ExecAsync(
                        harnessConn,
                        $"/* {HarnessTag} */ CREATE TABLE IF NOT EXISTS bench_orders (order_id integer PRIMARY KEY, status text NOT NULL, amount integer NOT NULL)");
                }

                await ExecuteSuiteBBatchAsync(app, harnessConn, mode, "warm", WarmupRuns, warmupOffset: 1_000_000, scheduledWakeUtcByInput, signalSentTickByValue);
                await WaitTerminalAsync(harnessConn, workflowName, WarmupRuns, TimeSpan.FromMinutes(3));

                await Program.ExecAsync(harnessConn, $"/* {HarnessTag} */ VACUUM ANALYZE");
                await Task.Delay(500);
                await Program.ExecAsync(monitorConn, "CHECKPOINT");
                await Program.ExecAsync(monitorConn, "SELECT pg_stat_statements_reset()");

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
                                long held = await Program.ScalarAsync(harnessConn, $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_slot");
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
                long started = Stopwatch.GetTimestamp();
                await ExecuteSuiteBBatchAsync(app, harnessConn, mode, "run", runs, warmupOffset: 0, scheduledWakeUtcByInput, signalSentTickByValue);
                await WaitTerminalAsync(harnessConn, workflowName, WarmupRuns + runs, TimeSpan.FromMinutes(10));
                double seconds = Stopwatch.GetElapsedTime(started).TotalSeconds;
                Volatile.Write(ref measuring, false);

                await slotMonitorCts.CancelAsync();
                await slotMonitorTask;

                var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
                var after = await Program.ReadCountersAsync(monitorConn, dbName);
                await Program.TraceStatementsAsync(monitorConn, dbName, $"{arm}/{runs}");

                if (mode == "sleep-timers" && Volatile.Read(ref peakObservedSlots) > Slots)
                {
                    throw new InvalidOperationException($"Sleep slot-release invariant violated: peak active workflow_slot={peakObservedSlots} > {Slots}.");
                }

                await VerifySuiteBCensusAsync(harnessConn, mode, workflowName, WarmupRuns, runs);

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
                    $"{arm},Bifrost-workflow,{runs},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1}," +
                    $"{(after.Commits - before.Commits) / n:F4},{(after.Statements - before.Statements) / n:F3},{(after.WalBytes - before.WalBytes) / n:F1}," +
                    $"{(after.DbMs - before.DbMs) / n:F3},{(after.WalSyncs - before.WalSyncs) / n:F4}," +
                    $"{BenchCpu.MsPerJob(cpuBefore.StoreNs, cpuAfter.StoreNs, runs)},{BenchCpu.MsPerJob(cpuBefore.WorkerNs, cpuAfter.WorkerNs, runs)},{runs},{p50},{p95},{p99},{wakeLagP99}");
            });

        return resultRow;
    }

    // Late delivery waits for a pending cursor. Early delivery tests mailbox buffering immediately after admission.
    // The timestamp key matches the value passed to ApplyWork, which adds the payload or approval to runId + 10.
    private static async Task ExecuteSuiteBBatchAsync(
        IHost app,
        string harnessConn,
        string mode,
        string prefix,
        int count,
        int warmupOffset,
        ConcurrentDictionary<int, long> scheduledWakeUtcByInput,
        ConcurrentDictionary<int, long> signalSentTickByValue)
    {
        var deadline = DateTimeOffset.UtcNow.AddHours(2);
        string digest = SuiteBService.CompiledService.Digest;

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
                        scheduledWakeUtcByInput[runId + 1] = DateTimeOffset.UtcNow.AddMilliseconds(delayMs).UtcTicks;
                        await StartSingleAsync(app.Services, SuiteBService.Workflows.B1SleepV1, new SleepState(runId, deadline, delayMs, 0), $"{prefix}-{i}");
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
                        await StartSingleAsync(app.Services, SuiteBService.Workflows.B2SignalV1, new SignalState(runId, deadline, 0, 0), $"{prefix}-{i}");
                    }
                }));

                var sentScopes = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
                long waitStart = Stopwatch.GetTimestamp();
                while (sentScopes.Count < count)
                {
                    var pending = await ReadPendingSignalScopesAsync(harnessConn, $"{prefix}-%");
                    var toSend = pending.Where(s => sentScopes.TryAdd(s, 0)).ToArray();
                    if (toSend.Length > 0)
                    {
                        await Task.WhenAll(toSend.Select(async scope =>
                        {
                            int idx = int.Parse(scope.AsSpan(prefix.Length + 1), CultureInfo.InvariantCulture);
                            int runId = warmupOffset + idx;
                            int payload = 100 + idx;
                            signalSentTickByValue[(runId + 10) + payload] = Stopwatch.GetTimestamp();
                            await SendSignalAsync(app.Services, digest, "b2-signal", scope, payload, $"sig-{scope}");
                        }));
                    }
                    else
                    {
                        if (Stopwatch.GetElapsedTime(waitStart) > TimeSpan.FromMinutes(3))
                        {
                            throw new TimeoutException($"Timed out waiting for pending signal cursors ({sentScopes.Count}/{count}).");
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
                        int payload = 100 + i;
                        await StartSingleAsync(app.Services, SuiteBService.Workflows.B2SignalV1, new SignalState(runId, deadline, 0, 0), scope);
                        signalSentTickByValue[(runId + 10) + payload] = Stopwatch.GetTimestamp();
                        await SendSignalAsync(app.Services, digest, "b2-signal", scope, payload, $"sig-early-{scope}");
                    }
                }));
                break;
            }

            case "approval":
            {
                int next = -1;
                await Task.WhenAll(Enumerable.Range(0, Producers).Select(async _ =>
                {
                    for (int i = Interlocked.Increment(ref next); i < count; i = Interlocked.Increment(ref next))
                    {
                        int runId = warmupOffset + i;
                        await StartSingleAsync(app.Services, SuiteBService.Workflows.B2ApprovalV1, new ApprovalState(runId, deadline, 0, false), $"{prefix}-{i}");
                    }
                }));

                var decidedScopes = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
                long waitStart = Stopwatch.GetTimestamp();
                while (decidedScopes.Count < count)
                {
                    var pending = await ReadPendingApprovalsAsync(harnessConn, $"{prefix}-%");
                    var toDecide = pending.Where(p => decidedScopes.TryAdd(p.Scope, 0)).ToArray();
                    if (toDecide.Length > 0)
                    {
                        await Task.WhenAll(toDecide.Select(async item =>
                        {
                            int idx = int.Parse(item.Scope.AsSpan(prefix.Length + 1), CultureInfo.InvariantCulture);
                            int runId = warmupOffset + idx;
                            signalSentTickByValue[(runId + 10) + 500] = Stopwatch.GetTimestamp();
                            await ApproveRunAsync(app.Services, digest, "b2-approval", item.Scope, item.ApprovalId);
                        }));
                    }
                    else
                    {
                        if (Stopwatch.GetElapsedTime(waitStart) > TimeSpan.FromMinutes(3))
                        {
                            throw new TimeoutException($"Timed out waiting for pending approvals ({decidedScopes.Count}/{count}).");
                        }

                        await Task.Delay(5);
                    }
                }

                break;
            }

            case "tx-admit-emit":
            {
                var dataSource = app.Services.GetRequiredService<NpgsqlDataSource>();
                int next = -1;
                await Task.WhenAll(Enumerable.Range(0, Producers).Select(async _ =>
                {
                    for (int i = Interlocked.Increment(ref next); i < count; i = Interlocked.Increment(ref next))
                    {
                        int orderId = warmupOffset + i + 1;
                        await StartOrderAtomicAsync(app.Services, dataSource, orderId, deadline, $"{prefix}-{i}");
                    }
                }));
                break;
            }

            default:
                throw new ArgumentException($"Unsupported Suite B mode '{mode}'.");
        }
    }

    private static async Task WithSuiteBHostAsync(
        string hostConn,
        string dbPrefix,
        int capacity,
        Func<string, int, Task>? onAfterWakeEnter,
        Func<string, int, Task>? onApplyEnter,
        Func<IHost, string, string, Task> body)
    {
        string dbName = string.Create(CultureInfo.InvariantCulture, $"{dbPrefix}_{Environment.TickCount64}");
        string monitorConn = $"{hostConn};Database=postgres;Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
        await Program.ExecAsync(monitorConn, $"CREATE DATABASE {dbName}");
        try
        {
            string connection = $"{hostConn};Database={dbName};Application Name=bifrost-worker;Maximum Pool Size=128";
            string harnessConn = $"{hostConn};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
            await using var dataSource = NpgsqlDataSource.Create(connection);

            var graph = SuiteBService.CompiledService;
            string digest = Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(typeof(Program).Assembly.Location)));
            var bindings = new SuiteBServiceContinuationBindings(SuiteBJson.Default.Options).Activate(graph.Coordinator, digest);
            var deployment = new WorkflowDeployment
            {
                Bindings = bindings,
                Workers = [.. graph.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, digest, digest, digest, digest))],
                Settings = JsonSerializer.SerializeToElement(new { environment = "benchmark-suite-b" }),
                Capabilities = [TerminalEmission.Capability],
            };

            using var app = Host.CreateDefaultBuilder()
                .ConfigureLogging(logging => logging.ClearProviders())
                .ConfigureServices(services =>
                {
                    services.AddSingleton(dataSource);
                    services.AddScoped<IDurableWorkflowStartPolicy, Program.AllowAll>();
                    services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "bench-tenant", ActorId = "bench-producer" });
                    services.AddSingleton<IDurableResultReader>(new Program.NumberReader(digest));
                    services.AddSingleton<IWorkerEffectPlan, SuiteBEffectFreePlan>();
                    services.AddBifrostWorkflowEffects([]);
                    services.AddBifrostJournalWorkerEffectReconciliation();
                    services.AddSingleton<ITerminalOutboxEmitter>(_ => new SqlTerminalOutboxEmitter(connection));
                    services.AddWorkflowTerminalMessage(
                        SuiteBService.OrderCompletedContract.Schema,
                        SuiteBService.OrderCompletedContract.Version,
                        digest,
                        SuiteBJson.Default.OrderCompleted);

                    var limits = new SupervisorLimits
                    {
                        Budget = SuiteBService.PoolKey,
                        CpuSlots = Slots,
                        ProviderPermits = Slots,
                        SpendLimit = 10_000_000,
                        LaunchSpend = 1,
                        WaitSlots = 1,
                        ExternalWait = TimeSpan.FromMinutes(1),
                        HeartbeatLease = TimeSpan.FromSeconds(30),
                        ExecutionTimeout = TimeSpan.FromMinutes(5),
                    };
                    var routes = new DurableDispatchRoutes(
                        [graph.Dispatcher],
                        graph.Dispatcher.Jobs.Select(job =>
                            new DurableJobRoute(graph.Digest, job.Key, SuiteBService.PoolKey, new() { Pool = Slots, PerTenant = Slots })
                            {
                                Pending = new() { Pool = capacity, PerTenant = capacity },
                            }));
                    var schemas = new DurableWorkflowSchemas
                    {
                        Documents = "bench_docs",
                        Messages = "bench_messages",
                        Queues = "bench_queues",
                    };
                    var polling = new SupervisorPollingPolicy
                    {
                        Interval = TimeSpan.FromMilliseconds(10),
                        MaxOwned = Slots,
                        ScanBatch = Slots,
                    };

                    services.AddBifrost(graph, SuiteBJson.Default.Options)
                        .UsePostgres(dataSource, schemas)
                        .AddAllRoles<Program.AllowAll>(deployment, routes, limits, polling, workflow => workflow.UseWorkflowKernel = true)
                        .Bind(SuiteBService.Jobs.AfterWakeV1, async (_, input, _, _) =>
                        {
                            if (onAfterWakeEnter is not null)
                            {
                                await onAfterWakeEnter(harnessConn, input);
                            }

                            return input * 2;
                        })
                        .Bind(SuiteBService.Jobs.RequestWorkV1, (_, input, _, _) => ValueTask.FromResult(input + 10))
                        .Bind(SuiteBService.Jobs.ApplyWorkV1, async (_, input, _, _) =>
                        {
                            if (onApplyEnter is not null)
                            {
                                await onApplyEnter(harnessConn, input);
                            }

                            return input + 1;
                        })
                        .Bind(SuiteBService.Jobs.ProcessOrderV1, (_, input, _, _) => ValueTask.FromResult(input * 100));
                })
                .Build();

            await app.Services.MigrateBifrostWorkflowStorageAsync(CancellationToken.None);
            await app.StartAsync();
            try
            {
                await body(app, harnessConn, dbName);
            }
            finally
            {
                await app.StopAsync();
            }
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            if (Environment.GetEnvironmentVariable("BIFROST_BENCH_KEEP_DB") != "1")
            {
                await Program.ExecAsync(monitorConn, $"DROP DATABASE IF EXISTS {dbName} WITH (FORCE)");
            }
        }
    }

    private static async Task StartSingleAsync<TState>(
        IServiceProvider services,
        WorkflowHandle<TState> handle,
        TState state,
        string scope)
    {
        await using var diScope = services.CreateAsyncScope();
        var client = diScope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
        var result = await client.StartAsync(handle, state, scope);
        if (result is WorkflowStartResult<TState>.Rejected rejected)
        {
            throw new InvalidOperationException($"Start {scope} was rejected: {rejected.Reason}.");
        }
    }

    private static async Task StartOrderAtomicAsync(
        IServiceProvider services,
        NpgsqlDataSource dataSource,
        int orderId,
        DateTimeOffset deadline,
        string scope)
    {
        CallerTransactionCommit commit;
        await using (var conn = await dataSource.OpenConnectionAsync())
        await using (var tx = await conn.BeginTransactionAsync())
        {
            await using (var ins = new NpgsqlCommand("INSERT INTO bench_orders(order_id, status, amount) VALUES (@id, 'created', @amt)", conn, tx))
            {
                ins.Parameters.AddWithValue("id", orderId);
                ins.Parameters.AddWithValue("amt", orderId * 10);
                await ins.ExecuteNonQueryAsync();
            }

            await using var diScope = services.CreateAsyncScope();
            var client = diScope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
            var (result, stagedCommit) = await client.StartWorkflowAsync(
                SuiteBService.Workflows.B3TxEmitV1,
                new TxEmitState(orderId, deadline, 0),
                scope,
                tx);
            if (result is WorkflowStartResult.Rejected rejected)
            {
                throw new InvalidOperationException($"Atomic start {scope} was rejected: {rejected.Reason}.");
            }

            commit = stagedCommit;
            await tx.CommitAsync();
        }

        await commit.AfterCommitAsync();
    }

    private static async Task SendSignalAsync(
        IServiceProvider services,
        string graphDigest,
        string workflowName,
        string scope,
        int payload,
        string deliveryKey)
    {
        await using var diScope = services.CreateAsyncScope();
        var client = diScope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
        var identity = new WorkflowRunIdentity("bench-tenant", scope, 1, new VersionedKey(workflowName, 1), graphDigest);
        var signal = new WorkflowSignal { Name = "bench.ready", PayloadSchema = SuiteBService.NumberSchema, DeliveryKey = deliveryKey };
        _ = await client.SendSignalAsync(identity, signal, payload);
    }

    private static async Task ApproveRunAsync(
        IServiceProvider services,
        string graphDigest,
        string workflowName,
        string scope,
        Guid approvalId)
    {
        await using var diScope = services.CreateAsyncScope();
        var coordinator = diScope.ServiceProvider.GetRequiredService<DurableCoordinator>();
        var identity = new WorkflowRunIdentity("bench-tenant", scope, 1, new VersionedKey(workflowName, 1), graphDigest);
        var decision = new WorkflowApprovalDecision(Guid.NewGuid(), "bench-approver", Approved: true, new HashSet<string>(StringComparer.Ordinal) { "bench.approve" });
        _ = await coordinator.DecideApprovalAsync(identity, approvalId, decision);
    }

    private static async Task WaitUntilWaitingAsync(string harnessConn, string workflowName, string scope, TimeSpan timeout)
    {
        long start = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(start) < timeout)
        {
            await using var conn = new NpgsqlConnection(harnessConn);
            await conn.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_signal_cursor WHERE workflow_name = @wf AND scope = @sc AND status = 'Pending'",
                conn);
            cmd.Parameters.AddWithValue("wf", workflowName);
            cmd.Parameters.AddWithValue("sc", scope);
            if (Convert.ToInt64(await cmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture) >= 1)
            {
                return;
            }

            await Task.Delay(5);
        }

        throw new TimeoutException($"Timed out waiting for {workflowName}/{scope} to enter signal wait.");
    }

    private static async Task<Guid> WaitPendingApprovalAsync(string harnessConn, string workflowName, string scope, TimeSpan timeout)
    {
        long start = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(start) < timeout)
        {
            await using var conn = new NpgsqlConnection(harnessConn);
            await conn.OpenAsync();
            await using var cmd = new NpgsqlCommand(
                $"/* {HarnessTag} */ SELECT approval_id FROM bifrost_server.workflow_approval WHERE workflow_name = @wf AND scope = @sc AND status = 'Pending' LIMIT 1",
                conn);
            cmd.Parameters.AddWithValue("wf", workflowName);
            cmd.Parameters.AddWithValue("sc", scope);
            object? val = await cmd.ExecuteScalarAsync();
            if (val is Guid id)
            {
                return id;
            }

            await Task.Delay(5);
        }

        throw new TimeoutException($"Timed out waiting for {workflowName}/{scope} approval gate.");
    }

    private static async Task<List<string>> ReadPendingSignalScopesAsync(string harnessConn, string scopeLike)
    {
        var list = new List<string>();
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            $"/* {HarnessTag} */ SELECT scope FROM bifrost_server.workflow_signal_cursor WHERE status = 'Pending' AND scope LIKE @pat",
            conn);
        cmd.Parameters.AddWithValue("pat", scopeLike);
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            list.Add(reader.GetString(0));
        }

        return list;
    }

    private static async Task<List<(string Scope, Guid ApprovalId)>> ReadPendingApprovalsAsync(string harnessConn, string scopeLike)
    {
        var list = new List<(string, Guid)>();
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            $"/* {HarnessTag} */ SELECT scope, approval_id FROM bifrost_server.workflow_approval WHERE status = 'Pending' AND scope LIKE @pat",
            conn);
        cmd.Parameters.AddWithValue("pat", scopeLike);
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            list.Add((reader.GetString(0), reader.GetGuid(1)));
        }

        return list;
    }

    private static async Task WaitTerminalAsync(string harnessConn, string workflowName, int expected, TimeSpan timeout)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = @wf AND status = 'Succeeded' AND lease_id IS NULL",
            conn);
        cmd.Parameters.AddWithValue("wf", workflowName);
        long start = Stopwatch.GetTimestamp();
        while (true)
        {
            long count = Convert.ToInt64(await cmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
            if (count >= expected)
            {
                long openSlots = await Program.ScalarAsync(harnessConn, $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_slot");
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

    private static async Task VerifySuiteBCensusAsync(string harnessConn, string mode, string workflowName, int warmupRuns, int measuredRuns)
    {
        long fallbackDocs = await Program.ScalarAsync(
            harnessConn,
            $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_allocation.coordinator_record WHERE service_schema = 'bench_docs' AND record_kind = 'run'");
        if (fallbackDocs != 0)
        {
            throw new InvalidOperationException($"Suite B {mode} wrote {fallbackDocs} fallback documents instead of running on WorkflowKernel.");
        }

        long heldSlots = await Program.ScalarAsync(harnessConn, $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_slot");
        if (heldSlots != 0)
        {
            throw new InvalidOperationException($"Suite B {mode} left {heldSlots} held workflow_slot rows.");
        }

        if (mode is "signal-late" or "signal-early")
        {
            long unconsumed = await Program.ScalarAsync(harnessConn, $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_signal WHERE NOT consumed");
            if (unconsumed != 0)
            {
                throw new InvalidOperationException($"Suite B {mode} left {unconsumed} orphaned mailbox rows in workflow_signal.");
            }
        }
        else if (mode == "approval")
        {
            long pending = await Program.ScalarAsync(harnessConn, $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_approval WHERE status = 'Pending'");
            if (pending != 0)
            {
                throw new InvalidOperationException($"Suite B approval left {pending} pending approvals.");
            }
        }
        else if (mode == "tx-admit-emit")
        {
            long orders = await Program.ScalarAsync(harnessConn, $"/* {HarnessTag} */ SELECT count(*) FROM bench_orders");
            long emissions = await Program.ScalarAsync(harnessConn, $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_emission_receipt");
            if (orders != warmupRuns + measuredRuns || emissions != warmupRuns + measuredRuns)
            {
                throw new InvalidOperationException($"Suite B tx-admit-emit mismatch: orders={orders}, emissions={emissions}, expected={warmupRuns + measuredRuns}.");
            }
        }

        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            $"""
            /* {HarnessTag} */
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
            using var doc = JsonDocument.Parse(reader.GetString(2));
            var root = doc.RootElement;
            int idx = int.Parse(scope.AsSpan("run-".Length), CultureInfo.InvariantCulture);
            int value = root.TryGetProperty("value", out var vp) ? vp.GetInt32() : root.GetProperty("Value").GetInt32();
            int expectedValue = mode switch
            {
                "sleep-timers" => (idx + 1) * 2,
                "signal-late" or "signal-early" => (idx + 10) + (100 + idx) + 1,
                "approval" => (idx + 10) + 500 + 1,
                "tx-admit-emit" => (idx + 1) * 100,
                _ => 0,
            };

            if (status != "Succeeded" || value != expectedValue)
            {
                throw new InvalidOperationException($"Suite B {mode} census mismatch for {scope}: status={status}, value={value}, expected={expectedValue}.");
            }
        }

        if (seen != measuredRuns)
        {
            throw new InvalidOperationException($"Suite B {mode} census expected {measuredRuns} measured runs, saw {seen}.");
        }

        await Console.Error.WriteLineAsync($"Suite B census OK ({mode}): measured={seen}.");
    }

    private static double Percentile(double[] sorted, double q)
    {
        int index = Math.Clamp((int)Math.Ceiling(q * sorted.Length) - 1, 0, sorted.Length - 1);
        return sorted[index];
    }

    private sealed class SuiteBEffectFreePlan : IWorkerEffectPlan
    {
        public IReadOnlyCollection<WorkflowEffectIntent>? Describe(IsolatedWorkerRequest request) => [];
    }

    private sealed class SqlTerminalOutboxEmitter(string connectionString) : ITerminalOutboxEmitter
    {
        private static readonly Uri Destination = new("postgresql://bifrost/bench_outbox");

        public Uri ValidateRoute(Type messageType, string schema) => Destination;

        public async Task ConfigureTransportAsync(CancellationToken cancellationToken = default)
        {
            await using var conn = new NpgsqlConnection(connectionString);
            await conn.OpenAsync(cancellationToken);
            await using var cmd = new NpgsqlCommand(
                """
                CREATE TABLE IF NOT EXISTS bench_outbox (
                    emission_id uuid PRIMARY KEY,
                    destination text NOT NULL,
                    payload jsonb NOT NULL,
                    created_at timestamptz NOT NULL DEFAULT now()
                )
                """,
                conn);
            await cmd.ExecuteNonQueryAsync(cancellationToken);
        }

        public async Task StageInContextAsync(
            WorkflowTransactionContext context,
            IWorkflowTerminalMessage message,
            Uri expectedDestination,
            ReadOnlyMemory<byte> expectedBodyUtf8,
            CancellationToken cancellationToken = default)
        {
            await using var cmd = new NpgsqlCommand(
                "INSERT INTO bench_outbox (emission_id, destination, payload) VALUES ($1, $2, $3::jsonb) ON CONFLICT (emission_id) DO NOTHING",
                context.Transaction.Connection!,
                context.Transaction);
            cmd.Parameters.AddWithValue(message.EmissionId);
            cmd.Parameters.AddWithValue(expectedDestination.ToString());
            cmd.Parameters.AddWithValue(System.Text.Encoding.UTF8.GetString(expectedBodyUtf8.Span));
            await cmd.ExecuteNonQueryAsync(cancellationToken);
        }

        public async Task<IOutboxFlushHandle> StageInTransactionAsync(
            NpgsqlTransaction transaction,
            IWorkflowTerminalMessage message,
            Uri expectedDestination,
            ReadOnlyMemory<byte> expectedBodyUtf8,
            Func<ValueTask>? observeEnvelopeStaged = null,
            CancellationToken cancellationToken = default)
        {
            await using var cmd = new NpgsqlCommand(
                "INSERT INTO bench_outbox (emission_id, destination, payload) VALUES ($1, $2, $3::jsonb) ON CONFLICT (emission_id) DO NOTHING",
                transaction.Connection!,
                transaction);
            cmd.Parameters.AddWithValue(message.EmissionId);
            cmd.Parameters.AddWithValue(expectedDestination.ToString());
            cmd.Parameters.AddWithValue(System.Text.Encoding.UTF8.GetString(expectedBodyUtf8.Span));
            await cmd.ExecuteNonQueryAsync(cancellationToken);
            if (observeEnvelopeStaged is not null)
            {
                await observeEnvelopeStaged();
            }

            return NoOpFlushHandle.Instance;
        }

        private sealed class NoOpFlushHandle : IOutboxFlushHandle
        {
            internal static readonly NoOpFlushHandle Instance = new();

            public Task FlushAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        }
    }
}
