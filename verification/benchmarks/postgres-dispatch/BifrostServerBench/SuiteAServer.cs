using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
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

internal static class SuiteAServer
{
    private const string HarnessTag = "comparison-harness";
    private const string CommentPrefix = "/* comparison-harness */ ";
    private const int WarmupRuns = 32;
    private const int Producers = 16;

    internal static readonly string[] SuiteAModes =
    [
        "fork4",
        "branch-loop",
        "saga-0",
        "saga-retry",
        "saga-compensate",
    ];

    internal static bool IsSuiteAMode(string mode) =>
        mode is "fork4" or "branch-loop" or "saga-0" or "saga-retry" or "saga-compensate" or "suite-a";

    internal static string[] ExpandModes(string mode) =>
        string.Equals(mode, "suite-a", StringComparison.OrdinalIgnoreCase)
            ? SuiteAModes
            : [mode];

    private sealed record SuiteAWorkflowState(int RunIndex, int Value, int Iter = 0, bool Escalated = false, bool Compensated = false, string Scope = "");

    private sealed record SuiteAStepInput(int RunIndex, int Value, string Scope);

    private sealed record SuiteAStepOutput(int Value);

    internal static int ExpectedFork4Checksum(int runIndex)
    {
        int sum = 0;
        int seed = runIndex + 1;
        for (int a = 0; a < 4; a++)
        {
            sum += (seed * 4) + a + 1;
        }

        return (sum * 10) + 4;
    }

    internal static int ExpectedBranchLoopChecksum(int runIndex) =>
        (runIndex % 10) < 7
            ? 1000 + (runIndex * 10) + 2
            : 2000 + (runIndex * 10) + 5;

    // The probe reads committed fork and child state before the next step starts.
    // It also checks that retries reuse the effect scope and that compensation follows a durable reservation.
    internal static async Task RunBarrierProbeAsync(string host, string monitorConn)
    {
        var results = new Dictionary<string, object>(StringComparer.Ordinal);
        bool allPassed = true;
        {
            long armSucceededBeforeFinalize = -1;
            await WithServerSuiteAAsync(
                host,
                monitorConn,
                "bsrv_probe_a1",
                pendingCapacity: 2048,
                sagaMode: null,
                onFinalizeEnter: async harnessConn =>
                {
                    long count = await ScalarAsync(
                        harnessConn,
                        CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = 'server-fork-arm' AND status = 'Succeeded'");
                    Volatile.Write(ref armSucceededBeforeFinalize, count);
                },
                onChildStep2Enter: null,
                onReleaseEnter: null,
                onChargeAttempt: null,
                async (http, harnessConn, _) =>
                {
                    await StartWorkflowOverHttp2Async(http, "server-fork4", "probe-fork4-0", new SuiteAWorkflowState(0, 0));
                    await WaitWorkflowTerminalAsync(harnessConn, "server-fork4", 1, TimeSpan.FromMinutes(1));
                });
            bool ok = Volatile.Read(ref armSucceededBeforeFinalize) >= 4;
            allPassed &= ok;
            results["bifrost-server-wf-fork4"] = new
            {
                step_barrier_verified = ok,
                detail = $"server-fork-arm succeeded before finalize={Volatile.Read(ref armSucceededBeforeFinalize)}",
            };
        }

        {
            long childStep1Durable = -1;
            await WithServerSuiteAAsync(
                host,
                monitorConn,
                "bsrv_probe_a2",
                pendingCapacity: 2048,
                sagaMode: null,
                onFinalizeEnter: null,
                onChildStep2Enter: async harnessConn =>
                {
                    long count = await ScalarAsync(
                        harnessConn,
                        CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = 'server-esc-child' AND revision >= 2");
                    Volatile.Write(ref childStep1Durable, count);
                },
                onReleaseEnter: null,
                onChargeAttempt: null,
                async (http, harnessConn, _) =>
                {
                    await StartWorkflowOverHttp2Async(http, "server-branch-loop", "probe-bl-7", new SuiteAWorkflowState(7, 0));
                    await WaitWorkflowTerminalAsync(harnessConn, "server-branch-loop", 1, TimeSpan.FromMinutes(1));
                });
            bool ok = Volatile.Read(ref childStep1Durable) >= 1;
            allPassed &= ok;
            results["bifrost-server-wf-branch-loop"] = new
            {
                step_barrier_verified = ok,
                detail = $"server-esc-child revision>=2 before child-approve={Volatile.Read(ref childStep1Durable)}",
            };
        }

        {
            var effectScopes = new ConcurrentQueue<string>();
            await WithServerSuiteAAsync(
                host,
                monitorConn,
                "bsrv_probe_a3r",
                pendingCapacity: 2048,
                sagaMode: "saga-retry",
                onFinalizeEnter: null,
                onChildStep2Enter: null,
                onReleaseEnter: null,
                onChargeAttempt: scope => effectScopes.Enqueue(scope),
                async (http, harnessConn, _) =>
                {
                    await StartWorkflowOverHttp2Async(http, "server-saga", "probe-sagar-0", new SuiteAWorkflowState(0, 0));
                    await WaitWorkflowTerminalAsync(harnessConn, "server-saga", 1, TimeSpan.FromMinutes(1));
                });
            string[] scopes = [.. effectScopes];
            bool retryOk = scopes.Length == 2 && string.Equals(scopes[0], scopes[1], StringComparison.Ordinal);
            allPassed &= retryOk;
            results["bifrost-server-wf-saga-retry"] = new
            {
                step_barrier_verified = retryOk,
                detail = $"charge_attempts={scopes.Length}, effect_scope_reused={retryOk}",
            };

            long reserveRevision = -1;
            await WithServerSuiteAAsync(
                host,
                monitorConn,
                "bsrv_probe_a3c",
                pendingCapacity: 2048,
                sagaMode: "saga-compensate",
                onFinalizeEnter: null,
                onChildStep2Enter: null,
                onReleaseEnter: async harnessConn =>
                {
                    long count = await ScalarAsync(
                        harnessConn,
                        CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = 'server-saga' AND revision >= 2");
                    Volatile.Write(ref reserveRevision, count);
                },
                onChargeAttempt: null,
                async (http, harnessConn, _) =>
                {
                    await StartWorkflowOverHttp2Async(http, "server-saga", "probe-sagac-0", new SuiteAWorkflowState(0, 0));
                    await WaitWorkflowTerminalAsync(harnessConn, "server-saga", 1, TimeSpan.FromMinutes(1));
                });
            bool compOk = Volatile.Read(ref reserveRevision) >= 1;
            allPassed &= compOk;
            results["bifrost-server-wf-saga-compensate"] = new
            {
                step_barrier_verified = compOk,
                detail = $"server-saga revision>=2 before release-reserve={Volatile.Read(ref reserveRevision)}",
            };
            results["bifrost-server-wf-saga-0"] = new
            {
                step_barrier_verified = retryOk && compOk,
                detail = "inherits verified server saga retry and compensation durability barriers",
            };
        }

        Console.WriteLine(JsonSerializer.Serialize(new
        {
            suite = "suite-a",
            passed = allPassed,
            arms = results,
        }));
        if (!allPassed)
        {
            throw new InvalidOperationException("One or more Bifrost.Server Suite A durability barrier probes failed.");
        }
    }

    internal static async Task<string> RunCellAsync(string host, string monitorConn, string mode, int runs)
    {
        string workflowName = mode switch
        {
            "fork4" => "server-fork4",
            "branch-loop" => "server-branch-loop",
            "saga-0" or "saga-retry" or "saga-compensate" => "server-saga",
            _ => throw new ArgumentException($"Unknown server Suite A mode '{mode}'."),
        };
        string arm = $"bifrost-server-wf-{mode}";
        string? sagaMode = mode.StartsWith("saga-", StringComparison.Ordinal) ? mode : null;
        int capacity = ((WarmupRuns + runs) * 8) + 2048;
        string dbPrefix = string.Create(CultureInfo.InvariantCulture, $"bsrv_a_{mode.Replace('-', '_')}_{runs}");

        string resultRow = string.Empty;
        await WithServerSuiteAAsync(
            host,
            monitorConn,
            dbPrefix,
            capacity,
            sagaMode,
            onFinalizeEnter: null,
            onChildStep2Enter: null,
            onReleaseEnter: null,
            onChargeAttempt: null,
            async (http, harnessConn, dbName) =>
            {
                await StartBatchAsync(http, workflowName, "warm", WarmupRuns);
                await WaitWorkflowTerminalAsync(harnessConn, workflowName, WarmupRuns, TimeSpan.FromMinutes(3));

                await Program.VacuumAnalyzeAsync(harnessConn);
                await Task.Delay(TimeSpan.FromMilliseconds(1200));
                await Program.CheckpointAndResetCountersAsync(monitorConn);
                var before = await Program.ReadCountersAsync(monitorConn, dbName);
                var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);

                long startTick = Stopwatch.GetTimestamp();
                await StartBatchAsync(http, workflowName, "run", runs);
                await WaitWorkflowTerminalAsync(harnessConn, workflowName, WarmupRuns + runs, TimeSpan.FromMinutes(15));
                double seconds = Stopwatch.GetElapsedTime(startTick).TotalSeconds;

                var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
                await Task.Delay(TimeSpan.FromMilliseconds(300));
                await Program.TraceStatementsAsync(monitorConn, dbName, $"{arm}/{runs}");
                var after = await Program.ReadCountersAsync(monitorConn, dbName);

                await VerifyServerSuiteACensusAsync(harnessConn, mode, workflowName, WarmupRuns, runs);

                double n = runs;
                resultRow = string.Create(
                    CultureInfo.InvariantCulture,
                    $"{arm},Bifrost-server,{runs},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1}," +
                    $"{Math.Max(0, after.Commits - before.Commits) / n:F4},{Math.Max(0, after.Statements - before.Statements) / n:F3}," +
                    $"{Math.Max(0, after.WalBytes - before.WalBytes) / n:F1},{Math.Max(0.0, after.DbMs - before.DbMs) / n:F3}," +
                    $"{Math.Max(0, after.WalSyncs - before.WalSyncs) / n:F4}," +
                    $"{BenchCpu.MsPerJob(cpuBefore.StoreNs, cpuAfter.StoreNs, runs)},{BenchCpu.MsPerJob(cpuBefore.WorkerNs, cpuAfter.WorkerNs, runs)},{runs}");
            });

        return resultRow;
    }

    private static async Task WithServerSuiteAAsync(
        string host,
        string monitorConn,
        string dbPrefix,
        int pendingCapacity,
        string? sagaMode,
        Func<string, Task>? onFinalizeEnter,
        Func<string, Task>? onChildStep2Enter,
        Func<string, Task>? onReleaseEnter,
        Action<string>? onChargeAttempt,
        Func<HttpClient, string, string, Task> body)
    {
        string dbName = string.Create(CultureInfo.InvariantCulture, $"{dbPrefix}_{Environment.TickCount64}");
        await Program.RecreateDatabaseAsync(monitorConn, dbName);
        try
        {
            string serverConn = $"{host};Database={dbName};Application Name=bifrost-server";
            string harnessConn = $"{host};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none;Pooling=false";

            HttpClient? serverCallbackHttp = null;
            var armWaiters = new ConcurrentDictionary<string, TaskCompletionSource<int>>(StringComparer.Ordinal);
            var childWaiters = new ConcurrentDictionary<string, TaskCompletionSource<int>>(StringComparer.Ordinal);
            var chargeAttempts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);

            await using var worker = await StartSuiteAWorkerAsync(
                () => serverCallbackHttp!,
                harnessConn,
                armWaiters,
                childWaiters,
                chargeAttempts,
                sagaMode,
                onFinalizeEnter,
                onChildStep2Enter,
                onReleaseEnter,
                onChargeAttempt);
            await using var server = await Program.StartServerAsync(serverConn, pendingCapacity, keyed: false);
            using var http = Program.CreateHttp2Client(server.BaseUri);
            serverCallbackHttp = http;

            await Program.RegisterDeploymentAsync(http, worker.BaseUri);
            await body(http, harnessConn, dbName);
        }
        finally
        {
            await Program.DropDatabaseAsync(monitorConn, dbName);
        }
    }

    // A fork arm can return before its transaction commits. The parent waits for all four
    // success rows in PostgreSQL before it schedules finalization.
    private static async Task<Program.RunningApp> StartSuiteAWorkerAsync(
        Func<HttpClient> getServerHttp,
        string harnessConn,
        ConcurrentDictionary<string, TaskCompletionSource<int>> armWaiters,
        ConcurrentDictionary<string, TaskCompletionSource<int>> childWaiters,
        ConcurrentDictionary<string, int> chargeAttempts,
        string? sagaMode,
        Func<string, Task>? onFinalizeEnter,
        Func<string, Task>? onChildStep2Enter,
        Func<string, Task>? onReleaseEnter,
        Action<string>? onChargeAttempt)
    {
        string portableJson = BuildSuiteAPortableServiceJson();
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
            registry =>
            {
                registry
                    .AddPortableServiceJson(portableJson)
                    .AddWorkflowEvaluator("server-fork-arm", 1, "bench.suitea.state", 1, (item, _) =>
                    {
                        var st = ReadState(item.CurrentState!);
                        return ValueTask.FromResult(StartStepResult(item.ItemId, item.CurrentState!, "arm-exec", "sa-arm-job", new SuiteAStepInput(st.RunIndex, st.Value, st.Scope), "arm-exec", deadlineUtc));
                    })
                    .AddJobHandler<SuiteAStepInput, SuiteAStepOutput>("sa-arm-job", 1, (ctx, req, _) =>
                    {
                        int outVal = req.Value + 1;
                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState(cont.CurrentState);
                            ctx.SetSpeculativeContinuation(TerminalContinuation(cont, st with { Value = outVal }));
                        }

                        if (!string.IsNullOrEmpty(req.Scope) && armWaiters.TryRemove(req.Scope, out var tcs))
                        {
                            tcs.TrySetResult(outVal);
                        }

                        return ValueTask.FromResult(new SuiteAStepOutput(outVal));
                    })
                    .AddWorkflowEvaluator("server-fork4", 1, "bench.suitea.state", 1, (item, _) =>
                    {
                        var st = ReadState(item.CurrentState!);
                        return ValueTask.FromResult(StartStepResult(item.ItemId, item.CurrentState!, "fork-exec", "sa-fork-job", new SuiteAStepInput(st.RunIndex, st.RunIndex + 1, st.Scope), "fork-exec", deadlineUtc));
                    })
                    .AddJobHandler<SuiteAStepInput, SuiteAStepOutput>("sa-fork-job", 1, async (ctx, req, ct) =>
                    {
                        var http = getServerHttp();
                        int seed = req.RunIndex + 1;
                        string baseScope = string.IsNullOrEmpty(req.Scope) ? $"f-{req.RunIndex}" : req.Scope;
                        var armScopes = new string[4];
                        var startTasks = new Task[4];
                        var waitTasks = new Task<int>[4];
                        for (int a = 0; a < 4; a++)
                        {
                            string armScope = string.Create(CultureInfo.InvariantCulture, $"{baseScope}-arm-{a}");
                            armScopes[a] = armScope;
                            var tcs = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
                            armWaiters[armScope] = tcs;
                            waitTasks[a] = tcs.Task;
                            int armInput = (seed * 4) + a;
                            startTasks[a] = StartWorkflowOverHttp2Async(http, "server-fork-arm", armScope, new SuiteAWorkflowState(req.RunIndex, armInput, Scope: armScope));
                        }

                        await Task.WhenAll(startTasks);
                        int[] armValues = await Task.WhenAll(waitTasks);
                        await WaitNamedScopesSucceededAsync(harnessConn, "server-fork-arm", armScopes, ct);
                        int armSum = armValues[0] + armValues[1] + armValues[2] + armValues[3];

                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState(cont.CurrentState) with { Value = armSum };
                            ctx.SetSpeculativeContinuation(NextStepContinuation(
                                cont,
                                st,
                                "finalize",
                                "sa-finalize-job",
                                new SuiteAStepInput(req.RunIndex, armSum, baseScope),
                                "finalize",
                                deadlineUtc));
                        }

                        return new SuiteAStepOutput(armSum);
                    })
                    .AddJobHandler<SuiteAStepInput, SuiteAStepOutput>("sa-finalize-job", 1, async (ctx, req, _) =>
                    {
                        if (onFinalizeEnter is not null)
                        {
                            await onFinalizeEnter(harnessConn);
                        }

                        int finalVal = (req.Value * 10) + 4;
                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState(cont.CurrentState) with { Value = finalVal };
                            ctx.SetSpeculativeContinuation(TerminalContinuation(cont, st));
                        }

                        return new SuiteAStepOutput(finalVal);
                    })
                    .AddWorkflowEvaluator("server-esc-child", 1, "bench.suitea.state", 1, (item, _) =>
                    {
                        var st = ReadState(item.CurrentState!);
                        return ValueTask.FromResult(StartStepResult(item.ItemId, item.CurrentState!, "child-audit", "sa-child-job", new SuiteAStepInput(st.RunIndex, st.Value, st.Scope), "child-audit", deadlineUtc));
                    })
                    .AddJobHandler<SuiteAStepInput, SuiteAStepOutput>("sa-child-job", 1, async (ctx, req, _) =>
                    {
                        int nextVal = req.Value + 1;
                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState(cont.CurrentState) with { Value = nextVal };
                            if (string.Equals(cont.CurrentNode, "child-audit", StringComparison.Ordinal))
                            {
                                ctx.SetSpeculativeContinuation(NextStepContinuation(
                                    cont,
                                    st,
                                    "child-approve",
                                    "sa-child-job",
                                    new SuiteAStepInput(req.RunIndex, nextVal, req.Scope),
                                    "child-approve",
                                    deadlineUtc));
                            }
                            else
                            {
                                if (onChildStep2Enter is not null)
                                {
                                    await onChildStep2Enter(harnessConn);
                                }

                                ctx.SetSpeculativeContinuation(TerminalContinuation(cont, st));
                                if (!string.IsNullOrEmpty(req.Scope) && childWaiters.TryRemove(req.Scope, out var tcs))
                                {
                                    tcs.TrySetResult(nextVal);
                                }
                            }
                        }

                        return new SuiteAStepOutput(nextVal);
                    })
                    .AddWorkflowEvaluator("server-branch-loop", 1, "bench.suitea.state", 1, (item, _) =>
                    {
                        var st = ReadState(item.CurrentState!);
                        bool escalated = (st.RunIndex % 10) >= 7;
                        int baseVal = escalated ? 2000 + (st.RunIndex * 10) : 1000 + (st.RunIndex * 10);
                        var nextSt = st with { Value = baseVal, Iter = 0, Escalated = escalated };
                        string firstNode = escalated ? "esc-step" : "std-step";
                        return ValueTask.FromResult(StartStepResult(
                            item.ItemId,
                            Program.MakeStateEnvelope(JsonSerializer.SerializeToElement(nextSt, Program.WireOptions), "bench.suitea.state"),
                            firstNode,
                            "sa-loop-job",
                            new SuiteAStepInput(st.RunIndex, baseVal, st.Scope),
                            $"{firstNode}-0",
                            deadlineUtc));
                    })
                    .AddJobHandler<SuiteAStepInput, SuiteAStepOutput>("sa-loop-job", 1, async (ctx, req, ct) =>
                    {
                        int nextVal = req.Value + 1;
                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState(cont.CurrentState);
                            int nextIter = st.Iter + 1;
                            var nextSt = st with { Iter = nextIter, Value = nextVal };
                            var loops = new Dictionary<string, int>(cont.LoopIterations, StringComparer.Ordinal)
                            {
                                [st.Escalated ? "esc-loop" : "std-loop"] = nextIter,
                            };

                            if (!st.Escalated)
                            {
                                if (nextIter < 2)
                                {
                                    ctx.SetSpeculativeContinuation(NextStepContinuation(
                                        cont,
                                        nextSt,
                                        "std-step",
                                        "sa-loop-job",
                                        new SuiteAStepInput(req.RunIndex, nextVal, req.Scope),
                                        $"std-step-{nextIter}",
                                        deadlineUtc,
                                        loops));
                                }
                                else
                                {
                                    ctx.SetSpeculativeContinuation(TerminalContinuation(cont, nextSt, loops));
                                }
                            }
                            else
                            {
                                if (nextIter < 3)
                                {
                                    ctx.SetSpeculativeContinuation(NextStepContinuation(
                                        cont,
                                        nextSt,
                                        "esc-step",
                                        "sa-loop-job",
                                        new SuiteAStepInput(req.RunIndex, nextVal, req.Scope),
                                        $"esc-step-{nextIter}",
                                        deadlineUtc,
                                        loops));
                                }
                                else
                                {
                                    string childScope = $"{req.Scope}-child";
                                    var tcs = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
                                    childWaiters[childScope] = tcs;
                                    await StartWorkflowOverHttp2Async(getServerHttp(), "server-esc-child", childScope, new SuiteAWorkflowState(req.RunIndex, nextVal, Scope: childScope));
                                    int childFinal = await tcs.Task;
                                    await WaitNamedScopesSucceededAsync(harnessConn, "server-esc-child", [childScope], ct);
                                    nextVal = childFinal;
                                    ctx.SetSpeculativeContinuation(TerminalContinuation(cont, nextSt with { Value = childFinal }, loops));
                                }
                            }
                        }

                        return new SuiteAStepOutput(nextVal);
                    })
                    .AddWorkflowEvaluator("server-saga", 1, "bench.suitea.state", 1, (item, _) =>
                    {
                        var st = ReadState(item.CurrentState!);
                        if (item.EvaluateKind == BindingEvaluateKindV1.WorkflowStart)
                        {
                            return ValueTask.FromResult(StartStepResult(
                                item.ItemId,
                                item.CurrentState!,
                                "reserve",
                                "sa-reserve-job",
                                new SuiteAStepInput(st.RunIndex, st.RunIndex, st.Scope),
                                "reserve",
                                deadlineUtc));
                        }

                        if (item.EvaluateKind == BindingEvaluateKindV1.FailureOrCompensation)
                        {
                            return ValueTask.FromResult(new BindingEvaluateResultV1
                            {
                                ItemId = item.ItemId,
                                Succeeded = true,
                                Continuation = new SpeculativeContinuationV1
                                {
                                    ExpectedRunRevision = item.ExpectedRunRevision ?? 2,
                                    NextState = item.CurrentState!,
                                    NextNode = "release-reserve",
                                    LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                                    NextDispatch = new StagedDispatchIntentV1
                                    {
                                        JobName = "sa-release-job",
                                        JobVersion = 1,
                                        Request = new SuiteAStepInput(st.RunIndex, st.RunIndex, st.Scope),
                                        RequestSchemaId = "bench.suitea.req",
                                        OperationKey = "release-reserve",
                                        DeadlineUtc = deadlineUtc,
                                    },
                                },
                            });
                        }

                        return ValueTask.FromResult(new BindingEvaluateResultV1 { ItemId = item.ItemId, Succeeded = false });
                    })
                    .AddJobHandler<SuiteAStepInput, SuiteAStepOutput>("sa-reserve-job", 1, (ctx, req, _) =>
                    {
                        int outVal = 1000 + req.RunIndex;
                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState(cont.CurrentState) with { Value = outVal };
                            ctx.SetSpeculativeContinuation(NextStepContinuation(
                                cont,
                                st,
                                "charge",
                                "sa-charge-job",
                                new SuiteAStepInput(req.RunIndex, outVal, req.Scope),
                                "charge",
                                deadlineUtc));
                        }

                        return ValueTask.FromResult(new SuiteAStepOutput(outVal));
                    })
                    .AddJobHandler<SuiteAStepInput, SuiteAStepOutput>("sa-charge-job", 1, (ctx, req, _) =>
                    {
                        onChargeAttempt?.Invoke(ctx.EffectScope);
                        int attempt = chargeAttempts.AddOrUpdate(ctx.EffectScope, 1, static (_, c) => c + 1);
                        if (string.Equals(sagaMode, "saga-retry", StringComparison.Ordinal) &&
                            (req.RunIndex % 10) == 0 &&
                            attempt == 1)
                        {
                            throw new InvalidOperationException("transient-charge-failure");
                        }

                        if (string.Equals(sagaMode, "saga-compensate", StringComparison.Ordinal) &&
                            (req.RunIndex % 10) == 0)
                        {
                            throw new InvalidOperationException("terminal-charge-declined");
                        }

                        int outVal = 2000 + req.RunIndex;
                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState(cont.CurrentState) with { Value = outVal };
                            ctx.SetSpeculativeContinuation(NextStepContinuation(
                                cont,
                                st,
                                "fulfill",
                                "sa-fulfill-job",
                                new SuiteAStepInput(req.RunIndex, outVal, req.Scope),
                                "fulfill",
                                deadlineUtc));
                        }

                        return ValueTask.FromResult(new SuiteAStepOutput(outVal));
                    })
                    .AddJobHandler<SuiteAStepInput, SuiteAStepOutput>("sa-fulfill-job", 1, (ctx, req, _) =>
                    {
                        int outVal = 3000 + req.RunIndex;
                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState(cont.CurrentState) with { Value = outVal };
                            ctx.SetSpeculativeContinuation(TerminalContinuation(cont, st));
                        }

                        return ValueTask.FromResult(new SuiteAStepOutput(outVal));
                    })
                    .AddJobHandler<SuiteAStepInput, SuiteAStepOutput>("sa-release-job", 1, async (ctx, req, _) =>
                    {
                        if (onReleaseEnter is not null)
                        {
                            await onReleaseEnter(harnessConn);
                        }

                        int outVal = -(1000 + req.RunIndex);
                        if (ctx.ContinuationContext is { } cont)
                        {
                            var st = ReadState(cont.CurrentState) with { Value = outVal, Compensated = true };
                            ctx.SetSpeculativeContinuation(TerminalContinuation(cont, st));
                        }

                        return new SuiteAStepOutput(outVal);
                    });
            });

        var app = builder.Build();
        app.MapBifrostHandlerSdk();
        await app.StartAsync();
        return new Program.RunningApp(app, new Uri(app.Urls.First()));
    }

    private static SuiteAWorkflowState ReadState(StateEnvelopeV1 envelope) =>
        envelope.Payload is JsonElement el
            ? JsonSerializer.Deserialize<SuiteAWorkflowState>(el.GetRawText(), Program.WireOptions)!
            : new SuiteAWorkflowState(0, 0);

    private static BindingEvaluateResultV1 StartStepResult(
        string itemId,
        StateEnvelopeV1 state,
        string nextNode,
        string jobName,
        SuiteAStepInput request,
        string opKey,
        string deadlineUtc) =>
        new()
        {
            ItemId = itemId,
            Succeeded = true,
            Continuation = new SpeculativeContinuationV1
            {
                ExpectedRunRevision = 0,
                NextState = state,
                NextNode = nextNode,
                LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                NextDispatch = new StagedDispatchIntentV1
                {
                    JobName = jobName,
                    JobVersion = 1,
                    Request = request,
                    RequestSchemaId = "bench.suitea.req",
                    OperationKey = opKey,
                    DeadlineUtc = deadlineUtc,
                },
            },
        };

    private static SpeculativeContinuationV1 NextStepContinuation(
        StepContinuationContextV1 cont,
        SuiteAWorkflowState nextState,
        string nextNode,
        string jobName,
        SuiteAStepInput request,
        string opKey,
        string deadlineUtc,
        IReadOnlyDictionary<string, int>? loops = null) =>
        new()
        {
            ExpectedRunRevision = cont.ExpectedRunRevision,
            NextState = Program.MakeStateEnvelope(JsonSerializer.SerializeToElement(nextState, Program.WireOptions), "bench.suitea.state"),
            NextNode = nextNode,
            LoopIterations = loops ?? cont.LoopIterations,
            NextDispatch = new StagedDispatchIntentV1
            {
                JobName = jobName,
                JobVersion = 1,
                Request = request,
                RequestSchemaId = "bench.suitea.req",
                OperationKey = opKey,
                DeadlineUtc = deadlineUtc,
            },
        };

    private static SpeculativeContinuationV1 TerminalContinuation(
        StepContinuationContextV1 cont,
        SuiteAWorkflowState nextState,
        IReadOnlyDictionary<string, int>? loops = null) =>
        new()
        {
            ExpectedRunRevision = cont.ExpectedRunRevision,
            NextState = Program.MakeStateEnvelope(JsonSerializer.SerializeToElement(nextState, Program.WireOptions), "bench.suitea.state"),
            NextNode = null,
            LoopIterations = loops ?? cont.LoopIterations,
            NextDispatch = null,
        };

    private static async Task StartWorkflowOverHttp2Async(HttpClient http, string workflowName, string scope, SuiteAWorkflowState state)
    {
        var req = new ServerWorkflowStartRequest
        {
            WorkflowName = workflowName,
            WorkflowVersion = 1,
            Scope = scope,
            DeploymentId = Program.DeploymentId,
            InitialState = Program.MakeStateEnvelope(JsonSerializer.SerializeToElement(state with { Scope = scope }, Program.WireOptions), "bench.suitea.state"),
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

    private static async Task StartBatchAsync(HttpClient http, string workflowName, string prefix, int count)
    {
        int next = -1;
        await Task.WhenAll(Enumerable.Range(0, Producers).Select(async _ =>
        {
            for (int i = Interlocked.Increment(ref next); i < count; i = Interlocked.Increment(ref next))
            {
                string scope = string.Create(CultureInfo.InvariantCulture, $"{prefix}-{i}");
                await StartWorkflowOverHttp2Async(http, workflowName, scope, new SuiteAWorkflowState(i, 0));
            }
        }));
    }

    private static async Task WaitWorkflowTerminalAsync(string harnessConn, string workflowName, int expected, TimeSpan timeout)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = @wf AND status IN ('Succeeded', 'Failed') AND lease_id IS NULL",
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
                throw new TimeoutException($"Timed out waiting for {expected} terminal {workflowName} runs (observed {count}).");
            }

            await Task.Delay(5);
        }
    }

    private static async Task WaitNamedScopesSucceededAsync(string harnessConn, string workflowName, string[] scopes, CancellationToken ct)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = @wf AND scope = ANY(@scopes) AND status = 'Succeeded' AND lease_id IS NULL",
            conn);
        cmd.Parameters.AddWithValue("wf", workflowName);
        cmd.Parameters.AddWithValue("scopes", scopes);
        while (true)
        {
            long done = Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
            if (done >= scopes.Length)
            {
                return;
            }

            await Task.Delay(2, ct);
        }
    }

    private static async Task VerifyServerSuiteACensusAsync(string harnessConn, string mode, string workflowName, int warmupRuns, int measuredRuns)
    {
        long openSlots = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_slot");
        if (openSlots != 0)
        {
            throw new InvalidOperationException($"Server Suite A {mode} left {openSlots} held workflow_slot rows.");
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
        int compensatedCount = 0;
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            seen++;
            string scope = reader.GetString(0);
            string status = reader.GetString(1);
            var st = JsonSerializer.Deserialize<SuiteAWorkflowState>(reader.GetString(2), Program.WireOptions)!;
            int runIndex = int.Parse(scope.AsSpan("run-".Length), CultureInfo.InvariantCulture);

            switch (mode)
            {
                case "fork4":
                    int expectedFork = ExpectedFork4Checksum(runIndex);
                    if (status != "Succeeded" || st.Value != expectedFork)
                    {
                        throw new InvalidOperationException($"Server fork4 mismatch for {scope}: status={status}, value={st.Value}, expected={expectedFork}.");
                    }

                    break;

                case "branch-loop":
                    int expectedBl = ExpectedBranchLoopChecksum(runIndex);
                    if (status != "Succeeded" || st.Value != expectedBl)
                    {
                        throw new InvalidOperationException($"Server branch-loop mismatch for {scope}: status={status}, value={st.Value}, expected={expectedBl}.");
                    }

                    break;

                case "saga-0":
                case "saga-retry":
                    if (status != "Succeeded" || st.Value != 3000 + runIndex)
                    {
                        throw new InvalidOperationException($"Server {mode} mismatch for {scope}: status={status}, value={st.Value}.");
                    }

                    break;

                case "saga-compensate":
                    bool shouldCompensate = (runIndex % 10) == 0;
                    if (shouldCompensate)
                    {
                        if (status != "Succeeded" || !st.Compensated || st.Value != -(1000 + runIndex))
                        {
                            throw new InvalidOperationException($"Server saga-compensate mismatch for {scope}: status={status}, comp={st.Compensated}, value={st.Value}.");
                        }

                        compensatedCount++;
                    }
                    else if (status != "Succeeded" || st.Value != 3000 + runIndex)
                    {
                        throw new InvalidOperationException($"Server saga-compensate healthy mismatch for {scope}: status={status}, value={st.Value}.");
                    }

                    break;
            }
        }

        if (seen != measuredRuns)
        {
            throw new InvalidOperationException($"Server Suite A {mode} census expected {measuredRuns} runs, saw {seen}.");
        }

        if (mode == "fork4")
        {
            long arms = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = 'server-fork-arm' AND status = 'Succeeded'");
            if (arms != (warmupRuns + measuredRuns) * 4L)
            {
                throw new InvalidOperationException($"Expected {(warmupRuns + measuredRuns) * 4} arm runs, saw {arms}.");
            }
        }
        else if (mode == "branch-loop")
        {
            long expectedEsc = Enumerable.Range(0, warmupRuns).Count(i => (i % 10) >= 7)
                + Enumerable.Range(0, measuredRuns).Count(i => (i % 10) >= 7);
            long children = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = 'server-esc-child' AND status = 'Succeeded'");
            if (children != expectedEsc)
            {
                throw new InvalidOperationException($"Expected {expectedEsc} escalation-child runs, saw {children}.");
            }
        }
        else if (mode == "saga-compensate")
        {
            int expectedComp = Enumerable.Range(0, measuredRuns).Count(i => (i % 10) == 0);
            if (compensatedCount != expectedComp)
            {
                throw new InvalidOperationException($"Expected {expectedComp} compensated runs, saw {compensatedCount}.");
            }
        }

        await Console.Error.WriteLineAsync($"Server Suite A census OK ({mode}): measured={seen}, compensated={compensatedCount}.");
    }

    private static async Task<long> ScalarAsync(string connStr, string sql)
    {
        await using var conn = new NpgsqlConnection(connStr);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
    }

    private static string BuildSuiteAPortableServiceJson() =>
        ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "bench-server-suite-a",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, Program.PoolWindow, Program.PoolWindow, 1, Program.PoolWindow)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey("server-fork-arm", 1),
                    "bench.suitea.state",
                    "arm-exec",
                    [
                        new NodeDefinition("arm-exec", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "done")], Function: new BindingReference("sa.arm", ["bench.suitea.state"], "bench.suitea.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
                new WorkflowDefinition(
                    new VersionedKey("server-fork4", 1),
                    "bench.suitea.state",
                    "fork-exec",
                    [
                        new NodeDefinition("fork-exec", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "finalize")], Function: new BindingReference("sa.fork", ["bench.suitea.state"], "bench.suitea.state")),
                        new NodeDefinition("finalize", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "done")], Function: new BindingReference("sa.fin", ["bench.suitea.state"], "bench.suitea.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
                new WorkflowDefinition(
                    new VersionedKey("server-esc-child", 1),
                    "bench.suitea.state",
                    "child-audit",
                    [
                        new NodeDefinition("child-audit", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "child-approve")], Function: new BindingReference("sa.c1", ["bench.suitea.state"], "bench.suitea.state")),
                        new NodeDefinition("child-approve", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "done")], Function: new BindingReference("sa.c2", ["bench.suitea.state"], "bench.suitea.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
                new WorkflowDefinition(
                    new VersionedKey("server-branch-loop", 1),
                    "bench.suitea.state",
                    "std-step",
                    [
                        new NodeDefinition("std-step", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "esc-step")], Function: new BindingReference("sa.std", ["bench.suitea.state"], "bench.suitea.state")),
                        new NodeDefinition("esc-step", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "done")], Function: new BindingReference("sa.esc", ["bench.suitea.state"], "bench.suitea.state")),
                        new NodeDefinition("done", NodeKind.End, []),
                    ]),
                new WorkflowDefinition(
                    new VersionedKey("server-saga", 1),
                    "bench.suitea.state",
                    "reserve",
                    [
                        new NodeDefinition("reserve", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "charge")], Function: new BindingReference("sa.res", ["bench.suitea.state"], "bench.suitea.state")),
                        new NodeDefinition("charge", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "fulfill")], Function: new BindingReference("sa.chg", ["bench.suitea.state"], "bench.suitea.state")),
                        new NodeDefinition("fulfill", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "release-reserve")], Function: new BindingReference("sa.ful", ["bench.suitea.state"], "bench.suitea.state")),
                        new NodeDefinition("release-reserve", NodeKind.Step, [new EdgeDefinition(EdgeKind.Next, "next", "done")], Function: new BindingReference("sa.rel", ["bench.suitea.state"], "bench.suitea.state")),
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
}
