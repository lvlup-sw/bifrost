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

internal static class SuiteARunner
{
    private const string HarnessTag = "comparison-harness";
    private const int WarmupRuns = 32;
    private const int Producers = 16;
    private const int Slots = 128;

    internal static readonly string[] SuiteAModes =
    [
        "fork4",
        "branch-loop",
        "saga-0",
        "saga-retry",
        "saga-compensate",
    ];

    internal static bool IsSuiteAMode(string mode) =>
        mode is "fork4" or "fork8" or "branch-loop" or "saga-0" or "saga-retry" or "saga-compensate" or "suite-a";

    internal static string[] ExpandModes(string modeArg) =>
        string.Equals(modeArg, "suite-a", StringComparison.OrdinalIgnoreCase)
            ? SuiteAModes
            : modeArg.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

    // The probe checks the completed join before finalization and the first child commit before approval.
    // The saga cases check effect identity across retries and the reservation ledger before compensation.
    internal static async Task RunBarrierProbeAsync(string hostConn)
    {
        var results = new Dictionary<string, object>(StringComparer.Ordinal);
        bool allPassed = true;
        {
            long joinBarrierCount = -1;
            await WithSuiteAHostAsync(
                hostConn,
                "bwf_probe_a1",
                capacity: 256,
                armCount: 4,
                sagaMode: null,
                onFinalizeEnter: async harnessConn =>
                {
                    long count = await Program.ScalarAsync(
                        harnessConn,
                        $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_join_barrier WHERE joined = true AND remaining_arms = 0 AND total_arms = 4");
                    Volatile.Write(ref joinBarrierCount, count);
                },
                onChildStep2Enter: null,
                onReleaseEnter: null,
                onChargeAttempt: null,
                async (app, harnessConn, _) =>
                {
                    var deadline = DateTimeOffset.UtcNow.AddHours(1);
                    await StartSingleAsync(app.Services, SuiteAService.Workflows.Fork4V1, new ForkState(0, deadline, 0), "probe-fork4-0");
                    await WaitTerminalAsync(harnessConn, "fork4", 1, TimeSpan.FromSeconds(30));
                });
            bool ok = Volatile.Read(ref joinBarrierCount) >= 1;
            allPassed &= ok;
            results["bifrost-wf-fork4"] = new
            {
                step_barrier_verified = ok,
                detail = $"joined workflow_join_barrier rows before finalize={Volatile.Read(ref joinBarrierCount)}",
            };
        }

        {
            long childStep1Durable = -1;
            await WithSuiteAHostAsync(
                hostConn,
                "bwf_probe_a2",
                capacity: 256,
                armCount: 4,
                sagaMode: null,
                onFinalizeEnter: null,
                onChildStep2Enter: async harnessConn =>
                {
                    long count = await Program.ScalarAsync(
                        harnessConn,
                        $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = 'escalation-child' AND revision >= 2");
                    Volatile.Write(ref childStep1Durable, count);
                },
                onReleaseEnter: null,
                onChargeAttempt: null,
                async (app, harnessConn, _) =>
                {
                    var deadline = DateTimeOffset.UtcNow.AddHours(1);
                    await StartSingleAsync(app.Services, SuiteAService.Workflows.BranchLoopV1, new BranchLoopState(7, deadline, 0, 0, false), "probe-bl-7");
                    await WaitTerminalAsync(harnessConn, "branch-loop", 1, TimeSpan.FromSeconds(30));
                });
            bool ok = Volatile.Read(ref childStep1Durable) >= 1;
            allPassed &= ok;
            results["bifrost-wf-branch-loop"] = new
            {
                step_barrier_verified = ok,
                detail = $"escalation-child revision>=2 before child-approve={Volatile.Read(ref childStep1Durable)}",
            };
        }

        {
            var chargeEffects = new ConcurrentQueue<Guid>();
            await WithSuiteAHostAsync(
                hostConn,
                "bwf_probe_a3r",
                capacity: 256,
                armCount: 4,
                sagaMode: "saga-retry",
                onFinalizeEnter: null,
                onChildStep2Enter: null,
                onReleaseEnter: null,
                onChargeAttempt: ctx => chargeEffects.Enqueue(ctx.EffectId),
                async (app, harnessConn, _) =>
                {
                    var deadline = DateTimeOffset.UtcNow.AddHours(1);
                    await StartSingleAsync(app.Services, SuiteAService.Workflows.SagaV1, new SagaState(0, deadline, 0, false, false), "probe-sagar-0");
                    await WaitTerminalAsync(harnessConn, "saga", 1, TimeSpan.FromSeconds(30));
                });
            Guid[] effects = [.. chargeEffects];
            bool retryOk = effects.Length == 2 && effects[0] == effects[1];
            allPassed &= retryOk;
            results["bifrost-wf-saga-retry"] = new
            {
                step_barrier_verified = retryOk,
                detail = $"charge_attempts={effects.Length}, effect_id_reused={retryOk}",
            };

            long ledgerDurable = -1;
            await WithSuiteAHostAsync(
                hostConn,
                "bwf_probe_a3c",
                capacity: 256,
                armCount: 4,
                sagaMode: "saga-compensate",
                onFinalizeEnter: null,
                onChildStep2Enter: null,
                onReleaseEnter: async harnessConn =>
                {
                    long count = await Program.ScalarAsync(
                        harnessConn,
                        $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_compensation_ledger WHERE node_key = 'reserve'");
                    Volatile.Write(ref ledgerDurable, count);
                },
                onChargeAttempt: null,
                async (app, harnessConn, _) =>
                {
                    var deadline = DateTimeOffset.UtcNow.AddHours(1);
                    await StartSingleAsync(app.Services, SuiteAService.Workflows.SagaV1, new SagaState(0, deadline, 0, false, false), "probe-sagac-0");
                    await WaitTerminalAsync(harnessConn, "saga", 1, TimeSpan.FromSeconds(30));
                });
            bool compOk = Volatile.Read(ref ledgerDurable) >= 1;
            allPassed &= compOk;
            results["bifrost-wf-saga-compensate"] = new
            {
                step_barrier_verified = compOk,
                detail = $"reserve compensation ledger rows before release-reserve={Volatile.Read(ref ledgerDurable)}",
            };
            results["bifrost-wf-saga-0"] = new
            {
                step_barrier_verified = retryOk && compOk,
                detail = "inherits verified saga retry and compensation durability barriers",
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
            throw new InvalidOperationException("One or more Suite A durability barrier probes failed.");
        }
    }

    internal static async Task<string> RunCellAsync(string hostConn, string mode, int runs)
    {
        int armCount = mode == "fork8" ? 8 : 4;
        string workflowName = mode switch
        {
            "fork4" => "fork4",
            "fork8" => "fork8",
            "branch-loop" => "branch-loop",
            "saga-0" or "saga-retry" or "saga-compensate" => "saga",
            _ => throw new ArgumentException($"Unknown Suite A mode '{mode}'."),
        };
        string arm = $"bifrost-wf-{mode}";
        string? sagaMode = mode.StartsWith("saga-", StringComparison.Ordinal) ? mode : null;
        int capacity = ((WarmupRuns + runs) * (armCount + 4)) + 1024;
        string dbPrefix = string.Create(CultureInfo.InvariantCulture, $"bwf_a_{mode.Replace('-', '_')}_{runs}");

        string resultRow = string.Empty;
        await WithSuiteAHostAsync(
            hostConn,
            dbPrefix,
            capacity,
            armCount,
            sagaMode,
            onFinalizeEnter: null,
            onChildStep2Enter: null,
            onReleaseEnter: null,
            onChargeAttempt: null,
            async (app, harnessConn, dbName) =>
            {
                string monitorConn = $"{hostConn};Database=postgres;Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
                await StartSuiteABatchAsync(app.Services, mode, "warm", WarmupRuns);
                await WaitTerminalAsync(harnessConn, workflowName, WarmupRuns, TimeSpan.FromMinutes(3));
                await Program.ExecAsync(harnessConn, "VACUUM ANALYZE");
                await Task.Delay(TimeSpan.FromMilliseconds(1200));
                await Program.ExecAsync(monitorConn, "CHECKPOINT");
                await Program.ExecAsync(monitorConn, "SELECT pg_stat_statements_reset()");

                var before = await Program.ReadCountersAsync(monitorConn, dbName);
                var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);

                long start = Stopwatch.GetTimestamp();
                await StartSuiteABatchAsync(app.Services, mode, "run", runs);
                await WaitTerminalAsync(harnessConn, workflowName, WarmupRuns + runs, TimeSpan.FromMinutes(15));
                double seconds = Stopwatch.GetElapsedTime(start).TotalSeconds;

                var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
                var after = await Program.ReadCountersAsync(monitorConn, dbName);
                await Program.TraceStatementsAsync(monitorConn, dbName, $"{arm}/{runs}");

                await VerifySuiteACensusAsync(harnessConn, mode, workflowName, WarmupRuns, runs, armCount);

                double n = runs;
                resultRow = string.Create(
                    CultureInfo.InvariantCulture,
                    $"{arm},Bifrost-workflow,{runs},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1}," +
                    $"{(after.Commits - before.Commits) / n:F4},{(after.Statements - before.Statements) / n:F3},{(after.WalBytes - before.WalBytes) / n:F1}," +
                    $"{(after.DbMs - before.DbMs) / n:F3},{(after.WalSyncs - before.WalSyncs) / n:F4}," +
                    $"{BenchCpu.MsPerJob(cpuBefore.StoreNs, cpuAfter.StoreNs, runs)},{BenchCpu.MsPerJob(cpuBefore.WorkerNs, cpuAfter.WorkerNs, runs)},{runs}");
            });

        return resultRow;
    }

    private static async Task WithSuiteAHostAsync(
        string hostConn,
        string dbPrefix,
        int capacity,
        int armCount,
        string? sagaMode,
        Func<string, Task>? onFinalizeEnter,
        Func<string, Task>? onChildStep2Enter,
        Func<string, Task>? onReleaseEnter,
        Action<JobAttemptContext>? onChargeAttempt,
        Func<IHost, string, string, Task> body)
    {
        string dbName = string.Create(CultureInfo.InvariantCulture, $"{dbPrefix}_{Environment.TickCount64}");
        string monitorConn = $"{hostConn};Database=postgres;Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
        await Program.ExecAsync(monitorConn, $"CREATE DATABASE {dbName}");
        try
        {
            string connection = $"{hostConn};Database={dbName};Application Name=bifrost-worker";
            string harnessConn = $"{hostConn};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";

            var graph = SuiteAService.CompiledService;
            string digest = Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(typeof(Program).Assembly.Location)));
            var bindings = new SuiteAServiceContinuationBindings(SuiteAJson.Default.Options).Activate(graph.Coordinator, digest);
            var deployment = new WorkflowDeployment
            {
                Bindings = bindings,
                Workers = [.. graph.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, digest, digest, digest, digest))],
                Settings = JsonSerializer.SerializeToElement(new { environment = "benchmark-suite-a" }),
                Capabilities = [],
            };

            var chargeAttempts = new ConcurrentDictionary<Guid, int>();
            int childStepCalls = 0;

            using var app = Host.CreateDefaultBuilder()
                .ConfigureLogging(logging => logging.ClearProviders())
                .ConfigureServices(services =>
                {
                    services.AddScoped<IDurableWorkflowStartPolicy, Program.AllowAll>();
                    services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "bench-tenant", ActorId = "bench-producer" });
                    services.AddSingleton<IDurableResultReader>(new Program.NumberReader(digest));
                    services.AddSingleton<IWorkerEffectPlan, SuiteAEffectFreePlan>();
                    services.AddBifrostWorkflowEffects([]);
                    services.AddBifrostJournalWorkerEffectReconciliation();
                    services.AddSingleton<IDurableCompensationEvidence>(new AlwaysAppliedCompensationEvidence());

                    var limits = new SupervisorLimits
                    {
                        Budget = SuiteAService.PoolKey,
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
                            new DurableJobRoute(graph.Digest, job.Key, SuiteAService.PoolKey, new() { Pool = Slots, PerTenant = Slots })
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

                    services.AddBifrost(graph, SuiteAJson.Default.Options)
                        .UsePostgres(connection, schemas)
                        .AddAllRoles<Program.AllowAll>(deployment, routes, limits, polling, workflow => workflow.UseWorkflowKernel = true)
                        .Bind(SuiteAService.Jobs.ArmWorkV1, (_, input, _, _) => ValueTask.FromResult(input + 1))
                        .Bind(SuiteAService.Jobs.FinalizeWorkV1, async (_, input, _, _) =>
                        {
                            if (onFinalizeEnter is not null)
                            {
                                await onFinalizeEnter(harnessConn);
                            }

                            return (input * 10) + armCount;
                        })
                        .Bind(SuiteAService.Jobs.LoopWorkV1, (_, input, _, _) => ValueTask.FromResult(input + 1))
                        .Bind(SuiteAService.Jobs.ChildWorkV1, async (_, input, _, _) =>
                        {
                            int callNum = Interlocked.Increment(ref childStepCalls);
                            if (callNum == 2 && onChildStep2Enter is not null)
                            {
                                await onChildStep2Enter(harnessConn);
                            }

                            return input + 1;
                        })
                        .Bind(SuiteAService.Jobs.ReserveWorkV1, (_, runIndex, _, _) => ValueTask.FromResult(1000 + runIndex))
                        .Bind(SuiteAService.Jobs.ChargeWorkV1, (_, runIndex, ctx, _) =>
                        {
                            onChargeAttempt?.Invoke(ctx);
                            int attempt = chargeAttempts.AddOrUpdate(ctx.EffectId, 1, static (_, c) => c + 1);
                            if (string.Equals(sagaMode, "saga-retry", StringComparison.Ordinal) &&
                                (runIndex % 10) == 0 &&
                                attempt == 1)
                            {
                                throw new InvalidOperationException("transient-charge-failure");
                            }

                            if (string.Equals(sagaMode, "saga-compensate", StringComparison.Ordinal) &&
                                (runIndex % 10) == 0)
                            {
                                throw new NonRetryableJobException("terminal-charge-declined");
                            }

                            return ValueTask.FromResult(2000 + runIndex);
                        })
                        .Bind(SuiteAService.Jobs.FulfillWorkV1, (_, runIndex, _, _) => ValueTask.FromResult(3000 + runIndex))
                        .Bind(SuiteAService.Jobs.ReleaseWorkV1, async (_, runIndex, _, _) =>
                        {
                            if (onReleaseEnter is not null)
                            {
                                await onReleaseEnter(harnessConn);
                            }

                            return -(1000 + runIndex);
                        });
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

    private static async Task StartSuiteABatchAsync(IServiceProvider services, string mode, string prefix, int count)
    {
        int next = -1;
        var deadline = DateTimeOffset.UtcNow.AddHours(2);
        await Task.WhenAll(Enumerable.Range(0, Producers).Select(async _ =>
        {
            for (int i = Interlocked.Increment(ref next); i < count; i = Interlocked.Increment(ref next))
            {
                string scope = string.Create(CultureInfo.InvariantCulture, $"{prefix}-{i}");
                switch (mode)
                {
                    case "fork4":
                        await StartSingleAsync(services, SuiteAService.Workflows.Fork4V1, new ForkState(i, deadline, 0), scope);
                        break;
                    case "fork8":
                        await StartSingleAsync(services, SuiteAService.Workflows.Fork8V1, new ForkState(i, deadline, 0), scope);
                        break;
                    case "branch-loop":
                        await StartSingleAsync(services, SuiteAService.Workflows.BranchLoopV1, new BranchLoopState(i, deadline, 0, 0, false), scope);
                        break;
                    case "saga-0":
                    case "saga-retry":
                    case "saga-compensate":
                        await StartSingleAsync(services, SuiteAService.Workflows.SagaV1, new SagaState(i, deadline, 0, false, false), scope);
                        break;
                    default:
                        throw new ArgumentException($"Unsupported Suite A mode '{mode}'.");
                }
            }
        }));
    }

    // Compensation can still hold a slot when the saga reaches a terminal state.
    private static async Task WaitTerminalAsync(string harnessConn, string workflowName, int expected, TimeSpan timeout)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = @wf AND position(chr(31) in scope) = 0 AND status IN ('Succeeded', 'Failed', 'Cancelled') AND lease_id IS NULL",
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
                throw new TimeoutException($"Timed out waiting for {expected} terminal {workflowName} runs (observed {count}).");
            }

            await Task.Delay(5);
        }
    }

    // Slot and fallback counts cover the whole cell. Only measured runs contribute to the outcome checksums.
    private static async Task VerifySuiteACensusAsync(
        string harnessConn,
        string mode,
        string workflowName,
        int warmupRuns,
        int measuredRuns,
        int armCount)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();

        long fallbackDocs = await Program.ScalarAsync(
            harnessConn,
            $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_allocation.coordinator_record WHERE service_schema = 'bench_docs' AND record_kind = 'run'");
        if (fallbackDocs != 0)
        {
            throw new InvalidOperationException($"Suite A {mode} wrote {fallbackDocs} fallback documents instead of running on WorkflowKernel.");
        }

        long heldSlots = await Program.ScalarAsync(harnessConn, $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_slot");
        if (heldSlots != 0)
        {
            throw new InvalidOperationException($"Suite A {mode} left {heldSlots} held workflow_slot rows.");
        }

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
            WHERE wr.workflow_name = @wf AND position(chr(31) in wr.scope) = 0 AND wr.scope LIKE 'run-%'
            """,
            conn);
        cmd.Parameters.AddWithValue("wf", workflowName);

        int seen = 0;
        int succeeded = 0;
        int failedCompensated = 0;
        int standardCount = 0;
        int escalatedCount = 0;

        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            seen++;
            string scope = reader.GetString(0);
            string status = reader.GetString(1);
            using var doc = JsonDocument.Parse(reader.GetString(2));
            var root = doc.RootElement;
            int runIndex = int.Parse(scope.AsSpan("run-".Length), CultureInfo.InvariantCulture);
            int value = root.TryGetProperty("value", out var vp) ? vp.GetInt32() : root.GetProperty("Value").GetInt32();

            switch (mode)
            {
                case "fork4":
                case "fork8":
                    int expectedFork = SuiteAService.ExpectedForkChecksum(runIndex, armCount);
                    if (status != "Succeeded" || value != expectedFork)
                    {
                        throw new InvalidOperationException($"Fork census mismatch for {scope}: status={status}, value={value}, expected={expectedFork}.");
                    }

                    succeeded++;
                    break;

                case "branch-loop":
                    int expectedBl = SuiteAService.ExpectedBranchLoopChecksum(runIndex);
                    if (status != "Succeeded" || value != expectedBl)
                    {
                        throw new InvalidOperationException($"BranchLoop census mismatch for {scope}: status={status}, value={value}, expected={expectedBl}.");
                    }

                    if ((runIndex % 10) < 7)
                    {
                        standardCount++;
                    }
                    else
                    {
                        escalatedCount++;
                    }

                    succeeded++;
                    break;

                case "saga-0":
                case "saga-retry":
                    if (status != "Succeeded" || value != 3000 + runIndex)
                    {
                        throw new InvalidOperationException($"Saga {mode} census mismatch for {scope}: status={status}, value={value}, expected={3000 + runIndex}.");
                    }

                    succeeded++;
                    break;

                case "saga-compensate":
                    bool shouldCompensate = (runIndex % 10) == 0;
                    if (shouldCompensate)
                    {
                        bool compensated = root.TryGetProperty("compensated", out var cp) ? cp.GetBoolean() : root.GetProperty("Compensated").GetBoolean();
                        if (status != "Failed" || !compensated || value != -(1000 + runIndex))
                        {
                            throw new InvalidOperationException($"Saga compensate mismatch for {scope}: status={status}, compensated={compensated}, value={value}.");
                        }

                        failedCompensated++;
                    }
                    else
                    {
                        if (status != "Succeeded" || value != 3000 + runIndex)
                        {
                            throw new InvalidOperationException($"Saga healthy mismatch for {scope}: status={status}, value={value}.");
                        }

                        succeeded++;
                    }

                    break;
            }
        }

        if (seen != measuredRuns)
        {
            throw new InvalidOperationException($"Suite A {mode} census expected {measuredRuns} measured runs, saw {seen}.");
        }

        if (mode is "fork4" or "fork8")
        {
            long joinedBarriers = await Program.ScalarAsync(
                harnessConn,
                $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_join_barrier WHERE joined = true AND remaining_arms = 0 AND total_arms = {armCount}");
            if (joinedBarriers != warmupRuns + measuredRuns)
            {
                throw new InvalidOperationException($"Expected {warmupRuns + measuredRuns} joined barriers, saw {joinedBarriers}.");
            }
        }
        else if (mode == "branch-loop")
        {
            int expectedEscalatedTotal = CountEscalated(warmupRuns) + CountEscalated(measuredRuns);
            long childSucceeded = await Program.ScalarAsync(
                harnessConn,
                $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = 'escalation-child' AND status = 'Succeeded'");
            if (childSucceeded != expectedEscalatedTotal)
            {
                throw new InvalidOperationException($"Expected {expectedEscalatedTotal} succeeded escalation-child runs, saw {childSucceeded}.");
            }
        }
        else if (mode == "saga-compensate")
        {
            int expectedCompMeasured = Enumerable.Range(0, measuredRuns).Count(i => (i % 10) == 0);
            if (failedCompensated != expectedCompMeasured)
            {
                throw new InvalidOperationException($"Expected {expectedCompMeasured} compensated runs, saw {failedCompensated}.");
            }
        }

        await Console.Error.WriteLineAsync(
            $"Suite A census OK ({mode}): measured={seen}, succeeded={succeeded}, compensated={failedCompensated}, std={standardCount}, esc={escalatedCount}.");
    }

    private static int CountEscalated(int count) =>
        Enumerable.Range(0, count).Count(i => (i % 10) >= 7);

    private sealed class AlwaysAppliedCompensationEvidence : IDurableCompensationEvidence
    {
        public ValueTask<string?> FindAppliedEffectAsync(NpgsqlTransaction transaction, OutcomeNotification proof, CancellationToken cancellationToken) =>
            ValueTask.FromResult<string?>(proof.WorkId.ToString("N"));
    }

    private sealed class SuiteAEffectFreePlan : IWorkerEffectPlan
    {
        public IReadOnlyCollection<WorkflowEffectIntent>? Describe(IsolatedWorkerRequest request) => [];
    }
}
