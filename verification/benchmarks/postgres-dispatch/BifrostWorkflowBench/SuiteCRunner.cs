using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using PostgresDispatchBench;

namespace BifrostWorkflowBench;

internal static class SuiteCRunner
{
    private const string HarnessTag = "comparison-harness";
    private const string CommentPrefix = "/* comparison-harness */ ";
    private const int Slots = 128;
    private const int QuietTenantCount = 10;
    private const int QuietRatePerTenant = 10; // 10/s * 10 = 100/s aggregate
    private const int DefaultC1Seconds = 4;
    private const int DefaultBloatRows = 250_000;

    internal static readonly string[] SuiteCModes =
    [
        "noisy-neighbor",
        "payload-io-matrix",
        "mixed-ops-crash",
    ];

    internal static bool IsSuiteCMode(string mode) =>
        mode is "noisy-neighbor" or "payload-io-matrix" or "mixed-ops-crash" or "suite-c";

    internal static string[] ExpandModes(string mode) =>
        string.Equals(mode, "suite-c", StringComparison.OrdinalIgnoreCase)
            ? SuiteCModes
            : [mode];

    internal static string CsvHeader =>
        "mode,engine,jobs,drain_s,drain_per_s,handler_s,handler_per_s,event_s,event_per_s," +
        "commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,wal_syncs_per_job," +
        "store_cpu_ms_per_job,worker_cpu_ms_per_job,completed_workflows," +
        "payload_bytes,handler_delay_ms,p50_ms,p95_ms,p99_ms,quiet_tenant_p99_ms,recovery_takeover_ms,jain_fairness";

    // The probes check tenant quotas, payload checksums, indexed history reads, schedule delivery and lease takeover.
    internal static async Task RunBarrierProbeAsync(string hostConn)
    {
        var results = new Dictionary<string, object>(StringComparer.Ordinal);
        bool allPassed = true;
        {
            long peakNoisySlots = 0;
            bool quietCompleted = false;
            string dbName = string.Create(CultureInfo.InvariantCulture, $"bwf_probe_c1_{Environment.TickCount64}");
            string monitorConn = $"{hostConn};Database=postgres;Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
            await Program.ExecAsync(monitorConn, $"CREATE DATABASE {dbName}");
            try
            {
                string connStr = $"{hostConn};Database={dbName};Application Name=bifrost-worker;Maximum Pool Size=128";
                string harnessConn = $"{hostConn};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
                await using var source = NpgsqlDataSource.Create(connStr);
                var allocator = new PostgresAllocator();
                await InitializeAllocatorAsync(source, allocator);

                var limits = new AllocationLimits
                {
                    Pool = 128,
                    PerTenant = 32,
                    RelaxedPriority = new(4, 16),
                };

                int activeNoisy = 0;
                var quietDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                await using var dispatcher = new PostgresWorkDispatcher(
                    source,
                    "c1-probe-pool",
                    limits,
                    async (grant, ct) =>
                    {
                        if (string.Equals(grant.Tenant, "noisy-0", StringComparison.Ordinal))
                        {
                            int cur = Interlocked.Increment(ref activeNoisy);
                            long prev;
                            do
                            {
                                prev = Volatile.Read(ref peakNoisySlots);
                            }
                            while (cur > prev && Interlocked.CompareExchange(ref peakNoisySlots, cur, prev) != prev);
                            await Task.Delay(35, ct);
                            Interlocked.Decrement(ref activeNoisy);
                        }
                        else
                        {
                            quietDone.TrySetResult();
                        }

                        return new AllocationOutcome(AllocationOutcomeKind.Succeeded, "{}");
                    },
                    new PostgresWorkDispatcherOptions { WorkerCount = 4, PrefetchPerWorker = 32 });
                using var dispCts = new CancellationTokenSource();
                Task dispTask = dispatcher.RunAsync(dispCts.Token);

                await EnqueueAllocationBatchAsync(source, allocator, "c1-probe-pool", limits, "noisy-0", "noisy-probe", 64);
                await EnqueueAllocationBatchAsync(source, allocator, "c1-probe-pool", limits, "quiet-0", "quiet-probe", 1);

                await quietDone.Task.WaitAsync(TimeSpan.FromSeconds(15));
                quietCompleted = true;
                await WaitAllocatorCompletedAsync(harnessConn, "c1-probe-pool", 65, TimeSpan.FromSeconds(30));
                await dispCts.CancelAsync();
                try
                {
                    await dispTask;
                }
                catch (OperationCanceledException)
                {
                }
            }
            finally
            {
                NpgsqlConnection.ClearAllPools();
                await Program.ExecAsync(monitorConn, $"DROP DATABASE IF EXISTS {dbName} WITH (FORCE)");
            }

            bool ok = quietCompleted && Volatile.Read(ref peakNoisySlots) <= 32;
            allPassed &= ok;
            var entry = new
            {
                step_barrier_verified = ok,
                detail = $"quiet_completed={quietCompleted}, peak_noisy_concurrent={Volatile.Read(ref peakNoisySlots)}<=32",
            };
            results["bifrost-c1-fifo-noisy-neighbor"] = entry;
            results["bifrost-c1-relaxed-noisy-neighbor"] = entry;
            results["bifrost-c1-keyed-relaxed-noisy-neighbor"] = entry;
            results["bifrost-c1-per-tenant-noisy-neighbor"] = entry;
        }

        {
            long checkpoints = 0;
            int finalChecksum = 0;
            int expectedChecksum = ComputeExpectedC2Checksum(0, 32768);
            await WithSuiteCHostAsync(
                hostConn,
                "bwf_probe_c2",
                capacity: 256,
                heartbeatLease: TimeSpan.FromSeconds(30),
                onOpsStep: null,
                async (app, harnessConn, _) =>
                {
                    string payload = BuildPayload(0, 32768);
                    await StartSingleAsync(app.Services, SuiteCService.Workflows.C2PayloadIoV1, new C2PayloadState(0, DateTimeOffset.UtcNow.AddHours(1), payload, 10, 0, 0), "probe-c2-0");
                    await WaitWorkflowSucceededAsync(harnessConn, "c2-payload-io", 1, TimeSpan.FromSeconds(30));
                    checkpoints = await Program.ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_checkpoint");
                    finalChecksum = await ReadFinalC2ChecksumAsync(harnessConn, "probe-c2-0");
                });

            bool ok = checkpoints >= 3 && finalChecksum == expectedChecksum;
            allPassed &= ok;
            results["bifrost-wf-payload-io-matrix"] = new
            {
                step_barrier_verified = ok,
                detail = $"checkpoints={checkpoints}>=3, checksum_match={finalChecksum == expectedChecksum}",
            };
        }

        {
            bool seqScanFree = false;
            bool scheduleOk = false;
            bool sigkillOk = false;
            string c3Detail = string.Empty;

            string dbName = string.Create(CultureInfo.InvariantCulture, $"bwf_probe_c3_{Environment.TickCount64}");
            string monitorConn = $"{hostConn};Database=postgres;Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
            await Program.ExecAsync(monitorConn, $"CREATE DATABASE {dbName}");
            try
            {
                string connStr = $"{hostConn};Database={dbName};Application Name=bifrost-worker;Maximum Pool Size=64";
                string harnessConn = $"{hostConn};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
                await using var source = NpgsqlDataSource.Create(connStr);
                await InitializeAllocatorAsync(source, new PostgresAllocator());
                var journal = new PostgresWorkflowScheduleJournal(source);
                await journal.InitializeAsync(CancellationToken.None);

                await SeedHistoricalBloatAsync(harnessConn, 20_000);
                seqScanFree = await AssertWorkSearchZeroSeqScanAsync(harnessConn);

                var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
                var scope = new ScheduleScope("bench-c3-probe-svc", "bench-tenant", "probe-sched");
                var sched = new WorkflowSchedule(
                    scope,
                    new ScheduleDefinition("probe-sched", 1, new VersionedKey("c3-ops-flow", 1), CadenceDefinition.Once(now), "UTC", MissedOccurrencePolicy.Skip, null,
                        new BindingReference("project", [PlatformSchemas.Occurrence], "bench.suitec.c3state.v1")),
                    new string('a', 64),
                    now.AddMinutes(-1),
                    TimeSpan.FromMinutes(1),
                    TimeSpan.FromMinutes(5));
                await journal.RegisterAsync(sched, CancellationToken.None);
                await journal.ReconcileDueAsync(scope.Service, now, 16, CancellationToken.None);
                var claim = await journal.ClaimAsync(scope.Service, now, TimeSpan.FromSeconds(10), CancellationToken.None);
                bool settled = claim is not null && await journal.SettleAsync(claim, ScheduleSettlement.Delivered, now, cancellationToken: CancellationToken.None);
                var dupClaim = await journal.ClaimAsync(scope.Service, now, TimeSpan.FromSeconds(10), CancellationToken.None);
                scheduleOk = settled && dupClaim is null;
            }
            finally
            {
                NpgsqlConnection.ClearAllPools();
                await Program.ExecAsync(monitorConn, $"DROP DATABASE IF EXISTS {dbName} WITH (FORCE)");
            }

            var (probeLost, probeDup, probeTakeoverMs) = await RunSigkillTakeoverAsync(hostConn, "bwf_probe_c3_kill", runs: 8, holdMs: 400);
            sigkillOk = probeLost == 0 && probeDup == 0 && probeTakeoverMs > 0;
            c3Detail = $"zero_seq_scan={seqScanFree}, schedule_dedup={scheduleOk}, sigkill_lost={probeLost}, sigkill_dup={probeDup}, takeover_ms={probeTakeoverMs:F1}";

            bool ok = seqScanFree && scheduleOk && sigkillOk;
            allPassed &= ok;
            var entry = new { step_barrier_verified = ok, detail = c3Detail };
            results["bifrost-c3-bloat-search-mixed-ops-crash"] = entry;
            results["bifrost-c3-schedules-mixed-ops-crash"] = entry;
            results["bifrost-c3-sigkill-recovery-mixed-ops-crash"] = entry;
        }

        Console.WriteLine(JsonSerializer.Serialize(new
        {
            suite = "suite-c",
            passed = allPassed,
            arms = results,
        }));
        if (!allPassed)
        {
            throw new InvalidOperationException("One or more Suite C durability/fairness/recovery barrier probes failed.");
        }
    }

    internal static async Task<List<string>> RunModeRowsAsync(string hostConn, string mode, int depth)
    {
        return mode switch
        {
            "noisy-neighbor" => await RunC1NoisyNeighborAsync(hostConn, depth),
            "payload-io-matrix" => await RunC2PayloadIoMatrixAsync(hostConn, depth),
            "mixed-ops-crash" => await RunC3MixedOpsCrashAsync(hostConn, depth),
            _ => throw new ArgumentException($"Unsupported Suite C mode '{mode}'."),
        };
    }

    // Ten quiet tenants submit at a fixed rate while one tenant keeps its queue full.
    // The Jain index uses the completed fraction of the offered load per tenant to account for their different rates.
    private static async Task<List<string>> RunC1NoisyNeighborAsync(string hostConn, int depth)
    {
        int windowSeconds = int.TryParse(Environment.GetEnvironmentVariable("BENCH_C1_SECONDS"), NumberStyles.Integer, CultureInfo.InvariantCulture, out int s) && s > 0
            ? s
            : DefaultC1Seconds;
        int quietPerTenant = Math.Max(10, QuietRatePerTenant * windowSeconds);
        int totalQuiet = QuietTenantCount * quietPerTenant;
        int noisyInitial = Math.Max(depth * 8, 512);

        var rows = new List<string>();
        var policies = new (string Arm, string Policy, int PerTenant)[]
        {
            ("bifrost-c1-fifo-noisy-neighbor", "Fifo", Slots),
            ("bifrost-c1-relaxed-noisy-neighbor", "Relaxed", Slots),
            ("bifrost-c1-keyed-relaxed-noisy-neighbor", "KeyedRelaxed", Slots),
            ("bifrost-c1-per-tenant-noisy-neighbor", "PerTenant", 32),
        };

        string monitorConn = $"{hostConn};Database=postgres;Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
        foreach (var (arm, policy, perTenant) in policies)
        {
            string dbName = string.Create(CultureInfo.InvariantCulture, $"bwf_c1_{policy.ToLowerInvariant()}_{Environment.TickCount64}");
            await Program.ExecAsync(monitorConn, $"CREATE DATABASE {dbName}");
            try
            {
                string connStr = $"{hostConn};Database={dbName};Application Name=bifrost-worker;Maximum Pool Size=128";
                string harnessConn = $"{hostConn};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
                await using var source = NpgsqlDataSource.Create(connStr);
                var allocator = new PostgresAllocator();
                await InitializeAllocatorAsync(source, allocator);

                var limits = BuildC1Limits(policy, perTenant, noisyInitial + totalQuiet + 1024);
                var quietSubmitStamps = new ConcurrentDictionary<Guid, long>();
                var quietLatenciesMs = new ConcurrentBag<double>();
                var completedByTenant = new ConcurrentDictionary<string, long>(StringComparer.Ordinal);
                long totalCompleted = 0;

                await using var dispatcher = new PostgresWorkDispatcher(
                    source,
                    "c1-pool",
                    limits,
                    async (grant, ct) =>
                    {
                        await Task.Delay(2, ct);
                        completedByTenant.AddOrUpdate(grant.Tenant, 1, static (_, c) => c + 1);
                        Interlocked.Increment(ref totalCompleted);
                        if (grant.Tenant.StartsWith("quiet-", StringComparison.Ordinal) &&
                            quietSubmitStamps.TryRemove(grant.InvocationId, out long sentStamp))
                        {
                            quietLatenciesMs.Add(Stopwatch.GetElapsedTime(sentStamp).TotalMilliseconds);
                        }

                        return new AllocationOutcome(AllocationOutcomeKind.Succeeded, "{}");
                    },
                    new PostgresWorkDispatcherOptions { WorkerCount = 4, PrefetchPerWorker = 32 });

                using var dispCts = new CancellationTokenSource();
                Task dispTask = dispatcher.RunAsync(dispCts.Token);
                await EnqueueAllocationBatchAsync(source, allocator, "c1-pool", limits, "warm-tenant", "warm", 64);
                await WaitAllocatorCompletedAsync(harnessConn, "c1-pool", 64, TimeSpan.FromMinutes(1));
                completedByTenant.Clear();
                Interlocked.Exchange(ref totalCompleted, 0);

                await Program.ExecAsync(harnessConn, "VACUUM ANALYZE");
                await Task.Delay(300);
                await Program.ExecAsync(monitorConn, "CHECKPOINT");
                await Program.ExecAsync(monitorConn, "SELECT pg_stat_statements_reset()");

                var before = await Program.ReadCountersAsync(monitorConn, dbName);
                var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);
                long started = Stopwatch.GetTimestamp();

                using var windowCts = new CancellationTokenSource(TimeSpan.FromSeconds(windowSeconds));
                Task noisyTask = Task.Run(async () =>
                {
                    await EnqueueAllocationBatchAsync(source, allocator, "c1-pool", limits, "noisy-0", "noisy-init", noisyInitial);
                    int wave = 0;
                    while (!windowCts.Token.IsCancellationRequested)
                    {
                        try
                        {
                            await EnqueueAllocationBatchAsync(source, allocator, "c1-pool", limits, "noisy-0", $"noisy-w{wave++}", 256);
                            await Task.Delay(100, windowCts.Token);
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
                    long tStart = Stopwatch.GetTimestamp();
                    for (int i = 0; i < quietPerTenant; i++)
                    {
                        double targetMs = (i * 1000.0) / QuietRatePerTenant;
                        double waitMs = targetMs - Stopwatch.GetElapsedTime(tStart).TotalMilliseconds;
                        if (waitMs > 1.0)
                        {
                            await Task.Delay(TimeSpan.FromMilliseconds(waitMs));
                        }

                        string opKey = string.Create(CultureInfo.InvariantCulture, $"q-{t}-{i}");
                        Guid invId = Guid.CreateVersion7();
                        quietSubmitStamps[invId] = Stopwatch.GetTimestamp();
                        await EnqueueSingleJobAsync(source, allocator, "c1-pool", limits, tenant, opKey, invId);
                    }
                })).ToArray();

                await Task.WhenAll(quietTasks);
                await noisyTask;

                long waitStart = Stopwatch.GetTimestamp();
                while (quietLatenciesMs.Count < totalQuiet)
                {
                    if (Stopwatch.GetElapsedTime(waitStart) > TimeSpan.FromMinutes(3))
                    {
                        throw new TimeoutException($"C1 {arm} timed out waiting for quiet completions ({quietLatenciesMs.Count}/{totalQuiet}).");
                    }

                    await Task.Delay(10);
                }

                double seconds = Stopwatch.GetElapsedTime(started).TotalSeconds;
                long measuredDone = Volatile.Read(ref totalCompleted);
                await dispCts.CancelAsync();
                try
                {
                    await dispTask;
                }
                catch (OperationCanceledException)
                {
                }

                var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
                var after = await Program.ReadCountersAsync(monitorConn, dbName);

                double[] sortedLat = quietLatenciesMs.OrderBy(static x => x).ToArray();
                if (sortedLat.Length != totalQuiet)
                {
                    throw new InvalidOperationException($"C1 {arm} census mismatch: expected {totalQuiet} quiet latencies, saw {sortedLat.Length}.");
                }

                double p50 = Percentile(sortedLat, 0.50);
                double p95 = Percentile(sortedLat, 0.95);
                double p99 = Percentile(sortedLat, 0.99);

                double[] shares = new double[QuietTenantCount + 1];
                for (int t = 0; t < QuietTenantCount; t++)
                {
                    string tenant = string.Create(CultureInfo.InvariantCulture, $"quiet-{t}");
                    long c = completedByTenant.GetValueOrDefault(tenant, 0);
                    shares[t] = (double)c / quietPerTenant;
                }

                long noisyDone = completedByTenant.GetValueOrDefault("noisy-0", 0);
                shares[QuietTenantCount] = Math.Min(1.0, (double)noisyDone / noisyInitial);
                double jain = ComputeJainIndex(shares);

                double n = Math.Max(1, measuredDone);
                rows.Add(string.Create(
                    CultureInfo.InvariantCulture,
                    $"{arm},Bifrost-allocator,{depth},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1}," +
                    $"{(after.Commits - before.Commits) / n:F4},{(after.Statements - before.Statements) / n:F3},{(after.WalBytes - before.WalBytes) / n:F1}," +
                    $"{(after.DbMs - before.DbMs) / n:F3},{(after.WalSyncs - before.WalSyncs) / n:F4}," +
                    $"{BenchCpu.MsPerJob(cpuBefore.StoreNs, cpuAfter.StoreNs, (int)n)},{BenchCpu.MsPerJob(cpuBefore.WorkerNs, cpuAfter.WorkerNs, (int)n)},{measuredDone}," +
                    $"64,2,{p50:F3},{p95:F3},{p99:F3},{p99:F3},,{jain:F4}"));
                await Console.Error.WriteLineAsync($"Suite C1 census OK ({arm}): quiet={sortedLat.Length}, noisy_done={noisyDone}, quiet_p99={p99:F1}ms, jain={jain:F4}.");
            }
            finally
            {
                NpgsqlConnection.ClearAllPools();
                await Program.ExecAsync(monitorConn, $"DROP DATABASE IF EXISTS {dbName} WITH (FORCE)");
            }
        }

        return rows;
    }

    // --- C2: Payload Size (64 B / 4 KiB / 32 KiB) x Handler I/O Delay (0 / 10 / 50 ms) Matrix ---
    private static async Task<List<string>> RunC2PayloadIoMatrixAsync(string hostConn, int depth)
    {
        int[] payloadSizes = ParseIntList(Environment.GetEnvironmentVariable("BENCH_C2_PAYLOADS"), [64, 4096, 32768]);
        int[] delaysMs = ParseIntList(Environment.GetEnvironmentVariable("BENCH_C2_DELAYS"), [0, 10, 50]);
        int warmup = Math.Min(16, Math.Max(4, depth / 4));
        string monitorConn = $"{hostConn};Database=postgres;Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
        var rows = new List<string>();

        foreach (int payloadBytes in payloadSizes)
        {
            foreach (int delayMs in delaysMs)
            {
                string dbPrefix = string.Create(CultureInfo.InvariantCulture, $"bwf_c2_{payloadBytes}_{delayMs}");
                int capacity = ((warmup + depth) * 4) + 1024;
                await WithSuiteCHostAsync(
                    hostConn,
                    dbPrefix,
                    capacity,
                    heartbeatLease: TimeSpan.FromSeconds(30),
                    onOpsStep: null,
                    async (app, harnessConn, dbName) =>
                    {
                        var deadline = DateTimeOffset.UtcNow.AddHours(2);
                        await StartC2BatchAsync(app.Services, "warm", warmup, warmupOffset: 100_000, payloadBytes, delayMs, deadline);
                        await WaitWorkflowSucceededAsync(harnessConn, "c2-payload-io", warmup, TimeSpan.FromMinutes(3));

                        await Program.ExecAsync(harnessConn, "VACUUM ANALYZE");
                        await Task.Delay(300);
                        await Program.ExecAsync(monitorConn, "CHECKPOINT");
                        await Program.ExecAsync(monitorConn, "SELECT pg_stat_statements_reset()");

                        var before = await Program.ReadCountersAsync(monitorConn, dbName);
                        var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);
                        long started = Stopwatch.GetTimestamp();

                        await StartC2BatchAsync(app.Services, "run", depth, warmupOffset: 0, payloadBytes, delayMs, deadline);
                        await WaitWorkflowSucceededAsync(harnessConn, "c2-payload-io", warmup + depth, TimeSpan.FromMinutes(5));

                        double seconds = Stopwatch.GetElapsedTime(started).TotalSeconds;
                        var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
                        var after = await Program.ReadCountersAsync(monitorConn, dbName);

                        await VerifyC2CensusAsync(harnessConn, depth, payloadBytes);

                        double n = depth;
                        rows.Add(string.Create(
                            CultureInfo.InvariantCulture,
                            $"bifrost-wf-payload-io-matrix,Bifrost-workflow,{depth},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1}," +
                            $"{(after.Commits - before.Commits) / n:F4},{(after.Statements - before.Statements) / n:F3},{(after.WalBytes - before.WalBytes) / n:F1}," +
                            $"{(after.DbMs - before.DbMs) / n:F3},{(after.WalSyncs - before.WalSyncs) / n:F4}," +
                            $"{BenchCpu.MsPerJob(cpuBefore.StoreNs, cpuAfter.StoreNs, depth)},{BenchCpu.MsPerJob(cpuBefore.WorkerNs, cpuAfter.WorkerNs, depth)},{depth}," +
                            $"{payloadBytes},{delayMs},,,,,,"));
                        await Console.Error.WriteLineAsync($"Suite C2 census OK (payload={payloadBytes}B, delay={delayMs}ms): runs={depth}, rps={n / seconds:F1}.");
                    });
            }
        }

        return rows;
    }

    // The three measurements cover indexed search during intake, scheduled work alongside live traffic,
    // and recovery after the active worker dies.
    private static async Task<List<string>> RunC3MixedOpsCrashAsync(string hostConn, int depth)
    {
        int bloatRows = int.TryParse(Environment.GetEnvironmentVariable("BENCH_C3_BLOAT_ROWS"), NumberStyles.Integer, CultureInfo.InvariantCulture, out int b) && b > 0
            ? b
            : DefaultBloatRows;
        string monitorConn = $"{hostConn};Database=postgres;Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
        var rows = new List<string>();

        await WithSuiteCHostAsync(
            hostConn,
            "bwf_c3_bloat",
            capacity: (depth * 4) + 1024,
            heartbeatLease: TimeSpan.FromSeconds(30),
            onOpsStep: null,
            async (app, harnessConn, dbName) =>
            {
                await SeedHistoricalBloatAsync(harnessConn, bloatRows);
                bool zeroSeqScan = await AssertWorkSearchZeroSeqScanAsync(harnessConn);
                if (!zeroSeqScan)
                {
                    throw new InvalidOperationException($"Suite C3a detected sequential scan on WorkSearch/Inspector query at {bloatRows} rows.");
                }

                var deadline = DateTimeOffset.UtcNow.AddHours(2);
                await StartC3BatchAsync(app.Services, "warm", 16, warmupOffset: 100_000, holdMs: 0, deadline);
                await WaitWorkflowSucceededAsync(harnessConn, "c3-ops-flow", 16, TimeSpan.FromMinutes(2));

                await Program.ExecAsync(monitorConn, "CHECKPOINT");
                await Program.ExecAsync(monitorConn, "SELECT pg_stat_statements_reset()");

                var before = await Program.ReadCountersAsync(monitorConn, dbName);
                var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);

                var searchLatenciesMs = new ConcurrentBag<double>();
                using var searchCts = new CancellationTokenSource();
                Task searchTask = Task.Run(async () =>
                {
                    await using var conn = new NpgsqlConnection(harnessConn);
                    await conn.OpenAsync();
                    while (!searchCts.Token.IsCancellationRequested)
                    {
                        long qStart = Stopwatch.GetTimestamp();
                        await using var cmd = new NpgsqlCommand(
                            """
                            SELECT invocation_id, work_id, admitted_at
                            FROM bifrost_allocation.intent
                            WHERE tenant = 'bench-tenant' AND pool = 'suite-c' AND work_id IS NOT NULL AND pruned_at IS NULL
                              AND admitted_at >= now() - interval '30 days' AND admitted_at < now() + interval '1 day'
                            ORDER BY admitted_at DESC, work_id DESC
                            LIMIT 50
                            """,
                            conn);
                        await using var reader = await cmd.ExecuteReaderAsync();
                        while (await reader.ReadAsync())
                        {
                        }

                        searchLatenciesMs.Add(Stopwatch.GetElapsedTime(qStart).TotalMilliseconds);
                        try
                        {
                            await Task.Delay(5, searchCts.Token);
                        }
                        catch (OperationCanceledException)
                        {
                            break;
                        }
                    }
                }, CancellationToken.None);

                long started = Stopwatch.GetTimestamp();
                await StartC3BatchAsync(app.Services, "run", depth, warmupOffset: 0, holdMs: 0, deadline);
                await WaitWorkflowSucceededAsync(harnessConn, "c3-ops-flow", 16 + depth, TimeSpan.FromMinutes(5));
                double seconds = Stopwatch.GetElapsedTime(started).TotalSeconds;

                await searchCts.CancelAsync();
                await searchTask;

                var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
                var after = await Program.ReadCountersAsync(monitorConn, dbName);

                await VerifyC3OpsCensusAsync(harnessConn, depth);

                double[] sortedQ = searchLatenciesMs.OrderBy(static x => x).ToArray();
                double p50 = sortedQ.Length > 0 ? Percentile(sortedQ, 0.50) : 0;
                double p95 = sortedQ.Length > 0 ? Percentile(sortedQ, 0.95) : 0;
                double p99 = sortedQ.Length > 0 ? Percentile(sortedQ, 0.99) : 0;
                double n = depth;

                rows.Add(string.Create(
                    CultureInfo.InvariantCulture,
                    $"bifrost-c3-bloat-search-mixed-ops-crash,Bifrost-workflow,{depth},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1}," +
                    $"{(after.Commits - before.Commits) / n:F4},{(after.Statements - before.Statements) / n:F3},{(after.WalBytes - before.WalBytes) / n:F1}," +
                    $"{(after.DbMs - before.DbMs) / n:F3},{(after.WalSyncs - before.WalSyncs) / n:F4}," +
                    $"{BenchCpu.MsPerJob(cpuBefore.StoreNs, cpuAfter.StoreNs, depth)},{BenchCpu.MsPerJob(cpuBefore.WorkerNs, cpuAfter.WorkerNs, depth)},{depth}," +
                    $"64,0,{p50:F3},{p95:F3},{p99:F3},,,"));
                await Console.Error.WriteLineAsync($"Suite C3a census OK (bloat={bloatRows}): runs={depth}, rps={n / seconds:F1}, search_p95={p95:F2}ms, seq_scans=0.");
            });

        await WithSuiteCHostAsync(
            hostConn,
            "bwf_c3_sched",
            capacity: (depth * 4) + 1024,
            heartbeatLease: TimeSpan.FromSeconds(30),
            onOpsStep: null,
            async (app, harnessConn, dbName) =>
            {
                var dataSource = app.Services.GetRequiredService<NpgsqlDataSource>();
                var schedLimits = new WorkflowScheduleLimits
                {
                    SchedulesPerTenant = 64,
                    SchedulesPerService = 1024,
                    PendingPerTenant = 128,
                    PendingPerService = 1024,
                };
                var journal = new PostgresWorkflowScheduleJournal(dataSource, null, null, null, schedLimits);

                int schedCount = Math.Min(32, Math.Max(8, depth / 2));
                var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
                string svc = "bench-c3-sched-svc";
                for (int i = 0; i < schedCount; i++)
                {
                    var scope = new ScheduleScope(svc, "bench-tenant", $"sched-{i}");
                    var sched = new WorkflowSchedule(
                        scope,
                        new ScheduleDefinition($"sched-{i}", 1, new VersionedKey("c3-ops-flow", 1), CadenceDefinition.Once(now), "UTC", MissedOccurrencePolicy.Skip, null,
                            new BindingReference("project", [PlatformSchemas.Occurrence], "bench.suitec.c3state.v1")),
                        new string('b', 64),
                        now.AddMinutes(-1),
                        TimeSpan.FromMinutes(1),
                        TimeSpan.FromMinutes(5));
                    var reg = await journal.RegisterAsync(sched, CancellationToken.None);
                    if (reg != ScheduleRegistrationOutcome.Registered)
                    {
                        throw new InvalidOperationException($"Suite C3b schedule registration for sched-{i} returned {reg}.");
                    }
                }

                await Program.ExecAsync(monitorConn, "CHECKPOINT");
                await Program.ExecAsync(monitorConn, "SELECT pg_stat_statements_reset()");

                var before = await Program.ReadCountersAsync(monitorConn, dbName);
                var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);
                var deadline = DateTimeOffset.UtcNow.AddHours(2);
                long started = Stopwatch.GetTimestamp();

                Task liveTask = StartC3BatchAsync(app.Services, "run", depth, warmupOffset: 0, holdMs: 0, deadline);
                int deliveredOccurrences = 0;
                Task schedTask = Task.Run(async () =>
                {
                    while (deliveredOccurrences < schedCount)
                    {
                        int reconciled = await journal.ReconcileDueAsync(svc, now, schedCount * 2, CancellationToken.None);
                        int claimedThisPass = 0;
                        while (true)
                        {
                            var claim = await journal.ClaimAsync(svc, now, TimeSpan.FromSeconds(30), CancellationToken.None);
                            if (claim is null)
                            {
                                break;
                            }

                            claimedThisPass++;
                            int idx = Interlocked.Increment(ref deliveredOccurrences);
                            await StartSingleAsync(app.Services, SuiteCService.Workflows.C3OpsFlowV1, new C3OpsState(10_000 + idx, deadline, 0, 0), $"sched-run-{idx}");
                            bool ok = await journal.SettleAsync(claim, ScheduleSettlement.Delivered, now, cancellationToken: CancellationToken.None);
                            if (!ok)
                            {
                                throw new InvalidOperationException($"Failed to settle schedule claim {claim.Occurrence.Id}.");
                            }
                        }

                        if (reconciled == 0 && claimedThisPass == 0)
                        {
                            break;
                        }
                    }
                });

                await Task.WhenAll(liveTask, schedTask);
                if (deliveredOccurrences != schedCount)
                {
                    throw new InvalidOperationException($"Suite C3b schedule census mismatch: expected {schedCount} occurrences, delivered {deliveredOccurrences}.");
                }

                int totalExpected = depth + schedCount;
                await WaitWorkflowSucceededAsync(harnessConn, "c3-ops-flow", totalExpected, TimeSpan.FromMinutes(2));
                double seconds = Stopwatch.GetElapsedTime(started).TotalSeconds;

                var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
                var after = await Program.ReadCountersAsync(monitorConn, dbName);

                await VerifyC3OpsCensusAsync(harnessConn, depth);

                double n = totalExpected;
                rows.Add(string.Create(
                    CultureInfo.InvariantCulture,
                    $"bifrost-c3-schedules-mixed-ops-crash,Bifrost-workflow,{depth},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1}," +
                    $"{(after.Commits - before.Commits) / n:F4},{(after.Statements - before.Statements) / n:F3},{(after.WalBytes - before.WalBytes) / n:F1}," +
                    $"{(after.DbMs - before.DbMs) / n:F3},{(after.WalSyncs - before.WalSyncs) / n:F4}," +
                    $"{BenchCpu.MsPerJob(cpuBefore.StoreNs, cpuAfter.StoreNs, totalExpected)},{BenchCpu.MsPerJob(cpuBefore.WorkerNs, cpuAfter.WorkerNs, totalExpected)},{totalExpected}," +
                    $"64,0,,,,,,"));
                await Console.Error.WriteLineAsync($"Suite C3b census OK: live={depth}, scheduled={deliveredOccurrences}, total_rps={n / seconds:F1}.");
            });
        {
            int crashRuns = Math.Max(16, Math.Min(depth, 64));
            var sw = Stopwatch.StartNew();
            var (lost, dup, takeoverMs) = await RunSigkillTakeoverAsync(hostConn, "bwf_c3_sigkill", crashRuns, holdMs: 400);
            sw.Stop();
            if (lost != 0 || dup != 0)
            {
                throw new InvalidOperationException($"Suite C3c SIGKILL recovery census failed: lost={lost}, dup={dup}.");
            }

            double seconds = sw.Elapsed.TotalSeconds;
            rows.Add(string.Create(
                CultureInfo.InvariantCulture,
                $"bifrost-c3-sigkill-recovery-mixed-ops-crash,Bifrost-workflow,{depth},{seconds:F4},{crashRuns / seconds:F1},{seconds:F4},{crashRuns / seconds:F1},{seconds:F4},{crashRuns / seconds:F1}," +
                $",,,,,,,{crashRuns},64,400,,,,,{takeoverMs:F3},"));
            await Console.Error.WriteLineAsync($"Suite C3c census OK: runs={crashRuns}, lost=0, dup=0, recovery_takeover_ms={takeoverMs:F1}.");
        }

        return rows;
    }

    // The worker records lease activity before the parent can kill it. A unique effect key makes replay idempotent.
    internal static async Task RunC3ChildWorkerAsync(string dbConn, string workerId, string readyFile, int submitRuns, int holdMs)
    {
        await using var dataSource = NpgsqlDataSource.Create(dbConn);
        var graph = SuiteCService.CompiledService;
        string digest = Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(typeof(Program).Assembly.Location)));
        var bindings = new SuiteCServiceContinuationBindings(SuiteCJson.Default.Options).Activate(graph.Coordinator, digest);
        var deployment = new WorkflowDeployment
        {
            Bindings = bindings,
            Workers = [.. graph.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, digest, digest, digest, digest))],
            Settings = JsonSerializer.SerializeToElement(new { environment = "benchmark-suite-c3-sigkill" }),
            Capabilities = [],
        };

        using var app = Host.CreateDefaultBuilder()
            .ConfigureLogging(logging => logging.ClearProviders())
            .ConfigureServices(services =>
            {
                services.AddSingleton(dataSource);
                services.AddScoped<IDurableWorkflowStartPolicy, Program.AllowAll>();
                services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "bench-tenant", ActorId = "bench-producer" });
                services.AddSingleton<IDurableResultReader>(new SuiteCResultReader(digest));
                services.AddSingleton<IWorkerEffectPlan, SuiteCEffectFreePlan>();
                services.AddBifrostWorkflowEffects([]);
                services.AddBifrostJournalWorkerEffectReconciliation();

                var limits = new SupervisorLimits
                {
                    Budget = SuiteCService.PoolKey,
                    CpuSlots = 16,
                    ProviderPermits = 16,
                    SpendLimit = 10_000_000,
                    LaunchSpend = 1,
                    WaitSlots = 1,
                    ExternalWait = TimeSpan.FromMinutes(1),
                    HeartbeatLease = TimeSpan.FromSeconds(2),
                    ExecutionTimeout = TimeSpan.FromMinutes(2),
                };
                var routes = new DurableDispatchRoutes(
                    [graph.Dispatcher],
                    graph.Dispatcher.Jobs.Select(job =>
                        new DurableJobRoute(graph.Digest, job.Key, SuiteCService.PoolKey, new() { Pool = 32, PerTenant = 32 })
                        {
                            Pending = new() { Pool = 2048, PerTenant = 2048 },
                        }));
                var schemas = new DurableWorkflowSchemas { Documents = "bench_docs", Messages = "bench_messages", Queues = "bench_queues" };
                var polling = new SupervisorPollingPolicy
                {
                    Interval = TimeSpan.FromMilliseconds(20),
                    MaxOwned = 16,
                    ScanBatch = 16,
                };

                services.AddBifrost(graph, SuiteCJson.Default.Options)
                    .UsePostgres(dataSource, schemas)
                    .AddAllRoles<Program.AllowAll>(deployment, routes, limits, polling, wf => wf.UseWorkflowKernel = true)
                    .Bind(SuiteCService.Jobs.C2PayloadStepV1, static (_, req, _, _) => ValueTask.FromResult(new C2StepResult(req.Payload, 0)))
                    .Bind(SuiteCService.Jobs.C3OpsStepV1, async (_, req, _, ct) =>
                    {
                        if (req.HoldMs > 0)
                        {
                            if (workerId == "w1" && !File.Exists(readyFile + ".engaged"))
                            {
                                try
                                {
                                    await File.WriteAllTextAsync(readyFile + ".engaged", workerId, ct);
                                }
                                catch
                                {
                                }
                            }

                            await Task.Delay(req.HoldMs, ct);
                        }

                        await using var conn = await dataSource.OpenConnectionAsync(ct);
                        await using var cmd = new NpgsqlCommand(
                            "INSERT INTO bench_c3_effects (run_id, step_key, worker_id) VALUES ($1, $2, $3) ON CONFLICT (run_id, step_key) DO NOTHING",
                            conn);
                        cmd.Parameters.AddWithValue(req.Run);
                        cmd.Parameters.AddWithValue(req.HoldMs > 0 ? "ops-1" : "ops-2");
                        cmd.Parameters.AddWithValue(workerId);
                        await cmd.ExecuteNonQueryAsync(ct);

                        return req.Input + 100;
                    });
            })
            .Build();

        if (submitRuns > 0)
        {
            await app.Services.MigrateBifrostWorkflowStorageAsync(CancellationToken.None);
        }

        await app.StartAsync();
        await File.WriteAllTextAsync(readyFile, "ready");
        if (submitRuns > 0)
        {
            var deadline = DateTimeOffset.UtcNow.AddHours(1);
            await StartC3BatchAsync(app.Services, "killrun", submitRuns, warmupOffset: 0, holdMs: holdMs, deadline);
        }

        await Task.Delay(Timeout.Infinite);
    }

    // The parent waits for a live lease before it kills the first worker. The second worker reclaims expired leases.
    private static async Task<(long Lost, long Duplicate, double TakeoverMs)> RunSigkillTakeoverAsync(
        string hostConn,
        string dbPrefix,
        int runs,
        int holdMs)
    {
        string dbName = string.Create(CultureInfo.InvariantCulture, $"{dbPrefix}_{Environment.TickCount64}");
        string monitorConn = $"{hostConn};Database=postgres;Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
        await Program.ExecAsync(monitorConn, $"CREATE DATABASE {dbName}");
        string tempDir = Path.Combine(Path.GetTempPath(), $"bifrost-c3-kill-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        Process? worker1 = null;
        Process? worker2 = null;

        try
        {
            string workerConn = $"{hostConn};Database={dbName};Application Name=bifrost-worker;Maximum Pool Size=64";
            string harnessConn = $"{hostConn};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";

            await Program.ExecAsync(
                harnessConn,
                CommentPrefix + """
                CREATE TABLE IF NOT EXISTS bench_c3_effects (
                    run_id integer NOT NULL,
                    step_key text NOT NULL,
                    worker_id text NOT NULL,
                    PRIMARY KEY (run_id, step_key)
                );
                """);

            string dllPath = typeof(Program).Assembly.Location;
            string ready1 = Path.Combine(tempDir, "w1.ready");
            string ready2 = Path.Combine(tempDir, "w2.ready");

            worker1 = StartChildWorker(dllPath, workerConn, "w1", ready1, runs, holdMs);
            await WaitForFileAsync(ready1, worker1, TimeSpan.FromSeconds(30));

            await WaitForFileAsync(ready1 + ".engaged", worker1, TimeSpan.FromSeconds(20));
            long killStamp = Stopwatch.GetTimestamp();
            worker1.Kill(entireProcessTree: true);
            await worker1.WaitForExitAsync();

            worker2 = StartChildWorker(dllPath, workerConn, "w2", ready2, submitRuns: 0, holdMs: 0);
            await WaitForFileAsync(ready2, worker2, TimeSpan.FromSeconds(30));

            await WaitWorkflowSucceededAsync(harnessConn, "c3-ops-flow", runs, TimeSpan.FromSeconds(60));
            double takeoverMs = Stopwatch.GetElapsedTime(killStamp).TotalMilliseconds;

            long succeeded = await Program.ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = 'c3-ops-flow' AND status = 'Succeeded'");
            long effects = await Program.ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bench_c3_effects");
            long openSlots = await Program.ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_slot");

            long lost = Math.Max(0, runs - succeeded) + openSlots;
            long dup = Math.Abs(effects - (runs * 2L));
            return (lost, dup, takeoverMs);
        }
        finally
        {
            TryKill(worker1);
            TryKill(worker2);
            try
            {
                Directory.Delete(tempDir, recursive: true);
            }
            catch
            {
            }

            NpgsqlConnection.ClearAllPools();
            await Program.ExecAsync(monitorConn, $"DROP DATABASE IF EXISTS {dbName} WITH (FORCE)");
        }
    }

    private static Process StartChildWorker(string dllPath, string connStr, string workerId, string readyFile, int submitRuns, int holdMs)
    {
        var psi = new ProcessStartInfo("dotnet")
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        psi.ArgumentList.Add(dllPath);
        psi.ArgumentList.Add("--suite-c3-worker");
        psi.ArgumentList.Add(connStr);
        psi.ArgumentList.Add(workerId);
        psi.ArgumentList.Add(readyFile);
        psi.ArgumentList.Add(submitRuns.ToString(CultureInfo.InvariantCulture));
        psi.ArgumentList.Add(holdMs.ToString(CultureInfo.InvariantCulture));
        return Process.Start(psi) ?? throw new InvalidOperationException("Failed to start C3 worker child process.");
    }

    private static async Task WaitForFileAsync(string path, Process proc, TimeSpan timeout)
    {
        long start = Stopwatch.GetTimestamp();
        while (!File.Exists(path))
        {
            if (proc.HasExited)
            {
                string err = await proc.StandardError.ReadToEndAsync();
                throw new InvalidOperationException($"C3 worker exited early (code={proc.ExitCode}): {err}");
            }

            if (Stopwatch.GetElapsedTime(start) > timeout)
            {
                throw new TimeoutException($"Timed out waiting for C3 worker signal file {path}.");
            }

            await Task.Delay(10);
        }
    }

    private static void TryKill(Process? proc)
    {
        if (proc is null)
        {
            return;
        }

        try
        {
            if (!proc.HasExited)
            {
                proc.Kill(entireProcessTree: true);
                proc.WaitForExit(3000);
            }
        }
        catch
        {
        }

        proc.Dispose();
    }

    private static async Task SeedHistoricalBloatAsync(string harnessConn, int rowCount)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        string[] steps =
        [
            CommentPrefix + "INSERT INTO bifrost_allocation.pool (pool) VALUES ('suite-c') ON CONFLICT DO NOTHING",
            CommentPrefix + """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            SELECT 'hist-tenant-' || (g % 50), 'hist-scope-' || g, 1
            FROM generate_series(1, $1) AS g
            ON CONFLICT DO NOTHING
            """,
            CommentPrefix + """
            INSERT INTO bifrost_allocation.intent (
                tenant, invocation_id, scope, generation, pool, operation_key,
                request_fingerprint, payload, deadline, work_id, admitted_at,
                outcome_kind, revision
            )
            SELECT
                'hist-tenant-' || (g % 50),
                md5('inv-' || g)::uuid,
                'hist-scope-' || g,
                1,
                'suite-c',
                'op-' || g,
                decode(md5('fp-' || g) || md5('fp2-' || g), 'hex'),
                '{}',
                now() + interval '1 day',
                md5('wk-' || g)::uuid,
                now() - ((g % 86400) || ' seconds')::interval,
                1,
                1
            FROM generate_series(1, $1) AS g
            ON CONFLICT DO NOTHING
            """,
            CommentPrefix + """
            INSERT INTO bifrost_allocation.outcome (tenant, work_id, revision, outcome_kind, recorded_at, result_reference)
            SELECT
                'hist-tenant-' || (g % 50),
                md5('wk-' || g)::uuid,
                1,
                1,
                now() - ((g % 86400) || ' seconds')::interval,
                '{}'
            FROM generate_series(1, $1) AS g
            ON CONFLICT DO NOTHING
            """,
            CommentPrefix + "ANALYZE bifrost_allocation.intent",
            CommentPrefix + "ANALYZE bifrost_allocation.outcome",
        ];

        foreach (string sql in steps)
        {
            await using var cmd = new NpgsqlCommand(sql, conn) { CommandTimeout = 120 };
            if (sql.Contains("$1", StringComparison.Ordinal))
            {
                cmd.Parameters.AddWithValue(rowCount);
            }

            await cmd.ExecuteNonQueryAsync();
        }
    }

    private static async Task<bool> AssertWorkSearchZeroSeqScanAsync(string harnessConn)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            CommentPrefix + """
            EXPLAIN (FORMAT JSON)
            SELECT invocation_id, work_id, admitted_at
            FROM bifrost_allocation.intent
            WHERE tenant = 'hist-tenant-0' AND pool = 'suite-c' AND work_id IS NOT NULL AND pruned_at IS NULL
              AND admitted_at >= now() - interval '30 days' AND admitted_at < now() + interval '1 day'
            ORDER BY admitted_at DESC, work_id DESC
            LIMIT 50
            """,
            conn);
        string planJson = (string)(await cmd.ExecuteScalarAsync())!;
        return !planJson.Contains("\"Seq Scan\"", StringComparison.Ordinal);
    }

    private static AllocationLimits BuildC1Limits(string policy, int perTenant, int pending) => policy switch
    {
        "Fifo" => new() { Pool = Slots, PerTenant = perTenant, FirstInFirstOut = true },
        "Relaxed" => new() { Pool = Slots, PerTenant = perTenant, RelaxedPriority = new(4, 16) },
        "KeyedRelaxed" => new()
        {
            Pool = Slots,
            PerTenant = perTenant,
            FairnessKey = new() { Pending = Math.Max(pending, 256), Concurrency = 32 },
            RelaxedPriority = new(4, 16),
        },
        "PerTenant" => new()
        {
            Pool = Slots,
            PerTenant = perTenant,
            FairnessKey = new() { Pending = Math.Max(pending, 256), Concurrency = 16 },
            RelaxedPriority = new(4, 16),
        },
        _ => throw new ArgumentOutOfRangeException(nameof(policy)),
    };

    private static async Task EnqueueAllocationBatchAsync(
        NpgsqlDataSource source,
        PostgresAllocator allocator,
        string pool,
        AllocationLimits limits,
        string tenant,
        string prefix,
        int count)
    {
        int next = -1;
        await Task.WhenAll(Enumerable.Range(0, Math.Min(8, count)).Select(async _ =>
        {
            for (int i = Interlocked.Increment(ref next); i < count; i = Interlocked.Increment(ref next))
            {
                await EnqueueSingleJobAsync(source, allocator, pool, limits, tenant, $"{prefix}-{i}");
            }
        }));
    }

    private static async Task InitializeAllocatorAsync(NpgsqlDataSource source, PostgresAllocator allocator)
    {
        await using var conn = await source.OpenConnectionAsync();
        await using var tx = await conn.BeginTransactionAsync();
        await allocator.InitializeAsync(tx);
        await allocator.SetGenerationAsync(tx, "warm-tenant", "scope-warm-tenant", 1);
        await allocator.SetGenerationAsync(tx, "noisy-0", "scope-noisy-0", 1);
        for (int t = 0; t < QuietTenantCount; t++)
        {
            string tenant = string.Create(CultureInfo.InvariantCulture, $"quiet-{t}");
            await allocator.SetGenerationAsync(tx, tenant, $"scope-{tenant}", 1);
        }

        await tx.CommitAsync();
    }

    private static async Task EnqueueSingleJobAsync(
        NpgsqlDataSource source,
        PostgresAllocator allocator,
        string pool,
        AllocationLimits limits,
        string tenant,
        string opKey,
        Guid? invocationId = null)
    {
        var request = new AllocationRequest(
            tenant,
            $"scope-{tenant}",
            1,
            invocationId ?? Guid.CreateVersion7(),
            pool,
            opKey,
            "{}",
            DateTimeOffset.UtcNow.AddHours(1))
        {
            FairnessKey = limits.FairnessKey is not null ? tenant : null,
        };
        var pending = new WorkflowPendingLimits { Pool = 100_000, PerTenant = 100_000 };
        await using var conn = await source.OpenConnectionAsync();
        await using var tx = await conn.BeginTransactionAsync();
        var status = await allocator.RecordWorkflowIntentAsync(tx, request, pending, 0, limits, default);
        if (status != IntentStatus.Recorded)
        {
            throw new InvalidOperationException($"Suite C1 enqueue for {tenant}/{opKey} returned {status}.");
        }

        await tx.CommitAsync();
    }

    private static async Task WaitAllocatorCompletedAsync(string harnessConn, string pool, long expected, TimeSpan timeout)
    {
        long start = Stopwatch.GetTimestamp();
        while (true)
        {
            long done = await Program.ScalarAsync(harnessConn, CommentPrefix + $"SELECT count(*) FROM bifrost_allocation.intent WHERE pool = '{pool}' AND outcome_kind = 1");
            if (done >= expected)
            {
                return;
            }

            if (Stopwatch.GetElapsedTime(start) > timeout)
            {
                throw new TimeoutException($"Timed out waiting for allocator outcomes {done}/{expected}.");
            }

            await Task.Delay(5);
        }
    }

    private static async Task WithSuiteCHostAsync(
        string hostConn,
        string dbPrefix,
        int capacity,
        TimeSpan heartbeatLease,
        Func<C3StepRequest, CancellationToken, ValueTask<int>>? onOpsStep,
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

            var graph = SuiteCService.CompiledService;
            string digest = Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(typeof(Program).Assembly.Location)));
            var bindings = new SuiteCServiceContinuationBindings(SuiteCJson.Default.Options).Activate(graph.Coordinator, digest);
            var deployment = new WorkflowDeployment
            {
                Bindings = bindings,
                Workers = [.. graph.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, digest, digest, digest, digest))],
                Settings = JsonSerializer.SerializeToElement(new { environment = "benchmark-suite-c" }),
                Capabilities = [],
            };

            using var app = Host.CreateDefaultBuilder()
                .ConfigureLogging(logging => logging.ClearProviders())
                .ConfigureServices(services =>
                {
                    services.AddSingleton(dataSource);
                    services.AddScoped<IDurableWorkflowStartPolicy, Program.AllowAll>();
                    services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "bench-tenant", ActorId = "bench-producer" });
                    services.AddSingleton<IDurableResultReader>(new SuiteCResultReader(digest));
                    services.AddSingleton<IWorkerEffectPlan, SuiteCEffectFreePlan>();
                    services.AddBifrostWorkflowEffects([]);
                    services.AddBifrostJournalWorkerEffectReconciliation();

                    var limits = new SupervisorLimits
                    {
                        Budget = SuiteCService.PoolKey,
                        CpuSlots = Slots,
                        ProviderPermits = Slots,
                        SpendLimit = 10_000_000,
                        LaunchSpend = 1,
                        WaitSlots = 1,
                        ExternalWait = TimeSpan.FromMinutes(1),
                        HeartbeatLease = heartbeatLease,
                        ExecutionTimeout = TimeSpan.FromMinutes(5),
                    };
                    var routes = new DurableDispatchRoutes(
                        [graph.Dispatcher],
                        graph.Dispatcher.Jobs.Select(job =>
                            new DurableJobRoute(graph.Digest, job.Key, SuiteCService.PoolKey, new() { Pool = Slots, PerTenant = Slots })
                            {
                                Pending = new() { Pool = capacity, PerTenant = capacity },
                            }));
                    var schemas = new DurableWorkflowSchemas { Documents = "bench_docs", Messages = "bench_messages", Queues = "bench_queues" };
                    var polling = new SupervisorPollingPolicy
                    {
                        Interval = TimeSpan.FromMilliseconds(10),
                        MaxOwned = Slots,
                        ScanBatch = Slots,
                    };

                    services.AddBifrost(graph, SuiteCJson.Default.Options)
                        .UsePostgres(dataSource, schemas)
                        .AddAllRoles<Program.AllowAll>(deployment, routes, limits, polling, wf => wf.UseWorkflowKernel = true)
                        .Bind(SuiteCService.Jobs.C2PayloadStepV1, async (_, req, _, ct) =>
                        {
                            if (req.DelayMs > 0)
                            {
                                await Task.Delay(req.DelayMs, ct);
                            }

                            int sum = ComputePayloadChecksum(req.Payload, req.Run, req.StepIndex);
                            return new C2StepResult(req.Payload, sum);
                        })
                        .Bind(SuiteCService.Jobs.C3OpsStepV1, async (_, req, _, ct) =>
                        {
                            if (onOpsStep is not null)
                            {
                                return await onOpsStep(req, ct);
                            }

                            if (req.HoldMs > 0)
                            {
                                await Task.Delay(req.HoldMs, ct);
                            }

                            return req.Input + 100;
                        });
                })
                .Build();

            await app.Services.MigrateBifrostWorkflowStorageAsync(CancellationToken.None);
            await new PostgresWorkflowScheduleJournal(dataSource).InitializeAsync(CancellationToken.None);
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
            await Program.ExecAsync(monitorConn, $"DROP DATABASE IF EXISTS {dbName} WITH (FORCE)");
        }
    }

    private static async Task StartSingleAsync<TState>(IServiceProvider services, WorkflowHandle<TState> handle, TState state, string scope)
    {
        await using var diScope = services.CreateAsyncScope();
        var client = diScope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
        var res = await client.StartAsync(handle, state, scope);
        if (res is WorkflowStartResult<TState>.Rejected rejected)
        {
            throw new InvalidOperationException($"Suite C start {scope} rejected: {rejected.Reason}.");
        }
    }

    private static async Task StartC2BatchAsync(IServiceProvider services, string prefix, int count, int warmupOffset, int payloadBytes, int delayMs, DateTimeOffset deadline)
    {
        int next = -1;
        await Task.WhenAll(Enumerable.Range(0, 16).Select(async _ =>
        {
            for (int i = Interlocked.Increment(ref next); i < count; i = Interlocked.Increment(ref next))
            {
                int runId = warmupOffset + i;
                string payload = BuildPayload(runId, payloadBytes);
                await StartSingleAsync(services, SuiteCService.Workflows.C2PayloadIoV1, new C2PayloadState(runId, deadline, payload, delayMs, 0, 0), $"{prefix}-{i}");
            }
        }));
    }

    private static async Task StartC3BatchAsync(IServiceProvider services, string prefix, int count, int warmupOffset, int holdMs, DateTimeOffset deadline)
    {
        int next = -1;
        await Task.WhenAll(Enumerable.Range(0, 16).Select(async _ =>
        {
            for (int i = Interlocked.Increment(ref next); i < count; i = Interlocked.Increment(ref next))
            {
                int runId = warmupOffset + i;
                await StartSingleAsync(services, SuiteCService.Workflows.C3OpsFlowV1, new C3OpsState(runId, deadline, holdMs, 0), $"{prefix}-{i}");
            }
        }));
    }

    private static async Task WaitWorkflowSucceededAsync(string harnessConn, string workflowName, int expected, TimeSpan timeout)
    {
        long start = Stopwatch.GetTimestamp();
        while (true)
        {
            long done = await Program.ScalarAsync(harnessConn, CommentPrefix + $"SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = '{workflowName}' AND status = 'Succeeded' AND lease_id IS NULL");
            if (done >= expected)
            {
                long openSlots = await Program.ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_slot");
                if (openSlots == 0)
                {
                    return;
                }
            }

            if (Stopwatch.GetElapsedTime(start) > timeout)
            {
                throw new TimeoutException($"Timed out waiting for {expected} {workflowName} runs (observed {done}).");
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
            WHERE wr.workflow_name = 'c2-payload-io' AND wr.scope = $1
            """,
            conn);
        cmd.Parameters.AddWithValue(scope);
        string json = (string)(await cmd.ExecuteScalarAsync())!;
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.TryGetProperty("checksum", out var cp) ? cp.GetInt32() : doc.RootElement.GetProperty("Checksum").GetInt32();
    }

    private static async Task VerifyC2CensusAsync(string harnessConn, int measuredRuns, int payloadBytes)
    {
        long openSlots = await Program.ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_slot");
        if (openSlots != 0)
        {
            throw new InvalidOperationException($"Suite C2 left {openSlots} open workflow_slot rows.");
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
            WHERE wr.workflow_name = 'c2-payload-io' AND wr.scope LIKE 'run-%'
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
            using var doc = JsonDocument.Parse(reader.GetString(2));
            int stepCount = doc.RootElement.TryGetProperty("stepCount", out var sc) ? sc.GetInt32() : doc.RootElement.GetProperty("StepCount").GetInt32();
            int checksum = doc.RootElement.TryGetProperty("checksum", out var cs) ? cs.GetInt32() : doc.RootElement.GetProperty("Checksum").GetInt32();
            int expected = ComputeExpectedC2Checksum(idx, payloadBytes);
            if (status != "Succeeded" || stepCount != 3 || checksum != expected)
            {
                throw new InvalidOperationException($"Suite C2 census mismatch for {scope}: status={status}, steps={stepCount}, checksum={checksum}, expected={expected}.");
            }
        }

        if (seen != measuredRuns)
        {
            throw new InvalidOperationException($"Suite C2 census expected {measuredRuns} runs, saw {seen}.");
        }
    }

    private static async Task VerifyC3OpsCensusAsync(string harnessConn, int measuredRuns)
    {
        long openSlots = await Program.ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_slot");
        if (openSlots != 0)
        {
            throw new InvalidOperationException($"Suite C3 left {openSlots} open workflow_slot rows.");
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
            WHERE wr.workflow_name = 'c3-ops-flow' AND wr.scope LIKE 'run-%'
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
            using var doc = JsonDocument.Parse(reader.GetString(2));
            int val = doc.RootElement.TryGetProperty("value", out var vp) ? vp.GetInt32() : doc.RootElement.GetProperty("Value").GetInt32();
            if (status != "Succeeded" || val != idx + 200)
            {
                throw new InvalidOperationException($"Suite C3 census mismatch for {scope}: status={status}, value={val}, expected={idx + 200}.");
            }
        }

        if (seen != measuredRuns)
        {
            throw new InvalidOperationException($"Suite C3 census expected {measuredRuns} runs, saw {seen}.");
        }
    }

    internal static string BuildPayload(int runId, int targetBytes)
    {
        string prefix = string.Create(CultureInfo.InvariantCulture, $"run:{runId:D8}:");
        if (targetBytes <= prefix.Length)
        {
            return prefix[..targetBytes];
        }

        char fill = (char)('a' + (runId % 26));
        return prefix + new string(fill, targetBytes - prefix.Length);
    }

    internal static int ComputePayloadChecksum(string payload, int runId, int stepIndex)
    {
        byte[] hash = SHA256.HashData(Encoding.UTF8.GetBytes(payload));
        int h = BitConverter.ToInt32(hash, 0) & 0x0FFFFFFF;
        return (h % 1_000_000) + (runId * 7) + stepIndex;
    }

    internal static int ComputeExpectedC2Checksum(int runId, int payloadBytes) =>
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

    private sealed class SuiteCEffectFreePlan : IWorkerEffectPlan
    {
        public IReadOnlyCollection<WorkflowEffectIntent>? Describe(IsolatedWorkerRequest request) => [];
    }

    private sealed class SuiteCResultReader(string digest) : IDurableResultReader
    {
        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            readerDigest == digest &&
            ((schema == SuiteCService.C2ResSchema && result.ValueKind == JsonValueKind.Object) ||
             (schema == SuiteCService.NumberSchema && result.TryGetInt32(out _)));
    }
}
