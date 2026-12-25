using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization;

using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Wolverine;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Routes;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using PostgresDispatchBench;

using Wolverine;
using Wolverine.Postgresql;

// Benchmark graphs intentionally use simplified non-review terminal edges.
#pragma warning disable BF113

namespace BifrostWolverineBench;

public sealed record WolverineTxState(int Run, DateTimeOffset Deadline, int Value);

public sealed record WolverineOrderCompleted(
    Guid EmissionId,
    string Scope,
    long Revision,
    string End,
    int OrderId,
    int Amount) : IWorkflowTerminalMessage;

[Bifrost.Services.Service(Service)]
[IncludesWorkflow<WolverineTxEmitFlow>]
internal static partial class WolverineSuiteBService
{
    internal const string Service = "bench-suite-b-wolverine";
    internal const string PoolKey = "suiteb-wlv-pool";
    internal const string NumberSchema = "bench.suiteb.wlv.number.v1";

    public static Pool WorkPool { get; } = new(PoolKey);

    public static MessageContract<WolverineOrderCompleted> OrderCompletedContract { get; } =
        new("bench.suiteb.wlv.order-completed.v1", 1);

    public static Job<int, int> ProcessOrderWork { get; } = new("wlv-process-order", 1)
    {
        InputSchema = NumberSchema,
        ResultSchema = NumberSchema,
        Pool = WorkPool,
        HandlerKey = "bench.suiteb.wlv.process-order",
        Recovery = JobRecovery.Idempotent,
    };

    [Binding("bench.suiteb.wlv.emit-order")]
    internal static WolverineOrderCompleted ProjectOrderCompleted(WolverineTxState state, CompletionReceipt receipt) =>
        new(receipt.EmissionId, receipt.Scope, receipt.Revision, receipt.End, state.Run, state.Value);
}

[Workflow("b3-wlv-tx-emit", 1, "bench.suiteb.wlv.txemit.v1")]
internal sealed class WolverineTxEmitFlow : Workflow<WolverineTxState>
{
    public override WorkflowPlan<WolverineTxState> Flow =>
    [
        Dispatch("process", WolverineSuiteBService.ProcessOrderWork, static s => s.Run, static s => s.Deadline, static (s, r) => s with { Value = r }),
        Emit("emitted", WolverineSuiteBService.OrderCompletedContract, WolverineSuiteBService.ProjectOrderCompleted),
    ];
}

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(WolverineTxState))]
[JsonSerializable(typeof(WolverineOrderCompleted))]
[JsonSerializable(typeof(CompletionReceipt))]
[JsonSerializable(typeof(DateTimeOffset))]
[JsonSerializable(typeof(int))]
internal sealed partial class WolverineSuiteBJson : JsonSerializerContext;

public sealed class WolverineInboxCollector
{
    private int deliveredCount;

    public int DeliveredCount => Volatile.Read(ref deliveredCount);

    public ConcurrentDictionary<string, WolverineOrderCompleted> ByScope { get; } = new(StringComparer.Ordinal);

    public void Record(WolverineOrderCompleted message)
    {
        if (ByScope.TryAdd(message.Scope, message))
        {
            Interlocked.Increment(ref deliveredCount);
        }
    }
}

public static class WolverineOrderCompletedHandler
{
    public static async Task Handle(
        WolverineOrderCompleted message,
        Envelope envelope,
        WorkflowTransactions transactions,
        WolverineInboxCollector collector,
        CancellationToken ct)
    {
        bool recorded = await transactions.ExecuteAsync(ExecutionTransaction.Resume, message.EmissionId, envelope, async (context, token) =>
        {
            var verified = await WorkflowEmissionReceipt.ReadCurrentAsync(context, message.EmissionId, envelope.Body, token);
            return verified is not null;
        }, ct);

        if (recorded)
        {
            collector.Record(message);
        }
    }
}

internal static class Program
{
    private const string HarnessTag = "comparison-harness";
    private const string CommentPrefix = "/* comparison-harness */ ";
    private const int Slots = 128;
    private const int WarmupRuns = 32;
    private const int Producers = 16;

    private const string Header =
        "mode,engine,jobs,enqueue_s,enqueue_per_s,drain_s,drain_per_s,total_s,total_per_s," +
        "commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,wal_syncs_per_job," +
        "store_cpu_ms_per_job,worker_cpu_ms_per_job,handled,p50_ms,p95_ms,p99_ms,wake_lag_p99_ms";

    public static async Task<int> Main(string[] args)
    {
        if (args.Length < 2)
        {
            throw new ArgumentException("Usage: BifrostWolverineBench <host-conn> (--barrier-probe-suite-b | <depths> <out-csv>)");
        }

        string hostConn = args[0];
        if (string.Equals(args[1], "--barrier-probe-suite-b", StringComparison.Ordinal))
        {
            await RunBarrierProbeAsync(hostConn);
            return 0;
        }

        int[] depths = args[1]
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(s => int.Parse(s, CultureInfo.InvariantCulture))
            .ToArray();
        string outCsv = args.Length > 2 ? args[2] : "bifrost-wolverine-suite-b.csv";

        var lines = new List<string> { Header };
        foreach (int depth in depths)
        {
            string row = await RunCellAsync(hostConn, depth);
            lines.Add(row);
        }

        string? dir = Path.GetDirectoryName(outCsv);
        if (!string.IsNullOrEmpty(dir))
        {
            Directory.CreateDirectory(dir);
        }

        await File.WriteAllLinesAsync(outCsv, lines);
        foreach (string line in lines)
        {
            Console.WriteLine(line);
        }

        return 0;
    }

    // A rollback must leave neither an order nor a run. The commit case must produce a receipt
    // after the terminal emission passes through the Wolverine outbox and inbox.
    private static async Task RunBarrierProbeAsync(string hostConn)
    {
        bool allPassed = false;
        string detail = string.Empty;

        await WithWolverineHostAsync(hostConn, "bwlv_probe_b3", 512, async (app, harnessConn, collector, _) =>
        {
            await EnsureBenchOrdersTableAsync(harnessConn);
            var dataSource = app.Services.GetRequiredService<NpgsqlDataSource>();
            var deadline = DateTimeOffset.UtcNow.AddHours(1);

            await using (var conn = await dataSource.OpenConnectionAsync())
            await using (var tx = await conn.BeginTransactionAsync())
            {
                await using (var cmd = new NpgsqlCommand("INSERT INTO bench_orders (order_id, scope, amount) VALUES ($1, $2, $3)", conn, tx))
                {
                    cmd.Parameters.AddWithValue(999901);
                    cmd.Parameters.AddWithValue("probe-wlv-rb");
                    cmd.Parameters.AddWithValue(999);
                    await cmd.ExecuteNonQueryAsync();
                }

                await using var scope = app.Services.CreateAsyncScope();
                var client = scope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
                var (startResult, _) = await client.StartWorkflowAsync(
                    WolverineSuiteBService.Workflows.B3WlvTxEmitV1,
                    new WolverineTxState(999901, deadline, 0),
                    "probe-wlv-rb",
                    tx);
                if (startResult is WorkflowStartResult.Rejected)
                {
                    throw new InvalidOperationException("Rollback probe start was unexpectedly rejected.");
                }

                await tx.RollbackAsync();
            }

            long rbOrders = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bench_orders WHERE scope = 'probe-wlv-rb'");
            long rbRuns = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE scope = 'probe-wlv-rb'");

            await StartOrderAtomicAsync(app.Services, dataSource, 42, deadline, "probe-wlv-ok");
            await WaitTerminalAndInboxAsync(harnessConn, collector, expectedRuns: 1, expectedInbox: 1, TimeSpan.FromMinutes(1));

            long okOrders = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bench_orders WHERE scope = 'probe-wlv-ok'");
            long okReceipts = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_emission_receipt WHERE scope = 'probe-wlv-ok'");
            bool delivered = collector.ByScope.TryGetValue("probe-wlv-ok", out var msg) && msg.Amount == 4200 && msg.OrderId == 42;

            allPassed = rbOrders == 0 && rbRuns == 0 && okOrders == 1 && okReceipts == 1 && delivered;
            detail = $"rollback_orders={rbOrders}, rollback_runs={rbRuns}, commit_orders={okOrders}, receipts={okReceipts}, wolverine_inbox_delivered={delivered}";
        });

        Console.WriteLine(JsonSerializer.Serialize(new
        {
            suite = "suite-b",
            passed = allPassed,
            arms = new Dictionary<string, object>(StringComparer.Ordinal)
            {
                ["bifrost-wolverine-tx-admit-emit"] = new
                {
                    step_barrier_verified = allPassed,
                    detail,
                },
            },
        }));

        if (!allPassed)
        {
            throw new InvalidOperationException($"BifrostWolverineBench Suite B3 barrier probe failed: {detail}");
        }
    }

    private static async Task<string> RunCellAsync(string hostConn, int runs)
    {
        int capacity = ((WarmupRuns + runs) * 4) + 1024;
        string dbPrefix = string.Create(CultureInfo.InvariantCulture, $"bwlv_b3_{runs}");
        string monitorConn = $"{hostConn};Database=postgres;Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
        string resultRow = string.Empty;

        await WithWolverineHostAsync(hostConn, dbPrefix, capacity, async (app, harnessConn, collector, dbName) =>
        {
            await EnsureBenchOrdersTableAsync(harnessConn);
            var dataSource = app.Services.GetRequiredService<NpgsqlDataSource>();
            var deadline = DateTimeOffset.UtcNow.AddHours(2);

            await RunBatchAsync(app.Services, dataSource, "warm", WarmupRuns, warmupOffset: 100_000, deadline);
            await WaitTerminalAndInboxAsync(harnessConn, collector, WarmupRuns, WarmupRuns, TimeSpan.FromMinutes(3));

            await ExecAsync(harnessConn, "VACUUM ANALYZE");
            await Task.Delay(500);
            await ExecAsync(monitorConn, "CHECKPOINT");
            await ExecAsync(monitorConn, "SELECT pg_stat_statements_reset()");

            var before = await ReadCountersAsync(monitorConn, dbName);
            var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);
            long started = Stopwatch.GetTimestamp();

            await RunBatchAsync(app.Services, dataSource, "run", runs, warmupOffset: 0, deadline);
            await WaitTerminalAndInboxAsync(harnessConn, collector, WarmupRuns + runs, WarmupRuns + runs, TimeSpan.FromMinutes(5));

            double seconds = Stopwatch.GetElapsedTime(started).TotalSeconds;
            var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
            var after = await ReadCountersAsync(monitorConn, dbName);

            await VerifyCensusAsync(harnessConn, collector, WarmupRuns, runs);

            double n = runs;
            resultRow = string.Create(
                CultureInfo.InvariantCulture,
                $"bifrost-wolverine-tx-admit-emit,Bifrost-wolverine,{runs},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1}," +
                $"{(after.Commits - before.Commits) / n:F4},{(after.Statements - before.Statements) / n:F3},{(after.WalBytes - before.WalBytes) / n:F1}," +
                $"{(after.DbMs - before.DbMs) / n:F3},{(after.WalSyncs - before.WalSyncs) / n:F4}," +
                $"{BenchCpu.MsPerJob(cpuBefore.StoreNs, cpuAfter.StoreNs, runs)},{BenchCpu.MsPerJob(cpuBefore.WorkerNs, cpuAfter.WorkerNs, runs)},{runs},,,,");
        });

        return resultRow;
    }

    private static async Task RunBatchAsync(
        IServiceProvider services,
        NpgsqlDataSource dataSource,
        string prefix,
        int count,
        int warmupOffset,
        DateTimeOffset deadline)
    {
        int next = -1;
        await Task.WhenAll(Enumerable.Range(0, Producers).Select(async _ =>
        {
            for (int i = Interlocked.Increment(ref next); i < count; i = Interlocked.Increment(ref next))
            {
                int orderId = warmupOffset + i + 1;
                await StartOrderAtomicAsync(services, dataSource, orderId, deadline, $"{prefix}-{i}");
            }
        }));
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
            await using (var cmd = new NpgsqlCommand("INSERT INTO bench_orders (order_id, scope, amount) VALUES ($1, $2, $3)", conn, tx))
            {
                cmd.Parameters.AddWithValue(orderId);
                cmd.Parameters.AddWithValue(scope);
                cmd.Parameters.AddWithValue(orderId * 100);
                await cmd.ExecuteNonQueryAsync();
            }

            await using var diScope = services.CreateAsyncScope();
            var client = diScope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
            var (res, stagedCommit) = await client.StartWorkflowAsync(
                WolverineSuiteBService.Workflows.B3WlvTxEmitV1,
                new WolverineTxState(orderId, deadline, 0),
                scope,
                tx);
            if (res is WorkflowStartResult.Rejected rejected)
            {
                throw new InvalidOperationException($"Atomic Wolverine workflow start rejected for {scope}: {rejected.Reason}");
            }

            commit = stagedCommit;
            await tx.CommitAsync();
        }

        await commit.AfterCommitAsync();
    }

    private static async Task WithWolverineHostAsync(
        string hostConn,
        string dbPrefix,
        int capacity,
        Func<IHost, string, WolverineInboxCollector, string, Task> body)
    {
        string dbName = string.Create(CultureInfo.InvariantCulture, $"{dbPrefix}_{Environment.TickCount64}");
        string monitorConn = $"{hostConn};Database=postgres;Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
        await ExecAsync(monitorConn, $"CREATE DATABASE {dbName}");
        try
        {
            string connection = $"{hostConn};Database={dbName};Application Name=bifrost-wolverine-worker;Maximum Pool Size=128";
            string harnessConn = $"{hostConn};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
            await using var dataSource = NpgsqlDataSource.Create(connection);

            var graph = WolverineSuiteBService.CompiledService;
            string digest = Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(typeof(Program).Assembly.Location)));
            var bindings = new WolverineSuiteBServiceContinuationBindings(WolverineSuiteBJson.Default.Options).Activate(graph.Coordinator, digest);
            var deployment = new WorkflowDeployment
            {
                Bindings = bindings,
                Workers = [.. graph.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, digest, digest, digest, digest))],
                Settings = JsonSerializer.SerializeToElement(new { environment = "benchmark-suite-b-wolverine" }),
                Capabilities = [TerminalEmission.Capability],
            };

            var schemas = new DurableWorkflowSchemas
            {
                Documents = "bifrost_bench_doc",
                Messages = "bifrost_bench_msg",
                Queues = "bifrost_bench_q",
            };
            var collector = new WolverineInboxCollector();

            using var app = Host.CreateDefaultBuilder()
                .ConfigureLogging(logging => logging.ClearProviders())
                .UseWolverine(opts =>
                {
                    opts.Durability.Mode = DurabilityMode.Solo;
                    opts.Durability.MessageIdentity = MessageIdentity.IdAndDestination;
                    opts.UseSystemTextJsonForSerialization(stj =>
                    {
                        stj.PropertyNamingPolicy = JsonNamingPolicy.CamelCase;
                        stj.DefaultIgnoreCondition = JsonIgnoreCondition.Never;
                    });

                    opts.Services.AddSingleton(dataSource);
                    opts.Services.AddSingleton(collector);
                    opts.Services.AddScoped<IDurableWorkflowStartPolicy, AllowAll>();
                    opts.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "bench-tenant", ActorId = "bench-producer" });
                    opts.Services.AddSingleton<IDurableResultReader>(new NumberReader(digest));
                    opts.Services.AddSingleton<IWorkerEffectPlan, EffectFreePlan>();
                    opts.Services.AddBifrostWorkflowEffects([]);
                    opts.Services.AddBifrostJournalWorkerEffectReconciliation();

                    var limits = new SupervisorLimits
                    {
                        Budget = WolverineSuiteBService.PoolKey,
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
                            new DurableJobRoute(graph.Digest, job.Key, WolverineSuiteBService.PoolKey, new() { Pool = Slots, PerTenant = Slots })
                            {
                                Pending = new() { Pool = capacity, PerTenant = capacity },
                            }));
                    var polling = new SupervisorPollingPolicy
                    {
                        Interval = TimeSpan.FromMilliseconds(10),
                        MaxOwned = Slots,
                        ScanBatch = Slots,
                    };

                    opts.Services.AddBifrost(graph, WolverineSuiteBJson.Default.Options)
                        .UsePostgres(opts, dataSource, schemas)
                        .AddAllRoles<AllowAll>(deployment, routes, limits, polling, workflow => workflow.UseWorkflowKernel = true)
                        .Bind(WolverineSuiteBService.Jobs.WlvProcessOrderV1, static (_, orderId, _, _) => ValueTask.FromResult(orderId * 100));

                    opts.AddBifrostWolverineMessaging();
                    opts.Services.AddWorkflowTerminalMessage(
                        WolverineSuiteBService.OrderCompletedContract.Schema,
                        WolverineSuiteBService.OrderCompletedContract.Version,
                        digest,
                        WolverineSuiteBJson.Default.WolverineOrderCompleted);
                    opts.PublishMessage<WolverineOrderCompleted>().ToPostgresqlQueue("bench_wlv_events").UseDurableOutbox();
                    opts.Discovery.IncludeType(typeof(WolverineOrderCompletedHandler));
                    opts.ListenToPostgresqlQueue("bench_wlv_events").UseDurableInbox();
                })
                .Build();

            if (app.Services.GetRequiredService<ITerminalOutboxEmitter>() is not WolverineTerminalOutboxEmitter)
            {
                throw new InvalidOperationException("WolverineTerminalOutboxEmitter was not registered as ITerminalOutboxEmitter.");
            }

            await app.Services.MigrateBifrostWorkflowStorageAsync();
            await app.StartAsync();
            try
            {
                await body(app, harnessConn, collector, dbName);
            }
            finally
            {
                await app.StopAsync();
            }
        }
        finally
        {
            await DropDatabaseAsync(monitorConn, dbName);
        }
    }

    private static async Task VerifyCensusAsync(string harnessConn, WolverineInboxCollector collector, int warmupRuns, int measuredRuns)
    {
        long openSlots = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_slot");
        if (openSlots != 0)
        {
            throw new InvalidOperationException($"Wolverine B3 left {openSlots} open workflow_slot rows.");
        }

        long orders = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bench_orders");
        long receipts = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_emission_receipt");
        if (orders != warmupRuns + measuredRuns)
        {
            throw new InvalidOperationException($"Wolverine B3 expected {warmupRuns + measuredRuns} bench_orders rows, saw {orders}.");
        }

        if (receipts != warmupRuns + measuredRuns)
        {
            throw new InvalidOperationException($"Wolverine B3 expected {warmupRuns + measuredRuns} emission receipts, saw {receipts}.");
        }

        for (int i = 0; i < measuredRuns; i++)
        {
            string scope = $"run-{i}";
            int expectedOrderId = i + 1;
            int expectedAmount = expectedOrderId * 100;
            if (!collector.ByScope.TryGetValue(scope, out var msg) || msg.OrderId != expectedOrderId || msg.Amount != expectedAmount)
            {
                throw new InvalidOperationException($"Wolverine B3 inbox mismatch for {scope}: msg={msg}.");
            }
        }

        await Console.Error.WriteLineAsync($"Bifrost Wolverine Suite B3 census OK: measured={measuredRuns}, orders={orders}, receipts={receipts}, inbox={collector.DeliveredCount}.");
    }

    private static async Task WaitTerminalAndInboxAsync(
        string harnessConn,
        WolverineInboxCollector collector,
        int expectedRuns,
        int expectedInbox,
        TimeSpan timeout)
    {
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_run WHERE workflow_name = 'b3-wlv-tx-emit' AND status = 'Succeeded' AND lease_id IS NULL",
            conn);
        long start = Stopwatch.GetTimestamp();
        while (true)
        {
            long done = Convert.ToInt64(await cmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
            if (done >= expectedRuns && collector.DeliveredCount >= expectedInbox)
            {
                long openSlots = await ScalarAsync(harnessConn, CommentPrefix + "SELECT count(*) FROM bifrost_server.workflow_slot");
                if (openSlots == 0)
                {
                    return;
                }
            }

            if (Stopwatch.GetElapsedTime(start) > timeout)
            {
                throw new TimeoutException($"Timed out waiting for Wolverine B3 runs={done}/{expectedRuns}, inbox={collector.DeliveredCount}/{expectedInbox}.");
            }

            await Task.Delay(5);
        }
    }

    private static Task EnsureBenchOrdersTableAsync(string connStr) =>
        ExecAsync(
            connStr,
            """
            CREATE TABLE IF NOT EXISTS bench_orders (
                order_id integer PRIMARY KEY,
                scope text NOT NULL UNIQUE,
                amount integer NOT NULL,
                created_at timestamptz NOT NULL DEFAULT now()
            );
            """);

    private static async Task<(long Statements, long WalBytes, double DbMs, long Commits, long WalSyncs)> ReadCountersAsync(string monitorConn, string dbName)
    {
        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync();
        await using var verCmd = new NpgsqlCommand(CommentPrefix + "SELECT current_setting('server_version_num')::int", conn);
        int pgVer = Convert.ToInt32(await verCmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
        string walSyncExpr = pgVer >= 180000
            ? "(SELECT coalesce(sum(fsyncs), 0)::bigint FROM pg_stat_io WHERE object = 'wal')"
            : "(SELECT wal_sync::bigint FROM pg_stat_wal)";

        await using var cmd = new NpgsqlCommand(
            CommentPrefix + $"""
            SELECT
                coalesce((SELECT sum(s.calls)::bigint FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid WHERE d.datname = @db AND s.query NOT LIKE '%{HarnessTag}%'), 0),
                coalesce((SELECT sum(s.wal_bytes)::bigint FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid WHERE d.datname = @db AND s.query NOT LIKE '%{HarnessTag}%'), 0),
                coalesce((SELECT sum(s.total_exec_time)::double precision FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid WHERE d.datname = @db AND s.query NOT LIKE '%{HarnessTag}%'), 0.0),
                (SELECT xact_commit::bigint FROM pg_stat_database WHERE datname = @db),
                {walSyncExpr}
            """,
            conn);
        cmd.Parameters.AddWithValue("db", dbName);
        await using var r = await cmd.ExecuteReaderAsync();
        await r.ReadAsync();
        return (r.GetInt64(0), r.GetInt64(1), r.GetDouble(2), r.GetInt64(3), r.GetInt64(4));
    }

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

    private static async Task DropDatabaseAsync(string monitorConn, string dbName)
    {
        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync();
        await using var term = new NpgsqlCommand($"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{dbName}' AND pid <> pg_backend_pid()", conn);
        await term.ExecuteNonQueryAsync();
        await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {dbName}", conn);
        await drop.ExecuteNonQueryAsync();
    }

    private sealed class AllowAll : IDurableWorkflowStartPolicy, IWorkflowRunAccess
    {
        public ValueTask<bool> AuthorizeAsync(
            RemoteJobPrincipal principal,
            WorkflowRunIdentity run,
            WorkflowRunOperation operation,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.TenantId == run.Tenant && principal.ActorId == "bench-producer");

        public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(
            RemoteJobPrincipal principal,
            string service,
            VersionedKey workflow,
            string stateSchema,
            JsonElement initialState,
            string deliveryKey,
            CancellationToken cancellationToken)
        {
            using var empty = JsonDocument.Parse("{}");
            return ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Allowed, empty.RootElement.Clone(), deliveryKey, 1));
        }
    }

    private sealed class EffectFreePlan : IWorkerEffectPlan
    {
        public IReadOnlyCollection<WorkflowEffectIntent>? Describe(IsolatedWorkerRequest request) => [];
    }

    private sealed class NumberReader(string digest) : IDurableResultReader
    {
        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            schema == WolverineSuiteBService.NumberSchema && readerDigest == digest && result.TryGetInt32(out _);
    }
}

#pragma warning restore BF113
