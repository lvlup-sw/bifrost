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
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using PostgresDispatchBench;

namespace BifrostWorkflowBench;

/// <summary>
/// The Bifrost arm of the workflow workload: a generated three-step workflow on the trusted single-host topology the
/// Durable README documents (in-process worker, supervisor polling, batch dispatch at its default), started through
/// <see cref="IWorkflowRunClient"/>.
/// </summary>
/// <remarks>
/// Each cell creates a fresh database, starts the host, drains a warm-up of 64 runs, then starts the measured runs from
/// 16 concurrent producers with the clock running and stops it when every run has a durable success outcome.
/// Usage: <c>BifrostWorkflowBench &lt;postgres-host-conn&gt; &lt;depths&gt; [out.csv]</c>.
/// </remarks>
internal static class Program
{
    private const string HarnessTag = "comparison-harness";
    private const int WarmupRuns = 64;
    private const int Producers = 16;
    private const int Slots = 128;
    private const int Steps = 3;
    private static readonly int PollMs = int.TryParse(Environment.GetEnvironmentVariable("BENCH_SUPERVISOR_POLL_MS"), CultureInfo.InvariantCulture, out int ms) ? ms : 10;

    // Unset exercises the public host defaults. Explicit modes are for diagnosis.
    private static readonly bool? KernelOverride = Environment.GetEnvironmentVariable("BIFROST_BENCH_WORKFLOW_KERNEL") switch
    {
        "0" => false,
        "1" => true,
        null => null,
        _ => throw new ArgumentException("BIFROST_BENCH_WORKFLOW_KERNEL must be 0 or 1."),
    };

    private static bool UseWorkflowKernel => KernelOverride ?? true;

    public static async Task Main(string[] args)
    {
        CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
        if (args.Length >= 4 && string.Equals(args[0], "--suite-c3-worker", StringComparison.Ordinal))
        {
            int submitRuns = args.Length >= 5 ? int.Parse(args[4], CultureInfo.InvariantCulture) : 0;
            int holdMs = args.Length >= 6 ? int.Parse(args[5], CultureInfo.InvariantCulture) : 0;
            await SuiteCRunner.RunC3ChildWorkerAsync(args[1], args[2], args[3], submitRuns, holdMs);
            return;
        }

        string host = args[0];
        if (args.Length > 1 && string.Equals(args[1], "--barrier-probe", StringComparison.Ordinal))
        {
            await RunBarrierProbeAsync(host);
            return;
        }

        if (args.Length > 1 && string.Equals(args[1], "--barrier-probe-suite-a", StringComparison.Ordinal))
        {
            await SuiteARunner.RunBarrierProbeAsync(host);
            return;
        }

        if (args.Length > 1 && string.Equals(args[1], "--barrier-probe-suite-b", StringComparison.Ordinal))
        {
            await SuiteBRunner.RunBarrierProbeAsync(host);
            return;
        }

        if (args.Length > 1 && string.Equals(args[1], "--barrier-probe-suite-c", StringComparison.Ordinal))
        {
            await SuiteCRunner.RunBarrierProbeAsync(host);
            return;
        }

        string modeArg = "three-steps";
        int depthArgIdx = 1;
        if (args.Length > 2 && string.Equals(args[1], "--mode", StringComparison.Ordinal))
        {
            modeArg = args[2];
            depthArgIdx = 3;
        }

        int[] depths = args[depthArgIdx].Split(',', StringSplitOptions.RemoveEmptyEntries).Select(x => int.Parse(x, CultureInfo.InvariantCulture)).ToArray();
        await using StreamWriter? output = args.Length > depthArgIdx + 1 ? new StreamWriter(args[depthArgIdx + 1]) : null;
        if (SuiteBRunner.IsSuiteBMode(modeArg.Split(',')[0]))
        {
            await EmitAsync(output, "mode,engine,jobs,drain_s,drain_per_s,handler_s,handler_per_s,event_s,event_per_s,commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,wal_syncs_per_job,store_cpu_ms_per_job,worker_cpu_ms_per_job,completed_workflows,p50_ms,p95_ms,p99_ms,wake_lag_p99_ms");
            foreach (string mode in SuiteBRunner.ExpandModes(modeArg))
            {
                foreach (int runs in depths)
                {
                    await EmitAsync(output, await SuiteBRunner.RunCellAsync(host, mode, runs));
                }
            }

            return;
        }

        if (SuiteCRunner.IsSuiteCMode(modeArg.Split(',')[0]))
        {
            await EmitAsync(output, SuiteCRunner.CsvHeader);
            foreach (string mode in SuiteCRunner.ExpandModes(modeArg))
            {
                foreach (int runs in depths)
                {
                    foreach (string row in await SuiteCRunner.RunModeRowsAsync(host, mode, runs))
                    {
                        await EmitAsync(output, row);
                    }
                }
            }

            return;
        }

        await EmitAsync(output, "mode,engine,jobs,drain_s,drain_per_s,handler_s,handler_per_s,event_s,event_per_s,commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,wal_syncs_per_job,store_cpu_ms_per_job,worker_cpu_ms_per_job,completed_workflows");
        if (string.Equals(modeArg, "three-steps", StringComparison.OrdinalIgnoreCase))
        {
            foreach (int runs in depths)
            {
                await EmitAsync(output, await RunCellAsync(host, runs));
            }

            return;
        }

        foreach (string mode in SuiteARunner.ExpandModes(modeArg))
        {
            foreach (int runs in depths)
            {
                await EmitAsync(output, await SuiteARunner.RunCellAsync(host, mode, runs));
            }
        }
    }

    private static async Task RunBarrierProbeAsync(string hostConn)
    {
        string dbName = string.Create(CultureInfo.InvariantCulture, $"bwf_probe_{Environment.TickCount64}");
        string monitorConn = $"{hostConn};Database=postgres;Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
        await ExecAsync(monitorConn, $"CREATE DATABASE {dbName}");
        try
        {
            string connection = $"{hostConn};Database={dbName};Application Name=bifrost-worker";
            string probeConn = $"{hostConn};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
            var graph = BenchFlow.CompiledService;
            string digest = Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(typeof(Program).Assembly.Location)));
            var bindings = new BenchFlowContinuationBindings(BenchJson.Default.Options).Activate(graph.Coordinator, digest);
            var deployment = new WorkflowDeployment
            {
                Bindings = bindings,
                Workers = [.. graph.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, digest, digest, digest, digest))],
                Settings = JsonSerializer.SerializeToElement(new { environment = "benchmark" }),
                Capabilities = [],
            };
            long step1DurableCount = -1;
            using var app = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).ConfigureServices(services =>
            {
                services.AddScoped<IDurableWorkflowStartPolicy, AllowAll>();
                services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "bench-tenant", ActorId = "bench-producer" });
                services.AddSingleton<IDurableResultReader>(new NumberReader(digest));
                services.AddSingleton<IWorkerEffectReconciler>(new NoEffects());
                var limits = new SupervisorLimits
                {
                    Budget = BenchFlow.PoolKey,
                    CpuSlots = Slots,
                    ProviderPermits = Slots,
                    SpendLimit = 1_000_000,
                    LaunchSpend = 1,
                    WaitSlots = 1,
                    ExternalWait = TimeSpan.FromMinutes(1),
                    HeartbeatLease = TimeSpan.FromSeconds(30),
                    ExecutionTimeout = TimeSpan.FromMinutes(5),
                };
                var routes = new DurableDispatchRoutes([graph.Dispatcher], graph.Dispatcher.Jobs.Select(job =>
                    new DurableJobRoute(graph.Digest, job.Key, BenchFlow.PoolKey, new() { Pool = Slots, PerTenant = Slots })
                    {
                        Pending = new() { Pool = 128, PerTenant = 128 },
                    }));
                var schemas = new DurableWorkflowSchemas { Documents = "bench_docs", Messages = "bench_messages", Queues = "bench_queues" };
                var polling = new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(PollMs), MaxOwned = Slots, ScanBatch = Slots };
                services.AddBifrost(graph, BenchJson.Default.Options)
                    .UsePostgres(connection, schemas)
                    .AddAllRoles<AllowAll>(deployment, routes, limits, polling,
                        KernelOverride is { } enabled ? workflow => workflow.UseWorkflowKernel = enabled : null)
                    .Bind(BenchFlow.Jobs.StepV1, async (_, input, _, _) =>
                    {
                        if (input == 1)
                        {
                            string sql = UseWorkflowKernel
                                ? "SELECT count(*) FROM bifrost_server.workflow_run WHERE revision >= 2"
                                : "SELECT count(*) FROM bifrost_allocation.coordinator_record WHERE service_schema = 'bench_docs' AND record_kind = 'run' AND coalesce(payload#>>'{State,value}', payload#>>'{State,Value}')::int >= 1";
                            Volatile.Write(ref step1DurableCount, await ScalarAsync(probeConn, sql));
                        }

                        return input + 1;
                    });
            }).Build();
            await app.Services.MigrateBifrostWorkflowStorageAsync(CancellationToken.None);
            await app.StartAsync();
            try
            {
                await StartRunsAsync(app.Services, "probe", 1);
                await WaitForSuccessAsync(connection, 1, TimeSpan.FromMinutes(1));
            }
            finally
            {
                await app.StopAsync();
            }

            long observed = Volatile.Read(ref step1DurableCount);
            bool verified = observed >= 1;
            int cpus = int.TryParse(Environment.GetEnvironmentVariable("DOTNET_PROCESSOR_COUNT"), CultureInfo.InvariantCulture, out int c) && c > 0 ? c : Environment.ProcessorCount;
            Console.WriteLine(JsonSerializer.Serialize(new
            {
                arm = "bifrost-workflow",
                step_barrier_verified = verified,
                worker_cpus = cpus,
                log_mode = "clear",
                detail = $"step1 durable row count observed at step2 entry={observed}",
            }));
            if (!verified)
            {
                throw new InvalidOperationException($"Bifrost embedded step1 was not durably committed before step2 ran (observed={observed}).");
            }
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await ExecAsync(monitorConn, $"DROP DATABASE IF EXISTS {dbName} WITH (FORCE)");
        }
    }

    private static async Task EmitAsync(StreamWriter? output, string line)
    {
        Console.WriteLine(line);
        if (output is not null)
        {
            await output.WriteLineAsync(line);
            await output.FlushAsync();
        }
    }

    /// <remarks>Set BIFROST_BENCH_KEEP_DB to 1 to inspect the database after the cell finishes.</remarks>
    private static async Task<string> RunCellAsync(string hostConn, int runs)
    {
        string dbName = string.Create(CultureInfo.InvariantCulture, $"bwf_{runs}_{Environment.TickCount64}");
        string monitorConn = $"{hostConn};Database=postgres;Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
        await ExecAsync(monitorConn, $"CREATE DATABASE {dbName}");
        try
        {
            string connection = $"{hostConn};Database={dbName};Application Name=bifrost-worker";
            string harnessConn = $"{hostConn};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none";
            var graph = BenchFlow.CompiledService;
            string digest = Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(typeof(Program).Assembly.Location)));
            var bindings = new BenchFlowContinuationBindings(BenchJson.Default.Options).Activate(graph.Coordinator, digest);
            var deployment = new WorkflowDeployment
            {
                Bindings = bindings,
                Workers = [.. graph.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, digest, digest, digest, digest))],
                Settings = JsonSerializer.SerializeToElement(new { environment = "benchmark" }),
                Capabilities = [],
            };
            int capacity = WarmupRuns + runs + 1024;

            using var app = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).ConfigureServices(services =>
            {
                services.AddScoped<IDurableWorkflowStartPolicy, AllowAll>();
                services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "bench-tenant", ActorId = "bench-producer" });
                services.AddSingleton<IDurableResultReader>(new NumberReader(digest));
                services.AddSingleton<IWorkerEffectReconciler>(new NoEffects());
                var limits = new SupervisorLimits
                {
                    Budget = BenchFlow.PoolKey,
                    CpuSlots = Slots,
                    ProviderPermits = Slots,
                    SpendLimit = 1_000_000,
                    LaunchSpend = 1,
                    WaitSlots = 1,
                    ExternalWait = TimeSpan.FromMinutes(1),
                    HeartbeatLease = TimeSpan.FromSeconds(30),
                    ExecutionTimeout = TimeSpan.FromMinutes(5),
                };
                var routes = new DurableDispatchRoutes([graph.Dispatcher], graph.Dispatcher.Jobs.Select(job =>
                    new DurableJobRoute(graph.Digest, job.Key, BenchFlow.PoolKey, new() { Pool = Slots, PerTenant = Slots })
                    {
                        Pending = new() { Pool = capacity, PerTenant = capacity },
                    }));
                var schemas = new DurableWorkflowSchemas { Documents = "bench_docs", Messages = "bench_messages", Queues = "bench_queues" };
                var polling = new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(PollMs), MaxOwned = Slots, ScanBatch = Slots };
                services.AddBifrost(graph, BenchJson.Default.Options)
                    .UsePostgres(connection, schemas)
                    .AddAllRoles<AllowAll>(deployment, routes, limits, polling,
                        KernelOverride is { } enabled ? workflow => workflow.UseWorkflowKernel = enabled : null)
                    .Bind(BenchFlow.Jobs.StepV1, (_, input, _, _) => ValueTask.FromResult(input + 1));
            }).Build();
            await app.Services.MigrateBifrostWorkflowStorageAsync(CancellationToken.None);
            await app.StartAsync();
            try
            {
                await StartRunsAsync(app.Services, "warm", WarmupRuns);
                await WaitForSuccessAsync(harnessConn, WarmupRuns, TimeSpan.FromMinutes(2));
                await ExecAsync(harnessConn, "VACUUM ANALYZE");
                await Task.Delay(TimeSpan.FromMilliseconds(1200));
                await ExecAsync(monitorConn, "CHECKPOINT");
                await ExecAsync(monitorConn, "SELECT pg_stat_statements_reset()");
                var before = await ReadCountersAsync(monitorConn, dbName);
                var walStart = await BenchWal.PositionAsync(harnessConn);
                var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);

                long start = Stopwatch.GetTimestamp();
                await StartRunsAsync(app.Services, "run", runs);
                await Console.Error.WriteLineAsync(string.Create(CultureInfo.InvariantCulture, $"starts accepted after {Stopwatch.GetElapsedTime(start).TotalSeconds:F2}s"));
                long completed = await WaitForSuccessAsync(harnessConn, WarmupRuns + runs, TimeSpan.FromMinutes(30));
                double seconds = Stopwatch.GetElapsedTime(start).TotalSeconds;
                var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
                var walEnd = await BenchWal.PositionAsync(harnessConn);
                var after = await ReadCountersAsync(monitorConn, dbName);
                await TraceStatementsAsync(monitorConn, dbName, $"embedded/{runs}");
                await BenchWal.ReportAsync(harnessConn, walStart, walEnd, runs, after.WalBytes - before.WalBytes);
                await WorkflowCensus.VerifyAsync(harnessConn, WarmupRuns + runs, Steps, embedded: !UseWorkflowKernel);
                if (UseWorkflowKernel)
                {
                    long documents = await ScalarAsync(harnessConn, "SELECT count(*) FROM bifrost_allocation.coordinator_record WHERE service_schema = 'bench_docs' AND record_kind = 'run'");
                    if (documents != 0)
                    {
                        throw new InvalidOperationException($"Kernel runs wrote {documents} fallback workflow run records.");
                    }
                }

                double n = runs;
                return string.Create(CultureInfo.InvariantCulture,
                    $"bifrost-workflow,Bifrost-workflow,{runs},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1},{seconds:F4},{n / seconds:F1}," +
                    $"{(after.Commits - before.Commits) / n:F4},{(after.Statements - before.Statements) / n:F3},{(after.WalBytes - before.WalBytes) / n:F1}," +
                    $"{(after.DbMs - before.DbMs) / n:F3},{(after.WalSyncs - before.WalSyncs) / n:F4}," +
                    $"{BenchCpu.MsPerJob(cpuBefore.StoreNs, cpuAfter.StoreNs, runs)},{BenchCpu.MsPerJob(cpuBefore.WorkerNs, cpuAfter.WorkerNs, runs)},{completed - WarmupRuns}");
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
                await ExecAsync(monitorConn, $"DROP DATABASE IF EXISTS {dbName} WITH (FORCE)");
            }
            else
            {
                await Console.Error.WriteLineAsync($"kept database {dbName}");
            }
        }
    }

    /// <summary>Starts <paramref name="count"/> runs through the workflow client from <see cref="Producers"/> concurrent scopes.</summary>
    private static async Task StartRunsAsync(IServiceProvider services, string prefix, int count)
    {
        int next = -1;
        var deadline = DateTimeOffset.UtcNow.AddHours(2);
        await Task.WhenAll(Enumerable.Range(0, Producers).Select(async _ =>
        {
            for (int i = Interlocked.Increment(ref next); i < count; i = Interlocked.Increment(ref next))
            {
                await using var scope = services.CreateAsyncScope();
                var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                var result = await client.StartAsync(BenchFlow.Workflows.ThreeStepsV1, new FlowState(i, deadline, 0),
                    string.Create(CultureInfo.InvariantCulture, $"{prefix}-{i}"));
                if (result is WorkflowStartResult<FlowState>.Rejected rejected)
                {
                    throw new InvalidOperationException($"Start {prefix}-{i} was rejected: {rejected.Reason}.");
                }
            }
        }));
    }

    /// <summary>Waits for durable success of all runs in this fresh database, including warm-up.</summary>
    /// <remarks>Sequential steps share a carrier, so one terminal intent per run suffices to start checking documents.</remarks>
    private static async Task<long> WaitForSuccessAsync(string connection, int expected, TimeSpan timeout)
    {
        await using var conn = new NpgsqlConnection(connection.Replace("bifrost-worker", HarnessTag, StringComparison.Ordinal));
        await conn.OpenAsync();
        await using var steps = new NpgsqlCommand(
            UseWorkflowKernel
                ? $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_server.workflow_run WHERE status <> 'Running'"
                : $"/* {HarnessTag} */ SELECT count(*) FROM bifrost_allocation.intent WHERE outcome_kind IS NOT NULL",
            conn);
        await using var outcomes = new NpgsqlCommand(
            UseWorkflowKernel
                ? $"""
                  /* {HarnessTag} */
                  SELECT count(*) FILTER (WHERE status = 'Succeeded' AND revision = @revision), count(*)
                  FROM bifrost_server.workflow_run
                  WHERE status <> 'Running'
                  """
                : $"""
                  /* {HarnessTag} */
                  SELECT count(*) FILTER (WHERE payload->>'TerminalOutcome' IN (@number, @name)), count(*)
                  FROM bifrost_allocation.coordinator_record
                  WHERE service_schema = 'bench_docs' AND record_kind = 'run' AND payload->>'TerminalOutcome' IS NOT NULL
                  """,
            conn);
        outcomes.Parameters.AddWithValue("revision", Steps + 1);
        outcomes.Parameters.AddWithValue("number", ((int)EdgeKind.Success).ToString(CultureInfo.InvariantCulture));
        outcomes.Parameters.AddWithValue("name", nameof(EdgeKind.Success));
        long start = Stopwatch.GetTimestamp();
        long done = 0;
        long succeeded = 0;
        while (true)
        {
            if (done < expected)
            {
                done = (long)(await steps.ExecuteScalarAsync())!;
            }

            if (done >= expected)
            {
                await using var reader = await outcomes.ExecuteReaderAsync();
                await reader.ReadAsync();
                succeeded = reader.GetInt64(0);
                long terminal = reader.GetInt64(1);
                if (terminal != succeeded || terminal > expected)
                {
                    throw new InvalidOperationException($"Expected {expected} successful workflows, saw {succeeded} successes among {terminal} terminal runs.");
                }

                if (succeeded == expected)
                {
                    return succeeded;
                }
            }

            if (Stopwatch.GetElapsedTime(start) > timeout)
            {
                throw new TimeoutException($"Timed out with {done}/{expected} allocator outcomes and {succeeded}/{expected} verified workflow successes.");
            }

            await Task.Delay(5);
        }
    }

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

    internal static async Task ExecAsync(string conn, string sql)
    {
        await using var c = new NpgsqlConnection(conn);
        await c.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, c);
        await cmd.ExecuteNonQueryAsync();
    }

    internal static async Task<long> ScalarAsync(string conn, string sql)
    {
        await using var c = new NpgsqlConnection(conn);
        await c.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, c);
        return (long)(await cmd.ExecuteScalarAsync())!;
    }

    internal static async Task<(long Statements, long WalBytes, double DbMs, long Commits, long WalSyncs)> ReadCountersAsync(string monitorConn, string dbName)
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
        await using var cmd = new NpgsqlCommand($"""
            SELECT
                (SELECT coalesce(sum(calls), 0)::bigint FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
                 WHERE d.datname = @db AND s.query NOT LIKE '%{HarnessTag}%'),
                (SELECT coalesce(sum(wal_bytes), 0)::bigint FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
                 WHERE d.datname = @db AND s.query NOT LIKE '%{HarnessTag}%'),
                (SELECT coalesce(sum(total_exec_time + total_plan_time), 0)::float8 FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
                 WHERE d.datname = @db AND s.query NOT LIKE '%{HarnessTag}%'),
                (SELECT xact_commit::bigint FROM pg_stat_database WHERE datname = @db),
                {walSyncExpr}
            """, conn);
        cmd.Parameters.AddWithValue("db", dbName);
        await using var r = await cmd.ExecuteReaderAsync();
        await r.ReadAsync();
        return (r.GetInt64(0), r.GetInt64(1), r.GetDouble(2), r.GetInt64(3), r.GetInt64(4));
    }

    /// <summary>Admits every start from the benchmark producer.</summary>
    internal sealed class AllowAll : IDurableWorkflowStartPolicy, IWorkflowRunAccess
    {
        public ValueTask<bool> AuthorizeAsync(RemoteJobPrincipal principal, WorkflowRunIdentity run,
            WorkflowRunOperation operation, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.TenantId == run.Tenant && principal.ActorId == "bench-producer");

        public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(RemoteJobPrincipal principal, string service, VersionedKey workflow,
            string stateSchema, JsonElement initialState, string deliveryKey, CancellationToken cancellationToken)
        {
            using var empty = JsonDocument.Parse("{}");
            return ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Allowed, empty.RootElement.Clone(), deliveryKey, 1));
        }
    }

    internal sealed class NumberReader(string digest) : IDurableResultReader
    {
        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            (schema == BenchFlow.NumberSchema || schema == SuiteAService.NumberSchema || schema == SuiteBService.NumberSchema) && readerDigest == digest && result.TryGetInt32(out _);
    }

    /// <summary>The step writes nothing outside the workflow, so a relaunch is always safe.</summary>
    internal sealed class NoEffects : IWorkerEffectReconciler
    {
        public ValueTask<WorkerEffectDecision> ReconcileAsync(
            WorkflowTransactionContext context, SupervisedClaim claim, IsolatedWorkerRequest request, CancellationToken cancellationToken) =>
            ValueTask.FromResult(WorkerEffectDecision.SafeToRetry);
    }
}
