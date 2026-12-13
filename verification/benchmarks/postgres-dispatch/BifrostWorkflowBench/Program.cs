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

using Wolverine;

namespace BifrostWorkflowBench;

/// <summary>
/// The Bifrost arm of the workflow workload: a generated three-step workflow on the trusted single-host topology the
/// Durable README documents (in-process worker, supervisor polling, batch dispatch at its default), started through
/// <see cref="IWorkflowClient"/>.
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

    /// <summary>
    /// When <c>BIFROST_BENCH_WORKFLOW_KERNEL=1</c>, qualifying runs use the shared workflow kernel.
    /// The product default stays off until the next major release (DR-9).
    /// </summary>
    private static readonly bool UseWorkflowKernel =
        string.Equals(Environment.GetEnvironmentVariable("BIFROST_BENCH_WORKFLOW_KERNEL"), "1", StringComparison.Ordinal);

    public static async Task Main(string[] args)
    {
        CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
        string host = args[0];
        int[] depths = args[1].Split(',', StringSplitOptions.RemoveEmptyEntries).Select(x => int.Parse(x, CultureInfo.InvariantCulture)).ToArray();
        await using StreamWriter? output = args.Length > 2 ? new StreamWriter(args[2]) : null;
        await EmitAsync(output, "mode,engine,jobs,drain_s,drain_per_s,handler_s,handler_per_s,event_s,event_per_s,commits_per_job,stmts_per_job,wal_b_per_job,db_ms_per_job,wal_syncs_per_job,store_cpu_ms_per_job,worker_cpu_ms_per_job,completed_workflows");
        foreach (int runs in depths)
        {
            await EmitAsync(output, await RunCellAsync(host, runs));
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
        string monitorConn = $"{hostConn};Database=postgres;Application Name={HarnessTag}";
        await ExecAsync(monitorConn, $"CREATE DATABASE {dbName}");
        try
        {
            string connection = $"{hostConn};Database={dbName};Application Name=bifrost-worker;Maximum Pool Size=128";
            var graph = BenchFlow.CompiledService;
            string digest = Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(typeof(Program).Assembly.Location)));
            var bindings = new BenchFlowContinuationBindings(BenchJson.Default.Options).Activate(graph.Coordinator, digest);
            var activation = ActivationManifest.Create(graph.Coordinator, graph.Worker, digest, bindings.Bindings, bindings.Readers,
                graph.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, digest, digest, digest, digest)),
                JsonSerializer.SerializeToElement(new { environment = "benchmark" }));
            int capacity = WarmupRuns + runs + 1024;

            using var app = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
            {
                options.Services.AddSingleton(new WorkflowActivationCatalog(new WorkflowActivation(activation, graph.Coordinator, bindings)));
                options.Services.AddScoped<IDurableWorkflowStartPolicy, AllowAll>();
                options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "bench-tenant", ActorId = "bench-producer" });
                options.Services.AddDurableWorkflowStarts(BenchJson.Default.Options);
                options.Services.AddSingleton<IDurableResultReader>(new NumberReader(digest));
                options.Services.AddBifrostDurableWorker(graph.Worker, activation, activation.Workers, BenchJson.Default.Options)
                    .Bind(BenchFlow.Jobs.StepV1, (_, input, _, _) => ValueTask.FromResult(input + 1));
                options.Services.AddBifrostInProcessWorker();
                options.Services.AddSingleton<IWorkerEffectReconciler>(new NoEffects());
                options.Services.AddSingleton(new SupervisorLimits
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
                });
                options.Services.AddSingleton(new DurableDispatchRoutes([graph.Dispatcher], graph.Dispatcher.Jobs.Select(job =>
                    new DurableJobRoute(graph.Digest, job.Key, BenchFlow.PoolKey, new() { Pool = Slots, PerTenant = Slots }) { Pending = new() { Pool = capacity, PerTenant = capacity } })));
                options.UseBifrostDurableWorkflow(
                    connection,
                    new DurableWorkflowSchemas { Documents = "bench_docs", Messages = "bench_messages", Queues = "bench_queues" },
                    workflow => workflow.UseWorkflowKernel = UseWorkflowKernel,
                    Check(RoleArtifacts.Requirements(graph.Coordinator)),
                    Check(RoleArtifacts.Requirements(graph.Dispatcher)),
                    Check(RoleArtifacts.Requirements(graph.Worker)));
                options.UseBifrostWorkflowSupervisor(new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(PollMs), MaxOwned = Slots, ScanBatch = Slots });
            }).Build();
            await app.Services.MigrateBifrostWorkflowStorageAsync(CancellationToken.None);
            await app.StartAsync();
            try
            {
                await StartRunsAsync(app.Services, "warm", WarmupRuns);
                await WaitForSuccessAsync(connection, WarmupRuns, TimeSpan.FromMinutes(2));
                await ExecAsync(connection, "VACUUM ANALYZE");
                await Task.Delay(TimeSpan.FromMilliseconds(1200));
                await ExecAsync(monitorConn, "CHECKPOINT");
                await ExecAsync(monitorConn, "SELECT pg_stat_statements_reset()");
                var before = await ReadCountersAsync(monitorConn, dbName);
                var walStart = await BenchWal.PositionAsync(connection);
                var cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);

                long start = Stopwatch.GetTimestamp();
                await StartRunsAsync(app.Services, "run", runs);
                await Console.Error.WriteLineAsync(string.Create(CultureInfo.InvariantCulture, $"starts accepted after {Stopwatch.GetElapsedTime(start).TotalSeconds:F2}s"));
                long completed = await WaitForSuccessAsync(connection, WarmupRuns + runs, TimeSpan.FromMinutes(30));
                double seconds = Stopwatch.GetElapsedTime(start).TotalSeconds;
                var cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
                var walEnd = await BenchWal.PositionAsync(connection);
                var after = await ReadCountersAsync(monitorConn, dbName);
                await TraceStatementsAsync(monitorConn, dbName, $"embedded/{runs}");
                await BenchWal.ReportAsync(connection, walStart, walEnd, runs, after.WalBytes - before.WalBytes);
                await WorkflowCensus.VerifyAsync(connection, WarmupRuns + runs, Steps, embedded: !UseWorkflowKernel);
                if (UseWorkflowKernel)
                {
                    long documents = await ScalarAsync(connection, "SELECT count(*) FROM bench_docs.mt_doc_workflowrundocument");
                    if (documents != 0)
                    {
                        throw new InvalidOperationException($"Kernel runs wrote {documents} Marten workflow documents.");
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
                var client = scope.ServiceProvider.GetRequiredService<IWorkflowClient>();
                var result = await client.StartWorkflowAsync(BenchFlow.Workflows.ThreeStepsV1, new FlowState(i, deadline, 0),
                    string.Create(CultureInfo.InvariantCulture, $"{prefix}-{i}"));
                if (result is WorkflowStartResult.Rejected rejected)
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
                  SELECT count(*) FILTER (WHERE data->>'TerminalOutcome' IN (@number, @name)), count(*)
                  FROM bench_docs.mt_doc_workflowrundocument
                  WHERE data->>'TerminalOutcome' IS NOT NULL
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

    private static async Task TraceStatementsAsync(string monitorConn, string dbName, string label)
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

    private static async Task ExecAsync(string conn, string sql)
    {
        await using var c = new NpgsqlConnection(conn);
        await c.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, c);
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<long> ScalarAsync(string conn, string sql)
    {
        await using var c = new NpgsqlConnection(conn);
        await c.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, c);
        return (long)(await cmd.ExecuteScalarAsync())!;
    }

    private static async Task<(long Statements, long WalBytes, double DbMs, long Commits, long WalSyncs)> ReadCountersAsync(string monitorConn, string dbName)
    {
        await using var conn = new NpgsqlConnection(monitorConn);
        await conn.OpenAsync();
        await using (var flush = new NpgsqlCommand("SELECT pg_stat_force_next_flush()", conn))
        {
            await flush.ExecuteNonQueryAsync();
        }

        await using var cmd = new NpgsqlCommand($"""
            SELECT
                (SELECT coalesce(sum(calls), 0)::bigint FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
                 WHERE d.datname = @db AND s.query NOT LIKE '%{HarnessTag}%'),
                (SELECT coalesce(sum(wal_bytes), 0)::bigint FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
                 WHERE d.datname = @db AND s.query NOT LIKE '%{HarnessTag}%'),
                (SELECT coalesce(sum(total_exec_time + total_plan_time), 0)::float8 FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid
                 WHERE d.datname = @db AND s.query NOT LIKE '%{HarnessTag}%'),
                (SELECT xact_commit::bigint FROM pg_stat_database WHERE datname = @db),
                (SELECT wal_sync::bigint FROM pg_stat_wal)
            """, conn);
        cmd.Parameters.AddWithValue("db", dbName);
        await using var r = await cmd.ExecuteReaderAsync();
        await r.ReadAsync();
        return (r.GetInt64(0), r.GetInt64(1), r.GetDouble(2), r.GetInt64(3), r.GetInt64(4));
    }

    private static HostActivationCheck Check(RoleRequirements requirements) =>
        new(requirements, new HostRegistration(HostExecutionMode.Durable, requirements.Bindings, requirements.SchemaIds,
                requirements.Header.RequiredCapabilities, requirements.Resources), requirements.Header.Role,
            requirements.Header.GraphDigest, HostConfigurationSource.CSharp("BifrostWorkflowBench/Program.cs", 1), requirements.Header.RoleSchemaVersion);

    /// <summary>Admits every start: the benchmark has one trusted producer.</summary>
    private sealed class AllowAll : IDurableWorkflowStartPolicy
    {
        public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(RemoteJobPrincipal principal, string service, VersionedKey workflow,
            string stateSchema, JsonElement initialState, string deliveryKey, CancellationToken cancellationToken)
        {
            using var empty = JsonDocument.Parse("{}");
            return ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Allowed, empty.RootElement.Clone(), deliveryKey, 1));
        }
    }

    private sealed class NumberReader(string digest) : IDurableResultReader
    {
        public bool Accepts(string schema, string readerDigest, JsonElement result) =>
            schema == BenchFlow.NumberSchema && readerDigest == digest && result.TryGetInt32(out _);
    }

    /// <summary>The step writes nothing outside the workflow, so a relaunch is always safe.</summary>
    private sealed class NoEffects : IWorkerEffectReconciler
    {
        public ValueTask<WorkerEffectDecision> ReconcileAsync(
            WorkflowTransactionContext context, SupervisedClaim claim, IsolatedWorkerRequest request, CancellationToken cancellationToken) =>
            ValueTask.FromResult(WorkerEffectDecision.SafeToRetry);
    }
}
