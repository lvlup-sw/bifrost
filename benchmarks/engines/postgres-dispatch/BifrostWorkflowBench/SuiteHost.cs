using System.Collections.Concurrent;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using PostgresDispatchBench;

namespace BifrostWorkflowBench;

/// <summary>The input of each suite step. <paramref name="Operand"/> is the second number of a step that has one, for example the arm of a fork.</summary>
internal sealed record StepInput(int Run, int Value, int Operand = 0);

/// <summary>The state of a workflow that carries only its last result.</summary>
internal sealed record RunState(int Run, DateTimeOffset Deadline, int Value);

/// <summary>A generated service and its bindings.</summary>
internal sealed record SuiteService(CompiledService Authored, JsonSerializerOptions Json, Func<CoordinatorManifest, string, IActivatedContinuationBindings> Activate);

/// <summary>
/// One row of <c>workflow_run</c> that a run index implies. <paramref name="Branch"/> names the fork arm or the child call, and
/// is empty for the run itself. <paramref name="Path"/> holds the node of each checkpoint, and <paramref name="Steps"/> each handler entry.
/// </summary>
internal sealed record WantRun(string Branch, string Workflow, string Status, int Value, string Path, string Steps);

/// <summary>The content of the store for one row of <c>workflow_run</c>.</summary>
internal sealed record StoredRun(int Run, string Branch, string Workflow, string Status, int Value, string Path, RunTimes Times);

/// <summary>The work of one arm. Each cell and each probe gets a new instance.</summary>
internal abstract class SuiteWork : IAsyncDisposable
{
    /// <summary>The value of the column <c>store</c>.</summary>
    public virtual string Store => "postgres";

    /// <summary>CPU of the stores that this arm starts beside PostgreSQL.</summary>
    public virtual Func<Task<long>>? OtherStoresCpuNs => null;

    /// <summary>The service that owns the workflow.</summary>
    public abstract SuiteService Service { get; }

    /// <summary>The store table that has one pending row for each parked run.</summary>
    public virtual string WaitTable => throw new NotSupportedException("The runs of this arm do not wait.");

    /// <summary>
    /// A SQL condition on a row of <c>workflow_run</c>: what a terminal run also needs before it is finished, for example its outbox row.
    /// </summary>
    public virtual string AlsoFinished => "true";

    /// <summary>The work of this arm outside the tables of the workflow that can still be open when all runs are finished, for example deliveries.</summary>
    public virtual IEnumerable<(string Kind, string Count)> MoreOpenWork => [];

    /// <summary>The attempts of each step.</summary>
    public virtual int Attempts(BenchProfile profile) => profile.Int("contract.retry.max_attempts");

    /// <summary>The changes of this arm to the authored graph, for values that the generator cannot read from the profile.</summary>
    public virtual ServiceDefinition Configure(ServiceDefinition graph) => graph;

    /// <summary>The limits of the pool. The contract limits only what executes.</summary>
    public virtual AllocationLimits Limits(int slots) => new() { Pool = slots, PerTenant = slots };

    /// <summary>The fairness keys of the pool.</summary>
    public virtual IEnumerable<DurableFairnessBinding> Fairness(CompiledService service) => [];

    /// <summary>Binds the handlers of all jobs of the service.</summary>
    public abstract void Bind(SuiteHost host, DurableWorkerHandlerBuilder worker);

    /// <summary>Starts one run. Only a run that sleeps has a due time.</summary>
    public abstract Task StartAsync(SuiteHost host, string scope, int run, DateTimeOffset due);

    /// <summary>Ends the wait of one parked run.</summary>
    public virtual Task ReleaseAsync(SuiteHost host, string scope, int run) => throw new NotSupportedException("The runs of this arm do not wait.");

    /// <summary>The indexes of all started runs.</summary>
    public virtual IEnumerable<int> Runs(SuiteLoad load) => Enumerable.Range(0, load.Started);

    /// <summary>The handler entries of those runs.</summary>
    public virtual IEnumerable<(int Run, string Step)> Entries(HandlerLog log) => log.Entries.Select(entry => (entry.Run, entry.Step));

    /// <summary>The rows that a run index implies.</summary>
    public abstract IEnumerable<WantRun> Want(int run);

    /// <summary>The failed attempts that a run index implies, as nodes.</summary>
    public virtual IEnumerable<string> WantRetries(int run) => [];

    /// <summary>The compensated nodes that a run index implies.</summary>
    public virtual IEnumerable<string> WantCompensations(int run) => [];

    /// <summary>Composes the engine into the host and creates the tables of the application.</summary>
    public virtual Task<IHostBuilder> ComposeAsync(SuiteHost host, IHostBuilder builder) =>
        Task.FromResult(builder.ConfigureServices(services => host.AddEngine(services, bifrost => bifrost.UsePostgres(host.Pool, SuiteHost.Schemas))));

    /// <summary>The last handler of this run returned.</summary>
    public virtual void Returned(SuiteLoad load, int run) => load.RunReturned(run);

    /// <summary>Lets the loads of the cell read which runs are finished, so that a timeout names the missing ones.</summary>
    public virtual void NameFinished(SuiteHost host) => host.Cell.Load.Finished = async warmUp => await host.FinishedAsync(warmUp ? SuiteDriver.Warm : SuiteDriver.Run);

    /// <summary>Fills the store after the warm-up and before the first counter read.</summary>
    public virtual Task SeedAsync(SuiteHost host) => Task.CompletedTask;

    /// <summary>Drives the load of the cell and waits until all runs are terminal.</summary>
    public virtual Task DriveAsync(SuiteHost host) => SuiteDriver.DriveAsync(host, this);

    /// <summary>Sets the load columns from the root runs of the census.</summary>
    public virtual void Measure(SuiteHost host, SuiteRow row, IReadOnlyCollection<RunTimes> runs) => row.Set(host.Cell.Load.Measure(runs));

    /// <summary>Runs once, when all runs are parked and before the first release.</summary>
    public virtual Task ParkedAsync(SuiteHost host, string scope) => Task.CompletedTask;

    /// <summary>Checks the facts of this workload in the store after the host stopped, and returns its row columns.</summary>
    public virtual Task<Action<SuiteRow>> CensusAsync(SuiteHost host, IReadOnlyList<StoredRun> runs) => Task.FromResult<Action<SuiteRow>>(static _ => { });

    /// <summary>More checks of the probe, on the running host.</summary>
    public virtual Task<string> ProbeAsync(SuiteHost host) => Task.FromResult(string.Empty);

    /// <summary>Removes the stores that this arm started.</summary>
    public virtual ValueTask DisposeAsync() => ValueTask.CompletedTask;
}

/// <summary>
/// One embedded engine, on the trusted single-host topology that the Durable README documents. <paramref name="engine"/> and
/// <paramref name="harness"/> are the connection strings of the engine and of the harness for the database of the cell.
/// </summary>
internal sealed class SuiteHost(SuiteContext cell, SuiteWork work, string engine, string harness) : IAsyncDisposable
{
    public const string PoolKey = "bench";
    public const string InputSchema = "bench.step.v1";
    public const string NumberSchema = "bench.number.v1";
    public const string PayloadSchema = "bench.payload.v1";
    public const string Tenant = "bench-tenant";
    private const string Actor = "bench-producer";

    private readonly ConcurrentDictionary<Guid, int> _attempts = new();
    private IHost? _app;

    public static DurableWorkflowSchemas Schemas { get; } = new() { Documents = "bench_docs", Messages = "bench_messages", Queues = "bench_queues" };

    /// <summary>Identifies the deployed code: the digest of this assembly.</summary>
    public static string Digest { get; } = Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(typeof(SuiteHost).Assembly.Location)));

    public SuiteContext Cell => cell;

    /// <summary>The connection string of the engine.</summary>
    public string Engine => engine;

    /// <summary>The service with the limits of the profile.</summary>
    public CompiledService Service { get; } = Compile(work, cell.Profile);

    /// <summary>All connections of the engine and of its clients.</summary>
    public NpgsqlDataSource Pool { get; } = BifrostNpgsqlDataSourceDefaults.CreatePooled(engine);

    /// <summary>Each client call on <see cref="Pool"/> goes through this gate.</summary>
    public SuiteClients Clients { get; } = new(cell.Profile);

    public IServiceProvider Services => (_app ?? throw new InvalidOperationException("The host does not run.")).Services;

    /// <summary>When a step or a wait of this cell expires.</summary>
    public DateTimeOffset Deadline { get; } = DateTimeOffset.UtcNow + CellTimeout(cell.Profile);

    /// <summary>A check inside each handler: the run, the committed value and the step. Only a probe sets it.</summary>
    public Func<int, int, string, Task>? Barrier { get; set; }

    /// <summary>The counters of a cell, while they count. They then run the queries of the harness and subtract them.</summary>
    public (SuiteCounters Counters, SuiteDatabase Database)? Counted { get; set; }

    public static SupervisorLimits Limits(BenchProfile profile, int leaseS) => new()
    {
        Budget = PoolKey,
        CpuSlots = profile.Int("contract.max_executing_handlers"),
        ProviderPermits = profile.Int("contract.max_executing_handlers"),
        SpendLimit = 1_000_000_000_000,
        LaunchSpend = 1,
        WaitSlots = 1,
        ExternalWait = CellTimeout(profile),
        HeartbeatLease = TimeSpan.FromSeconds(leaseS),
        ExecutionTimeout = CellTimeout(profile),
    };

    /// <summary>Compiles the graph again with the retry policy and the wait timeout of the profile, because the generator reads only constants.</summary>
    public static CompiledService Compile(SuiteWork work, BenchProfile profile)
    {
        var retry = new RetryPolicy(work.Attempts(profile), TimeSpan.FromMilliseconds(profile.Int("contract.retry.delay_ms")));
        ServiceDefinition graph = work.Configure(work.Service.Authored.Graph);
        ServiceCompilation compilation = ServiceCompiler.Compile(graph with
        {
            Workflows = [.. graph.Workflows.Select(workflow => workflow with
            {
                Nodes = [.. workflow.Nodes.Select(node => node with
                {
                    Retry = node.Kind is NodeKind.Dispatch ? retry : node.Retry,
                    Timeout = node.Kind is NodeKind.Signal or NodeKind.Approval ? CellTimeout(profile) : node.Timeout,
                })],
            })],
        });
        return compilation.Service ?? throw new InvalidOperationException($"The graph does not compile: {string.Join("; ", compilation.Diagnostics)}");
    }

    public async Task StartAsync()
    {
        IHostBuilder builder = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders());
        _app = (await work.ComposeAsync(this, builder)).Build();
        await _app.Services.MigrateBifrostWorkflowStorageAsync(CancellationToken.None);
        await _app.StartAsync();
    }

    /// <summary>The contract limits what executes and not what waits, so the number of pending runs has no limit.</summary>
    public void AddEngine(IServiceCollection services, Func<BifrostServiceBuilder, PostgresWorkflowBuilder> storage)
    {
        SupervisorLimits limits = Limits(cell.Profile, cell.Cell.Int("lease_s"));
        int slots = limits.CpuSlots;
        services.AddScoped<IDurableWorkflowStartPolicy, BenchAccess>();
        services.AddScoped<Caller>();
        services.AddScoped(scope => new RemoteJobPrincipal { TenantId = scope.GetRequiredService<Caller>().Tenant, ActorId = Actor });
        services.AddSingleton<IDurableResultReader, StepResults>();
        services.AddSingleton<IWorkerEffectPlan, NoEffects>();
        services.AddSingleton<IDurableCompensationEvidence, NoEffects>();
        services.AddBifrostWorkflowEffects([]);
        services.AddBifrostJournalWorkerEffectReconciliation();
        var deployment = new WorkflowDeployment
        {
            Bindings = work.Service.Activate(Service.Coordinator, Digest),
            Workers = [.. Service.Worker.Jobs.Select(job => new ActivatedJobExecutable(job.Key, job.Handler.Id, Digest, Digest, Digest, Digest))],
            Settings = JsonSerializer.SerializeToElement(new { environment = "benchmark" }),
            Capabilities = Service.Coordinator.Header.RequiredCapabilities,
        };
        var routes = new DurableDispatchRoutes([Service.Dispatcher], Service.Dispatcher.Jobs.Select(job =>
            new DurableJobRoute(Service.Digest, job.Key, PoolKey, work.Limits(slots))
            {
                Pending = new() { Pool = int.MaxValue, PerTenant = int.MaxValue },
            }), work.Fairness(Service));
        var polling = new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(cell.Load.ClientPollMs), MaxOwned = slots, ScanBatch = slots };
        work.Bind(this, storage(services.AddBifrost(Service, work.Service.Json)).AddAllRoles<BenchAccess>(deployment, routes, limits, polling));
    }

    /// <summary>Binds one job. <paramref name="last"/> tells whether the run has no later handler.</summary>
    public void Step(DurableWorkerHandlerBuilder worker, JobHandle<StepInput, int> job, string step, Func<StepInput, int> body, Func<StepInput, bool>? last = null) =>
        worker.Bind(job, (_, input, _, _) => HandleAsync(
            input.Run, input.Value, step + (step == "arm" ? $"-{input.Operand}" : string.Empty), 1, last?.Invoke(input) == true, () => Task.FromResult(body(input))));

    /// <summary>Binds one job that can fail. The engine gives no attempt number, so the worker counts the attempts of each effect.</summary>
    public void Step(DurableWorkerHandlerBuilder worker, JobHandle<StepInput, int> job, string step, Func<StepInput, int, int> body) =>
        worker.Bind(job, (_, input, context, _) =>
        {
            int attempt = _attempts.AddOrUpdate(context.EffectId, 1, static (_, attempts) => attempts + 1);
            return HandleAsync(input.Run, input.Value, step, attempt, false, () => Task.FromResult(body(input, attempt)));
        });

    /// <summary>Runs one handler body. <paramref name="value"/> is the committed value that the step got, and <paramref name="last"/> tells whether the run has no later handler.</summary>
    public async ValueTask<TResult> HandleAsync<TResult>(int run, int value, string step, int attempt, bool last, Func<Task<TResult>> body)
    {
        TResult result;
        using (cell.Log.Enter(run, step, attempt))
        {
            if (Barrier is { } barrier)
            {
                await barrier(run, value, step);
            }

            result = await body();
        }

        if (last)
        {
            work.Returned(cell.Load, run);
        }

        return result;
    }

    private readonly ConcurrentDictionary<string, ConcurrentQueue<ClientScopeLease>> _clientScopes = new(StringComparer.Ordinal);

    internal sealed record ClientScopeLease(
        string Tenant,
        AsyncServiceScope Scope,
        IWorkflowRunClient RunClient,
        DurableWorkflowClient DurableClient,
        DurableCoordinator Coordinator);

    internal ClientScopeLease RentClientScope(string tenant = Tenant)
    {
        if (_clientScopes.TryGetValue(tenant, out var queue) && queue.TryDequeue(out var cached))
        {
            return cached;
        }

        AsyncServiceScope scope = Services.CreateAsyncScope();
        scope.ServiceProvider.GetRequiredService<Caller>().Tenant = tenant;
        return new ClientScopeLease(
            tenant,
            scope,
            scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>(),
            scope.ServiceProvider.GetRequiredService<DurableWorkflowClient>(),
            scope.ServiceProvider.GetRequiredService<DurableCoordinator>());
    }

    internal void ReturnClientScope(ClientScopeLease lease) =>
        _clientScopes.GetOrAdd(lease.Tenant, static _ => new ConcurrentQueue<ClientScopeLease>()).Enqueue(lease);

    public async Task StartRunAsync<TState>(WorkflowHandle<TState> workflow, TState state, string scope, string tenant = Tenant)
    {
        var lease = RentClientScope(tenant);
        try
        {
            if (await Clients.CallAsync(() => lease.RunClient.StartAsync(workflow, state, scope).AsTask()) is WorkflowStartResult<TState>.Rejected rejected)
            {
                throw new InvalidOperationException($"The start of {scope} was rejected: {rejected.Reason}.");
            }
        }
        finally
        {
            ReturnClientScope(lease);
        }
    }

    public WorkflowRunIdentity Identity(string workflow, string scope) => new(Tenant, scope, 1, new VersionedKey(workflow, 1), Service.Digest);

    /// <summary>Runs one harness query with one number as its result.</summary>
    public async Task<long> CountAsync(string sql) => (await ReadAsync(sql, row => row.GetInt64(0))).Single();

    public async Task<List<T>> ReadAsync<T>(string sql, Func<NpgsqlDataReader, T> read)
    {
        if (Counted is { } counted)
        {
            return await counted.Counters.PollAsync(counted.Database, sql, read);
        }

        return await ReadUncountedAsync(sql, read);
    }

    /// <summary>The indexes of the terminal runs with this scope prefix. The driver asks only when the cell already failed.</summary>
    public Task<List<int>> FinishedAsync(string prefix) => ReadUncountedAsync($"SELECT split_part(scope, '-', 2)::int {SuiteDriver.FinishedRuns(work, prefix)}", row => row.GetInt32(0));

    private async Task<List<T>> ReadUncountedAsync<T>(string sql, Func<NpgsqlDataReader, T> read)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harness);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 0 };
        await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
        List<T> rows = [];
        while (await reader.ReadAsync())
        {
            rows.Add(read(reader));
        }

        return rows;
    }

    public async Task ExecuteAsync(string sql)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harness);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 0 };
        await command.ExecuteNonQueryAsync();
    }

    /// <summary>Reads the runs of the harness, with their fork arms and children.</summary>
    public async Task<List<StoredRun>> RunsAsync(string scopePattern) => await ReadAsync($$"""
        SELECT split_part(o.root, '-', 2)::int, o.branch, r.workflow_name, r.status, (coalesce(c.state->'payload', c.state->'p', c.state)->>'value')::int,
               c.path, {{Ns("r.started_at")}}, {{Ns("c.ended")}}
        FROM bifrost_server.workflow_run r LEFT JOIN bifrost_server.workflow_child_link l ON l.child_scope = r.scope
        CROSS JOIN LATERAL (SELECT coalesce(l.parent_scope, split_part(r.scope, chr(31), 1)) AS root,
            coalesce(l.parent_node, regexp_replace(split_part(r.scope, chr(31), 2), '[0-9a-f]{32}', '*')) AS branch) o
        CROSS JOIN LATERAL (
            SELECT string_agg(coalesce(node_key, CASE revision WHEN 0 THEN 'start' ELSE 'end' END), ' ' ORDER BY revision) AS path, max(recorded_at) AS ended,
                   (array_agg(state_envelope ORDER BY revision DESC))[1]::jsonb AS state
            FROM bifrost_server.workflow_checkpoint WHERE run_id = r.run_id) c
        WHERE o.root LIKE '{{scopePattern}}'
        """, row => new StoredRun(row.GetInt32(0), row.GetString(1), row.GetString(2), row.GetString(3), row.GetInt32(4), row.GetString(5),
            new RunTimes(row.GetInt32(0), row.GetInt64(6), row.GetInt64(7))));

    public static string Ns(string timestamp) => $"(extract(epoch FROM {timestamp}) * 1000000)::bigint * 1000";

    /// <summary>Stops the engine. The pool stays open, and the host can start again.</summary>
    public async Task StopAsync()
    {
        foreach (var queue in _clientScopes.Values)
        {
            while (queue.TryDequeue(out var lease))
            {
                await lease.Scope.DisposeAsync();
            }
        }

        _clientScopes.Clear();
        if (Interlocked.Exchange(ref _app, null) is not { } app)
        {
            return;
        }

        await app.StopAsync();
        await ((IAsyncDisposable)app).DisposeAsync();
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        await Pool.DisposeAsync();
    }

    private static TimeSpan CellTimeout(BenchProfile profile) => TimeSpan.FromSeconds(profile.Number("session.cell_timeout_s"));

    /// <summary>The tenant for which a scope calls the engine.</summary>
    private sealed class Caller
    {
        public string Tenant { get; set; } = SuiteHost.Tenant;
    }

    /// <summary>Admits the benchmark producer. Each run has the default options.</summary>
    private sealed class BenchAccess : IDurableWorkflowStartPolicy, IWorkflowRunAccess
    {
        private static readonly JsonElement NoOptions = JsonSerializer.SerializeToElement(new { });

        public ValueTask<bool> AuthorizeAsync(RemoteJobPrincipal principal, WorkflowRunIdentity run, WorkflowRunOperation operation, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.TenantId == run.Tenant && principal.ActorId == Actor);

        public ValueTask<DurableWorkflowStartGrant> AuthorizeAsync(RemoteJobPrincipal principal, string service, VersionedKey workflow, string stateSchema,
            JsonElement initialState, string deliveryKey, CancellationToken cancellationToken) =>
            ValueTask.FromResult(new DurableWorkflowStartGrant(JobStartAccess.Allowed, NoOptions, deliveryKey, 1));
    }

    private sealed class StepResults : IDurableResultReader
    {
        public bool Accepts(string schema, string readerDigest, JsonElement result) => readerDigest == Digest
            && (schema == NumberSchema ? result.TryGetInt32(out _) : schema == PayloadSchema && result.GetProperty("body").ValueKind == JsonValueKind.String);
    }

    /// <summary>The steps write nothing outside the workflow, so a step that committed is the whole effect.</summary>
    private sealed class NoEffects : IWorkerEffectPlan, IDurableCompensationEvidence
    {
        public IReadOnlyCollection<WorkflowEffectIntent> Describe(IsolatedWorkerRequest request) => [];

        public ValueTask<string?> FindAppliedEffectAsync(NpgsqlTransaction transaction, OutcomeNotification proof, CancellationToken cancellationToken) =>
            ValueTask.FromResult<string?>(proof.WorkId.ToString("N"));
    }
}

/// <summary>The cell and the probe of every arm of this library.</summary>
internal static class SuiteDriver
{
    public const string Warm = "warm-";
    public const string Run = "run-";

    public static SuiteArm Arm(Func<SuiteContext, SuiteWork> create) => new(cell => UseAsync(cell, create, ProbeAsync), cell => UseAsync(cell, create, RunAsync));

    /// <summary>The limits that the engine gets, for <c>suite-probe</c>.</summary>
    public static async Task<SuiteEffective> EffectiveAsync(BenchProfile profile, Func<BenchProfile, SuiteWork> create)
    {
        await using SuiteWork work = create(profile);
        RetryPolicy retry = SuiteHost.Compile(work, profile).Graph.Workflows
            .SelectMany(workflow => workflow.Nodes).Select(node => node.Retry).OfType<RetryPolicy>().Distinct().Single();
        return new SuiteEffective(SuiteHost.Limits(profile, profile.Int("contract.lease_s")).CpuSlots, retry.MaxAttempts, (int)retry.Delay.TotalMilliseconds);
    }

    private static async Task<T> UseAsync<T>(SuiteContext cell, Func<SuiteContext, SuiteWork> create, Func<SuiteContext, SuiteWork, Task<T>> body)
    {
        await using SuiteWork work = create(cell);
        return await body(cell, work);
    }

    private static async Task<SuiteRow> RunAsync(SuiteContext cell, SuiteWork work)
    {
        await using SuiteDatabase database = await SuiteDatabase.CreateAsync(cell.Profile, cell.Store.Text("postgres.npgsql"), "bifrost");
        await using SuiteHost host = Host(cell, work, database);
        work.NameFinished(host);
        await host.StartAsync();
        await SuitePool.FillAsync(host.Pool);
        await cell.Load.WarmUpAsync(run => WarmUpAsync(host, work, run), () => host.CountAsync(FinishedSql(work, Warm)));
        await CheckNothingIsOpenAsync(host, work, killed: false);
        await work.SeedAsync(host);

        await using var counters = new SuiteCounters(cell.Profile, [database], BenchCpu.ProcessCpuNs, work.OtherStoresCpuNs);
        await counters.BeforeAsync(host.Pool);
        host.Counted = (counters, database);
        cell.Log.Reset();
        await work.DriveAsync(host);
        await CheckNothingIsOpenAsync(host, work, killed: false);
        SuiteCost cost = await counters.AfterAsync(work.Runs(cell.Load).Count(), async () => await host.DisposeAsync());
        host.Counted = null;
        await SuiteCounters.CheckCommitsAsync(database);

        SuiteRow row = cell.Row("bifrost", work.Store).Set(cost).Set("peak_handlers", cell.Log.Peak);
        List<StoredRun> runs = await CensusAsync(host, work, row, work.Entries(cell.Log));
        work.Measure(host, row, [.. runs.Where(run => run.Branch.Length == 0).Select(run => run.Times)]);
        return row.CensusPassed();
    }

    public static SuiteHost Host(SuiteContext cell, SuiteWork work, SuiteDatabase database) => new(cell, work, database.Embedded("bifrost-worker"), database.Harness);

    /// <summary>The closed, open and parked loads.</summary>
    public static async Task DriveAsync(SuiteHost host, SuiteWork work)
    {
        (SuiteLoad load, SuiteCell cell) = (host.Cell.Load, host.Cell.Cell);
        await (cell.Load switch
        {
            "closed" => load.ClosedAsync(cell.Depth, cell.Number("ramp_s"), cell.Number("window_s"), run => work.StartAsync(host, Run + run, run, default)),
            "open" => load.OpenAsync(cell.Depth, cell.Number("ramp_s"), cell.Number("window_s"), run => work.StartAsync(host, Run + run, run, default)),
            "parked" => ParkAsync(host, work, cell.Depth, cell.Number("release_per_s"), Run),
            _ => throw new NotSupportedException($"The load {cell.Load} has no driver."),
        });
        await load.DrainAsync(() => host.CountAsync(FinishedSql(work, Run)));
    }

    /// <summary>
    /// Runs enough runs for each kind of fault. At each handler entry a second connection reads the store: it must hold exactly
    /// the earlier steps with their result, and no terminal state. Then the full census of a cell follows.
    /// </summary>
    private static async Task<SuiteVerdict> ProbeAsync(SuiteContext cell, SuiteWork work)
    {
        await using SuiteDatabase database = await SuiteDatabase.CreateAsync(cell.Profile, cell.Store.Text("postgres.npgsql"), "bifrost_probe");
        await using SuiteHost host = Host(cell, work, database);
        int runs = Math.Max(10, cell.Profile.Int("contract.retry.fault_every"));
        var seen = new ConcurrentQueue<(int, string)>();
        var faults = new ConcurrentQueue<Exception>();
        host.Barrier = async (run, value, step) =>
        {
            try
            {
                await CheckBarrierAsync(host, work, run, value, step);
                seen.Enqueue((run, step));
            }
            catch (Exception fault)
            {
                faults.Enqueue(fault);
            }
        };
        work.NameFinished(host);
        await host.StartAsync();
        await SuitePool.FillAsync(host.Pool);
        await (cell.Cell.Load == "parked"
            ? ParkAsync(host, work, runs, runs, Run)
            : cell.Load.OpenAsync(runs, 0, 1, run => work.StartAsync(host, Run + run, run, default)));
        await cell.Load.DrainAsync(() => host.CountAsync(FinishedSql(work, Run)));
        if (faults.TryPeek(out Exception? first))
        {
            throw new InvalidOperationException($"{faults.Count} handler entries saw another store than they must.", first);
        }

        string more = await work.ProbeAsync(host);
        await CheckNothingIsOpenAsync(host, work, killed: false);
        await CheckSettingsAsync(host);
        await SuiteCounters.CheckCommitsAsync(database);
        await SuiteCounters.CheckPendingLimitAsync(database);
        await host.StopAsync();
        await CensusAsync(host, work, new SuiteRow(1), work.Entries(cell.Log));
        int checks = SuiteCensus.Same("barrier checks", work.Entries(cell.Log), seen);
        return new SuiteVerdict(true, $"{checks} handler entries of {runs} runs each saw exactly the earlier steps committed and the run open{more}; the commits were durable and the census passed");
    }

    /// <summary>
    /// Reads the settings of a connection of the engine. A statement can still change them for its own transaction, which
    /// <see cref="SuiteCounters.CheckCommitsAsync"/> finds after the runs.
    /// </summary>
    public static async Task CheckSettingsAsync(SuiteHost host)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(host.Pool);
        var connection = connectionScope.Connection;
        await using var durable = new NpgsqlCommand("SELECT concat_ws(' ', current_setting('fsync'), current_setting('full_page_writes'), current_setting('synchronous_commit'))", connection);
        SuiteCensus.Same("durability settings", ["on on on"], [(string)(await durable.ExecuteScalarAsync())!]);
    }

    private static Task ParkAsync(SuiteHost host, SuiteWork work, int depth, double releasePerS, string scope)
    {
        SuiteLoad load = host.Cell.Load;
        async Task<ParkedProof> ProofAsync()
        {
            ParkedProof proof = (await host.ReadAsync(SuiteBifrost.Parked(scope + "%", work.WaitTable), SuiteBifrost.Proof)).Single();
            if (proof == new ParkedProof(depth, 0))
            {
                await work.ParkedAsync(host, scope);
            }

            return proof;
        }

        return host.Cell.Cell.Has("lead_s")
            ? load.TimersAsync(depth, releasePerS, host.Cell.Cell.Number("lead_s"), (run, dueNs) => work.StartAsync(host, scope + run, run, DateTimeOffset.UnixEpoch.AddTicks(dueNs / 100)), ProofAsync)
            : load.ParkedAsync(depth, releasePerS, run => work.StartAsync(host, scope + run, run, default), ProofAsync, run => work.ReleaseAsync(host, scope + run, run));
    }

    /// <summary>One warm-up run. A run that waits for the driver is released as soon as it waits.</summary>
    private static async Task WarmUpAsync(SuiteHost host, SuiteWork work, int run)
    {
        string scope = Warm + run;
        await work.StartAsync(host, scope, run, DateTimeOffset.UtcNow.AddSeconds(1));
        if (host.Cell.Cell.Load != "parked" || host.Cell.Cell.Has("lead_s"))
        {
            return;
        }

        while ((await host.ReadAsync(SuiteBifrost.Parked(scope, work.WaitTable), SuiteBifrost.Proof)).Single().Parked == 0)
        {
            await Task.Delay(host.Cell.Load.ClientPollMs);
        }

        await work.ParkedAsync(host, scope);
        await work.ReleaseAsync(host, scope, run);
    }

    /// <summary>The finished runs with this scope prefix, without fork arms and children.</summary>
    public static string FinishedRuns(SuiteWork work, string scope) => $"""
        FROM bifrost_server.workflow_run WHERE scope LIKE '{scope}%' AND position(chr(31) IN scope) = 0 AND status IN ('Succeeded', 'Failed', 'Cancelled') AND {work.AlsoFinished}
        """;

    public static string FinishedSql(SuiteWork work, string scope) => $"SELECT count(*) {FinishedRuns(work, scope)}";

    /// <summary>Waits until the finished runs hold nothing, by the lease of the cell.</summary>
    public static Task CheckNothingIsOpenAsync(SuiteHost host, SuiteWork work, bool killed) => SuiteBifrost.CheckNothingIsOpenAsync(
        () => host.ReadAsync(SuiteBifrost.OpenWork(work.MoreOpenWork), SuiteBifrost.Kind), host.Cell.Cell.Int("lease_s"), killed, host.Cell.Load.ClientPollMs);

    /// <summary>
    /// Compares every run, fork arm and child with its index. <see cref="CheckNothingIsOpenAsync"/> comes before it. The engine writes no
    /// event for a dispatch that it lost and repeated, so the caller counts those as <paramref name="lost"/>.
    /// </summary>
    public static async Task<List<StoredRun>> CensusAsync(SuiteHost host, SuiteWork work, SuiteRow row, IEnumerable<(int Run, string Step)> entries, int lost = 0)
    {
        int[] started = [.. work.Runs(host.Cell.Load)];
        List<StoredRun> runs = await host.RunsAsync($"{Run}%");
        SuiteCensus.Same("runs", started.SelectMany(run => work.Want(run).Select(want => (run, want.Branch, want.Workflow, want.Status, want.Value, want.Path))),
            runs.Select(run => (run.Run, run.Branch, run.Workflow, run.Status, run.Value, run.Path)));
        SuiteCensus.Same("handler entries", started.SelectMany(run => work.Want(run).SelectMany(want => want.Steps.Split(' ')).Select(step => (run, step))),
            entries);

        int retries = SuiteCensus.Same("retries", started.SelectMany(run => work.WantRetries(run).Select(node => (run, node))), await host.ReadAsync($"""
            SELECT split_part(r.scope, '-', 2)::int, c.node_key FROM bifrost_server.workflow_attempt_event a
            JOIN bifrost_server.workflow_run r USING (run_id) JOIN bifrost_server.workflow_checkpoint c ON c.run_id = a.run_id AND c.revision = a.revision
            WHERE r.scope LIKE '{Run}%' AND a.attempt > 1
            """, NodeOf));
        int compensations = SuiteCensus.Same("compensations", started.SelectMany(run => work.WantCompensations(run).Select(node => (run, node))), await host.ReadAsync($"""
            SELECT split_part(r.scope, '-', 2)::int, l.node_key FROM bifrost_server.workflow_compensation_ledger l JOIN bifrost_server.workflow_run r USING (run_id)
            WHERE r.scope LIKE '{Run}%' AND l.rolled_back
            """, NodeOf));
        row.Set("retries", retries + lost).Set("compensations", compensations);
        (await work.CensusAsync(host, runs))(row);
        return runs;
    }

    private static (int Run, string Node) NodeOf(NpgsqlDataReader row) => (row.GetInt32(0), row.GetString(1));

    /// <summary>
    /// Compares the store with a step that runs now. Its row must be open at the node of this step, with the input of the step as
    /// the committed state. A fork or a child call that the run already passed must be complete, and later ones must not exist.
    /// </summary>
    /// <remarks>A compensation is no node of the path. It is the last one before the end.</remarks>
    public static async Task CheckBarrierAsync(SuiteHost host, SuiteWork work, int index, int value, string step)
    {
        List<StoredRun> stored = [.. (await host.RunsAsync($"{Run}{index}%")).Where(run => run.Run == index)];
        WantRun[] wants = [.. work.Want(index)];
        WantRun current = wants.Single(want => want.Steps.Split(' ').Contains(step));
        string[] nodes = current.Path.Split(' ');
        int entered = host.Cell.Log.Entries.Count(entry => entry.Run == index && entry.Attempt == 1 && entry.Step == step);

        int[] visits = [.. nodes.Index().Where(node => node.Item == step).Select(node => node.Index)];
        string[] path = nodes[..(visits.Length == 0 ? ^1 : visits[entered - 1] + 1)];
        StoredRun root = stored.Single(run => run.Branch.Length == 0);
        string[] passed = root.Path.Split(' ');
        IEnumerable<(string, string, bool, int)> expected = [(current.Branch, string.Join(' ', path), true, value)];
        IEnumerable<(string, string, bool, int)> observed = BranchFacts(stored, current.Branch);
        foreach (WantRun other in wants.Where(want => want.Branch.Length > 0 && want != current))
        {
            string call = other.Branch.Split(':')[0];
            if (passed[^1] == call)
            {
                continue;
            }

            expected = expected.Concat(passed.Contains(call) ? [(other.Branch, other.Path, false, other.Value)] : []);
            observed = observed.Concat(BranchFacts(stored, other.Branch));
        }

        SuiteCensus.Same($"the store when {step} of run {index} runs", expected, observed);
        if (current.Branch.Length > 0)
        {
            SuiteCensus.Same($"the parent when {step} of run {index} runs", [(current.Branch.Split(':')[0], true)], [(passed[^1], IsRunOpen(root))]);
        }
    }

    private static bool IsRunOpen(StoredRun run) => run.Status is "Running" or "Waiting";

    private static (string Branch, string Path, bool Open, int Value) RunFact(StoredRun run) => (run.Branch, run.Path, IsRunOpen(run), run.Value);

    private static IEnumerable<(string Branch, string Path, bool Open, int Value)> BranchFacts(List<StoredRun> stored, string branch) =>
        stored.Where(run => run.Branch == branch).Select(RunFact);
}
