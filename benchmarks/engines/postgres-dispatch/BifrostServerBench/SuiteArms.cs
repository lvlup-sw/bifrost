// =============================================================================
// <copyright file="SuiteArms.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Diagnostics;

using Bifrost.Postgres;
using Bifrost.Server;
using Npgsql;
using PostgresDispatchBench;

namespace BifrostServerBench;

/// <summary>The state of the probe of one arm. The cell sets the barrier when it has its database.</summary>
internal sealed class SuiteProbe(int runs)
{
    /// <summary>Runs of the probe. One of them is a fault run and three of them are escalated.</summary>
    public int Runs { get; } = runs;

    public SuiteBarrier? Barrier { get; set; }

    public string Evidence { get; set; } = string.Empty;
}

/// <summary>The suite arms of Bifrost.Server.</summary>
internal static class SuiteArms
{
    private static readonly ConcurrentBag<SuiteEffective> Applied = [];

    public static IReadOnlyDictionary<string, SuiteArm> All { get; } = new[]
    {
        "bifrost-server-wf-fork4", "bifrost-server-wf-fork4-unsigned", "bifrost-server-wf-fork8", "bifrost-server-wf-branch-loop",
        "bifrost-server-wf-saga-0", "bifrost-server-wf-saga-retry", "bifrost-server-wf-saga-compensate",
        "bifrost-server-wf-fork4-paced", "bifrost-server-wf-branch-loop-paced", "bifrost-server-wf-saga-0-paced",
        "bifrost-server-wf-sleep-timers", "bifrost-server-wf-signal-late", "bifrost-server-wf-approval", "bifrost-server-wf-signal-early",
        "bifrost-server-wf-tx-admit-emit", "bifrost-server-wf-tx-admit-emit-paced",
        "bifrost-server-c1-tenant-cap-noisy-neighbor", "bifrost-server-wf-payload-io-matrix",
        "bifrost-server-c3-crash-takeover", "bifrost-server-wf-memo-write", "bifrost-server-wf-memo-replay",
        "bifrost-multicell-forward-reply", "bifrost-multicell-escrow-transfer", "bifrost-multicell-drained-cutover", "bifrost-multicell-cell-crash",
    }.ToDictionary(arm => arm, _ => new SuiteArm(ProbeAsync, context => RunAsync(context, null)));

    /// <summary>The limits that the servers and programs of all probed arms had. They must agree.</summary>
    public static SuiteEffective Effective(BenchProfile profile) => Applied.IsEmpty
        ? new SuiteEffective(
            profile.Int("contract.max_executing_handlers"),
            profile.Int("contract.retry.max_attempts"),
            profile.Int("contract.retry.delay_ms"))
        : Applied.Distinct().Single();

    /// <summary>Records the pool limit of a started server and the limits of the first step of its program.</summary>
    public static void Applies(int pool, SuiteWorkload workload)
    {
        var policy = workload.Program.RetryPolicies[0]
            ?? throw new InvalidOperationException("Suite workload program requires a primary RetryPolicy.");
        Applied.Add(new SuiteEffective(pool, policy.MaxAttempts, (int)policy.Delay.TotalMilliseconds));
    }

    /// <summary>Runs the cell with few runs, the durability barrier and the whole census.</summary>
    private static async Task<SuiteVerdict> ProbeAsync(SuiteContext context)
    {
        var probe = new SuiteProbe(Math.Max(10, context.Profile.Int("contract.retry.fault_every")));
        try
        {
            await RunAsync(context, probe);
            return new SuiteVerdict(true, probe.Evidence);
        }
        catch (Exception fault) when (fault is InvalidOperationException or TimeoutException or NpgsqlException or HttpRequestException)
        {
            await Console.Error.WriteLineAsync(fault.ToString());
            return new SuiteVerdict(false, probe.Barrier?.Broken ?? fault.Message);
        }
    }

    private static Task<SuiteRow> RunAsync(SuiteContext context, SuiteProbe? probe) => context.Cell.Entry switch
    {
        "crash-takeover" or "memo-replay" => new SuiteCrash(context, probe).RunAsync(),
        "forward-reply" or "escrow-transfer" or "drained-cutover" or "cell-crash" => new SuiteMultiCell(context, probe).RunAsync(),
        _ => new SuiteRun(context, probe).RunAsync(),
    };
}

/// <summary>One cell whose worker and client share the driver process. The server is a process of its own on the store CPUs. They talk HTTP/2 on loopback.</summary>
internal sealed class SuiteRun(SuiteContext context, SuiteProbe? probe) : ISuiteSite
{
    private const string Noisy = "noisy";

    private readonly BenchProfile _profile = context.Profile;
    private readonly SuiteCell _cell = context.Cell;
    private readonly string _entry = context.Cell.Entry.Replace("-paced", string.Empty, StringComparison.Ordinal);
    private readonly ConcurrentDictionary<string, HandlerLog> _tenantLogs = new();

    /// <summary>Holds the noisy handlers of a probe until the quiet runs are finished.</summary>
    private readonly TaskCompletionSource _quietDone = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ConcurrentDictionary<int, double> _turnsMs = new();
    private readonly ConcurrentDictionary<string, Guid> _approvals = [];
    private readonly BifrostServerSharedDatabaseAdmission _admission = new();
    private readonly string _alsoFinished = context.Cell.Entry.StartsWith("tx-admit-emit", StringComparison.Ordinal)
        ? "EXISTS (SELECT FROM bench_outbox WHERE order_id = split_part(scope, '-', 2)::int)" : "true";
    private SuiteLoad _load = context.Load;
    private SuiteLoad _noisyLoad = context.Load;
    private SuiteDatabase? _database;
    private SuiteWorkload? _workload;
    private SuiteClients? _clients;
    private SuiteClient? _client;
    private NpgsqlDataSource? _orders;
    private NpgsqlDataSource? _workerOrders;
    private Dictionary<int, long> _writtenNs = [];
    private int _resends;

    private SuiteDatabase Database => _database ?? throw new InvalidOperationException("Database is not initialized.");

    private SuiteWorkload Workload => _workload ?? throw new InvalidOperationException("Workload is not initialized.");

    private SuiteClients Clients => _clients ?? throw new InvalidOperationException("Clients gate is not initialized.");

    private SuiteClient Client => _client ?? throw new InvalidOperationException("Client is not initialized.");

    public async Task<SuiteRow> RunAsync()
    {
        int capacity = _profile.Int("contract.max_executing_handlers");
        int perTenant = _cell.Has("per_tenant_cap") ? _cell.Int("per_tenant_cap") : capacity;
        SuiteWorkload workload = _workload = SuiteWorkload.Create(_profile, _cell, capacity, perTenant);
        await using SuiteDatabase database = _database = await SuiteDatabase.CreateAsync(_profile, context.Store.Text("postgres.npgsql"), "server");
        if (_entry == "tx-admit-emit")
        {
            await SuiteStore.ReadAsync(database.Harness, SuiteOutbox.Tables, _ => 0);
        }

        double leaseS = _profile.Number("contract.lease_s");
        int[] ports = SuiteServer.FreePorts(3);
        SuiteKeys? keys = _cell.Arm.EndsWith("-unsigned", StringComparison.Ordinal) ? null : SuiteKeys.Create(manyTenants: _entry == "noisy-neighbor");
        var settings = new SuiteServerSettings(
            database.Worker("bifrost-server"), database.Harness, leaseS, ports[0], new Uri($"{(keys?.Tls is null ? "http" : "https")}://127.0.0.1:{ports[2]}/"), keys)
        {
            CallbackPort = ports[1],
            PerTenant = perTenant < capacity ? perTenant : null,
        };
        await using Program.RunningApp worker = await SuiteWorker.StartAsync(_profile, workload, settings.Callbacks, keys, ports[2], this, AroundAsync);
        using SuiteServer server = await SuiteServer.StartAsync(context.Store, settings);
        var clients = _clients = new SuiteClients(_profile);
        using SuiteClient client = _client = new SuiteClient(settings.Clients, _profile, clients);
        SuiteArms.Applies(server.Ready.Pool, workload);
        string[] tenants = _entry == "noisy-neighbor" ? [Noisy, .. Enumerable.Range(0, _cell.Int("quiet_tenants")).Select(tenant => Quiet(tenant))] : [SuiteClient.Tenant];
        foreach (string tenant in tenants)
        {
            await client.DeployAsync(tenant, workload.Program, worker.BaseUri);
        }

        _load.Finished = async warmUp => warmUp
            ? (await SuiteStore.FinishedIndexesAsync(database.Harness, SuiteStore.WarmUp, also: _alsoFinished)).Select(run => run - SuiteWorkload.WarmBase)
            : await SuiteStore.FinishedIndexesAsync(database.Harness, SuiteStore.Measured, also: _alsoFinished);
        await using NpgsqlDataSource? orders = _orders = _entry == "tx-admit-emit" ? await OpenClientsAsync(database.Client("bifrost-client")) : null;
        await using NpgsqlDataSource? workerOrders = _workerOrders = _entry == "tx-admit-emit" ? await OpenWorkerOutboxAsync(database.WorkerOutbox("bifrost-worker-outbox")) : null;
        await using var counters = new SuiteCounters(_profile, [database], BenchCpu.ProcessCpuNs, () => Task.FromResult(server.CpuNs()), server.FlushPoolAsync);
        await _load.WarmUpAsync(
            run => WarmUpAsync(tenants[run % tenants.Length], SuiteWorkload.WarmBase + run),
            async () => (await SuiteStore.ReadAsync(database.Harness, SuiteStore.Finished(SuiteStore.WarmUp, also: _alsoFinished), row => row.GetInt64(0))).Single());
        await SuiteStore.CheckWarmUpAsync(database, leaseS, _load.ClientPollMs);
        await counters.BeforeAsync(orders is not null && workerOrders is not null ? [orders, workerOrders] : []);
        context.Log.Reset();
        _tenantLogs.Clear();
        _turnsMs.Clear();
        (_resends, long begin) = (0, Stopwatch.GetTimestamp());
        if (probe is not null)
        {
            probe.Barrier = new SuiteBarrier(database.Harness);
        }

        await DriveAsync(counters);
        double elapsedS = Stopwatch.GetElapsedTime(begin).TotalSeconds;
        await SuiteStore.CheckNothingIsOpenAsync(counters, database, leaseS, killed: false, _load.ClientPollMs);
        if (probe is not null)
        {
            await server.CheckSettingsAsync();
            probe.Evidence = $" {await server.CheckSignaturesAsync()} {server.Place}";
        }

        int noisy = _noisyLoad == _load ? 0 : _noisyLoad.Started;
        SuiteCost cost = await counters.AfterAsync(_load.Started + noisy, async () =>
        {
            client.Dispose();
            await (orders?.DisposeAsync() ?? ValueTask.CompletedTask);
            await (workerOrders?.DisposeAsync() ?? ValueTask.CompletedTask);
            server.Process.Kill();
        });
        SuiteFindings found = await SuiteStore.CensusAsync(
            database.Harness,
            workload,
            [.. Enumerable.Range(0, _load.Started).Select(run => (TenantOf(run), run)), .. Enumerable.Range(0, noisy).Select(run => (Noisy, run))],
            context.Log.Entries.Select(entry => (entry.Step.Split('/')[0], entry.Run, entry.Step.Split('/')[1], entry.Attempt)));
        SuiteRow row = context.Row("bifrost-server", "postgres").Set(cost).Set("peak_handlers", context.Log.Peak)
            .Set("retries", found.Retries).Set("compensations", found.Compensations).Set("children", found.Children);
        await CheckEntryAsync(row);
        if (probe is not null)
        {
            probe.Evidence = $"{_load.Started + noisy} runs passed the census. At each of their {context.Log.Entries.Count} handler entries a second connection found the run "
                + $"at this step with the result of the step before it committed.{_entry switch
                {
                    "memo-write" => " After the last turn it found all turns of the run.",
                    "tx-admit-emit" => " An admission that rolled back left no order and no run.",
                    "noisy-neighbor" => $" {_tenantLogs[Noisy].Peak} handlers of the noisy tenant held all slots of its limit until the quiet runs were finished.",
                    _ => string.Empty,
                }} fsync, full_page_writes and synchronous_commit are on in the server sessions.{probe.Evidence}";
            return row;
        }

        return SetLoad(row, found, elapsedS).CensusPassed();
    }

    public async Task TurnsDoneAsync(SuiteStep step, double elapsedMs, int ran)
    {
        SuiteCensus.Equal("turns that ran", _cell.Int("turns"), ran);
        _turnsMs[step.State.Index] = elapsedMs;
        if (probe?.Barrier is { } barrier)
        {
            await barrier.TurnsDoneAsync(step, _cell.Int("turns"));
        }
    }

    public Task HoldAsync(SuiteStep step, int holdMs, CancellationToken cancellationToken) => throw new NotSupportedException("This process is not killed.");

    public async Task EmitAsync(SuiteStep step, CancellationToken cancellationToken)
    {
        var outboxPool = _workerOrders ?? throw new InvalidOperationException("Worker outbox pool is not initialized.");
        await using NpgsqlCommand insert = outboxPool.CreateCommand(SuiteOutbox.InsertOutbox);
        Bifrost.Postgres.PgParamBuilder.For(insert.Parameters)
            .Int(step.State.Index)
            .Int((int)step.State.Value);
        await insert.ExecuteNonQueryAsync(cancellationToken);
    }

    private static string Quiet(object tenant) => $"quiet-{tenant}";

    /// <summary>Opens all connections of the clients before the clock starts.</summary>
    private async Task<NpgsqlDataSource> OpenClientsAsync(string connectionString)
    {
        var clients = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
        try
        {
            await using var warm = await WorkflowConnectionScope.OpenBatchAsync(clients, _load.Producers);
            return clients;
        }
        catch
        {
            await clients.DisposeAsync();
            throw;
        }
    }

    private static async Task<NpgsqlDataSource> OpenWorkerOutboxAsync(string connectionString)
    {
        var pool = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
        await SuitePool.FillAsync(pool);
        return pool;
    }

    private string TenantOf(int run) => _entry == "noisy-neighbor" ? Quiet(run % _cell.Int("quiet_tenants")) : SuiteClient.Tenant;

    private async Task<SuiteState> AroundAsync(SuiteStep step, Func<Task<SuiteState>> body)
    {
        (string tenant, int run) = (step.Context.Tenant, step.State.Index);
        using HandlerLog.Scope all = context.Log.Enter(run, $"{tenant}/{step.Name}", step.Context.Attempt);
        using HandlerLog.Scope? own = _entry == "noisy-neighbor" ? _tenantLogs.GetOrAdd(tenant, static _ => new HandlerLog()).Enter(run, step.Name, step.Context.Attempt) : null;
        if (probe?.Barrier is { } barrier)
        {
            await barrier.EnteredAsync(step);
            await (tenant == Noisy ? _quietDone.Task : Task.CompletedTask);
        }

        SuiteState result = await body();
        if (Workload.Ends(step.Name, result))
        {
            (tenant == Noisy ? _noisyLoad : _load).RunReturned(run);
        }

        return result;
    }

    private async Task RunQuietWindowAsync(double rate, double rampS, double windowS, Func<int, Task> start, Func<Task<long>> finished)
    {
        try
        {
            await _load.OpenAsync(rate, rampS, windowS, start);
            await (probe is null ? Task.CompletedTask : _load.DrainAsync(finished));
        }
        finally
        {
            _quietDone.SetResult();
        }
    }

    private static async Task VerifyOrderAndOutboxTablesAsync(string store, int[] runs)
    {
        foreach (string table in (string[])["bench_order", "bench_outbox"])
        {
            await SuiteStore.SameAsync(
                store,
                table,
                runs.Select(run => (run, SuiteOutbox.Amount(run))),
                $"SELECT order_id, amount FROM {table} WHERE order_id < {SuiteWorkload.WarmBase}",
                static order => (order.GetInt32(0), order.GetInt32(1)));
        }
    }

    /// <summary>
    /// Runs the load shape of the cell. In <c>noisy-neighbor</c> each of the two loads has half of the producers. Its probe holds the
    /// noisy handlers while the backlog fills, so the backlog is small there: a handler must not hold its run longer than the lease. A probe of
    /// <c>tx-admit-emit</c> also rolls back one order. It is one too many for the census, so its run must go with the transaction.
    /// </summary>
    private async Task DriveAsync(SuiteCounters counters)
    {
        int depth = _cell.Depth;
        Func<int, Task> start = run => StartAsync(TenantOf(run), SuiteStore.Measured, run, 0);
        Func<Task<long>> finished = () => counters.PollAsync(SuiteStore.Finished(SuiteStore.Measured, also: _alsoFinished));
        switch (_cell.Load)
        {
            case "open" when _entry == "noisy-neighbor":
                int half = context.Load.Producers / 2;
                (_load, _noisyLoad) = (new SuiteLoad(_profile, half) { Name = "quiet runs" }, new SuiteLoad(_profile, context.Load.Producers - half) { Name = "noisy runs" });
                (context.Load.Beside, _load.Beside) = (_load, _noisyLoad);
                _load.Finished = _ => SuiteStore.FinishedIndexesAsync(Database.Harness, SuiteStore.Measured, Quiet("%"));
                _noisyLoad.Finished = _ => SuiteStore.FinishedIndexesAsync(Database.Harness, SuiteStore.Measured, Noisy);
                double rate = _cell.Number("quiet_tenants") * _cell.Number("quiet_rate_per_s");
                (double rampS, double windowS) = probe is null ? (_cell.Number("ramp_s"), _cell.Number("window_s")) : (0, probe.Runs / rate);
                (int backlog, int lowWater) = probe is null ? (depth, _cell.Int("noisy_low_water")) : (Math.Min(depth, 3 * _cell.Int("per_tenant_cap")), 0);
                await _noisyLoad.BacklogAsync(
                    backlog,
                    lowWater,
                    run => StartAsync(Noisy, SuiteStore.Measured, run, 0),
                    () => RunQuietWindowAsync(rate, rampS, windowS, start, finished));
                await _noisyLoad.DrainAsync(() => counters.PollAsync(SuiteStore.Finished(SuiteStore.Measured, Noisy)));
                long total = _noisyLoad.Started;
                finished = async () => await counters.PollAsync(SuiteStore.Finished(SuiteStore.Measured)) - total;
                break;
            case "parked" when _entry == "sleep-timers":
                await _load.TimersAsync(
                    probe?.Runs ?? depth, _cell.Number("release_per_s"), _cell.Number("lead_s"), (run, dueNs) => StartAsync(TenantOf(run), SuiteStore.Measured, run, dueNs), () => ParkedAsync(counters));
                break;
            case "parked":
                await _load.ParkedAsync(probe?.Runs ?? depth, _cell.Number("release_per_s"), start, () => ParkedAsync(counters), run => ReleaseAsync(SuiteStore.Measured, run));
                break;
            case "fixed":
                await _load.FixedAsync(depth, probe?.Runs ?? Math.Max(depth, _cell.Int("min_samples")), start);
                break;
            case var _ when probe is not null:
                await _load.FixedAsync(depth, probe.Runs, start);
                break;
            case "closed":
                await _load.ClosedAsync(depth, _cell.Number("ramp_s"), _cell.Number("window_s"), start);
                break;
            case "open":
                await _load.OpenAsync(depth, _cell.Number("ramp_s"), _cell.Number("window_s"), start);
                break;
            default:
                throw new ArgumentException($"There is no load '{_cell.Load}'.");
        }

        if (probe is not null && _entry == "tx-admit-emit")
        {
            await AdmitAsync(SuiteStore.Measured + _load.Started, Workload.Start(_load.Started), commits: false);
        }

        await _load.DrainAsync(finished);
    }

    private async Task WarmUpAsync(string tenant, int run)
    {
        await StartAsync(tenant, SuiteStore.WarmUp, run, BenchLatency.NowUnixNs() + 1_000_000_000);
        if (_entry is not ("approval" or "signal-late"))
        {
            return;
        }

        string scope = SuiteStore.WarmUp + run;
        string waitTable = Workload.WaitTable ?? throw new InvalidOperationException("Parked workload requires a WaitTable.");
        await SuiteStore.UntilAsync(
            _load, async () => (await SuiteStore.ReadAsync(Database.Harness, SuiteBifrost.Parked(scope, waitTable), SuiteBifrost.Proof)).Single().Parked, 1, $"warm-up runs with the index {run} are parked");

        if (_entry == "approval")
        {
            _approvals[scope] = (await SuiteStore.ReadAsync(Database.Harness, $"{SuiteStore.PendingApprovals} AND scope = '{scope}'", row => row.GetGuid(1))).Single();
        }

        await ReleaseAsync(SuiteStore.WarmUp, run);
    }

    /// <summary>Starts one run. An early signal is a part of the start, because it goes out as soon as the start call returns.</summary>
    private async Task StartAsync(string tenant, string prefix, int run, long dueNs)
    {
        SuiteState state = Workload.Start(run);
        if (_entry == "sleep-timers")
        {
            state = state with { Due = (dueNs + 999_999) / 1_000_000 };
        }

        if (_entry == "tx-admit-emit")
        {
            await AdmitAsync(prefix + run, state, commits: true);
            return;
        }

        await Client.StartRunAsync(tenant, Workload.Program, prefix + run, state);
        if (_entry == "signal-early")
        {
            await ReleaseAsync(prefix, run);
        }
    }

    /// <summary>Inserts the order and starts its run in one transaction of a client, on a connection that is not one of the server.</summary>
    private Task AdmitAsync(string scope, SuiteState state, bool commits) =>
        Clients.CallAsync(async () =>
        {
            var ordersPool = _orders ?? throw new InvalidOperationException("Client orders pool is not initialized.");
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(ordersPool);
            var connection = connectionScope.Connection;
            await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync();
            await using var insert = new NpgsqlCommand(SuiteOutbox.InsertOrder, connection, transaction);
            Bifrost.Postgres.PgParamBuilder.For(insert.Parameters)
                .Int(state.Index)
                .Int((int)state.Value);
            await insert.ExecuteNonQueryAsync();
            await _admission.AdmitWorkflowStartAsync(transaction, SuiteClient.Tenant, SuiteClient.StartRequest(Workload.Program, scope, state));
            await (commits ? FencedCommit.CommitOnceAsync(transaction) : transaction.RollbackAsync());
            return commits;
        });

    private async Task ReleaseAsync(string prefix, int run)
    {
        if (_entry == "approval")
        {
            await Client.ApproveAsync(_approvals[prefix + run], SuiteStore.DecisionOf(run), Reviewer(run));
        }
        else
        {
            Interlocked.Add(ref _resends, await Client.SignalAsync(Workload.Program, prefix + run, SuiteWorkload.SignalOf(run), _load.ClientPollMs));
        }
    }

    private static string Reviewer(int run) => $"reviewer-{run}";

    /// <summary>The parked proof. No route of the server lists approvals, so the driver reads their identities from the store, before the first release.</summary>
    private async Task<ParkedProof> ParkedAsync(SuiteCounters counters)
    {
        string waitTable = Workload.WaitTable ?? throw new InvalidOperationException("Parked workload requires a WaitTable.");
        ParkedProof proof = (await counters.PollAsync(Database, SuiteBifrost.Parked(SuiteStore.Measured + "%", waitTable), SuiteBifrost.Proof)).Single();
        if (_entry == "approval")
        {
            (await counters.PollAsync(Database, SuiteStore.PendingApprovals, row => (Scope: row.GetString(0), Id: row.GetGuid(1)))).ForEach(open => _approvals[open.Scope] = open.Id);
        }

        return proof;
    }

    /// <summary>
    /// The checks and columns that only one entry has. An approval has no resends: its route has no answer that asks for the
    /// decision again, so a refusal fails the cell.
    /// </summary>
    private async Task CheckEntryAsync(SuiteRow row)
    {
        string store = Database.Harness;
        int[] runs = [.. Enumerable.Range(0, _load.Started)];
        switch (_entry)
        {
            case "signal-late" or "signal-early":
                await SuiteStore.SameAsync(
                    store,
                    "signals",
                    runs.Select(run => (SuiteStore.Measured + run, SuiteStore.Measured + run, SuiteWorkload.SignalOf(run), true)),
                    $"SELECT scope, deduplication_id, (payload::jsonb->>'value')::bigint, consumed FROM bifrost_server.workflow_signal WHERE scope LIKE '{SuiteStore.Measured}%'",
                    signal => (signal.GetString(0), signal.GetString(1), signal.GetInt64(2), signal.GetBoolean(3)));
                row.Set("resends", _resends);
                break;
            case "approval":
                await SuiteStore.SameAsync(
                    store,
                    "approvals",
                    runs.Select(run => (SuiteStore.Measured + run, "Approved", SuiteStore.DecisionOf(run), Reviewer(run))),
                    $"SELECT scope, status, decision_id, actor FROM bifrost_server.workflow_approval WHERE scope LIKE '{SuiteStore.Measured}%'",
                    approval => (approval.GetString(0), approval.GetString(1), approval.GetGuid(2), approval.GetString(3)));
                row.Set("resends", 0);
                break;
            case "sleep-timers":
                List<(int Run, long AtNs)> fired = await SuiteStore.ReadAsync(
                    store,
                    $"SELECT split_part(scope, '-', 2)::int, (extract(epoch FROM resolved_at) * 1000000000)::bigint FROM bifrost_server.workflow_timer WHERE status = 'Fired' AND scope LIKE '{SuiteStore.Measured}%'",
                    timer => (timer.GetInt32(0), timer.GetInt64(1)));
                SuiteCensus.Same("timers", runs, fired.Select(timer => timer.Run));
                row.SetLatency("timer_lag_", fired.Select(timer => (timer.AtNs - _load.DueNs(timer.Run)) / 1e6));
                break;
            case "tx-admit-emit":
                await VerifyOrderAndOutboxTablesAsync(store, runs);
                _writtenNs = (await SuiteStore.ReadAsync(
                    store,
                    $"SELECT order_id, (extract(epoch FROM written_at) * 1000000000)::bigint FROM bench_outbox WHERE order_id < {SuiteWorkload.WarmBase}",
                    order => (Run: order.GetInt32(0), WrittenNs: order.GetInt64(1)))).ToDictionary(order => order.Run, order => order.WrittenNs);

                break;
            case "memo-write":
                await SuiteStore.CheckMemosAsync(store, _profile, _cell, runs.Length);
                break;
            case "payload-io-matrix":
                SuiteCensus.Delayed(runs.Length * Workload.Jobs.Length, _cell.Int("handler_delay_ms"), context.Log.Bodies);
                break;
            case "noisy-neighbor":
                SuiteCensus.Delayed(runs.Length + _noisyLoad.Started, _cell.Int("handler_delay_ms"), context.Log.Bodies);
                int cap = _cell.Int("per_tenant_cap");
                SuiteCensus.Same("tenants with more handlers than their limit", [], _tenantLogs.Where(tenant => tenant.Value.Peak > cap).Select(tenant => (tenant.Key, tenant.Value.Peak)));
                if (probe is not null)
                {
                    SuiteCensus.Equal("held handlers of the noisy tenant", cap, _tenantLogs[Noisy].Peak);
                }

                break;
        }
    }

    private SuiteRow SetLoad(SuiteRow row, SuiteFindings found, double elapsedS)
    {
        if (_entry == "noisy-neighbor")
        {
            RunTimes[] quiet = [.. found.Runs.Where(tenant => tenant.Key != Noisy).SelectMany(tenant => tenant)];
            return SuiteTenants.Set(row, _load, _cell.Int("quiet_tenants"), _cell.Int("per_tenant_cap"), quiet, [.. found.Runs[Noisy]]);
        }

        if (_entry == "memo-write")
        {
            double[] turnMs = [.. _turnsMs.Values.Select(ms => ms / _cell.Int("turns")).Order()];
            return row.Set(LoadResult.Fixed(elapsedS, turnMs, _cell.Int("min_samples"))).Set("overhead_ms", SuiteRow.NearestRank(turnMs, 50));
        }

        if (Workload.WakeStep is { } wake && _cell.Load == "parked")
        {
            row.SetLatency("wake_lag_", context.Log.Entries.Where(entry => entry.Step.EndsWith("/" + wake, StringComparison.Ordinal)).Select(entry => (entry.EnteredNs - _load.DueNs(entry.Run)) / 1e6));
        }

        return _entry == "tx-admit-emit"
            ? SuiteOutbox.Set(row, _load, [.. found.Runs[SuiteClient.Tenant]], _writtenNs, inStep: true)
            : row.Set(_load.Measure([.. found.Runs[SuiteClient.Tenant]]));
    }
}
