using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Quartz;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

using PostgresDispatchBench;

namespace BifrostWorkflowBench;

/// <summary>The handlers of Suite C and of the agent turns. All arms share the service. A run does the workflow <c>steps</c>, if the arm has no other one.</summary>
internal abstract class SuiteCWork(SuiteContext cell) : SuiteWork
{
    public const string StateSchema = "bench.run.v1";

    private static readonly SuiteService Shared = new(
        SuiteCService.CompiledService, SuiteCJson.Default.Options, new SuiteCServiceContinuationBindings(SuiteCJson.Default.Options).Activate);

    public override SuiteService Service => Shared;

    protected static VersionedKey Steps { get; } = new("steps", 1);

    protected SuiteCell Settings { get; } = cell.Cell;

    protected int Seed { get; } = cell.Profile.Int("contract.seed");

    public override void Bind(SuiteHost host, DurableWorkerHandlerBuilder worker)
    {
        worker.Bind(SuiteCService.Jobs.PrepareV1, (_, input, context, cancellationToken) => StepAsync(host, input, "prepare", input.Run, context, cancellationToken));
        worker.Bind(SuiteCService.Jobs.HoldV1, (_, input, context, cancellationToken) => StepAsync(host, input, "hold", input.Value + 1, context, cancellationToken));
        worker.Bind(SuiteCService.Jobs.FinishV1, (_, input, context, cancellationToken) => StepAsync(host, input, "finish", input.Value + 1, context, cancellationToken));
        worker.Bind(SuiteCService.Jobs.CarryV1, (_, input, _, cancellationToken) =>
            host.HandleAsync(input.Run, input.Value, $"carry-{input.Value + 1}", 1, input.Value == 2, () => CarryAsync(input, cancellationToken)));
        worker.Bind(SuiteCService.Jobs.TurnsV1, (_, input, context, cancellationToken) =>
            host.HandleAsync(input.Run, input.Value, "turns", 1, true, () => TurnsAsync(host, input.Run, context, cancellationToken)));
    }

    public override Task StartAsync(SuiteHost host, string scope, int run, DateTimeOffset due) =>
        host.StartRunAsync(SuiteCService.Workflows.StepsV1, new RunState(run, host.Deadline, 0), scope);

    public override IEnumerable<WantRun> Want(int run) => [new(string.Empty, "steps", "Succeeded", run + 2, "prepare hold finish end", "prepare hold finish")];

    /// <summary>What a step does before it returns.</summary>
    protected virtual Task EnteredAsync(int run, string step, JobAttemptContext context, CancellationToken cancellationToken) => Task.CompletedTask;

    protected virtual Task<PayloadStep> CarryAsync(PayloadStep input, CancellationToken cancellationToken) => throw new NotSupportedException("This arm carries no payload.");

    protected virtual Task<int> TurnsAsync(SuiteHost host, int run, JobAttemptContext context, CancellationToken cancellationToken) => throw new NotSupportedException("This arm has no turns.");

    private ValueTask<int> StepAsync(SuiteHost host, StepInput input, string step, int result, JobAttemptContext context, CancellationToken cancellationToken) =>
        host.HandleAsync(input.Run, input.Value, step, 1, step == "finish", async () =>
        {
            await EnteredAsync(input.Run, step, context, cancellationToken);
            return result;
        });
}

/// <summary>Three steps that each wait and carry the payload.</summary>
internal sealed class PayloadWork(SuiteContext cell) : SuiteCWork(cell)
{
    private readonly int _delayMs = cell.Cell.Int("handler_delay_ms");

    public override Task StartAsync(SuiteHost host, string scope, int run, DateTimeOffset due) =>
        host.StartRunAsync(SuiteCService.Workflows.PayloadV1, new PayloadState(run, host.Deadline, 0, Payload(run)), scope);

    public override IEnumerable<WantRun> Want(int run) => [new(string.Empty, "payload", "Succeeded", 3, "carry-1 carry-2 carry-3 end", "carry-1 carry-2 carry-3")];

    /// <summary>Each checkpoint of a run must hold its payload.</summary>
    public override async Task<Action<SuiteRow>> CensusAsync(SuiteHost host, IReadOnlyList<StoredRun> runs)
    {
        SuiteCensus.Same("stored payloads", Runs(host.Cell.Load).SelectMany(run => Enumerable.Repeat((run, SuitePayload.Checksum(Payload(run))), 4)), await host.ReadAsync("""
            SELECT split_part(r.scope, '-', 2)::int, left(encode(sha256(convert_to(c.state_envelope->>'body', 'UTF8')), 'hex'), 16)
            FROM bifrost_server.workflow_checkpoint c JOIN bifrost_server.workflow_run r USING (run_id) WHERE r.scope LIKE 'run-%'
            """, row => (row.GetInt32(0), row.GetString(1))));
        SuiteCensus.Delayed(3 * runs.Count, _delayMs, host.Cell.Log.Bodies);
        return static _ => { };
    }

    protected override async Task<PayloadStep> CarryAsync(PayloadStep input, CancellationToken cancellationToken)
    {
        await SuiteDelay.WaitAsync(_delayMs, cancellationToken);
        return input with { Value = input.Value + 1 };
    }

    private string Payload(int run) => SuitePayload.Create(Settings.Text("payload_kind"), Seed, run, Settings.Int("payload_bytes"));
}

/// <summary>
/// One client lists the newest finished runs of tenants that have no live runs, one page after the other, while another tenant carries
/// a closed load of the same workflow. The history is copies of one real finished run, with all rows that the engine keeps for it.
/// </summary>
internal sealed class SearchWork(SuiteContext cell) : SuiteCWork(cell)
{
    private readonly int _tenants = cell.Cell.Int("history_tenants");
    private readonly int _pageSize = cell.Cell.Int("page_size");
    private readonly List<(string Tenant, IReadOnlyList<WorkflowInspectedRun> Page)> _pages = [];
    private readonly List<double> _queryMs = [];

    /// <summary>A run of the warm-up also lists one page, because the pages are the measured operation. The history has no runs then.</summary>
    public override async Task StartAsync(SuiteHost host, string scope, int run, DateTimeOffset due)
    {
        await base.StartAsync(host, scope, run, due);
        if (scope.StartsWith(SuiteDriver.Warm, StringComparison.Ordinal))
        {
            SuiteCensus.Equal("finished runs before the history", 0, (await ReadPageAsync(host, "history-0")).Count);
        }
    }

    /// <summary>History run <c>k</c> started <c>k</c> seconds before the oldest run of the warm-up.</summary>
    public override async Task SeedAsync(SuiteHost host)
    {
        const string RunId = "md5('history-' || k)::uuid";
        const string Age = "(k + 1) * interval '1 second'";
        await CopyAsync(host, "bifrost_allocation.generation", "t.scope = r.scope AND t.tenant = r.tenant", new() { ["tenant"] = Tenant, ["scope"] = "'history-' || k" });
        await CopyAsync(host, "bifrost_server.workflow_checkpoint", "t.run_id = r.run_id", new() { ["run_id"] = RunId, ["recorded_at"] = $"t.recorded_at - {Age}" });
        await CopyAsync(host, "bifrost_server.workflow_run", "t.run_id = r.run_id", new()
        {
            ["tenant"] = Tenant, ["scope"] = "'history-' || k", ["run_id"] = RunId, ["operation_key"] = "'history-' || k",
            ["active_work_id"] = "gen_random_uuid()", ["started_at"] = $"t.started_at - {Age}", ["updated_at"] = $"t.updated_at - {Age}",
        });
        await host.ExecuteAsync("VACUUM ANALYZE");
    }

    public override async Task DriveAsync(SuiteHost host)
    {
        SuiteLoad load = host.Cell.Load;
        Task live = load.ClosedAsync(Settings.Int("live_in_flight"), 0, Settings.Number("window_s"), run => StartAsync(host, SuiteDriver.Run + run, run, default));
        while (!live.IsCompleted)
        {
            string tenant = $"history-{_pages.Count % _tenants}";
            long start = Stopwatch.GetTimestamp();
            _pages.Add((tenant, await ReadPageAsync(host, tenant)));
            _queryMs.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
        }

        await live;
        await load.DrainAsync(() => host.CountAsync(SuiteDriver.FinishedSql(this, SuiteDriver.Run)));
    }

    /// <summary>The measured operation is one page. The load is real only if the live runs filled the window too.</summary>
    public override void Measure(SuiteHost host, SuiteRow row, IReadOnlyCollection<RunTimes> runs)
    {
        LoadResult live = host.Cell.Load.Measure(runs);
        LoadResult pages = LoadResult.Fixed(live.WindowS, _queryMs, Settings.Int("min_samples"));
        row.Set(pages with { WorkVerified = pages.WorkVerified && live.WorkVerified });
    }

    /// <summary>Compares each page with a second query on the store, which reads the whole history of each tenant.</summary>
    public override async Task<Action<SuiteRow>> CensusAsync(SuiteHost host, IReadOnlyList<StoredRun> runs)
    {
        Dictionary<string, string[]> newest = (await host.ReadAsync($"""
            SELECT tenant, (array_agg(scope ORDER BY started_at DESC))[1:{_pageSize}] FROM bifrost_server.workflow_run WHERE tenant LIKE 'history-%' GROUP BY tenant
            """, row => (Tenant: row.GetString(0), Runs: row.GetFieldValue<string[]>(1)))).ToDictionary(page => page.Tenant, page => page.Runs);
        SuiteCensus.Equal("finished runs in the history", Settings.Depth, await host.CountAsync(
            "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant LIKE 'history-%' AND status = 'Succeeded'"));
        SuiteCensus.Same(
            "pages",
            _pages.SelectMany((page, at) => newest[page.Tenant].Select((scope, position) => (at, position, page.Tenant, scope, "Success"))),
            _pages.SelectMany((page, at) => page.Page.Select((run, position) => (at, position, run.Tenant, run.Scope, run.NextNode ?? $"{run.TerminalOutcome}"))));
        SuiteCensus.Equal("runs in the pages", (long)_pages.Count * _pageSize, _pages.Sum(page => page.Page.Count));
        await CheckRowsAsync(host);
        return static _ => { };
    }

    public override async Task<string> ProbeAsync(SuiteHost host)
    {
        await SeedAsync(host);
        for (int tenant = 0; tenant < _tenants; tenant++)
        {
            _pages.Add(($"history-{tenant}", await ReadPageAsync(host, $"history-{tenant}")));
        }

        return $", and the pages of {_tenants} tenants held their newest finished runs in order";
    }

    private async Task<IReadOnlyList<WorkflowInspectedRun>> ReadPageAsync(SuiteHost host, string tenant)
    {
        await using AsyncServiceScope services = host.Services.CreateAsyncScope();
        return await services.ServiceProvider.GetRequiredService<IWorkflowInspectionSource>().ReadWorkflowRunsForTenantAsync(tenant, Steps, _pageSize);
    }

    /// <summary>
    /// A run of the history must have as many rows as a live run in each table of Bifrost that names a run by its identity, its tenant
    /// and scope, or the effect of one of its steps. All live runs are finished, and the warm-up belongs to them.
    /// </summary>
    private async Task CheckRowsAsync(SuiteHost host)
    {
        List<(string Table, string Key)> tables = await host.ReadAsync("""
            SELECT c.oid::regclass::text, CASE WHEN 'run_id' = ANY(k.names) THEN 'run_id' WHEN 'effect_scope' = ANY(k.names) THEN 'effect_scope' ELSE 'tenant, scope' END
            FROM pg_class c CROSS JOIN LATERAL (SELECT array_agg(attname::text) AS names FROM pg_attribute WHERE attrelid = c.oid AND attnum > 0 AND NOT attisdropped) k
            WHERE c.relkind = 'r' AND c.relnamespace::regnamespace::text LIKE 'bifrost%' AND (k.names && ARRAY['run_id', 'effect_scope'] OR k.names @> ARRAY['tenant', 'scope'])
            """, row => (row.GetString(0), row.GetString(1)));
        List<(string Table, double Live, double History)> rows = [];
        foreach ((string table, string key) in tables)
        {
            rows.AddRange(await host.ReadAsync($"""
                WITH run AS (SELECT DISTINCT r.tenant LIKE 'history-%' AS old, {key} FROM bifrost_server.workflow_run r JOIN bifrost_server.workflow_checkpoint c USING (run_id)),
                     kept AS (SELECT old FROM {table} JOIN run USING ({key}))
                SELECT (SELECT count(*) FROM kept WHERE NOT old)::float8 / (SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant NOT LIKE 'history-%'),
                       (SELECT count(*) FROM kept WHERE old)::float8 / {Settings.Depth}
                """, row => (table, row.GetDouble(0), row.GetDouble(1))));
        }

        SuiteCensus.Same("rows of one run in each table", rows.Select(row => (row.Table, row.Live)), rows.Select(row => (row.Table, row.History)));
    }

    /// <summary>Copies the rows of one finished run for each run of the history. A column without an expression keeps its value.</summary>
    private async Task CopyAsync(SuiteHost host, string table, string join, Dictionary<string, string> changes)
    {
        List<string> columns = await host.ReadAsync($"SELECT attname::text FROM pg_attribute WHERE attrelid = '{table}'::regclass AND attnum > 0 AND NOT attisdropped", row => row.GetString(0));
        await host.ExecuteAsync($"""
            INSERT INTO {table} ({string.Join(", ", columns)})
            SELECT {string.Join(", ", columns.Select(column => changes.GetValueOrDefault(column, "t." + column)))}
            FROM (SELECT * FROM bifrost_server.workflow_run WHERE tenant = '{SuiteHost.Tenant}' ORDER BY started_at LIMIT 1) r JOIN {table} t ON {join}
            CROSS JOIN generate_series(0, {Settings.Depth - 1}) k
            """);
    }

    private string Tenant => $"'history-' || k % {_tenants}";
}

/// <summary>
/// Durable interval schedules start runs while an open load runs. The host has the documented schedule roles with their defaults:
/// Quartz wakes the journal once a second, and the delivery polls once a second. The latency columns hold the open load, and the timer lag holds the schedules.
/// </summary>
internal sealed class ScheduleWork(SuiteContext cell) : SuiteCWork(cell)
{
    private const string Projection = "bench.occurrence";
    private const int RunsPerSchedule = 1_000_000;

    /// <summary>Every occurrence must run, also when a late wake finds more than one of them. This is the highest limit.</summary>
    private const int ReplayLimit = 100;

    private readonly int _count = cell.Cell.Int("schedule_count");
    private readonly TimeSpan _every = TimeSpan.FromSeconds(cell.Cell.Int("schedule_every_s"));
    private DateTimeOffset _anchor;
    private (long StartNs, long EndNs) _window;

    /// <summary>A stop of the host must not cut off an occurrence. Its run is an open run like any other.</summary>
    public override IEnumerable<(string Kind, string Count)> MoreOpenWork => [("occurrence without a run", "SELECT count(*) FROM bifrost_schedule.occurrence WHERE disposition = 0")];

    public override ServiceDefinition Configure(ServiceDefinition graph) => graph with
    {
        Schedules = [.. Enumerable.Range(0, _count).Select(key => new ScheduleDefinition(
            key.ToString(CultureInfo.InvariantCulture), 1, Steps, CadenceDefinition.Every(_every), "UTC", MissedOccurrencePolicy.Replay, ReplayLimit,
            new BindingReference(Projection, [PlatformSchemas.Occurrence], StateSchema)) { Target = ScheduleTargetKind.Workflow })],
    };

    public override Task<IHostBuilder> ComposeAsync(SuiteHost host, IHostBuilder builder) => Task.FromResult(builder.ConfigureServices(services =>
    {
        services.AddSingleton(new WorkflowScheduleLimits { SchedulesPerTenant = _count, PendingPerTenant = new WorkflowScheduleLimits().PendingPerService });
        services.AddBifrostPostgresSchedules();
        services.AddBifrostPostgresScheduleDelivery(
            [new PostgresScheduleBindings(host.Service.Dispatcher, host.Service.Digest, [ScheduleProjection.Create(
                Projection, new Schema<RunState>(StateSchema), SuiteCJson.Default.RunState, occurrence => new RunState(RunOf(int.Parse(occurrence.Schedule, CultureInfo.InvariantCulture), occurrence.OccursAt), host.Deadline, 0))])],
            options => options.Service = ServiceKey(host));
        services.AddBifrostQuartzWake(options => (options.Service, options.ConnectionString, options.ProvisionQuartzSchema) = (ServiceKey(host), host.Engine, true));
        host.AddEngine(services, bifrost => bifrost.UsePostgres(host.Pool, SuiteHost.Schemas));
    }));

    public override async Task DriveAsync(SuiteHost host)
    {
        await InstallAsync(host);
        await host.Cell.Load.OpenAsync(Settings.Depth, Settings.Number("ramp_s"), Settings.Number("window_s"), run => StartAsync(host, SuiteDriver.Run + run, run, default));
        _window = host.Cell.Load.Window;
        await PauseAsync(host);
        await host.Cell.Load.DrainAsync(() => host.CountAsync(SuiteDriver.FinishedSql(this, SuiteDriver.Run)));
    }

    /// <summary>The entries of the scheduled runs have their own census.</summary>
    public override IEnumerable<(int Run, string Step)> Entries(HandlerLog log) => log.Entries.Where(entry => entry.Run < RunsPerSchedule).Select(entry => (entry.Run, entry.Step));

    /// <summary>Each schedule must have one delivered occurrence for each interval from the anchor on, and each occurrence must have its one finished run.</summary>
    public override async Task<Action<SuiteRow>> CensusAsync(SuiteHost host, IReadOnlyList<StoredRun> runs)
    {
        var occurrences = await host.ReadAsync($"""
            SELECT o.schedule_key::int, {SuiteHost.Ns("o.nominal_at")}, coalesce({SuiteHost.Ns("o.delivered_at")}, 0), concat_ws(' ', o.disposition, r.status, s.state_envelope->>'run', s.state_envelope->>'value')
            FROM bifrost_schedule.occurrence o LEFT JOIN bifrost_server.workflow_run r ON r.tenant = o.tenant AND r.scope = 'schedule-' || o.schedule_key || '-' || o.id
            LEFT JOIN bifrost_server.workflow_checkpoint s USING (run_id, revision)
            """, row => (Key: row.GetInt32(0), DueNs: row.GetInt64(1), DeliveredNs: row.GetInt64(2), Fact: row.GetString(3)));
        long anchorNs = _anchor.Subtract(DateTimeOffset.UnixEpoch).Ticks * 100;
        long everyNs = (long)_every.TotalNanoseconds;
        var due = occurrences.GroupBy(occurrence => occurrence.Key).SelectMany(schedule => Enumerable.Range(1, (int)((schedule.Max(occurrence => occurrence.DueNs) - anchorNs) / everyNs))
            .Select(tick => (schedule.Key, DueNs: anchorNs + (tick * everyNs)))).ToArray();
        SuiteCensus.Equal("schedules with occurrences", _count, due.DistinctBy(tick => tick.Key).Count());
        SuiteCensus.Same("occurrences", due.Select(tick => (tick.Key, tick.DueNs, Fact(tick.Key, tick.DueNs))), occurrences.Select(occurrence => (occurrence.Key, occurrence.DueNs, occurrence.Fact)));
        SuiteCensus.Equal("scheduled runs", due.Length, await host.CountAsync("SELECT count(*) FROM bifrost_server.workflow_run WHERE scope LIKE 'schedule-%'"));
        SuiteCensus.Same(
            "handler entries of the scheduled runs",
            due.SelectMany(tick => ((string[])["prepare", "hold", "finish"]).Select(step => (RunOf(tick.Key, At(tick.DueNs)), step))),
            host.Cell.Log.Entries.Where(entry => entry.Run >= RunsPerSchedule).Select(entry => (entry.Run, entry.Step)));
        double[] lagMs = [.. occurrences.Where(occurrence => occurrence.DueNs >= _window.StartNs && occurrence.DueNs < _window.EndNs).Select(occurrence => (occurrence.DeliveredNs - occurrence.DueNs) / 1e6)];
        return row => row.SetLatency("timer_lag_", lagMs);

        static string Fact(int key, long dueNs) => $"1 Succeeded {RunOf(key, At(dueNs))} {RunOf(key, At(dueNs)) + 2}";
        static DateTimeOffset At(long ns) => DateTimeOffset.UnixEpoch.AddTicks(ns / 100);
    }

    /// <summary>The barrier knows only the scopes of the live runs, so it is off here. The census checks the scheduled runs.</summary>
    public override async Task<string> ProbeAsync(SuiteHost host)
    {
        host.Barrier = null;
        await InstallAsync(host);
        long now = BenchLatency.NowUnixNs();
        _window = (now, now + (long)(2 * _every.TotalNanoseconds));
        await PauseAsync(host);
        await host.Cell.Load.DrainAsync(() => host.CountAsync(SuiteDriver.FinishedSql(this, SuiteDriver.Run)));
        return $", and {_count} schedules started one run for each interval";
    }

    private static string ServiceKey(SuiteHost host) => host.Service.Dispatcher.Header.ServiceKey;

    /// <summary>The run of one occurrence has its own index range for each schedule, by the second of its due time.</summary>
    private static int RunOf(int key, DateTimeOffset due) => ((key + 1) * RunsPerSchedule) + (int)(due.ToUnixTimeSeconds() % RunsPerSchedule);

    private async Task InstallAsync(SuiteHost host)
    {
        _anchor = DateTimeOffset.FromUnixTimeSeconds(DateTimeOffset.UtcNow.ToUnixTimeSeconds());
        IReadOnlyList<ScheduleInstallation> installed = await host.Services.GetRequiredService<PostgresWorkflowScheduleJournal>().InstallCatalogSchedulesAsync(new CatalogScheduleInstallation
        {
            Dispatcher = host.Service.Dispatcher, GraphDigest = host.Service.Digest, Service = ServiceKey(host), Tenant = SuiteHost.Tenant, Anchor = _anchor,
        });
        SuiteCensus.Same("installed schedules", Enumerable.Repeat("Registered", _count), installed.Select(schedule => $"{schedule.Outcome}"));
    }

    /// <summary>Pauses the schedules after each of them planned an occurrence at or after the end of the window, so that no earlier one is missing.</summary>
    private async Task PauseAsync(SuiteHost host)
    {
        while (await host.CountAsync($"SELECT count(DISTINCT o.schedule_key) FROM bifrost_schedule.occurrence o WHERE {SuiteHost.Ns("o.nominal_at")} >= {_window.EndNs}") < _count)
        {
            await Task.Delay(host.Cell.Load.ClientPollMs);
        }

        var journal = host.Services.GetRequiredService<PostgresWorkflowScheduleJournal>();
        for (int key = 0; key < _count; key++)
        {
            var scope = new ScheduleScope(ServiceKey(host), SuiteHost.Tenant, key.ToString(CultureInfo.InvariantCulture));
            ScheduleControlOutcome outcome;
            do
            {
                WorkflowScheduleState state = (await journal.ReadScheduleAsync(scope))!;
                outcome = (await journal.ChangeLifecycleAsync(scope, new ScheduleVersion(state.Schedule.Definition.Generation, state.Revision), ScheduleControl.Pause)).Outcome;
            }
            while (outcome == ScheduleControlOutcome.Conflict);

            SuiteCensus.Same("paused schedules", ["Updated"], [$"{outcome}"]);
        }
    }
}

/// <summary>The held step never returns in the worker that the driver kills. The next worker does it again, for <c>hold_ms</c>.</summary>
internal sealed class CrashWork(SuiteContext cell, SuiteWorker? worker) : SuiteCWork(cell)
{
    public override IEnumerable<WantRun> Want(int run) => [new(string.Empty, "steps", "Succeeded", run + 2, "prepare hold finish end", "prepare hold hold finish")];

    protected override async Task EnteredAsync(int run, string step, JobAttemptContext context, CancellationToken cancellationToken)
    {
        await worker!.WriteAsync(run, step, context, 0, 0);
        await (step == "hold" ? worker.HoldAsync(run, cancellationToken) : Task.CompletedTask);
    }
}

/// <summary>
/// One step with memoized turns. Without a worker process it measures the writes. With one, the code after the last turn holds until
/// the driver kills the worker, and the next worker restores the turns.
/// </summary>
internal sealed class MemoWork(SuiteContext cell, SuiteWorker? worker) : SuiteCWork(cell)
{
    private readonly int _turns = cell.Cell.Int("turns");
    private readonly int _resultBytes = cell.Cell.Int("result_bytes");
    private readonly ConcurrentDictionary<int, double> _elapsedMs = new();
    private readonly ConcurrentQueue<(int Run, int Turns)> _ran = new();
    private double _windowS;

    public override Task StartAsync(SuiteHost host, string scope, int run, DateTimeOffset due) =>
        host.StartRunAsync(SuiteCService.Workflows.TurnsV1, new RunState(run, host.Deadline, 0), scope);

    public override IEnumerable<WantRun> Want(int run) => [new(string.Empty, "turns", "Succeeded", _turns, "turns end", Settings.Entry == "memo-replay" ? "turns turns" : "turns")];

    public override async Task DriveAsync(SuiteHost host)
    {
        _elapsedMs.Clear();
        _ran.Clear();
        SuiteLoad load = host.Cell.Load;
        long start = Stopwatch.GetTimestamp();
        await load.FixedAsync(Settings.Depth, Math.Max(Settings.Depth, Settings.Int("min_samples")), run => StartAsync(host, SuiteDriver.Run + run, run, default));
        await load.DrainAsync(() => host.CountAsync(SuiteDriver.FinishedSql(this, SuiteDriver.Run)));
        _windowS = Stopwatch.GetElapsedTime(start).TotalSeconds;
    }

    public override void Measure(SuiteHost host, SuiteRow row, IReadOnlyCollection<RunTimes> runs)
    {
        double[] turnMs = [.. _elapsedMs.Values.Select(elapsed => elapsed / _turns).Order()];
        row.Set(LoadResult.Fixed(_windowS, turnMs, Settings.Int("min_samples"))).Set("overhead_ms", SuiteRow.NearestRank(turnMs, 50));
    }

    public override async Task<Action<SuiteRow>> CensusAsync(SuiteHost host, IReadOnlyList<StoredRun> runs)
    {
        SuiteCensus.Same("memos", Runs(host.Cell.Load).SelectMany(run => Enumerable.Range(0, _turns).Select(turn => (run, $"turn-{turn}", SuitePayload.Checksum(Payload(run, turn))))), await host.ReadAsync("""
            SELECT split_part(r.scope, '-', 2)::int, m.step_key, left(encode(sha256(convert_to(m.payload #>> '{}', 'UTF8')), 'hex'), 16)
            FROM bifrost_effects.attempt_step_memo m JOIN bifrost_server.workflow_checkpoint c USING (effect_scope) JOIN bifrost_server.workflow_run r USING (run_id)
            WHERE r.scope LIKE 'run-%'
            """, row => (row.GetInt32(0), row.GetString(1), row.GetString(2))));
        if (Settings.Entry == "memo-write")
        {
            SuiteCensus.Same("turns that ran", Runs(host.Cell.Load).Select(run => (run, _turns)), _ran);
        }

        return static _ => { };
    }

    protected override async Task<int> TurnsAsync(SuiteHost host, int run, JobAttemptContext context, CancellationToken cancellationToken)
    {
        int ran = 0;
        string[] turns = new string[_turns];
        long start = Stopwatch.GetTimestamp();
        for (int turn = 0; turn < _turns; turn++)
        {
            int current = turn;
            turns[turn] = await context.RunAsync($"turn-{turn}", SuiteCJson.Default.String, _ =>
            {
                ran++;
                return ValueTask.FromResult(Payload(run, current));
            }, "bench.turn.v1", cancellationToken);
        }

        double elapsedMs = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
        if (host.Barrier is not null)
        {
            SuiteCensus.Equal($"memos when the code after the last turn of run {run} runs", _turns, await host.CountAsync(
                $"SELECT count(*) FROM bifrost_effects.attempt_step_memo WHERE effect_scope = '{context.EffectId:N}'"));
        }

        SuiteCensus.Same("results of the turns", Enumerable.Range(0, _turns).Select(turn => (turn, Payload(run, turn))), turns.Select((payload, turn) => (turn, payload)));
        _elapsedMs[run] = elapsedMs;
        _ran.Enqueue((run, ran));
        if (worker is not null)
        {
            await worker.WriteAsync(run, "turns", context, ran, elapsedMs);
            await worker.HoldAsync(run, cancellationToken);
        }

        return _turns;
    }

    private string Payload(int run, int turn) => SuitePayload.Create("json", Seed, (run * _turns) + turn, _resultBytes);
}
