using System.Collections.ObjectModel;
using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;

using PostgresDispatchBench;

namespace ExternalSchedulersBench;

/// <summary>The Restate arms of the suites. The handlers run in RestateGoBench, which is a process of its own.</summary>
internal static partial class RestateSuite
{
    private const string Engine = "restate";
    private const string Store = "restate-1.8.1";

    /// <summary>The invocations that one node runs at the same time without a setting. A run that waits is one of them.</summary>
    private const string VendorInvocationLimit = "24000";

    /// <summary>How long a probe waits for work that must not begin while the store is paused.</summary>
    private static readonly TimeSpan PausedFor = TimeSpan.FromMilliseconds(300);

    /// <summary>How many more runs than places a probe starts to show that the gate holds.</summary>
    private const int Queued = 8;

    private static string? storeProof;

    private static SuiteEffective? effective;

    public static IReadOnlyDictionary<string, SuiteArm> Arms { get; } = new ReadOnlyDictionary<string, SuiteArm>(new Dictionary<string, Func<SuiteContext, Task<SuiteRow>>>
    {
        ["restate-go-wf-fork4"] = RunClosedAsync,
        ["restate-go-wf-fork4-partitions4"] = RunClosedAsync,
        ["restate-go-wf-fork8"] = RunClosedAsync,
        ["restate-go-wf-branch-loop"] = RunClosedAsync,
        ["restate-go-wf-saga-0"] = RunClosedAsync,
        ["restate-go-wf-saga-retry"] = RunClosedAsync,
        ["restate-go-wf-saga-compensate"] = RunClosedAsync,
        ["restate-go-wf-fork4-paced"] = RunOpenAsync,
        ["restate-go-wf-branch-loop-paced"] = RunOpenAsync,
        ["restate-go-wf-saga-0-paced"] = RunOpenAsync,
        ["restate-go-wf-sleep-timers"] = RunParkedAsync,
        ["restate-go-wf-signal-late"] = RunParkedAsync,
        ["restate-go-wf-approval"] = RunParkedAsync,
        ["restate-go-wf-signal-early"] = RunClosedAsync,
        ["restate-go-c1-tenant-scope-noisy-neighbor"] = RunTenantsAsync,
        ["restate-go-wf-payload-io-matrix"] = RunClosedAsync,
        ["restate-go-c3-crash-takeover"] = RunKillsAsync,
        ["restate-go-wf-memo-write"] = RunMemoWriteAsync,
        ["restate-go-wf-memo-replay"] = RunKillsAsync,
    }.ToDictionary(arm => arm.Key, arm => new SuiteArm(ProbeAsync, arm.Value)));

    /// <summary>The limits that the probes read from the worker process. Each probe shows that the gate holds.</summary>
    public static SuiteEffective Effective(BenchProfile profile) => effective!;

    /// <summary>In signal-early the decision goes out as soon as the start call returns, so it often comes before the wait.</summary>
    private static async Task<SuiteRow> RunClosedAsync(SuiteContext context)
    {
        RestateWorkload workload = RestateWorkload.Of(context.Profile, context.Cell);
        await using RestateCell cell = await RestateCell.OpenAsync(context, workload);
        await cell.WarmUpAsync();
        RestateCost before = await cell.CostAsync();
        SuiteLoad load = context.Load;
        await cell.RefillAsync(load, string.Empty, () => load.ClosedAsync(context.Cell.Depth, context.Cell.Number("ramp_s"), context.Cell.Number("window_s"),
            workload.Decision is null ? run => cell.StartAsync(run, 0) : async run =>
            {
                await cell.StartAsync(run, 0);
                await cell.DecideAsync(run);
            }));
        await load.DrainAsync(() => cell.TerminalAsync(load.Started));
        SuiteCost cost = (await cell.CostAsync()).Since(before, load.Started);
        RestateCensus census = await cell.CensusAsync(Runs(load));
        SuiteRow row = Row(context, census).Set(load.Measure(census.Times)).Set(cost);
        return workload.Decision is null ? row : row.Set("resends", 0);
    }

    private static async Task<SuiteRow> RunOpenAsync(SuiteContext context)
    {
        await using RestateCell cell = await RestateCell.OpenAsync(context, RestateWorkload.Of(context.Profile, context.Cell));
        await cell.WarmUpAsync();
        RestateCost before = await cell.CostAsync();
        SuiteLoad load = context.Load;
        await load.OpenAsync(context.Cell.Depth, context.Cell.Number("ramp_s"), context.Cell.Number("window_s"), run => cell.StartAsync(run, 0));
        await load.DrainAsync(() => cell.TerminalAsync(load.Started));
        SuiteCost cost = (await cell.CostAsync()).Since(before, load.Started);
        RestateCensus census = await cell.CensusAsync(Runs(load));
        return Row(context, census).Set(load.Measure(census.Times)).Set(cost);
    }

    /// <summary>A late stamp of the server can be before the due time, so a negative timer lag counts as 0. The wake lag, on the clock of the worker, shows that no timer fired early.</summary>
    private static async Task<SuiteRow> RunParkedAsync(SuiteContext context)
    {
        RestateWorkload workload = RestateWorkload.Of(context.Profile, context.Cell);
        await using RestateCell cell = await RestateCell.OpenAsync(context, workload);
        await cell.WarmUpAsync();
        RestateCost before = await cell.CostAsync();
        SuiteLoad load = context.Load;
        double perS = context.Cell.Number("release_per_s");
        await (workload.Decision is null
            ? load.TimersAsync(context.Cell.Depth, perS, context.Cell.Number("lead_s"), cell.StartAsync, () => cell.ParkedAsync(context.Cell.Depth))
            : load.ParkedAsync(context.Cell.Depth, perS, run => cell.StartAsync(run, 0), () => cell.ParkedAsync(context.Cell.Depth), cell.DecideAsync));
        await load.DrainAsync(() => cell.TerminalAsync(load.Started));
        SuiteCost cost = (await cell.CostAsync()).Since(before, load.Started);
        RestateCensus census = await cell.CensusAsync(Runs(load));
        double[] wakeLagMs = [.. census.Entries.Where(entry => entry.Step == workload.Wakes).Select(entry => (entry.AtNs - load.DueNs(entry.Run)) / 1e6)];
        SuiteCensus.Equal("waits that ended more than 2 ms before their due time", 0, wakeLagMs.Count(lag => lag < -2));
        SuiteRow row = Row(context, census).Set(load.Measure(census.Times)).Set(cost).SetLatency("wake_lag_", wakeLagMs);
        if (workload.Decision is not null)
        {
            return row.Set("resends", 0);
        }

        return row.SetLatency("timer_lag_", census.FiredNs.Select(fired => Math.Max(0, (fired.Value - load.DueNs(fired.Key)) / 1e6)));
    }

    /// <summary>One tenant keeps a backlog, and the quiet tenants send an open load. All producers fill the backlog. After that, each load has half of them.</summary>
    private static async Task<SuiteRow> RunTenantsAsync(SuiteContext context)
    {
        SuiteCell settings = context.Cell;
        RestateWorkload workload = RestateWorkload.Of(context.Profile, settings);
        int tenants = settings.Int("quiet_tenants");
        int cap = settings.Int("per_tenant_cap");
        int producers = context.Load.Producers;
        await using RestateCell cell = await RestateCell.OpenAsync(context, workload);
        var noisy = new SuiteLoad(context.Profile, producers - (producers / 2))
        {
            Name = "noisy runs", Finished = async _ => (await cell.FinishedAsync()).Where(run => run >= workload.QuietRuns && run < RestateCell.WarmUpBase).Select(run => run - workload.QuietRuns),
        };
        var quiet = new SuiteLoad(context.Profile, producers / 2) { Name = "quiet runs", Finished = async _ => (await cell.FinishedAsync()).Where(run => run < workload.QuietRuns) };
        (context.Load.Beside, noisy.Beside) = (noisy, quiet);
        await cell.WarmUpAsync();
        RestateCost before = await cell.CostAsync();
        await cell.RefillAsync(noisy, "noisy", () => noisy.BacklogAsync(settings.Depth, settings.Int("noisy_low_water"), run => cell.StartAsync(workload.QuietRuns + run, 0), async () =>
        {
            await cell.CheckTenantRuleAsync("noisy", cap);
            await quiet.OpenAsync(tenants * settings.Number("quiet_rate_per_s"), settings.Number("ramp_s"), settings.Number("window_s"), run => cell.StartAsync(run, 0));
        }));
        SuiteCensus.Equal("quiet runs", workload.QuietRuns, quiet.Started);
        int started = quiet.Started + noisy.Started;
        await noisy.DrainAsync(async () => await cell.TerminalAsync(started) - quiet.Started);
        SuiteCost cost = (await cell.CostAsync()).Since(before, started);
        RestateCensus census = await cell.CensusAsync([.. Enumerable.Range(0, started)]);
        await cell.CheckTenantPeaksAsync(cap);
        return SuiteTenants.Set(Row(context, census), quiet, tenants, cap,
            [.. census.Times.Where(run => run.Run < quiet.Started)], [.. census.Times.Where(run => run.Run >= quiet.Started)]).Set(cost);
    }

    private static async Task<SuiteRow> RunMemoWriteAsync(SuiteContext context)
    {
        await using RestateCell cell = await RestateCell.OpenAsync(context, RestateWorkload.Of(context.Profile, context.Cell));
        await cell.WarmUpAsync();
        RestateCost before = await cell.CostAsync();
        SuiteLoad load = context.Load;
        int samples = context.Cell.Int("min_samples");
        long beginNs = BenchLatency.NowUnixNs();
        await cell.RefillAsync(load, string.Empty, () => load.FixedAsync(context.Cell.Depth, Math.Max(samples, context.Cell.Depth), run => cell.StartAsync(run, 0)));
        await load.DrainAsync(() => cell.TerminalAsync(load.Started));
        SuiteCost cost = (await cell.CostAsync()).Since(before, load.Started);
        RestateCensus census = await cell.CensusAsync(Runs(load));
        return SetFixed(Row(context, census), "overhead_ms", beginNs, census, MemoMs(census.Entries, context.Cell.Int("turns")), samples).Set(cost);
    }

    /// <summary>
    /// In each trial all runs reach the step or the mark at which their worker process does not go on. Then the process gets
    /// SIGKILL, and the next one, which is warm, takes over.
    /// </summary>
    private static async Task<SuiteRow> RunKillsAsync(SuiteContext context)
    {
        bool replay = context.Cell.Entry == "memo-replay";
        int trials = replay ? 1 : context.Cell.Int("trials");
        int depth = context.Cell.Depth;
        string held = replay ? "after" : "hold";
        await using RestateCell cell = await RestateCell.OpenAsync(context, RestateWorkload.Of(context.Profile, context.Cell), trials + 1);
        await cell.WarmUpAsync();
        RestateCost before = await cell.CostAsync();
        SuiteLoad load = context.Load;
        long beginNs = BenchLatency.NowUnixNs();
        long[] killedNs = new long[trials];
        for (int trial = 0; trial < trials; trial++)
        {
            await load.FixedAsync(depth, depth, run => cell.StartAsync(run, 0));
            int now = 0;
            await cell.UntilAsync(() => $"{depth} runs are held, and {now} are", async () => (now = (await cell.StateAsync()).GetProperty("held").GetInt32()) == depth);
            killedNs[trial] = await cell.KillWorkerAsync();
            await load.DrainAsync(cell.MeasuredAsync);
        }

        SuiteCost cost = (await cell.CostAsync()).Since(before, load.Started);
        RestateCensus census = await cell.CensusAsync(Runs(load), run => run / depth);
        double[] samples = replay
            ? MemoMs([.. census.Entries.Where(entry => entry.Worker == 1)], 1)
            : [.. killedNs.Select((killed, trial) => (census.Entries.Where(entry => entry.Step == held && entry.Worker == trial + 1 && entry.Run / depth == trial).Min(entry => entry.AtNs) - killed) / 1e6)];
        return SetFixed(Row(context, census), replay ? "overhead_ms" : "takeover_ms", beginNs, census, samples, context.Cell.Int("min_samples"))
            .Set("re_executions", census.Entries.Where(entry => entry.Step is not ("begin" or "after" or "return")).CountBy(entry => (entry.Run, entry.Step)).Sum(step => step.Value - 1)).Set(cost);
    }

    private static int[] Runs(SuiteLoad load) => [.. Enumerable.Range(0, load.Started)];

    /// <summary>The time from the handler code before the first turn to the handler code after the last turn, divided by the turns.</summary>
    private static double[] MemoMs(IReadOnlyList<RestateEntry> entries, int turns)
    {
        Dictionary<int, long> begin = entries.Where(entry => entry.Step == "begin").ToDictionary(entry => entry.Run, entry => entry.AtNs);
        return [.. entries.Where(entry => entry.Step == "after").Select(entry => (entry.AtNs - begin[entry.Run]) / 1e6 / turns)];
    }

    private static SuiteRow SetFixed(SuiteRow row, string median, long beginNs, RestateCensus census, double[] samples, int minSamples) =>
        row.Set(LoadResult.Fixed((census.Times.Max(run => run.TerminalNs) - beginNs) / 1e9, samples, minSamples))
            .Set(median, SuiteRow.NearestRank([.. samples.Order()], 50));

    /// <summary>The columns that each arm has. The census passed when there is a <paramref name="census"/>.</summary>
    private static SuiteRow Row(SuiteContext context, RestateCensus census) => context.Row(Engine, Store)
        .Set("peak_handlers", census.Entries.Max(entry => entry.Executing))
        .Set("retries", census.Retries).Set("compensations", census.Compensations).Set("children", census.Children).CensusPassed();

    /// <summary>
    /// Runs one run step by step. Before the bodies of a stage go on, the store must hold the results of all earlier stages
    /// and nothing else. Then the server is paused and the bodies return: no later body and no return of the run may come
    /// before the server is back. At the end more runs start than the gate has places.
    /// </summary>
    /// <remarks>The run is 7, which escalates in branch-loop, or 0, which has the fault of the sagas.</remarks>
    private static async Task<SuiteVerdict> ProbeAsync(SuiteContext context)
    {
        storeProof ??= await ProveStoreAsync(context);
        int run = context.Cell.Entry.StartsWith("saga", StringComparison.Ordinal) ? 0 : 7;
        RestateWorkload workload = RestateWorkload.Of(context.Profile, context.Cell, probe: true);
        ExpectedRun expected = workload.Expect(run, null);
        await using RestateCell cell = await RestateCell.OpenAsync(context, workload);
        effective = cell.Effective!;
        await cell.WarmUpAsync();
        await cell.GateAsync();
        long dueNs = BenchLatency.NowUnixNs() + SuiteLoad.Ns(3);
        await context.Load.StartOneAsync(run, _ => cell.StartAsync(run, dueNs));

        List<string> stored = [];
        int bodies = 0;
        foreach (RestateStage stage in expected.Stages)
        {
            if (stage.Steps.Length == 0)
            {
                await CompleteWaitStageAsync(cell, workload, stage, run, stored);
                continue;
            }

            string names = string.Join('+', stage.Steps);
            await cell.UntilAsync($"{names} begins", async () => await cell.ProgressAsync() == (stage.Entries, stage.Steps.Length, 0));
            IReadOnlyCollection<string> results = await cell.ResultsAsync();
            string[] missing = [.. stored.Except(results)];
            string[] early = [.. results.Except(stored)];
            if (missing.Length + early.Length > 0)
            {
                return new SuiteVerdict(false, $"When {names} ran, the store lacked [{string.Join("; ", missing)}] and had [{string.Join("; ", early)}].");
            }

            await cell.PauseServerAsync();
            await cell.PermitAsync(stage.Steps.Length);
            await cell.UntilAsync($"{names} returns", async () => await cell.ProgressAsync() is var now && (now.InSteps == 0 || now.Entries > stage.Entries));
            await Task.Delay(PausedFor);
            (int entries, int inSteps, int finished) = await cell.ProgressAsync();
            await cell.ResumeServerAsync();
            if ((entries, inSteps, finished) != (stage.Entries, 0, 0))
            {
                return new SuiteVerdict(false, $"While the server was paused after {names}, {entries - stage.Entries} later handler entries came and {finished} runs returned.");
            }

            stored.AddRange(stage.Stored);
            bodies += stage.Steps.Length;
        }

        await cell.UntilAsync("the run ends", async () => (await cell.ProgressAsync()).Finished == 1);
        await cell.UntilAsync("the run is terminal", async () => await cell.MeasuredAsync() == 1);
        (int[] more, string gate) = await ProveGateAsync(context, cell, workload, effective.MaxExecutingHandlers);
        RestateCensus census = await cell.CensusAsync([run, .. more]);
        SuiteCensus.Equal("peak of the handler bodies", effective.MaxExecutingHandlers, census.Entries.Max(entry => entry.Executing));
        string memory = await cell.PeakMemoryAsync();
        return new SuiteVerdict(bodies > 0, string.Create(CultureInfo.InvariantCulture,
            $"When each of {bodies} step bodies ran, sys_journal had the results of all earlier stages and no other result. With the server paused, no later body began and no run returned in {PausedFor.TotalMilliseconds} ms. {gate} {storeProof} The server ran {cell.Partitions} partitions. The peak memory of the container of server, store and page cache was {memory}, and its limit is {context.Profile.Int("contract.store_memory_gb")} GB."));
    }

    private static async Task CompleteWaitStageAsync(
        RestateCell cell,
        RestateWorkload workload,
        RestateStage stage,
        int run,
        List<string> stored)
    {
        await cell.UntilAsync("the run waits", async () => workload.ParksOn is null ? await cell.WaitsAsync(run) : await cell.ParkedAsync(1) == new ParkedProof(1, 0));
        if (workload.Decision is not null)
        {
            await cell.DecideAsync(run);
        }

        stored.AddRange(stage.Stored);
    }

    /// <summary>
    /// Holds the first body of more runs than the gate has places, then lets all of them end. With a tenant rule, one tenant first
    /// starts twice its cap.
    /// </summary>
    private static async Task<(int[] Runs, string Evidence)> ProveGateAsync(SuiteContext context, RestateCell cell, RestateWorkload workload, int places)
    {
        int tenantCap = workload.Scope is null ? 0 : context.Cell.Int("per_tenant_cap");
        int[] noisy = [.. Enumerable.Range(workload.QuietRuns, 2 * tenantCap)];
        int[] others = [.. Enumerable.Range(Queued, places - tenantCap + Queued)];
        if (tenantCap > 0)
        {
            await StartAsync(noisy);
            await HoldsAsync(tenantCap, 0);
            await cell.CheckTenantRuleAsync("noisy", tenantCap);
        }

        await StartAsync(others);
        await HoldsAsync(places, Queued);
        int[] runs = [.. noisy, .. others];
        await cell.PermitAsync(int.MaxValue);
        if (workload.Decision is not null)
        {
            await cell.UntilAsync($"{runs.Length} runs park", async () => workload.ParksOn is null || await cell.ParkedAsync(runs.Length) == new ParkedProof(runs.Length, 0));
            await Task.WhenAll(runs.Select(cell.DecideAsync));
        }

        await cell.UntilAsync($"{runs.Length} more runs are terminal", async () => await cell.MeasuredAsync() == runs.Length + 1);
        string evidence = $"{places} of {places + Queued} handler bodies got a place at the gate of the worker process.";
        if (tenantCap > 0)
        {
            await cell.CheckTenantPeaksAsync(tenantCap);
            evidence += $" Of {noisy.Length} runs of one tenant, the server let {tenantCap} run.";
        }

        return (runs, evidence);

        Task StartAsync(int[] runs) => Task.WhenAll(runs.Select(run => context.Load.StartOneAsync(run, _ => cell.StartAsync(run, BenchLatency.NowUnixNs()))));

        async Task HoldsAsync(int executing, int atGate)
        {
            await cell.UntilAsync($"{executing} handler bodies run and {atGate} wait at the gate", async () => await HeldAsync() == (executing, atGate));
            await Task.Delay(PausedFor);
            SuiteCensus.Same("handler bodies that run and that wait at the gate", [(executing, atGate)], [await HeldAsync()]);
        }

        async Task<(int Executing, int AtGate)> HeldAsync()
        {
            JsonElement state = await cell.StateAsync();
            return (state.GetProperty("executing").GetInt32(), state.GetProperty("at_gate").GetInt32());
        }
    }

    /// <summary>
    /// Shows that a start call returns only when the start is durable: each one waits for an fsync of the log, and all of them are
    /// there after SIGKILL of the server. Shows also that the limits of the server are those of the vendor.
    /// </summary>
    private static async Task<string> ProveStoreAsync(SuiteContext context)
    {
        List<string> dump = ["run", "--rm", "--label", $"bifrost-bench={context.Store.Text("session")}"];
        dump.AddRange(RestatePorts.Free().Environment.SelectMany(variable => (string[])["-e", variable]));
        string settings = await RestateBenchRunner.ExecCaptureAsync(
            context.Store.Text("container_engine"), [.. dump, context.Store.Text("images.restate"), "--dump-config"], TimeSpan.FromMinutes(1));
        string Setting(string section, string key) =>
            SettingLine().Matches(Regex.Match(settings, $@"^\[{Regex.Escape(section)}\]$(?<body>[^\[]*)", RegexOptions.Multiline).Groups["body"].Value)
                .Single(line => line.Groups["key"].Value == key).Groups["value"].Value;
        (string Name, string Value, string Needed)[] applied =
        [
            ("bifrost.default-provider", Setting("bifrost", "default-provider"), "\"replicated\""),
            ("log-server.rocksdb-disable-wal-fsync", Setting("log-server", "rocksdb-disable-wal-fsync"), "false"),
            ("worker.invoker.concurrent-invocations-limit", Setting("worker.invoker", "concurrent-invocations-limit"), VendorInvocationLimit),
            ("worker.invoker.inactivity-timeout", Setting("worker.invoker", "inactivity-timeout"), $"\"{RestateCell.VendorInactivityTimeout}\""),
        ];
        foreach ((string name, string value, string needed) in applied.Where(setting => setting.Value != setting.Needed))
        {
            throw new InvalidOperationException($"The server runs with {name} = {value}, and the suites need {needed}.");
        }

        await using RestateCell cell = await RestateCell.OpenAsync(context, RestateWorkload.Of(context.Profile, context.Cell, probe: true));
        await cell.GateAsync();
        int starts = context.Load.Producers;
        long syncs = await cell.MetricAsync("restate_rocksdb_wal_synced_total");
        for (int run = 0; run < starts; run++)
        {
            await cell.StartAsync(run, BenchLatency.NowUnixNs());
            long now = await cell.MetricAsync("restate_rocksdb_wal_synced_total");
            if (now <= syncs)
            {
                throw new InvalidOperationException($"Start {run} returned before the log had an fsync.");
            }

            syncs = now;
        }

        await cell.RestartServerAsync();
        double clockLagMs = await cell.CheckStartsAsync();
        return string.Create(CultureInfo.InvariantCulture, $"{string.Join(", ", applied.Select(setting => $"{setting.Name} = {setting.Value}"))}; each of {starts} start calls returned after an fsync of the log, and all starts were there after SIGKILL of the server. The timestamps of the server were up to {Math.Max(0, clockLagMs):F1} ms late.");
    }

    [GeneratedRegex(@"^(?<key>[a-z0-9-]+) = (?<value>.+)$", RegexOptions.Multiline)]
    private static partial Regex SettingLine();
}
