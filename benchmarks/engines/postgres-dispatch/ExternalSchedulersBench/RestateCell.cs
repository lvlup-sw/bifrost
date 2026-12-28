using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;

using PostgresDispatchBench;

namespace ExternalSchedulersBench;

/// <summary>One new Restate server with a new data directory, and the worker processes of one suite cell.</summary>
internal sealed partial class RestateCell : IAsyncDisposable
{
    /// <summary>Warm-up runs have indexes from here. They have the handler and the input shape of the measured runs, and the census leaves them out.</summary>
    public const int WarmUpBase = 1_000_000;

    /// <summary>The metric label of the log, which holds each durable write. The partition store writes no WAL.</summary>
    private const string LogStore = "db=\"log-server\"";

    /// <summary>The census reads the journal in this many ranges of the partition key, so that no answer is too large.</summary>
    private const int JournalReads = 16;

    /// <summary>The partitions of the server without a setting.</summary>
    private const int VendorPartitions = 24;

    /// <summary>The end of the name of an arm whose server has <see cref="RestateBenchRunner.TunedPartitions"/>, as <c>-p4</c> has in the baseline modes.</summary>
    private const string TunedArm = "-partitions4";

    /// <summary>The inactivity timeout of the server without a setting.</summary>
    public const string VendorInactivityTimeout = "1m";

    private readonly SuiteContext _context;
    private readonly RestateWorkload _workload;
    private readonly string _engine;
    private readonly string _directory;
    private readonly HttpClient _http;
    private readonly RestatePorts _ports = RestatePorts.Free();
    private readonly ConcurrentDictionary<string, SentInvocation> _sent = new();
    private readonly ConcurrentDictionary<int, string> _awakeables = new();
    private readonly List<RestateGoEndpoint> _workers = [];
    private RestateRelay? _relay;
    private string _container = string.Empty;
    private int _active;
    private int _returned;
    private long _deadWorkerCpuNs;

    /// <summary>A closed load has more clients than connections. The others wait for a connection as they do in a connection pool.</summary>
    private RestateCell(SuiteContext context, RestateWorkload workload)
    {
        _context = context;
        _workload = workload;
        _engine = context.Store.Text("container_engine");
        _directory = Path.Combine(context.Store.Text("data_dir"), $"restate-{Guid.NewGuid():N}");
        Directory.CreateDirectory(_directory);
        context.Load.Finished = async warmUp => (await FinishedAsync()).Where(run => run >= WarmUpBase == warmUp)
            .Select(run => warmUp ? run - WarmUpBase - (_active * context.Load.WarmUpRuns) : run);

        var connections = new SocketsHttpHandler { MaxConnectionsPerServer = context.Load.Producers, PooledConnectionIdleTimeout = Timeout.InfiniteTimeSpan };
        _http = new HttpClient(connections) { Timeout = TimeSpan.FromSeconds(context.Profile.Number("session.cell_timeout_s")) };
    }

    private sealed record SentInvocation(int Run, string Handler, long SentNs);

    private sealed record Invocation(string Id, string Handler, string Scope, bool Sent, int Run, string State, long CreatedNs, long CompletedNs);

    /// <summary>The places at the gate of the worker process, and the policy of a retried step that its SDK applies.</summary>
    public SuiteEffective? Effective { get; private set; }

    /// <summary>The partitions of the server. <see cref="OpenAsync"/> checks that it runs them.</summary>
    public int Partitions => _context.Cell.Arm.EndsWith(TunedArm, StringComparison.Ordinal) ? RestateBenchRunner.TunedPartitions : VendorPartitions;

    private RestateGoEndpoint Active => _workers[_active];

    /// <summary>The SQL condition of a run that is suspended on its durable wait and not on the result of a step.</summary>
    private string IsParked => $"status = 'suspended' AND target_handler_name = 'Run' AND suspended_waiting_future_json LIKE '%{_workload.ParksOn}%'";

    /// <summary>Starts the server and <paramref name="workers"/> worker processes. With more than one, a relay lets the next process take over the URL of the deployment.</summary>
    public static async Task<RestateCell> OpenAsync(SuiteContext context, RestateWorkload workload, int workers = 1)
    {
        if (!context.Cell.Arm.Replace(TunedArm, string.Empty, StringComparison.Ordinal).EndsWith($"-{context.Cell.Entry}", StringComparison.Ordinal))
        {
            throw new ArgumentException($"The arm {context.Cell.Arm} does not run the entry {context.Cell.Entry}.");
        }

        var cell = new RestateCell(context, workload);
        try
        {
            await cell.StartServerAsync();
            for (int number = 0; number < workers; number++)
            {
                cell._workers.Add(await cell.StartWorkerAsync(number, keepsFile: workers > 1));
            }

            if (workers > 1)
            {
                cell._relay = RestateRelay.Start(cell._workers[0].ServicePort);
            }

            await RestateBenchRunner.RegisterDeploymentAsync(cell._http, cell._ports.Admin, cell._relay?.ListenPort ?? cell._workers[0].ServicePort);
            await cell.CheckTimeoutsAsync();
            if (workload.Scope is not null)
            {
                await RestateBenchRunner.PutRulesAsync(cell._http, cell._ports.Admin,
                    string.Create(CultureInfo.InvariantCulture, $$$"""[{"pattern":"*","limits":{"concurrency":{{{context.Cell.Int("per_tenant_cap")}}}}}]"""));
            }

            return cell;
        }
        catch
        {
            await cell.DisposeAsync();
            throw;
        }
    }

    /// <summary>Starts one run. The server answers when the invocation is in its log.</summary>
    /// <remarks>A timer has milliseconds. The due time is rounded up, because the timer must not fire before it.</remarks>
    public Task StartAsync(int run, long dueNs)
    {
        string send = _workload.Scope is { } scope ? $"restate/scope/{scope(run)}/send" : "restate/send";
        return SendAsync(run, "Run", $"{send}/{Target(run, "Run")}", _workload.Input(run, (dueNs + 999_999) / 1_000_000));
    }

    /// <summary>Ends the durable wait of a run with one call, which has the same guarantee as a start. The first refused call fails the cell.</summary>
    /// <remarks>The call resolves the awakeable of a parked run. An early signal is an invocation that completes a promise.</remarks>
    public async Task DecideAsync(int run)
    {
        if (_workload.ParksOn is null)
        {
            await SendAsync(run, "Decide", $"restate/send/{Target(run, "Decide")}", _workload.Decision!(run));
            return;
        }

        string path = $"restate/awakeables/{_awakeables[run]}/resolve";
        (HttpStatusCode status, string text) = await PostJsonAsync(path, _workload.Decision!(run));
        if (status != HttpStatusCode.Accepted)
        {
            throw new InvalidOperationException($"{path} for run {run} failed with {(int)status}: {text}");
        }
    }

    /// <summary>
    /// Opens a connection for each producer and warms each worker process with <c>warmup_runs</c> runs, the first
    /// process last. A timer is due after 1 s, and an awakeable is resolved after the store shows that its run is parked. Then
    /// waits <c>contract.settle_ms</c> and clears the handler logs.
    /// </summary>
    public async Task WarmUpAsync()
    {
        await Task.WhenAll(Enumerable.Range(0, _context.Load.Producers).Select(_ => _http.GetStringAsync(Url(_ports.Ingress, "restate/health"))));
        int runs = _context.Load.WarmUpRuns;
        for (_active = _workers.Count - 1; ; _active--)
        {
            _relay?.Retarget(Active.ServicePort);
            _relay?.CloseConnections();
            int first = WarmUpBase + (_active * runs);
            int before = _sent.Values.Count(sent => sent.Handler == "Run");
            await _context.Load.WarmUpAsync(index => WarmUpSingleRunAsync(first, index), async () => await CompletedAsync() - before);
            if (_active == 0)
            {
                break;
            }
        }

        await CloseAsync();
        await Task.Delay(_context.Profile.Int("contract.settle_ms"));
        foreach (RestateGoEndpoint worker in _workers)
        {
            await PostAsync(worker, "reset");
            worker.ResetSteadyStateLogCounter();
        }
    }

    private async Task WarmUpSingleRunAsync(int first, int index)
    {
        int run = first + index;
        await StartAsync(run, BenchLatency.NowUnixNs() + SuiteLoad.Ns(1));
        if (_workload.Decision is null)
        {
            return;
        }

        if (_workload.ParksOn is not null)
        {
            await UntilAsync($"warm-up run {run} parks", async () => await CountAsync($"sys_invocation WHERE id = '{IdOf(run)}' AND {IsParked}") == 1);
            await ReadAwakeablesAsync();
        }

        await DecideAsync(run);
    }

    /// <summary>Gives <paramref name="load"/> the returned runs of a tenant while <paramref name="drive"/> runs. The worker process pushes each change.</summary>
    public async Task RefillAsync(SuiteLoad load, string tenant, Func<Task> drive)
    {
        using var stop = new CancellationTokenSource();
        using HttpResponseMessage response = await Active.Control.GetAsync($"returned?tenant={tenant}", HttpCompletionOption.ResponseHeadersRead);
        response.EnsureSuccessStatusCode();
        using var totals = new StreamReader(await response.Content.ReadAsStreamAsync());
        Task follow = Task.Run(async () =>
        {
            while (await totals.ReadLineAsync(stop.Token) is { } total)
            {
                load.RunsReturned(long.Parse(total, CultureInfo.InvariantCulture));
            }

            throw new InvalidOperationException("The worker process closed its counter.");
        });
        Task driving = drive();
        await await Task.WhenAny(driving, follow);
        await stop.CancelAsync();
        await follow.ContinueWith(_ => { }, TaskScheduler.Default);
    }

    /// <summary>
    /// The terminal runs. A query reads all invocations, so the store gets none while the worker process still returns runs.
    /// When it returned all <paramref name="started"/> runs, or none since the last call, the store gives the count.
    /// </summary>
    public async Task<long> TerminalAsync(int started)
    {
        int before = _returned;
        _returned = (await StateAsync()).GetProperty("returned").GetInt32();
        return _returned < started && _returned > before ? _returned : await MeasuredAsync();
    }

    /// <summary>The indexes of the completed runs in the store, with those of the warm-up.</summary>
    public async Task<IEnumerable<int>> FinishedAsync() =>
        (await QueryAsync("SELECT id FROM sys_invocation_status WHERE status = 'completed' AND target_handler_name = 'Run'")).Select(row => _sent[Text(row, "id")].Run);

    /// <summary>Completed runs in the store without the warm-up.</summary>
    public async Task<long> MeasuredAsync() => await CompletedAsync() - _sent.Values.Count(sent => sent is { Handler: "Run", Run: >= WarmUpBase });

    /// <summary>Completed runs in the store. A paused invocation has used up its attempts and fails the cell.</summary>
    public async Task<long> CompletedAsync()
    {
        JsonElement count = (await QueryAsync("""
            SELECT count(1) FILTER (WHERE status = 'completed' AND target_handler_name = 'Run') AS done, count(1) FILTER (WHERE status = 'paused') AS paused
            FROM sys_invocation_status
            """)).Single();
        return count.GetProperty("paused").GetInt64() is > 0 and long paused
            ? throw new InvalidOperationException($"The server paused {paused} invocations after their last attempt.")
            : count.GetProperty("done").GetInt64();
    }

    /// <summary>
    /// Runs that are suspended on their durable wait, and running invocations. Only a running invocation takes a slot of the
    /// invoker. When all <paramref name="runs"/> are parked, the driver gets the ids of their awakeables from the worker
    /// process, because the store does not have them.
    /// </summary>
    public async Task<ParkedProof> ParkedAsync(int runs)
    {
        JsonElement count = (await QueryAsync($"""
            SELECT count(1) FILTER (WHERE {IsParked}) AS parked,
                   count(1) FILTER (WHERE status NOT IN ('suspended', 'completed')) AS slots
            FROM sys_invocation
            """)).Single();
        var proof = new ParkedProof(count.GetProperty("parked").GetInt64(), count.GetProperty("slots").GetInt64());
        if (proof == new ParkedProof(runs, 0) && _workload.Decision is not null)
        {
            await ReadAwakeablesAsync();
        }

        return proof;
    }

    /// <summary>Whether the store has the wait of a run that does not suspend. The timer beside the promise is its last command.</summary>
    public async Task<bool> WaitsAsync(int run) => await CountAsync($"sys_journal WHERE id = '{IdOf(run)}' AND entry_type = 'Command: Sleep'") == 1;

    /// <summary>Server CPU, CPU of all worker processes and WAL bytes of the log, since their start.</summary>
    public async Task<RestateCost> CostAsync() => new(
        await SuiteContainer.CpuNsAsync(_engine, _container),
        _workers.Skip(_active).Sum(worker => BenchCpu.ProcessCpuNs(worker.ProcessId)) + _deadWorkerCpuNs,
        await MetricAsync("restate_rocksdb_wal_bytes_total"));

    /// <summary>The peak memory of the container since its last start, with its page cache. The clock of a cell does not run when this is read.</summary>
    public async Task<string> PeakMemoryAsync()
    {
        try
        {
            return $"{await SuiteContainer.PeakMemoryMbAsync(_engine, _container)} MB";
        }
        catch (InvalidOperationException)
        {
            return "not known";
        }
    }

    /// <summary>One counter of the log server.</summary>
    public async Task<long> MetricAsync(string name)
    {
        string text = await _http.GetStringAsync(Url(_ports.Node, "metrics"));
        string line = text.Split('\n').Single(line => line.StartsWith(name + "{", StringComparison.Ordinal) && line.Contains(LogStore, StringComparison.Ordinal));
        return (long)double.Parse(line.AsSpan(line.LastIndexOf(' ') + 1), CultureInfo.InvariantCulture);
    }

    /// <summary>Kills the active worker process with SIGKILL. The connections go to the next one. Returns the time of the kill.</summary>
    public async Task<long> KillWorkerAsync()
    {
        RestateGoEndpoint victim = Active;
        _relay!.Retarget(_workers[_active + 1].ServicePort);
        _deadWorkerCpuNs += BenchCpu.ProcessCpuNs(victim.ProcessId);
        long killedNs = BenchLatency.NowUnixNs();
        await victim.KillAsync();
        _active++;
        return killedNs;
    }

    public Task<JsonElement> StateAsync() => ControlAsync(Active, "state");

    /// <summary>Handler entries, step bodies that run now, and runs whose handler returned, since the warm-up.</summary>
    /// <remarks>The code of a memo workload is one handler body, which holds its place at the gate also between its steps.</remarks>
    public async Task<(int Entries, int InSteps, int Finished)> ProgressAsync()
    {
        JsonElement state = await StateAsync();
        return (state.GetProperty("entries").GetInt32(), state.GetProperty("in_steps").GetInt32(), state.GetProperty("finished").GetInt32());
    }

    /// <summary>Polls each <c>contract.client_poll_ms</c> until <paramref name="condition"/> holds.</summary>
    public Task UntilAsync(string what, Func<Task<bool>> condition) => UntilAsync(() => what, condition);

    /// <summary>The same, with a text that has what the last poll saw.</summary>
    public async Task UntilAsync(Func<string> what, Func<Task<bool>> condition)
    {
        while (!await condition())
        {
            await (_context.Load.Left > TimeSpan.Zero ? Task.Delay(_context.Load.ClientPollMs) : throw await _context.Load.TimeoutAsync($"At the cell timeout this was not so: {what()}"));
        }
    }

    /// <summary>In a probe each step body waits for a permit.</summary>
    public Task GateAsync() => PostAsync(Active, "gate");

    public Task PermitAsync(int bodies) => PostAsync(Active, string.Create(CultureInfo.InvariantCulture, $"permit?bodies={bodies}"));

    public Task PauseServerAsync() => EngineAsync("pause", _container);

    public Task ResumeServerAsync() => EngineAsync("unpause", _container);

    /// <summary>Kills the server with SIGKILL and starts it again on the same data.</summary>
    public async Task RestartServerAsync()
    {
        await EngineAsync("kill", "--signal", "KILL", _container);
        await EngineAsync("start", _container);
        await RestateBenchRunner.WaitClusterReadyAsync(_http, _ports.Admin, TimeSpan.FromSeconds(60));
    }

    /// <summary>Checks that a restarted server holds exactly the invocations that it accepted. Returns how late its clock was at most, in milliseconds.</summary>
    /// <remarks>The partitions recover one after the other. Until then a query fails or lacks their rows, and the check waits.</remarks>
    public async Task<double> CheckStartsAsync()
    {
        Dictionary<string, long> stored = [];
        await UntilAsync(() => $"the server has each accepted start again. It lacks the starts of runs {string.Join(", ", _sent.Where(sent => !stored.ContainsKey(sent.Key)).Select(sent => sent.Value.Run).Order())}", async () =>
        {
            try
            {
                stored = (await QueryAsync("SELECT id, created_at FROM sys_invocation")).ToDictionary(row => Text(row, "id"), row => UnixNs(row, "created_at"));
            }
            catch (InvalidOperationException)
            {
                return false;
            }

            return stored.Count >= _sent.Count;
        });
        SuiteCensus.Same("accepted starts", _sent.Keys, stored.Keys);
        return _sent.Max(sent => (sent.Value.SentNs - stored[sent.Key]) / 1e6);
    }

    /// <summary>All handler entries of the cell after the warm-up. A file has a second line for each body that returned, with its duration.</summary>
    public async Task<IReadOnlyList<RestateEntry>> EntriesAsync()
    {
        IEnumerable<string> lines = _relay is null
            ? (await Active.Control.GetStringAsync("entries")).Split('\n')
            : Enumerable.Range(0, _workers.Count).SelectMany(number => File.ReadLines(EntriesFile(number)));
        return [.. lines.Where(line => line.Length > 0).Select(RestateEntry.Parse).Where(entry => entry.Run < WarmUpBase)
            .GroupBy(entry => (entry.Worker, entry.Run, entry.Step, entry.Attempt)).Select(lines => lines.Last())];
    }

    /// <summary>Results that the store holds for the steps, calls and waits of the measured runs.</summary>
    public async Task<IReadOnlyCollection<string>> ResultsAsync()
    {
        Dictionary<string, Invocation> invocations = await ReadInvocationsAsync();
        List<string> results = [];
        await foreach (JsonElement row in ReadJournalAsync())
        {
            if (invocations[Text(row, "id")] is { Run: < WarmUpBase, Handler: "Run" or "Escalate" } owner && Text(row, "entry_type").StartsWith("Notification", StringComparison.Ordinal))
            {
                results.Add($"{owner.Handler}: {Text(row, "entry_type")} {Text(row, "value")}");
            }
        }

        return results;
    }

    /// <summary>
    /// Waits for the open work, then compares the store and the handler log with the value that each index of <paramref name="runs"/> implies.
    /// <paramref name="victimOf"/> gives the worker process that died with a run.
    /// </summary>
    /// <remarks>
    /// The server stamps its records with a clock that a thread refreshes each millisecond, so a stamp is late when that thread
    /// gets no CPU. A run does not end before its handler returns, so the later of both times counts. RT0010 is a lost connection
    /// to the worker process.
    /// </remarks>
    public async Task<RestateCensus> CensusAsync(IReadOnlyCollection<int> runs, Func<int, int?>? victimOf = null)
    {
        await CloseAsync();
        Dictionary<string, Invocation> invocations = await ReadInvocationsAsync();
        SuiteCensus.Same("invocations that this driver sent", _sent.Select(sent => $"{sent.Key} {sent.Value.Handler} {_workload.Scope?.Invoke(sent.Value.Run)}"),
            invocations.Values.Where(item => item.Sent).Select(item => $"{item.Id} {item.Handler} {item.Scope}"));
        SuiteCensus.Same("invocations without success", [], invocations.Values.Where(item => item.State != "completed success").Select(item => $"{item.Id} {item.State}"));
        Dictionary<int, List<string>> journals = runs.ToDictionary(run => run, _ => new List<string>());
        Dictionary<int, long> firedNs = [];
        List<int> otherInputs = [];
        await foreach (JsonElement row in ReadJournalAsync())
        {
            RecordJournalRow(row, invocations, journals, firedNs, otherInputs);
        }

        SuiteCensus.Same("runs with another stored input", [], otherInputs);
        List<(int Run, string Code)> retries = [];
        foreach (JsonElement row in await QueryAsync("SELECT id, event_type, event_json FROM sys_journal_events WHERE event_type <> 'Suspended'"))
        {
            Invocation owner = invocations[Text(row, "id")];
            if (owner.Run >= WarmUpBase)
            {
                continue;
            }

            using JsonDocument fault = JsonDocument.Parse(Text(row, "event_json"));
            retries.Add((owner.Run, fault.RootElement.TryGetProperty("restate_doc_error_code", out JsonElement code) ? code.GetString()! : "without a code"));
            string step = fault.RootElement.TryGetProperty("related_command_name", out JsonElement name) ? name.GetString()! : string.Empty;
            if (victimOf is null)
            {
                journals[owner.Run].Add($"{owner.Handler}: {Text(row, "event_type")} {step}: {Text(fault.RootElement, "error_message")}");
            }
        }

        if (victimOf is not null)
        {
            SuiteCensus.Same("runs that lost their worker process", runs.Select(run => $"{run} RT0010"), retries.Select(retry => $"{retry.Run} {retry.Code}"));
        }

        IReadOnlyList<RestateEntry> entries = await EntriesAsync();
        List<string> expectedEntries = [];
        foreach (int run in runs)
        {
            ExpectedRun expected = _workload.Expect(run, victimOf?.Invoke(run));
            SuiteCensus.Same($"the journals of run {run}", expected.Journal, journals[run]);
            expectedEntries.AddRange(expected.Entries);
        }

        SuiteCensus.Same("handler entries (run/step/attempt/worker)", expectedEntries, entries.Select(entry => $"{entry.Run}/{entry.Step}/{entry.Attempt}/{entry.Worker}"));
        SuiteCensus.Equal("bytes of worker logs", 0, _workers.Sum(worker => worker.SteadyStateLogBytes));
        CheckLimits(entries);
        CheckDelays(entries, victimOf);

        Dictionary<int, long> returnNs = entries.Where(entry => entry.Step == "return").ToDictionary(entry => entry.Run, entry => entry.AtNs);
        RunTimes[] times = [.. invocations.Values.Where(item => item is { Handler: "Run", Run: < WarmUpBase })
            .Select(item => new RunTimes(item.Run, item.CreatedNs, Math.Max(item.CompletedNs, returnNs[item.Run])))];
        SuiteCensus.Same("runs", runs, times.Select(run => run.Run));
        return new RestateCensus(
            times, entries, firedNs, retries.Count,
            journals.Values.Count(journal => journal.Any(line => line.StartsWith("Run: Command: Run release", StringComparison.Ordinal))),
            invocations.Values.Count(item => item is { Handler: "Escalate", Run: < WarmUpBase }));
    }

    private void RecordJournalRow(
        JsonElement row,
        Dictionary<string, Invocation> invocations,
        Dictionary<int, List<string>> journals,
        Dictionary<int, long> firedNs,
        List<int> otherInputs)
    {
        Invocation owner = invocations[Text(row, "id")];
        string type = Text(row, "entry_type");
        if (type == "Command: Input")
        {
            byte[] sent = Encoding.UTF8.GetBytes(ExpectedRun.Json(_workload.Input(owner.Run, 0)));
            if (Convert.FromHexString(Text(row, "value")).AsSpan().IndexOf(sent) < 0)
            {
                otherInputs.Add(owner.Run);
            }

            return;
        }

        if (owner.Run >= WarmUpBase || (owner.Handler, type) == ("Decide", "Notification: GetPromise"))
        {
            return;
        }

        journals[owner.Run].Add($"{owner.Handler}: {type} {Text(row, "value")}");
        if (type == "Notification: Sleep")
        {
            firedNs[owner.Run] = UnixNs(row, "appended_at");
        }
    }

    /// <summary>No tenant had more handler bodies than the cap at the same time.</summary>
    public async Task CheckTenantPeaksAsync(int cap) => SuiteCensus.Same("tenants with more handlers than the cap", [], (await StateAsync())
        .GetProperty("tenant_peaks").EnumerateObject().Where(tenant => tenant.Value.GetInt32() > cap).Select(tenant => $"{tenant.Name} {tenant.Value}"));

    /// <summary>The server must hold the backlog of a tenant to the cap. Call it while the backlog is there.</summary>
    public async Task CheckTenantRuleAsync(string tenant, int cap)
    {
        SuiteCensus.Same($"the concurrency rule of {tenant}", [cap],
            (await QueryAsync($"SELECT coalesce(concurrency_limit, 0) AS cap FROM sys_user_limits WHERE scope = '{tenant}'")).Select(row => row.GetProperty("cap").GetInt32()));
    }

    public async ValueTask DisposeAsync()
    {
        foreach (RestateGoEndpoint worker in _workers)
        {
            await worker.DisposeAsync();
        }

        if (_relay is not null)
        {
            await _relay.DisposeAsync();
        }

        _http.Dispose();
        if (_container.Length == 0)
        {
            return;
        }

        await Console.Error.WriteLineAsync($"peak memory of the Restate container: {await PeakMemoryAsync()}");
        await RestateBenchRunner.StopAndRemoveContainerAsync(_engine, _container);
    }

    private static string Text(JsonElement row, string column) => row.GetProperty(column).GetString()!;

    private static long UnixNs(JsonElement row, string column) =>
        (row.GetProperty(column).GetDateTimeOffset().UtcTicks - DateTime.UnixEpoch.Ticks) * TimeSpan.NanosecondsPerTick;

    private static string Url(int port, string path) => string.Create(CultureInfo.InvariantCulture, $"http://127.0.0.1:{port}/{path}");

    private static async Task<JsonElement> ControlAsync(RestateGoEndpoint worker, string path)
    {
        using JsonDocument body = JsonDocument.Parse(await worker.Control.GetStringAsync(path));
        return body.RootElement.Clone();
    }

    private static async Task PostAsync(RestateGoEndpoint worker, string path)
    {
        using HttpResponseMessage response = await worker.Control.PostAsync(path, null);
        if (!response.IsSuccessStatusCode)
        {
            throw new InvalidOperationException($"The worker process refused {path}: {await response.Content.ReadAsStringAsync()}");
        }
    }

    private string Target(int run, string handler) =>
        _workload.Decision is null || _workload.ParksOn is not null ? $"Suite/{handler}" : string.Create(CultureInfo.InvariantCulture, $"Suite/run-{run}/{handler}");

    private string IdOf(int run) => _sent.Single(sent => sent.Value.Run == run && sent.Value.Handler == "Run").Key;

    private async Task<long> CountAsync(string rows) => (await QueryAsync($"SELECT count(1) AS n FROM {rows}")).Single().GetProperty("n").GetInt64();

    private async Task ReadAwakeablesAsync()
    {
        foreach (JsonProperty awakeable in (await ControlAsync(Active, "awakeables")).EnumerateObject())
        {
            _awakeables[int.Parse(awakeable.Name, CultureInfo.InvariantCulture)] = awakeable.Value.GetString()!;
        }
    }

    private string EntriesFile(int worker) => string.Create(CultureInfo.InvariantCulture, $"{_directory}.worker-{worker}.csv");

    private Task<string> EngineAsync(params string[] arguments) => RestateBenchRunner.ExecCaptureAsync(_engine, arguments, TimeSpan.FromMinutes(1));

    private async Task StartServerAsync()
    {
        _container = await RestateBenchRunner.StartPinnedRestateContainerAsync(
            _engine, $"bifrost-bench-restate-{Guid.NewGuid():N}", _context.Store.Text("store_cpus"), _ports,
            Partitions == VendorPartitions ? [] : [string.Create(CultureInfo.InvariantCulture, $"RESTATE_DEFAULT_NUM_PARTITIONS={Partitions}")],
            ["--label", $"bifrost-bench={_context.Store.Text("session")}", "-v", $"{_directory}:/restate-data:Z"], _context.Store.Text("images.restate"),
            _context.Profile.Int("contract.store_memory_gb"));
        await RestateBenchRunner.WaitClusterReadyAsync(_http, _ports.Admin, TimeSpan.FromSeconds(60));
        string metrics = await _http.GetStringAsync(Url(_ports.Node, "metrics"));
        SuiteCensus.Equal("partitions of the server", Partitions, PartitionLabel().Matches(metrics).Select(label => label.Value).Distinct().Count());
    }

    [GeneratedRegex("partition=\"[0-9]+\"")]
    private static partial Regex PartitionLabel();

    /// <summary>Only the runs of a workload with a parked proof may have another inactivity timeout than the default of the server.</summary>
    private async Task CheckTimeoutsAsync()
    {
        using JsonDocument service = JsonDocument.Parse(await _http.GetStringAsync(Url(_ports.Admin, "services/Suite")));
        SuiteCensus.Same("inactivity timeouts of the server", [$"service {VendorInactivityTimeout}", .. TimeoutsMs().Select(handler => $"{handler.Key} {handler.Value}ms")],
            [$"service {Text(service.RootElement, "inactivity_timeout")}", .. service.RootElement.GetProperty("handlers").EnumerateArray()
                .Where(handler => handler.TryGetProperty("inactivity_timeout", out _)).Select(handler => $"{Text(handler, "name")} {Text(handler, "inactivity_timeout")}")]);
    }

    /// <summary>The handlers with an inactivity timeout of their own.</summary>
    private Dictionary<string, int> TimeoutsMs() =>
        _workload.ParksOn is null ? [] : new() { ["Run"] = _context.Profile.Int("contract.restate_inactivity_timeout_ms") };

    /// <summary>Starts a worker process and checks that it runs with the profile and the limits of this driver.</summary>
    private async Task<RestateGoEndpoint> StartWorkerAsync(int number, bool keepsFile)
    {
        BenchProfile profile = _context.Profile;
        SuiteCell cell = _context.Cell;
        Dictionary<string, int> parameters = new() { ["depth"] = cell.Depth, ["turns"] = _workload.Turns };
        foreach (string key in (string[])["handler_delay_ms", "hold_ms", "result_bytes"])
        {
            if (cell.Has(key))
            {
                parameters[key] = cell.Int(key);
            }
        }

        string[] arguments = [JsonSerializer.Serialize(new { entry = cell.Entry, @params = parameters }), number.ToString(CultureInfo.InvariantCulture)];
        RestateGoEndpoint worker = await RestateGoEndpoint.StartAsync(profile.Int("contract.http2_max_streams"), keepsFile ? [.. arguments, EntriesFile(number)] : arguments);
        JsonElement applied = await ControlAsync(worker, "preflight");
        int delayMs = profile.Int("contract.retry.delay_ms");
        var expected = new
        {
            profile_sha256 = profile.Sha256,
            http2_max_streams = profile.Int("contract.http2_max_streams"),
            worker_cpus = Environment.ProcessorCount,
            max_executing_handlers = profile.Int("contract.max_executing_handlers"),
            retry = new { max_attempts = profile.Int("contract.retry.max_attempts"), delay_ms = delayMs, max_delay_ms = delayMs, factor = 1 },
            inactivity_timeout_ms = TimeoutsMs(),
        };
        foreach (JsonProperty limit in JsonSerializer.SerializeToElement(expected).EnumerateObject())
        {
            if (!JsonElement.DeepEquals(limit.Value, applied.GetProperty(limit.Name)))
            {
                await worker.DisposeAsync();
                throw new InvalidOperationException($"The worker process has {limit.Name}={applied.GetProperty(limit.Name)}, and the driver has {limit.Value}.");
            }
        }

        JsonElement retry = applied.GetProperty("retry");
        Effective = new SuiteEffective(applied.GetProperty("max_executing_handlers").GetInt32(), retry.GetProperty("max_attempts").GetInt32(), retry.GetProperty("delay_ms").GetInt32());
        return worker;
    }

    private async Task SendAsync(int run, string handler, string path, object body)
    {
        long sentNs = BenchLatency.NowUnixNs();
        (HttpStatusCode status, string text) = await PostJsonAsync(path, body);
        if (status != HttpStatusCode.Accepted)
        {
            throw new InvalidOperationException($"{path} for run {run} failed with {(int)status}: {text}");
        }

        using JsonDocument accepted = JsonDocument.Parse(text);
        if (Text(accepted.RootElement, "status") != "Accepted" || !_sent.TryAdd(Text(accepted.RootElement, "invocationId"), new SentInvocation(run, handler, sentNs)))
        {
            throw new InvalidOperationException($"{path} for run {run} did not make a new invocation: {text}");
        }
    }

    private async Task<(HttpStatusCode Status, string Text)> PostJsonAsync(string path, object body)
    {
        using var content = new StringContent(ExpectedRun.Json(body), Encoding.UTF8, "application/json");
        using HttpResponseMessage response = await _http.PostAsync(Url(_ports.Ingress, path), content);
        return (response.StatusCode, await response.Content.ReadAsStringAsync());
    }

    private async Task<IReadOnlyList<JsonElement>> QueryAsync(string sql)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, Url(_ports.Admin, "query"));
        request.Content = new StringContent(JsonSerializer.Serialize(new { query = sql }), Encoding.UTF8, "application/json");
        request.Headers.Accept.ParseAdd("application/json");
        using HttpResponseMessage response = await _http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead);
        if (!response.IsSuccessStatusCode)
        {
            throw new InvalidOperationException($"The query failed with {(int)response.StatusCode}: {await response.Content.ReadAsStringAsync()}\n{sql}");
        }

        using JsonDocument answer = await JsonDocument.ParseAsync(await response.Content.ReadAsStreamAsync());
        return [.. answer.RootElement.GetProperty("rows").Clone().EnumerateArray()];
    }

    /// <summary>All invocations by id. Each one must be a call of this driver or a child of one.</summary>
    private async Task<Dictionary<string, Invocation>> ReadInvocationsAsync()
    {
        IReadOnlyList<JsonElement> rows = await QueryAsync("""
            SELECT id, target_handler_name AS handler, coalesce(scope, '') AS scope, invoked_by, coalesce(invoked_by_id, '') AS parent, status || ' ' || coalesce(completion_result, '') AS state,
                   created_at, coalesce(completed_at, created_at) AS completed_at
            FROM sys_invocation
            """);
        Dictionary<string, Invocation> invocations = [];
        foreach (JsonElement row in rows)
        {
            bool sent = Text(row, "invoked_by") == "ingress";
            string root = Text(row, sent ? "id" : "parent");
            int run = _sent.TryGetValue(root, out SentInvocation? start) ? start.Run : throw new InvalidOperationException($"This driver did not send the invocation {root}.");
            invocations.Add(Text(row, "id"), new Invocation(
                Text(row, "id"), Text(row, "handler"), Text(row, "scope"), sent, run, Text(row, "state"), UnixNs(row, "created_at"), UnixNs(row, "completed_at")));
        }

        return invocations;
    }

    /// <summary>
    /// The journal entries that carry work: name of a command, value of a result or an output. The invocations show the ids of
    /// the callees. The whole input is there for the runs with a tenant. The steps of the other runs show what their input was.
    /// </summary>
    private async IAsyncEnumerable<JsonElement> ReadJournalAsync()
    {
        UInt128 keys = (UInt128)ulong.MaxValue + 1;
        string left = _workload.Scope is null ? "'Command: Input', 'Notification: CallInvocationId'" : "'Notification: CallInvocationId'";
        for (int part = 0; part < JournalReads; part++)
        {
            UInt128 first = keys / JournalReads * (UInt128)part;
            UInt128 last = (keys / JournalReads * (UInt128)(part + 1)) - 1;
            foreach (JsonElement row in await QueryAsync(string.Create(CultureInfo.InvariantCulture, $"""
                SELECT id, entry_type, appended_at,
                       CASE WHEN entry_type = 'Command: Input' THEN encode(raw, 'hex')
                            WHEN entry_type LIKE 'Command: %' AND entry_type <> 'Command: Output' THEN name
                            WHEN raw_length > {ExpectedRun.HashedAbove} THEN encode(sha256(raw), 'hex') ELSE encode(raw, 'hex') END AS value
                FROM sys_journal
                WHERE partition_key BETWEEN {first} AND {last} AND entry_type NOT IN ({left})
                """)))
            {
                yield return row;
            }
        }
    }

    /// <summary>Waits until the server holds no open work: at most half a lease, or two leases of a cell that kills workers.</summary>
    private async Task CloseAsync()
    {
        double waitS = _workers.Count > 1 ? 2 * _context.Cell.Number("lease_s") : _context.Profile.Number("contract.lease_s") / 2;
        long deadlineNs = BenchLatency.NowUnixNs() + SuiteLoad.Ns(waitS);
        while (await OpenWorkAsync() is { Length: > 0 } open)
        {
            await (BenchLatency.NowUnixNs() < deadlineNs ? Task.Delay(_context.Load.ClientPollMs) : throw new InvalidOperationException(
                string.Create(CultureInfo.InvariantCulture, $"{waitS} s after the last run ended, the server still has {string.Join(", ", open)}.")));
        }
    }

    private async Task<string[]> OpenWorkAsync()
    {
        List<string> open = [];
        foreach ((string what, string sql) in ((string, string)[])
        [
            ("invocations that did not end", "SELECT count(1) AS n FROM sys_invocation_status WHERE status <> 'completed'"),
            ("held slots of the tenant rules", "SELECT coalesce(sum(usage), 0) AS n FROM sys_user_limits"),
            ("running, queued, parked or paused work", "SELECT coalesce(sum(num_inbox + num_running + num_suspended + num_paused), 0) AS n FROM sys_vqueue_meta"),
            ("queues with work", "SELECT count(1) AS n FROM sys_scheduler"),
            ("promises without a decision", "SELECT count(1) AS n FROM sys_promise WHERE NOT completed"),
        ])
        {
            if ((await QueryAsync(sql)).Single().GetProperty("n").GetInt64() is > 0 and long count)
            {
                open.Add($"{count} {what}");
            }
        }

        return [.. open];
    }

    private void CheckLimits(IReadOnlyList<RestateEntry> entries)
    {
        int cap = _context.Profile.Int("contract.max_executing_handlers");
        if (entries.Count > 0 && entries.Max(entry => entry.Executing) is int peak && peak > cap)
        {
            throw new InvalidOperationException($"{peak} handler bodies ran at the same time, and the limit is {cap}.");
        }
    }

    /// <summary>Each body with a delay must take that time. The held step of a run whose worker process died there never returns.</summary>
    private void CheckDelays(IReadOnlyList<RestateEntry> entries, Func<int, int?>? victimOf)
    {
        if (_workload.Delay is (string steps, int delayMs))
        {
            SuiteCensus.Same($"step bodies that ended before their delay of {delayMs} ms", [], entries
                .Where(entry => entry.Step.StartsWith(steps, StringComparison.Ordinal) && entry.Worker != victimOf?.Invoke(entry.Run) && entry.TookNs < (delayMs - 1) * 1_000_000L)
                .Select(entry => $"{entry.Step} of run {entry.Run} after {entry.TookNs / 1e6} ms"));
        }
    }
}

/// <summary>Counters since the start of the server and of the worker processes.</summary>
internal readonly record struct RestateCost(long StoreCpuNs, long WorkerCpuNs, long WalBytes)
{
    public SuiteCost Since(RestateCost before, int started) => new(
        started, null, null, WalBytes - before.WalBytes, null, null, (StoreCpuNs - before.StoreCpuNs) / 1e6, (WorkerCpuNs - before.WorkerCpuNs) / 1e6);
}

/// <summary>One line of the handler log of a worker process. <paramref name="TookNs"/> is the duration of a step body, or 0 if it did not return.</summary>
internal readonly record struct RestateEntry(int Run, string Step, int Attempt, long AtNs, int Executing, int Worker, long TookNs)
{
    public static RestateEntry Parse(string line)
    {
        string[] fields = line.Split(',');
        return fields.Length == 7
            ? new(Int(0), fields[1], Int(2), long.Parse(fields[3], CultureInfo.InvariantCulture), Int(4), Int(5), long.Parse(fields[6], CultureInfo.InvariantCulture))
            : throw new InvalidDataException($"The worker process wrote the line '{line}'.");

        int Int(int field) => int.Parse(fields[field], CultureInfo.InvariantCulture);
    }
}

/// <summary>What the store and the handler log hold after a census that passed.</summary>
/// <param name="Times">Start and end of each run.</param>
/// <param name="Entries">All handler entries.</param>
/// <param name="FiredNs">When the server stored the end of the durable sleep of each run.</param>
/// <param name="Retries">Failed attempts that the server repeated.</param>
/// <param name="Compensations">Runs that did their compensation.</param>
/// <param name="Children">Escalation runs.</param>
internal sealed record RestateCensus(
    IReadOnlyCollection<RunTimes> Times, IReadOnlyList<RestateEntry> Entries, IReadOnlyDictionary<int, long> FiredNs, int Retries, int Compensations, int Children);
