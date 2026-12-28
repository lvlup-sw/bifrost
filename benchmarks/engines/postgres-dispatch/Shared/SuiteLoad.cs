using System.Collections.Concurrent;
using System.Globalization;

namespace PostgresDispatchBench;

/// <summary>Store timestamps of run <paramref name="Run"/>, in Unix nanoseconds.</summary>
internal readonly record struct RunTimes(int Run, long StartNs, long TerminalNs);

/// <summary>One reading of the store: runs that are parked, and execution slots that those runs hold.</summary>
internal readonly record struct ParkedProof(long Parked, long Slots);

/// <summary>What a load achieved. A null value is a blank cell.</summary>
internal sealed record LoadResult(int Units, double WindowS, double? RunsPerS, bool? Saturated, IReadOnlyList<double>? LatencyMs, bool WorkVerified)
{
    /// <summary>Mean number of runs in flight in the window of a closed load, each from the begin of its start call to its terminal timestamp.</summary>
    public double? InFlight { get; init; }

    public ParkedProof? Parked { get; init; }

    /// <summary>Whether at least 99% of the start calls of an open load began within 100 ms of their due time. It is true for each other load.</summary>
    public bool OnTime { get; init; } = true;

    /// <summary>What decided <see cref="WorkVerified"/> and <see cref="Saturated"/>, for the log of the driver. The row has only the verdicts.</summary>
    public string Basis { get; init; } = "";

    /// <summary>The fixed shape: the driver timed its own operations. The load is real when there are at least <paramref name="minSamples"/> of them.</summary>
    public static LoadResult Fixed(double windowS, IReadOnlyList<double> latencyMs, int minSamples) =>
        new(latencyMs.Count, windowS, null, null, latencyMs, latencyMs.Count >= minSamples);
}

/// <summary>
/// The load shapes of CONTRACT.md section 3. One instance drives one load: warm up, one of the shape methods,
/// <see cref="DrainAsync"/>, then <see cref="Measure"/> with the store timestamps. Two instances can run side by side,
/// each with its share of the producers.
/// </summary>
/// <remarks>
/// Every wait ends with a <see cref="TimeoutException"/> when <c>session.cell_timeout_s</c> has passed since the instance was created.
/// Its message has the text of <see cref="MissingAsync"/>.
/// </remarks>
internal sealed class SuiteLoad(BenchProfile profile, int? producers = null)
{
    private const double MinInFlightShare = 0.9;
    private const double MinOnTimeShare = 0.99;
    private const double MaxUnfinishedShare = 0.05;
    private const long OnTimeNs = 100_000_000;
    private const int ShownRuns = 20;
    private const string StartCall = "Start";

    private static readonly TimeSpan StoreAnswer = TimeSpan.FromSeconds(5);

    private readonly long _deadlineNs = BenchLatency.NowUnixNs() + Ns(profile.Number("session.cell_timeout_s"));
    private readonly ConcurrentDictionary<int, bool> _returned = new();
    private readonly ConcurrentDictionary<int, long> _startCallNs = new();
    private readonly ConcurrentDictionary<(string What, int Run), bool> _openCalls = new();
    private readonly ConcurrentDictionary<int, bool> _calledRuns = new();
    private Shape _shape;
    private SemaphoreSlim? _slots;
    private double _level;
    private long _returnedTotal;
    private long _windowStartNs;
    private long _windowEndNs;
    private long _dueBaseNs;
    private int _started;
    private int _onTime;
    private bool _faulted;
    private bool _warmingUp;
    private ParkedProof? _parked;

    private enum Shape
    {
        None,
        Closed,
        Open,
        Parked,
    }

    public int Producers { get; } = producers ?? profile.Int("contract.producers");

    public int ClientPollMs { get; } = profile.Int("contract.client_poll_ms");

    /// <summary>The runs of <see cref="WarmUpAsync"/>. <see cref="SuiteContext.Load"/> gets the value of the cell.</summary>
    public int WarmUpRuns { get; init; }

    /// <summary>Runs that the load started. Their indexes are 0 to this number minus 1.</summary>
    public int Started => _started;

    /// <summary>What the runs of this load are called in <see cref="MissingAsync"/>.</summary>
    public string Name { get; init; } = "runs";

    /// <summary>The load that runs beside this one, if there is one. <see cref="MissingAsync"/> then also names its runs.</summary>
    public SuiteLoad? Beside { get; set; }

    /// <summary>The time until <c>session.cell_timeout_s</c> is over.</summary>
    public TimeSpan Left => LeftUntil(_deadlineNs);

    /// <summary>
    /// Reads the store for the indexes of the terminal runs, of the warm-up (true) or of the measured load (false). Only
    /// <see cref="MissingAsync"/> calls it, also while another query of the cell still waits, so it needs its own connection.
    /// Without it, a run is finished when <see cref="RunReturned"/> named it.
    /// </summary>
    public Func<bool, Task<IEnumerable<int>>>? Finished { get; set; }

    /// <summary>The measurement window in Unix nanoseconds. The end is not part of it.</summary>
    public (long StartNs, long EndNs) Window => (_windowStartNs, _windowEndNs);

    /// <summary>Starts <see cref="WarmUpRuns"/> runs and waits until <paramref name="terminal"/> counts them all. Keep them out of the census scope.</summary>
    public async Task WarmUpAsync(Func<int, Task> start, Func<Task<long>> terminal)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(WarmUpRuns);
        _warmingUp = true;
        await StartAllAsync(WarmUpRuns, start, Producers);
        await WaitForAsync(terminal, WarmUpRuns, "warm-up runs");
        _calledRuns.Clear();
        _warmingUp = false;
    }

    /// <summary>
    /// Names what is missing: the calls that did not return, and the started runs that are not terminal. If the store does not
    /// answer, the text says so.
    /// </summary>
    public async Task<string> MissingAsync()
    {
        List<string> loads = [];
        for (SuiteLoad? load = this; load is not null; load = load.Beside)
        {
            if (!load._calledRuns.IsEmpty)
            {
                loads.Add(await load.MissingOfThisAsync());
            }
        }

        return loads.Count == 0 ? "No run was started since the warm-up." : string.Join(' ', loads);
    }

    /// <summary>Starts one run outside the load shapes, as a probe does, so that <see cref="MissingAsync"/> can name it.</summary>
    public Task StartOneAsync(int run, Func<int, Task> start) => CallAsync(StartCall, run, start);

    /// <summary>A fault for a wait that passed its limit. It names the missing runs.</summary>
    public async Task<TimeoutException> TimeoutAsync(string problem) => new($"{problem}. {await MissingAsync()}");

    /// <summary>Keeps <paramref name="inFlight"/> runs in flight for the ramp and the window, with one client for each of them.</summary>
    public async Task ClosedAsync(int inFlight, double rampS, double windowS, Func<int, Task> start)
    {
        _level = inFlight;
        SemaphoreSlim slots = _slots = new SemaphoreSlim(inFlight);
        Begin(Shape.Closed, BenchLatency.NowUnixNs() + Ns(rampS), windowS);
        await ProduceAsync(inFlight, async () =>
        {
            while (_windowEndNs - BenchLatency.NowUnixNs() is > 0 and long leftNs
                && await slots.WaitAsync(TimeSpan.FromMilliseconds(Math.Ceiling(leftNs / 1e6)))
                && !_faulted && BenchLatency.NowUnixNs() < _windowEndNs)
            {
                int run = Interlocked.Increment(ref _started) - 1;
                _startCallNs[run] = BenchLatency.NowUnixNs();
                await CallAsync(StartCall, run, start);
            }
        });
    }

    /// <summary>
    /// Starts <paramref name="runs"/> more runs with <paramref name="inFlight"/> clients, which keeps at most that many in flight, for the fixed
    /// shape. A cell can call it once for each trial.
    /// </summary>
    public async Task FixedAsync(int inFlight, int runs, Func<int, Task> start)
    {
        SemaphoreSlim slots = _slots = new SemaphoreSlim(inFlight);
        int end = _started + runs;
        int next = _started - 1;
        await ProduceAsync(inFlight, async () =>
        {
            while (Interlocked.Increment(ref next) is int run && run < end)
            {
                await slots.WaitAsync();
                if (_faulted)
                {
                    return;
                }

                await CallAsync(StartCall, run, start);
            }
        });
        _started = end;
    }

    /// <summary>
    /// Fills a backlog of <paramref name="depth"/> started runs that did not return, with <c>contract.producers</c> clients. Then its
    /// <see cref="Producers"/> keep it while <paramref name="beside"/> runs: a refill starts below <paramref name="lowWater"/> and stops at <paramref name="depth"/>.
    /// </summary>
    public async Task BacklogAsync(int depth, int lowWater, Func<int, Task> start, Func<Task> beside)
    {
        _slots = new SemaphoreSlim(0);
        await StartAllAsync(depth, start, profile.Int("contract.producers"));
        _started = depth;
        Task other = beside();
        bool filling = false;
        await ProduceAsync(Producers, async () =>
        {
            while (!_faulted && !other.IsCompleted)
            {
                long backlog = Volatile.Read(ref _started) - Interlocked.Read(ref _returnedTotal);
                if (backlog < lowWater || backlog >= depth)
                {
                    Volatile.Write(ref filling, backlog < lowWater);
                }

                await (Volatile.Read(ref filling) ? CallAsync(StartCall, Interlocked.Increment(ref _started) - 1, start) : Task.Delay(ClientPollMs));
            }
        });
        await other;
    }

    /// <summary>Starts run <c>i</c> at <c>start + i / ratePerS</c> for the ramp and the window, whatever the engine does.</summary>
    public async Task OpenAsync(double ratePerS, double rampS, double windowS, Func<int, Task> start)
    {
        _level = ratePerS;
        _dueBaseNs = BenchLatency.NowUnixNs();
        Begin(Shape.Open, _dueBaseNs + Ns(rampS), windowS);
        int runs = 0;
        while (DueNs(runs) < _windowEndNs)
        {
            runs++;
        }

        await PaceAsync(StartCall, runs, start);
        _started = runs;
        await UntilAsync(_windowEndNs);
    }

    /// <summary>
    /// Starts <paramref name="depth"/> runs, waits for the parked proof, then calls <paramref name="release"/> for run
    /// <c>i</c> at <c>release start + i / releasePerS</c>.
    /// </summary>
    public async Task ParkedAsync(int depth, double releasePerS, Func<int, Task> start, Func<Task<ParkedProof>> parked, Func<int, Task> release)
    {
        _level = releasePerS;
        await StartAllAsync(depth, start, Producers);
        _started = depth;
        await ProveParkedAsync(depth, parked, _deadlineNs);
        _dueBaseNs = BenchLatency.NowUnixNs();
        Begin(Shape.Parked, _dueBaseNs, depth / releasePerS);
        await PaceAsync("Release", depth, release);
    }

    /// <summary>
    /// The parked shape for durable timers: <paramref name="start"/> gets the run and its due time in Unix nanoseconds,
    /// which is <c>start + leadS + i / releasePerS</c>. The proof must pass before the first timer is due.
    /// </summary>
    public async Task TimersAsync(int depth, double releasePerS, double leadS, Func<int, long, Task> start, Func<Task<ParkedProof>> parked)
    {
        _level = releasePerS;
        _dueBaseNs = BenchLatency.NowUnixNs() + Ns(leadS);
        await StartAllAsync(depth, run => start(run, DueNs(run)), Producers);
        _started = depth;
        await ProveParkedAsync(depth, parked, _dueBaseNs);
        Begin(Shape.Parked, _dueBaseNs, depth / releasePerS);
        await UntilAsync(_windowEndNs);
    }

    /// <summary>When run <paramref name="run"/> of an open or parked load is due, in Unix nanoseconds.</summary>
    public long DueNs(int run) => _dueBaseNs + (long)(run * 1e9 / _level);

    /// <summary>Whether run <paramref name="run"/> of an open or parked load is due in the window. The lag columns and the latency columns have these runs.</summary>
    public bool IsDueInWindow(int run) => InWindow(DueNs(run));

    /// <summary>Whether the row measures this run: one that ended in the window of a closed load, and one that is due in the window of an open or parked load.</summary>
    public bool IsMeasured(RunTimes run) => _shape == Shape.Closed ? InWindow(run.TerminalNs) : IsDueInWindow(run.Run);

    /// <summary>Polls each <c>contract.client_poll_ms</c> until <paramref name="terminal"/> counts every started run. A larger count is an error.</summary>
    public Task DrainAsync(Func<Task<long>> terminal) => WaitForAsync(terminal, Started, "started runs");

    /// <summary>Computes the row values from the store timestamps of all started runs. A missing, extra or repeated run throws.</summary>
    public LoadResult Measure(IReadOnlyCollection<RunTimes> runs)
    {
        SuiteCensus.Same("measured runs", Enumerable.Range(0, Started), runs.Select(run => run.Run));
        foreach (RunTimes wrong in runs.Where(run => run.StartNs <= 0 || run.TerminalNs < run.StartNs))
        {
            throw new InvalidOperationException($"The timestamps are not a start and a later end: {wrong}.");
        }

        double windowS = (_windowEndNs - _windowStartNs) / 1e9;
        int completed = runs.Count(run => InWindow(run.TerminalNs));
        if (_shape == Shape.Closed)
        {
            double inFlight = runs.Sum(run => (double)Math.Max(0, Math.Min(run.TerminalNs, _windowEndNs) - Math.Max(_startCallNs[run.Run], _windowStartNs)))
                / (_windowEndNs - _windowStartNs);
            return new LoadResult(completed, windowS, completed / windowS, null, null, inFlight >= MinInFlightShare * _level)
            {
                InFlight = inFlight,
                Basis = string.Create(CultureInfo.InvariantCulture, $"a mean of {inFlight:F1} of {_level:F0} runs was in flight"),
            };
        }

        RunTimes[] due = [.. runs.Where(run => IsDueInWindow(run.Run))];
        double[] latencyMs = [.. due.Select(run => (run.TerminalNs - DueNs(run.Run)) / 1e6)];
        int unfinished = due.Count(run => run.TerminalNs >= _windowEndNs);
        bool onTime = _onTime >= MinOnTimeShare * Started;
        return _shape switch
        {
            Shape.Open => new LoadResult(due.Length, windowS, completed / windowS, !onTime || unfinished > MaxUnfinishedShare * due.Length, latencyMs, true)
            {
                OnTime = onTime,
                Basis = $"{_onTime} of {Started} start calls began within {OnTimeNs / 1_000_000} ms of their due time, and {unfinished} of {due.Length} runs were open at the end of the window",
            },
            Shape.Parked => new LoadResult(due.Length, windowS, null, null, latencyMs, _parked is not null) { Parked = _parked },
            _ => throw new InvalidOperationException("No load ran."),
        };
    }

    internal static long Ns(double seconds) => (long)(seconds * 1e9);

    private bool InWindow(long timeNs) => timeNs >= _windowStartNs && timeNs < _windowEndNs;

    private void Begin(Shape shape, long windowStartNs, double windowS)
    {
        if (_shape != Shape.None)
        {
            throw new InvalidOperationException("One SuiteLoad drives one load.");
        }

        _shape = shape;
        _windowStartNs = windowStartNs;
        _windowEndNs = windowStartNs + Ns(windowS);
    }

    private async Task<string> MissingOfThisAsync()
    {
        string kind = _warmingUp ? "warm-up runs" : Name;
        List<string> missing = [.. _openCalls.Keys.GroupBy(call => call.What).Select(calls => $"{calls.Key} calls that did not return: {Shown(calls.Select(call => call.Run))}.")];
        try
        {
            IEnumerable<int>? finished = await ReadFinishedRunsAsync();
            missing.Add(FormatFinishedSummary(kind, finished));
        }
        catch (Exception fault)
        {
            missing.Add($"The store did not name the terminal {kind}: {fault.Message}");
        }

        return string.Join(' ', missing);
    }

    private async Task<IEnumerable<int>?> ReadFinishedRunsAsync()
    {
        if (Finished is { } read)
        {
            return await read(_warmingUp).WaitAsync(StoreAnswer);
        }

        return _returned.IsEmpty ? null : _returned.Keys;
    }

    private string FormatFinishedSummary(string kind, IEnumerable<int>? finished)
    {
        if (finished is null)
        {
            return $"{_calledRuns.Count} {kind} were started, and the driver knows of no finished one.";
        }

        int[] open = [.. _calledRuns.Keys.Except(finished)];
        return open.Length > 0
            ? $"Started {kind} that are not terminal: {Shown(open)}."
            : $"All {_calledRuns.Count} started {kind} are terminal.";
    }

    private static string Shown(IEnumerable<int> runs)
    {
        int[] sorted = [.. runs.Order()];
        return string.Join(", ", sorted.Take(ShownRuns)) + (sorted.Length > ShownRuns ? $" and {sorted.Length - ShownRuns} more" : string.Empty);
    }

    /// <summary>
    /// The refill signal of an in-process worker: the last handler of this run returned. A repeated signal has no effect,
    /// and neither has a signal before <see cref="ClosedAsync"/>, <see cref="FixedAsync"/> or <see cref="BacklogAsync"/>.
    /// </summary>
    public void RunReturned(int run)
    {
        if (_slots is not { } slots || !_returned.TryAdd(run, true))
        {
            return;
        }

        Interlocked.Increment(ref _returnedTotal);
        slots.Release();
    }

    /// <summary>The refill signal of another worker process: how many runs of this load returned in all. Call it from one reader, in place of <see cref="RunReturned"/>.</summary>
    public void RunsReturned(long total)
    {
        if (_slots is not { } slots || total <= _returnedTotal)
        {
            return;
        }

        int more = (int)(total - _returnedTotal);
        Interlocked.Exchange(ref _returnedTotal, total);
        slots.Release(more);
    }

    private Task StartAllAsync(int runs, Func<int, Task> start, int clients)
    {
        int next = -1;
        return ProduceAsync(clients, async () =>
        {
            while (!_faulted && Interlocked.Increment(ref next) is int run && run < runs)
            {
                await CallAsync(StartCall, run, start);
            }
        });
    }

    private Task PaceAsync(string what, int runs, Func<int, Task> call)
    {
        int next = -1;
        return ProduceAsync(Producers, async () =>
        {
            while (!_faulted && Interlocked.Increment(ref next) is int run && run < runs)
            {
                await UntilAsync(DueNs(run));
                if (BenchLatency.NowUnixNs() - DueNs(run) <= OnTimeNs)
                {
                    Interlocked.Increment(ref _onTime);
                }

                await CallAsync(what, run, call);
            }
        });
    }

    private static async Task RunClientLoopAsync(Func<Task> loop, Action stop)
    {
        try
        {
            await loop();
        }
        catch
        {
            stop();
            throw;
        }
    }

    /// <summary>Runs one loop in each client. The first fault and the cell timeout stop the other loops.</summary>
    private async Task ProduceAsync(int clients, Func<Task> loop)
    {
        Task loops = Task.WhenAll(Enumerable.Range(0, clients).Select(_ => Task.Run(() => RunClientLoopAsync(loop, Stop))));
        if (await Task.WhenAny(loops, Task.Delay(Left)) != loops)
        {
            Stop();
            throw await TimeoutAsync("The calls of the clients did not end before the cell timeout");
        }

        await loops;

        void Stop()
        {
            Volatile.Write(ref _faulted, true);
            _slots?.Release(clients);
        }
    }

    private async Task CallAsync(string what, int run, Func<int, Task> call)
    {
        _openCalls[(what, run)] = true;
        _calledRuns[run] = true;
        await call(run);
        _openCalls.TryRemove((what, run), out _);
    }

    /// <summary>One reading of the store. A reading that began before the cell timeout has a few seconds more, because its answer tells what is missing.</summary>
    private async Task<T> ReadAsync<T>(Func<Task<T>> read)
    {
        Task<T> reading = read();
        return await Task.WhenAny(reading, Task.Delay(Left + StoreAnswer)) == reading
            ? await reading
            : throw await TimeoutAsync("The store did not answer at the cell timeout");
    }

    private async Task ProveParkedAsync(int depth, Func<Task<ParkedProof>> parked, long deadlineNs)
    {
        while (true)
        {
            ParkedProof proof = await ReadAsync(parked);
            bool late = BenchLatency.NowUnixNs() >= deadlineNs;
            if (!late && proof == new ParkedProof(depth, 0))
            {
                _parked = proof;
                return;
            }

            if (late || proof.Parked > depth)
            {
                throw new InvalidOperationException(
                    $"The parked proof failed: {proof.Parked} of {depth} runs are parked and they hold {proof.Slots} slots{(late ? $" at the deadline. {await MissingAsync()}" : ".")}");
            }

            await Task.Delay(ClientPollMs);
        }
    }

    private async Task WaitForAsync(Func<Task<long>> terminal, int runs, string what)
    {
        while (true)
        {
            long count = await ReadAsync(terminal);
            if (count == runs)
            {
                return;
            }

            if (count > runs || BenchLatency.NowUnixNs() >= _deadlineNs)
            {
                string problem = string.Create(CultureInfo.InvariantCulture, $"{count} of {runs} {what} are terminal");
                throw count > runs ? new InvalidOperationException(problem + ".") : await TimeoutAsync($"{problem} at the cell timeout");
            }

            await Task.Delay(ClientPollMs);
        }
    }

    private static async Task UntilAsync(long timeNs)
    {
        while (timeNs - BenchLatency.NowUnixNs() is > 0 and long leftNs)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(Math.Ceiling(leftNs / 1e6)));
        }
    }

    private static TimeSpan LeftUntil(long deadlineNs) => TimeSpan.FromMilliseconds(Math.Max(0, (deadlineNs - BenchLatency.NowUnixNs()) / 1e6));
}
