using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;

using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;

using Microsoft.Extensions.DependencyInjection;

using Npgsql;

using PostgresDispatchBench;

namespace BifrostWorkflowBench;

/// <summary>
/// The cells that kill their worker. Each worker is a process with the whole engine, and the driver only starts, kills and reads.
/// All workers run the warm-up before the clock starts. Only the victim serves until every run is inside the held step. Then the next
/// worker starts its host again and serves beside the victim, and the driver sends SIGKILL.
/// </summary>
internal static class SuiteCrash
{
    /// <summary>The indexes of the warm-up start here, so that its entries and memos differ from those of the cell.</summary>
    public const int FirstWarm = 1_000_000;

    private const string EntriesTable = """
        CREATE TABLE bench_entries (run int NOT NULL, step text NOT NULL, worker int NOT NULL, effect uuid NOT NULL, attempt uuid NOT NULL, turns int NOT NULL,
            elapsed_ms double precision NOT NULL, at timestamptz NOT NULL DEFAULT clock_timestamp())
        """;

    public static SuiteArm Arm { get; } = new(ProbeAsync, static cell => RunAsync(cell, checks: false));

    public static SuiteWork Create(SuiteContext cell, SuiteWorker? worker) => cell.Cell.Entry == "memo-replay" ? new MemoWork(cell, worker) : new CrashWork(cell, worker);

    private static async Task<SuiteVerdict> ProbeAsync(SuiteContext cell)
    {
        await RunAsync(cell, checks: true);
        return new SuiteVerdict(true, $"All {cell.Cell.Depth} runs were inside {Held(cell.Cell)} when the first worker got SIGKILL. The next worker did only this step again and what follows it, under the same effect. "
            + "Each handler entry saw exactly the earlier steps and turns committed and the run open; the census passed");
    }

    private static string Held(SuiteCell cell) => cell.Entry == "memo-replay" ? "turns" : "hold";

    /// <summary>
    /// A replay repeats no step: its code is outside the memoized steps, and the census proves that no turn ran again.
    /// A worker that ends by itself found a fault, so the runs that it had must not go to the next one.
    /// </summary>
    private static async Task<SuiteRow> RunAsync(SuiteContext cell, bool checks)
    {
        (SuiteLoad load, int depth, string held) = (cell.Load, cell.Cell.Depth, Held(cell.Cell));
        bool replay = held == "turns";
        int trials = checks || replay ? 1 : cell.Cell.Int("trials");
        await using SuiteWork work = Create(cell, null);
        await using SuiteDatabase database = await SuiteDatabase.CreateAsync(cell.Profile, cell.Store.Text("postgres.npgsql"), "bifrost_crash");
        await using SuiteHost store = SuiteDriver.Host(cell, work, database);
        await store.ExecuteAsync(EntriesTable);
        await SuiteDriver.CheckSettingsAsync(store);
        List<SuiteWorkerProcess> workers = [];
        try
        {
            return await ExecuteCrashTrialsAsync(cell, work, database, store, workers, load, trials, depth, held, replay, checks);
        }
        finally
        {
            workers.ForEach(worker => worker.Dispose());
        }
    }

    private static async Task<SuiteRow> ExecuteCrashTrialsAsync(
        SuiteContext cell,
        SuiteWork work,
        SuiteDatabase database,
        SuiteHost store,
        List<SuiteWorkerProcess> workers,
        SuiteLoad load,
        int trials,
        int depth,
        string held,
        bool replay,
        bool checks)
    {
        int firstWarm = FirstWarm;
        load.Finished = async warmUp => (await store.FinishedAsync(warmUp ? SuiteDriver.Warm : SuiteDriver.Run)).Select(run => warmUp ? run - firstWarm : run);
        for (int number = 0; number <= trials; number++)
        {
            workers.Add(await SuiteWorkerProcess.StartAsync(cell.Cell, number, database, checks));
        }

        int warmUps = load.WarmUpRuns;
        for (int number = trials; number >= 0; number--)
        {
            (SuiteWorkerProcess worker, int first, int before) = (workers[number], FirstWarm + (number * warmUps), (trials - number) * warmUps);
            firstWarm = first;
            await StartWorkerCheckedAsync(cell, worker);
            await WarmWorkerTrialAsync(load, store, work, workers, worker, first, before);
            await SuiteDriver.CheckNothingIsOpenAsync(store, work, killed: false);
            await (number > 0 ? worker.CallAsync("stop") : Task.CompletedTask);
        }

        await using var counters = new SuiteCounters(cell.Profile, [database], () => workers.Sum(worker => worker.CpuNs()));
        await counters.BeforeAsync();
        store.Counted = (counters, database);
        long begin = Stopwatch.GetTimestamp();
        long[] killedNs = new long[trials];
        List<HandlerBody> holds = [];
        for (int trial = 0; trial < trials; trial++)
        {
            await RunSingleCrashTrialAsync(cell, work, store, workers, load, depth, held, trial, killedNs, holds);
        }

        double windowS = Stopwatch.GetElapsedTime(begin).TotalSeconds;
        SuiteCost cost = await counters.AfterAsync(load.Started, async () =>
        {
            workers.ForEach(worker => worker.Kill());
            await store.DisposeAsync();
        });
        store.Counted = null;
        await SuiteCounters.CheckCommitsAsync(database);

        List<Entry> entries = await store.ReadAsync($"SELECT run, step, worker, effect, attempt, turns, elapsed_ms, {SuiteHost.Ns("at")} FROM bench_entries WHERE run < {FirstWarm}", row =>
            new Entry(row.GetInt32(0), row.GetString(1), row.GetInt32(2), row.GetGuid(3), row.GetGuid(4), row.GetInt32(5), row.GetDouble(6), row.GetInt64(7)));
        SuiteRow row = cell.Row("bifrost", work.Store).Set(cost with { Commits = cost.Commits - entries.Count });
        Census(cell, work, entries, held);
        if (!replay)
        {
            SuiteCensus.Same("holds that ended", Enumerable.Range(0, load.Started), holds.Select(hold => hold.Run));
            SuiteCensus.Delayed(load.Started, cell.Cell.Int("hold_ms"), holds);
        }

        int repeated = entries.GroupBy(entry => entry.Effect).Count(effect => effect.Count() > 1);
        await SuiteDriver.CensusAsync(store, work, row, entries.Select(entry => (entry.Run, entry.Step)), repeated);

        double[] measuredMs = replay
            ? [.. entries.Where(entry => entry.Worker == 1).Select(entry => entry.ElapsedMs).Order()]
            : ComputeTakeoverSamples(entries, killedNs, held, depth);

        return row.Set("re_executions", replay ? 0 : repeated).Set(LoadResult.Fixed(windowS, measuredMs, cell.Cell.Int("min_samples")))
            .Set(replay ? "overhead_ms" : "takeover_ms", SuiteRow.NearestRank(measuredMs, 50)).CensusPassed();
    }

    private static Task WarmWorkerTrialAsync(
        SuiteLoad load,
        SuiteHost store,
        SuiteWork work,
        List<SuiteWorkerProcess> workers,
        SuiteWorkerProcess worker,
        int first,
        int before) =>
        load.WarmUpAsync(
            run => worker.CallAsync(SuiteDriver.Warm + (first + run)),
            async () => await CountCheckedAsync(store, workers, SuiteDriver.FinishedSql(work, SuiteDriver.Warm)) - before);

    private static async Task RunSingleCrashTrialAsync(
        SuiteContext cell,
        SuiteWork work,
        SuiteHost store,
        List<SuiteWorkerProcess> workers,
        SuiteLoad load,
        int depth,
        string held,
        int trial,
        long[] killedNs,
        List<HandlerBody> holds)
    {
        await load.FixedAsync(depth, depth, run => workers[trial].CallAsync(SuiteDriver.Run + run));
        await WaitForZeroCountAsync(store, workers, load, $"SELECT {depth} - count(*) FROM bench_entries WHERE step = '{held}' AND worker = {trial} AND run / {depth} = {trial}", load.Left);
        await CheckHeldAsync(store, work, trial * depth, depth, held);
        (int, Guid)[] leases = await LeasesAsync(store, trial * depth, depth);
        await StartWorkerCheckedAsync(cell, workers[trial + 1]);
        SuiteCensus.Same("leases of the held runs just before the kill", leases, await LeasesAsync(store, trial * depth, depth));
        killedNs[trial] = BenchLatency.NowUnixNs();
        workers[trial].Kill();
        workers[trial].CheckKilled();
        await load.DrainAsync(() => CountCheckedAsync(store, workers, SuiteDriver.FinishedSql(work, SuiteDriver.Run)));
        await SuiteDriver.CheckNothingIsOpenAsync(store, work, killed: true);
        holds.AddRange(JsonSerializer.Deserialize<HandlerBody[]>(await workers[trial + 1].CallAsync("holds"))!);
    }

    private static double[] ComputeTakeoverSamples(List<Entry> entries, long[] killedNs, string held, int depth)
    {
        double[] samples = new double[killedNs.Length];
        for (int trial = 0; trial < killedNs.Length; trial++)
        {
            long firstAtNs = FindFirstTakeoverAtNs(entries, held, depth, trial);
            samples[trial] = (firstAtNs - killedNs[trial]) / 1e6;
        }

        Array.Sort(samples);
        return samples;
    }

    private static long FindFirstTakeoverAtNs(List<Entry> entries, string held, int depth, int trial) =>
        entries
            .Where(entry => entry.Step == held && entry.Worker == trial + 1 && entry.Run / depth == trial)
            .Min(entry => entry.AtNs);

    private static Task<long> CountCheckedAsync(SuiteHost store, List<SuiteWorkerProcess> workers, string sql) =>
        workers.Exists(worker => worker.Failed)
            ? throw new InvalidOperationException("A worker process ended before the driver killed it.")
            : store.CountAsync(sql);

    private static async Task StartWorkerCheckedAsync(SuiteContext cell, SuiteWorkerProcess worker) =>
        SuiteCensus.Equal("lease of the worker in ms", 1000L * cell.Cell.Int("lease_s"), long.Parse(await worker.CallAsync("start"), CultureInfo.InvariantCulture));

    private static async Task WaitForZeroCountAsync(SuiteHost store, List<SuiteWorkerProcess> workers, SuiteLoad load, string sql, TimeSpan limit)
    {
        long start = Stopwatch.GetTimestamp();
        while (await CountCheckedAsync(store, workers, sql) is not 0 and var left)
        {
            await (Stopwatch.GetElapsedTime(start) < limit ? Task.Delay(load.ClientPollMs) : throw await load.TimeoutAsync($"{left} are left after {limit}: {sql}"));
        }
    }

    /// <summary>Before the kill every earlier step must be committed, and the held step must not.</summary>
    private static async Task CheckHeldAsync(SuiteHost store, SuiteWork work, int first, int depth, string held) => SuiteCensus.Same(
        "held runs",
        Enumerable.Range(first, depth).Select(run => (run, "Running", work.Want(run).Single().Path is var path ? path[..(path.IndexOf(held, StringComparison.Ordinal) + held.Length)] : string.Empty)),
        (await store.RunsAsync($"{SuiteDriver.Run}%")).Where(run => run.Run >= first).Select(run => (run.Run, run.Status, run.Path)));

    /// <summary>The lease of each held run. A lease that ended, or that another worker took, does not prove a takeover from a worker that was killed.</summary>
    private static async Task<(int Run, Guid Lease)[]> LeasesAsync(SuiteHost store, int first, int depth)
    {
        (int Run, Guid Lease)[] leases = [.. await store.ReadAsync($"""
            SELECT split_part(scope, '-', 2)::int, lease_id FROM bifrost_server.workflow_run
            WHERE scope LIKE '{SuiteDriver.Run}%' AND status = 'Running' AND lease_id IS NOT NULL AND lease_expires_at > clock_timestamp()
            """, row => (row.GetInt32(0), row.GetGuid(1)))];
        SuiteCensus.Same("held runs with a lease that did not end", Enumerable.Range(first, depth), leases.Select(lease => lease.Run));
        return leases;
    }

    /// <summary>
    /// The victim of trial <c>n</c> is worker <c>n</c>. The next worker does the held step again with the same effect and another attempt,
    /// and then all later steps. A turn that ran before the kill must not run again.
    /// </summary>
    private static void Census(SuiteContext cell, SuiteWork work, List<Entry> entries, string held)
    {
        int[] runs = [.. work.Runs(cell.Load)];
        SuiteCensus.Same(
            "workers of the steps",
            runs.SelectMany(run => work.Want(run).Single().Steps.Split(' ') is var steps
                ? steps.Select((step, at) => (run, step, (run / cell.Cell.Depth) + (at > Array.IndexOf(steps, held) ? 1 : 0))) : []),
            entries.Select(entry => (entry.Run, entry.Step, entry.Worker)));
        SuiteCensus.Same("effects of the steps", entries.Select(entry => (entry.Run, entry.Step)).Distinct(), entries.DistinctBy(entry => entry.Effect).Select(entry => (entry.Run, entry.Step)));
        SuiteCensus.Equal("attempts with an identity of their own", entries.Count, entries.DistinctBy(entry => entry.Attempt).Count());
        if (held == "turns")
        {
            SuiteCensus.Same("turns that ran", runs.SelectMany(run => ((int, int, int)[])[(run, 0, cell.Cell.Int("turns")), (run, 1, 0)]), entries.Select(entry => (entry.Run, entry.Worker, entry.Turns)));
        }
    }

    /// <summary>One row of the entries table. <paramref name="Turns"/> is the number of turns that ran and did not come from a memo.</summary>
    private sealed record Entry(int Run, string Step, int Worker, Guid Effect, Guid Attempt, int Turns, double ElapsedMs, long AtNs);
}

/// <summary>
/// A worker process that the driver can kill. It gets one command on each line. When the command is done, it answers with the same line, a tab and a result.
/// </summary>
internal sealed class SuiteWorkerProcess : IDisposable
{
    /// <summary>The exit code of a process that SIGKILL ended: 128 and the number of the signal.</summary>
    private const int Killed = 128 + 9;

    private readonly Process _process;
    private readonly ConcurrentDictionary<string, TaskCompletionSource<string>> _calls = new();
    private readonly TextWriter _commands;
    private long _cpuNs;
    private bool _killed;

    private SuiteWorkerProcess(Process process) => (_process, _commands) = (process, TextWriter.Synchronized(process.StandardInput));

    public bool Failed => !_killed && _process.HasExited;

    /// <summary>Starts worker <paramref name="number"/>. It ends when its input closes, so it does not outlive the driver.</summary>
    public static async Task<SuiteWorkerProcess> StartAsync(SuiteCell cell, int number, SuiteDatabase database, bool checks)
    {
        var start = new ProcessStartInfo(Environment.ProcessPath!) { RedirectStandardInput = true, RedirectStandardOutput = true };
        if (Path.GetFileNameWithoutExtension(Environment.ProcessPath) == "dotnet")
        {
            start.ArgumentList.Add(typeof(SuiteWorker).Assembly.Location);
        }

        start.ArgumentList.Add(SuiteWorker.Command);
        var worker = new SuiteWorkerProcess(Process.Start(start)!);
        Task ready = worker.CallAsync(new JsonObject
        {
            ["cell"] = JsonNode.Parse(cell.Json.GetRawText()),
            ["number"] = number, ["engine"] = database.Embedded("bifrost-worker"), ["harness"] = database.Harness, ["checks"] = checks,
        }.ToJsonString());
        _ = worker.ReadAsync();
        await ready;
        return worker;
    }

    public async Task<string> CallAsync(string command)
    {
        TaskCompletionSource<string> call = _calls.GetOrAdd(command, static _ => new(TaskCreationOptions.RunContinuationsAsynchronously));
        await _commands.WriteLineAsync(command);
        return await call.Task;
    }

    /// <summary>The CPU of the process. For a killed process it is the last reading, from just before the kill.</summary>
    public long CpuNs() => _process.HasExited ? _cpuNs : BenchCpu.ProcessCpuNs(_process.Id);

    /// <summary>Sends SIGKILL and waits for the end of the process.</summary>
    public void Kill()
    {
        if (_process.HasExited)
        {
            return;
        }

        _killed = true;
        _cpuNs = CpuNs();
        _process.Kill();
        _process.WaitForExit();
    }

    /// <summary>The signal ended the process, and not a fault or a normal end that came first.</summary>
    public void CheckKilled() => SuiteCensus.Equal("exit code of the killed worker", Killed, _process.ExitCode);

    public void Dispose()
    {
        Kill();
        _process.Dispose();
    }

    private async Task ReadAsync()
    {
        while (await _process.StandardOutput.ReadLineAsync() is { } answer)
        {
            if (answer.Split('\t') is [var command, var result] && _calls.TryRemove(command, out TaskCompletionSource<string>? call))
            {
                call.SetResult(result);
            }
            else
            {
                await Console.Error.WriteLineAsync(answer);
            }
        }

        foreach (TaskCompletionSource<string> call in _calls.Values)
        {
            call.TrySetException(new InvalidOperationException("The worker process ended."));
        }
    }
}

/// <summary>What the handlers of a worker process need. Their entries go to an append-only table, because the memory of the process does not survive.</summary>
internal sealed class SuiteWorker(int number, SuiteCell cell, NpgsqlDataSource entries)
{
    public const string Command = "suite-worker";

    public static bool Matches(string[] args) => args is [Command];

    /// <summary>The worker process itself.</summary>
    public static async Task<int> RunAsync()
    {
        string first = (await Console.In.ReadLineAsync())!;
        var settings = new SuiteSettings(Command, JsonDocument.Parse(first).RootElement);
        var cell = new SuiteContext(BenchProfile.FromEnvironment(), settings, new SuiteCell(settings.Get("cell")));

        await using NpgsqlDataSource entries = await SuitePool.OpenEntriesAsync(settings.Text("harness"));
        await using SuiteWork work = SuiteCrash.Create(cell, new SuiteWorker(settings.Int("number"), cell.Cell, entries));
        await using var host = new SuiteHost(cell, work, settings.Text("engine"), settings.Text("harness"));
        if (settings.Get("checks").GetBoolean())
        {
            host.Barrier = (run, value, step) => CheckWorkerBarrierAsync(host, work, run, value, step);
        }

        Console.WriteLine(first + "\t");
        while (await Console.In.ReadLineAsync() is { } command)
        {
            _ = AnswerAsync(host, work, command);
        }

        return 0;
    }

    private static Task CheckWorkerBarrierAsync(SuiteHost host, SuiteWork work, int run, int value, string step) =>
        run < SuiteCrash.FirstWarm
            ? OrEndAsync($"{step} of run {run}", () => SuiteDriver.CheckBarrierAsync(host, work, run, value, step))
            : Task.CompletedTask;

    /// <summary>Records one handler entry. <paramref name="turns"/> and <paramref name="elapsedMs"/> belong to the memoized turns.</summary>
    public async Task WriteAsync(int run, string step, JobAttemptContext context, int turns, double elapsedMs)
    {
        await using NpgsqlCommand insert = entries.CreateCommand("INSERT INTO bench_entries (run, step, worker, effect, attempt, turns, elapsed_ms) VALUES ($1, $2, $3, $4, $5, $6, $7)");
        Bifrost.Postgres.PgParamBuilder.For(insert.Parameters)
            .Int(run)
            .Text(step)
            .Int(number)
            .Uuid(context.EffectId)
            .Uuid(context.AttemptId)
            .Int(turns)
            .Double(elapsedMs);

        await insert.ExecuteNonQueryAsync();
    }

    /// <summary>Worker <c>n</c> is the victim of trial <c>n</c>, so it never finishes a held step of that trial.</summary>
    public Task HoldAsync(int run, CancellationToken cancellationToken)
    {
        if (run < SuiteCrash.FirstWarm && run / cell.Depth == number)
        {
            return Task.Delay(Timeout.Infinite, cancellationToken);
        }

        int holdMs = cell.Entry == "crash-takeover" ? cell.Int("hold_ms") : 0;
        return SuiteDelay.WaitAsync(holdMs, cancellationToken);
    }

    /// <summary>
    /// Starts the host and answers the lease that the engine applies, in milliseconds. Or stops the host, answers the measured bodies of
    /// <c>hold</c> that ended, or starts the run with this scope.
    /// </summary>
    private static Task AnswerAsync(SuiteHost host, SuiteWork work, string command) => OrEndAsync(command, async () =>
    {
        string result = string.Empty;
        switch (command)
        {
            case "start":
                await host.StartAsync();
                result = host.Services.GetRequiredService<SupervisorLimits>().HeartbeatLease.TotalMilliseconds.ToString(CultureInfo.InvariantCulture);
                break;
            case "stop":
                await host.StopAsync();
                break;
            case "holds":
                result = JsonSerializer.Serialize(host.Cell.Log.Bodies.Where(body => body.Step == "hold" && body.Run < SuiteCrash.FirstWarm));
                break;
            default:
                await work.StartAsync(host, command, int.Parse(command.Split('-')[1], CultureInfo.InvariantCulture), default);
                break;
        }

        Console.WriteLine($"{command}\t{result}");
    });

    /// <summary>A fault ends the process, and the driver sees that.</summary>
    private static async Task OrEndAsync(string what, Func<Task> body)
    {
        try
        {
            await body();
        }
        catch (Exception fault)
        {
            await Console.Error.WriteLineAsync($"{Command} failed at {what}: {fault}");
            Environment.Exit(1);
        }
    }
}
