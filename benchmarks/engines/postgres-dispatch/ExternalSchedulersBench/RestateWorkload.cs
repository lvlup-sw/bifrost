using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;

using PostgresDispatchBench;

namespace ExternalSchedulersBench;

/// <summary>
/// What the index of one run implies: the journals of the run and its other invocations, the handler entries, and the
/// order of the step bodies. The methods follow the handler code of RestateGoBench/suite_flows.go.
/// </summary>
internal sealed class ExpectedRun(int run)
{
    private static readonly JsonSerializerOptions GoJson = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    private readonly Dictionary<string, int> _completions = [];

    /// <summary>One line for each journal entry with a meaning, as <see cref="RestateCell"/> reads it from the store.</summary>
    public List<string> Journal { get; } = [];

    /// <summary><c>run/step/attempt/worker</c> for each handler entry.</summary>
    public List<string> Entries { get; } = [];

    /// <summary>The step bodies that run at the same time, in order. A stage without a body is a durable wait.</summary>
    public List<RestateStage> Stages { get; } = [];

    /// <summary>A step result or an invocation output of up to this many bytes is compared as it is. Of a larger one, the hash is compared.</summary>
    public const int HashedAbove = 512;

    /// <summary>The index of the first awakeable of a run. The server keeps the lower ones for itself.</summary>
    public const int FirstSignal = 17;

    public static string Json(object value) => JsonSerializer.Serialize(value, GoJson);

    /// <summary>One <c>restate.Run</c>. Attempts before the last one fail with <c>charge failed in attempt n</c>.</summary>
    public ExpectedRun Step(string name, object result, string handler = "Run", int attempts = 1, int[]? workers = null)
    {
        Command(handler, "Run", name);
        string stored = Result(handler, "Run", Success(result));
        for (int attempt = 1; attempt <= attempts; attempt++)
        {
            bool last = attempt == attempts;
            Body([name], last ? [stored] : [], attempt, workers);
            if (!last)
            {
                Journal.Add($"{handler}: TransientError {name}: {Failure(attempt)}");
            }
        }

        return this;
    }

    /// <summary>One <c>restate.Run</c> that uses up its attempts and stores the failure.</summary>
    public ExpectedRun FailedStep(string name, int attempts)
    {
        Command("Run", "Run", name);
        string stored = Result("Run", "Run", Field(6, [0x08, 0xf4, 0x03, .. Field(2, Encoding.UTF8.GetBytes(Failure(attempts)))]));
        for (int attempt = 1; attempt <= attempts; attempt++)
        {
            Body([name], attempt == attempts ? [stored] : [], attempt, null);
            if (attempt < attempts)
            {
                Journal.Add($"Run: TransientError {name}: {Failure(attempt)}");
            }
        }

        return this;
    }

    /// <summary>Invocations of <c>Arm</c> that run beside each other. The output of an arm is its step result.</summary>
    public ExpectedRun Arms(int first, int count)
    {
        List<string> stored = [];
        for (int arm = 0; arm < count; arm++)
        {
            Call(first + arm);
            stored.Add(Journal[^1]);
            Output(first + arm, "Arm");
        }

        Body([.. Enumerable.Range(0, count).Select(arm => $"arm-{arm}")], stored, 1, null);
        return this;
    }

    /// <summary>A <c>Call</c> takes two completions: the invocation id, which the census finds as the parent of the callee, and the result.</summary>
    public ExpectedRun Call(int result)
    {
        Next("Run");
        Command("Run", "Call", string.Empty);
        Result("Run", "Call", Success(result));
        return this;
    }

    public ExpectedRun Sleep()
    {
        Command("Run", "Sleep", string.Empty);
        Stages.Add(new RestateStage([], [Result("Run", "Sleep", Void)], 0));
        return this;
    }

    /// <summary>The run waits for an awakeable beside a timer that never fires. The driver resolves it, so the journal gets one signal, which is the first after those of the server.</summary>
    public ExpectedRun Awakeable(object decision)
    {
        Command("Run", "Sleep", string.Empty);
        Next("Run");
        Journal.Add($"Run: Notification: Signal {Stored([0x10, FirstSignal, .. Success(decision)])}");
        Stages.Add(new RestateStage([], [Journal[^1]], 0));
        return this;
    }

    /// <summary>The run waits for the promise beside a timer that never fires, and one <c>Decide</c> invocation resolves the promise.</summary>
    /// <remarks>The promise handle of Decide starts a read that Decide does not wait for, so the census ignores its result.</remarks>
    public ExpectedRun Promise(object decision)
    {
        Command("Run", "GetPromise", string.Empty);
        string stored = Result("Run", "GetPromise", Success(decision));
        Command("Run", "Sleep", string.Empty);
        Next("Run");
        Stages.Add(new RestateStage([], [stored], 0));

        Command("Decide", "GetPromise", string.Empty);
        Next("Decide");
        Command("Decide", "CompletePromise", string.Empty);
        Result("Decide", "CompletePromise", Void);
        Journal.Add($"Decide: Command: Output {Stored(Field(14, []))}");
        return this;
    }

    /// <summary>A moment that the handler records outside a step body.</summary>
    public ExpectedRun Mark(string name, int[] workers)
    {
        AddEntries([name], 1, workers);
        return this;
    }

    /// <summary>The end of the handler of the run in process <paramref name="worker"/>, and its stored result.</summary>
    public ExpectedRun Returns(object result, int worker = 0) => Output(result, "Run").Mark("return", [worker]);

    public ExpectedRun Output(object result, string handler)
    {
        Journal.Add($"{handler}: Command: Output {Stored(Field(14, Field(1, Encoding.UTF8.GetBytes(Json(result)))))}");
        return this;
    }

    /// <summary>The journal value as <see cref="RestateCell"/> gets it from SQL.</summary>
    private static string Stored(byte[] raw) => Convert.ToHexStringLower(raw.Length > HashedAbove ? SHA256.HashData(raw) : raw);

    private static string Failure(int attempt) => string.Create(CultureInfo.InvariantCulture, $"charge failed in attempt {attempt}");

    private static byte[] Success(object value) => Field(5, Field(1, Encoding.UTF8.GetBytes(Json(value))));

    private static byte[] Void => Field(4, []);

    /// <summary>A length-delimited field of the Restate service protocol, which is protobuf.</summary>
    private static byte[] Field(int number, byte[] value)
    {
        List<byte> field = [(byte)((number << 3) | 2)];
        uint left = (uint)value.Length;
        for (; left > 127; left >>= 7)
        {
            field.Add((byte)(left | 128));
        }

        return [.. field, (byte)left, .. value];
    }

    private void Command(string handler, string type, string name) => Journal.Add($"{handler}: Command: {type} {name}");

    private string Result(string handler, string type, byte[] result)
    {
        Journal.Add($"{handler}: Notification: {type} {Stored([0x08, (byte)Next(handler), .. result])}");
        return Journal[^1];
    }

    private int Next(string handler) => _completions[handler] = _completions.GetValueOrDefault(handler) + 1;

    private void Body(string[] steps, IReadOnlyList<string> stored, int attempt, int[]? workers)
    {
        AddEntries(steps, attempt, workers);
        Stages.Add(new RestateStage(steps, stored, Entries.Count));
    }

    private void AddEntries(string[] steps, int attempt, int[]? workers)
    {
        foreach (int worker in workers ?? [0])
        {
            Entries.AddRange(steps.Select(step => string.Create(CultureInfo.InvariantCulture, $"{run}/{step}/{attempt}/{worker}")));
        }
    }
}

/// <summary>Step bodies that run at the same time, the results that they store, and the number of handler entries of the run when all of them have begun.</summary>
internal sealed record RestateStage(string[] Steps, IReadOnlyList<string> Stored, int Entries);

/// <summary>
/// The input and the expected result of each run of one cell. <paramref name="Expect"/> gets the run and, for a cell that
/// kills workers, the number of the worker process that dies with the run in its hands.
/// </summary>
internal sealed record RestateWorkload(Func<int, long, object> Input, Func<int, int?, ExpectedRun> Expect)
{
    /// <summary>The message that ends the durable wait of a run.</summary>
    public Func<int, object>? Decision { get; init; }

    /// <summary>
    /// The item of <c>suspended_waiting_future_json</c> on which a parked run waits. Only the workloads with a parked proof have it,
    /// and only their runs suspend soon after the wait begins. With a <see cref="Decision"/> the item is an awakeable, and without
    /// this one the decision goes to a durable promise.
    /// </summary>
    public string? ParksOn { get; init; }

    /// <summary>The steps, by the begin of their name, that must take this time.</summary>
    public (string Steps, int Ms)? Delay { get; init; }

    /// <summary>The first step after the durable wait.</summary>
    public string? Wakes { get; init; }

    /// <summary>The scope of a run, which is its tenant.</summary>
    public Func<int, string>? Scope { get; init; }

    /// <summary>The runs of the quiet tenants. They have the indexes below this number.</summary>
    public int QuietRuns { get; init; }

    /// <summary>The memoized sub-steps of a run.</summary>
    public int Turns { get; init; }

    /// <param name="profile">The profile.</param>
    /// <param name="cell">The cell.</param>
    /// <param name="probe">A replay cell can have no turns. A probe needs steps, so it always takes two turns.</param>
    public static RestateWorkload Of(BenchProfile profile, SuiteCell cell, bool probe = false)
    {
        object RunInput(int run, long dueMs) => new { run };
        return cell.Entry switch
        {
            "fork4" or "fork4-paced" => new(RunInput, (run, _) => Fork(run, 4)),
            "fork8" => new(RunInput, (run, _) => Fork(run, 8)),
            "branch-loop" or "branch-loop-paced" => new(RunInput, (run, _) => BranchLoop(run)),
            "saga-0" or "saga-0-paced" or "saga-retry" or "saga-compensate" => new(RunInput, (run, _) => Saga(profile, cell.Entry, run)),
            "sleep-timers" => new(
                (run, dueMs) => new { run, due_ms = dueMs },
                (run, _) => new ExpectedRun(run).Step("before", run).Sleep().Step("after", run + 1).Returns(run + 1)) { Wakes = "after", ParksOn = "{\"CompletionId\":2}" },
            "signal-late" => Parks(run => 100 + run, run => run + 100 + run),
            "approval" => Parks(run => new { id = $"decision-{run}", approver = $"reviewer-{run}", approved = true }, run => run + 1),
            "signal-early" => new(RunInput, (run, _) => new ExpectedRun(run).Step("request", run).Promise(100 + run).Step("apply", run + 100 + run).Returns(run + 100 + run)) { Decision = run => 100 + run },
            "noisy-neighbor" => Tenants(profile, cell),
            "payload-io-matrix" => new(
                (run, _) => new { run, step = 0, payload = Payload(profile, cell, run) },
                (run, _) => Enumerable.Range(1, 3).Aggregate(new ExpectedRun(run), (e, step) => e.Step($"carry-{step}", new { step, payload = Payload(profile, cell, run) })).Returns(3)) { Delay = ("carry-", cell.Int("handler_delay_ms")) },
            "crash-takeover" => new(RunInput, (run, dies) => new ExpectedRun(run)
                .Step("prepare", run, workers: [dies ?? 0]).Step("hold", run + 1, workers: dies is { } worker ? [worker, worker + 1] : [0])
                .Step("finish", run + 2, workers: [dies + 1 ?? 0]).Returns(run + 2, dies + 1 ?? 0)) { Delay = ("hold", cell.Int("hold_ms")) },
            "memo-write" or "memo-replay" => Memo(probe ? 2 : cell.Int("turns")),
            _ => throw new ArgumentException($"There is no Restate workload for {cell.Entry}."),
        };

        RestateWorkload Parks(Func<int, object> decision, Func<int, int> applied) => new(
            RunInput, (run, _) => new ExpectedRun(run).Step("request", run).Awakeable(decision(run)).Step("apply", applied(run)).Returns(applied(run)))
        {
            Decision = decision,
            Wakes = "apply",
            ParksOn = string.Create(CultureInfo.InvariantCulture, $"{{\"SignalIndex\":{ExpectedRun.FirstSignal}}}"),
        };

        RestateWorkload Memo(int turns) => new(RunInput, (run, dies) => Turned(profile, cell, turns, run, dies)) { Turns = turns };
    }

    private static ExpectedRun Fork(int run, int arms)
    {
        int result = Enumerable.Range(0, arms).Sum(arm => (run * arms) + arm) + arms;
        return new ExpectedRun(run).Step("prepare", run * arms).Arms(run * arms, arms).Step("finalize", result).Returns(result);
    }

    private static ExpectedRun BranchLoop(int run)
    {
        bool escalated = run % 10 >= 7;
        int value = 10 * run;
        ExpectedRun expected = new ExpectedRun(run).Step("validate", value);
        for (int i = 1; i <= (escalated ? 3 : 2); i++)
        {
            expected.Step($"{(escalated ? "review" : "process")}-{i}", ++value);
        }

        return escalated
            ? expected.Call(value + 2).Step("audit", value + 1, "Escalate").Step("approve", value + 2, "Escalate").Output(value + 2, "Escalate").Returns(value + 2)
            : expected.Returns(value);
    }

    private static ExpectedRun Saga(BenchProfile profile, string entry, int run)
    {
        bool faulty = run % profile.Int("contract.retry.fault_every") == 0;
        ExpectedRun expected = new ExpectedRun(run).Step("reserve", 1000 + run);
        if (faulty && entry == "saga-compensate")
        {
            return expected.FailedStep("charge", profile.Int("contract.terminal.max_attempts")).Step("release", -(1000 + run)).Returns(-(1000 + run));
        }

        int attempts = faulty && entry == "saga-retry" ? 2 : 1;
        return expected.Step("charge", 2000 + run, attempts: attempts).Step("fulfill", 3000 + run).Returns(3000 + run);
    }

    private static RestateWorkload Tenants(BenchProfile profile, SuiteCell cell)
    {
        int tenants = cell.Int("quiet_tenants");
        int quiet = (int)Math.Ceiling((cell.Number("ramp_s") + cell.Number("window_s")) * tenants * cell.Number("quiet_rate_per_s"));
        return new((run, _) => new { run, payload = Payload(profile, cell, run) }, (run, _) => new ExpectedRun(run).Step("work", run).Returns(run))
        {
            QuietRuns = quiet,
            Delay = ("work", cell.Int("handler_delay_ms")),
            Scope = run => ResolveTenantScope(run, quiet, tenants),
        };
    }

    private static string ResolveTenantScope(int run, int quiet, int tenants)
    {
        if (run >= RestateCell.WarmUpBase)
        {
            return $"warm-{run % tenants}";
        }

        return run >= quiet ? "noisy" : $"quiet-{run % tenants}";
    }

    private static string Payload(BenchProfile profile, SuiteCell cell, int run) =>
        SuitePayload.Create(cell.Text("payload_kind"), profile.Int("contract.seed"), run, cell.Int("payload_bytes"));

    private static ExpectedRun Turned(BenchProfile profile, SuiteCell cell, int turns, int run, int? dies)
    {
        int[] workers = dies is { } worker ? [worker, worker + 1] : [0];
        var expected = new ExpectedRun(run);
        for (int turn = 0; turn < turns; turn++)
        {
            expected.Step($"turn-{turn}", SuitePayload.Create("json", profile.Int("contract.seed"), (run * turns) + turn, cell.Int("result_bytes")), workers: [dies ?? 0]);
        }

        return expected.Mark("begin", workers).Mark("after", workers).Returns(turns, workers[^1]);
    }
}
