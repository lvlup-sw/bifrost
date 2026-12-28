// =============================================================================
// <copyright file="SuiteWorkload.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Globalization;
using System.Text.Json.Nodes;

using Bifrost.Server.Sdk;
using PostgresDispatchBench;

using static BifrostServerBench.SuiteProgram;

namespace BifrostServerBench;

/// <summary>The state of a run, which is also the input and the result of each step. A workload uses only the optional fields that its schema has.</summary>
internal sealed record SuiteState(int Index, long Value)
{
    public bool? Escalated { get; init; }

    /// <summary>When the timer of the run is due, in Unix milliseconds.</summary>
    public long? Due { get; init; }

    /// <summary>The duration that the timer sleeps. The step before the sleep sets it, because an expression has no clock.</summary>
    public string? Nap { get; init; }

    public long? Signal { get; init; }

    public string? Payload { get; init; }
}

/// <summary>One step that a run must do: the value that it gets, the value that it returns, and its attempts.</summary>
internal readonly record struct StepFact(string Step, long Before, long After, int Attempts = 1);

/// <summary>Everything that one run must leave in the store, from its index alone.</summary>
internal sealed record RunFacts(long Result, params StepFact[] Steps)
{
    public string Status { get; init; } = "Succeeded";

    /// <summary>The steps of the fork arms. They run between the first and the last of <see cref="Steps"/>.</summary>
    public StepFact[] Arms { get; init; } = [];

    public RunFacts? Child { get; init; }

    /// <summary>The step that the engine runs to undo the first one.</summary>
    public StepFact? Undo { get; init; }

    /// <summary>The state that the run has at each node with a handler. The compensation of a step runs at the node of that step.</summary>
    public IEnumerable<(string Node, long Value)> States => Everything.Select(step => (NodeOf(step.Step), step.Before));

    public IEnumerable<StepFact> Everything => [.. Steps, .. Arms, .. Child?.Steps ?? [], .. Undo is { } undo ? [undo] : Array.Empty<StepFact>()];

    public static string NodeOf(string step) => step == "release" ? "reserve" : step;
}

/// <summary>One call of a handler. <paramref name="Site"/> is what the worker process gives to the bodies of its handlers.</summary>
internal sealed record SuiteStep(HandlerAttemptContext Context, string Name, SuiteState State, ISuiteSite Site);

/// <summary>What a handler body needs from its worker process.</summary>
internal interface ISuiteSite
{
    /// <summary>
    /// Takes the time from the entry of the code to the first moment after its last memoized turn, and the number of turns
    /// that ran. The other turns came from the store.
    /// </summary>
    Task TurnsDoneAsync(SuiteStep step, double elapsedMs, int ran);

    /// <summary>Holds a step for <paramref name="holdMs"/>. It does not return for a run whose worker must die.</summary>
    Task HoldAsync(SuiteStep step, int holdMs, CancellationToken cancellationToken);

    /// <summary>Writes the outbox row of an order. A second row for it fails.</summary>
    Task EmitAsync(SuiteStep step, CancellationToken cancellationToken);
}

/// <summary>The work of one entry of CONTRACT.md section 8: its program, its handlers and the facts of each run.</summary>
/// <param name="Program">The published program.</param>
/// <param name="Jobs">The names of the steps, which are the jobs that the worker serves.</param>
/// <param name="Start">The state that the start call gives to a run.</param>
/// <param name="Body">The body of all handlers.</param>
/// <param name="Facts">What a run must leave.</param>
internal sealed record SuiteWorkload(
    SuiteProgram Program,
    string[] Jobs,
    Func<int, SuiteState> Start,
    Func<SuiteStep, CancellationToken, ValueTask<SuiteState>> Body,
    Func<int, RunFacts> Facts)
{
    /// <summary>The index of the first warm-up run. The data of a warm-up run is then never the data of a measured run.</summary>
    public const int WarmBase = 1_000_000;

    public const string Wait = "wait";
    private const string Main = "main";
    private const string Escalation = "escalation";

    /// <summary>The scope of a measured run is this text and its index. A cell of two servers puts the domain of the run before it.</summary>
    public string Measured { get; init; } = SuiteStore.Measured;

    /// <summary>Whether the store has a row for each attempt of a retried step. A server that dies with the attempt writes none, and the next server counts on.</summary>
    public bool StoresAttempts { get; init; } = true;

    /// <summary>The first step after a durable wait.</summary>
    public string? WakeStep { get; init; }

    /// <summary>The table in which the store keeps the wait.</summary>
    public string? WaitTable { get; init; }

    /// <summary>Whether the handler that returned this state was the last one of its run.</summary>
    public Func<string, SuiteState, bool> Ends { get; init; } = (step, _) => step == Jobs[^1];

    public static SuiteWorkload Create(BenchProfile profile, SuiteCell cell, int capacity, int perTenant)
    {
        int attempts = profile.Int("contract.retry.max_attempts");
        int delayMs = profile.Int("contract.retry.delay_ms");
        int faultEvery = profile.Int("contract.retry.fault_every");
        int waitS = profile.Int("session.cell_timeout_s");
        int seed = profile.Int("contract.seed");
        return cell.Entry.Replace("-paced", string.Empty, StringComparison.Ordinal) switch
        {
            "fork4" => ForkJoin(4),
            "fork8" => ForkJoin(8),
            "branch-loop" => BranchLoop(),
            "saga-0" => Saga(attempts, _ => false, _ => false),
            "saga-retry" => Saga(attempts, run => run % faultEvery == 0, _ => false),
            "saga-compensate" => Saga(profile.Int("contract.terminal.max_attempts"), _ => false, run => run % faultEvery == 0),
            "sleep-timers" => Waiting("workflow_timer", "before", "after", Sleep(Wait, "nap", "after"), ["due", "nap"], state => state.Value + 1, run => run + 1),
            "signal-late" or "signal-early" =>
                Waiting("workflow_signal_cursor", "request", "apply", WaitForSignal(Wait, waitS, "signal", "apply"), ["signal"], state => state.Value + state.Signal!.Value, run => run + SignalOf(run)),
            "approval" => Waiting("workflow_approval", "request", "apply", Approval(Wait, waitS, "apply"), [], state => state.Value + 1, run => run + 1),
            "tx-admit-emit" => Order(),
            "noisy-neighbor" => Work(["work"], (_, state) => state.Index),
            "payload-io-matrix" => Work(["step-1", "step-2", "step-3"], (_, state) => state.Value + 1),
            "crash-takeover" => Hold(_ => 2, cell.Int("hold_ms")),
            "cell-crash" => Hold(run => run / cell.Depth % 2 == 0 ? 2 : 1, 0) with { StoresAttempts = false },
            "forward-reply" or "escrow-transfer" or "drained-cutover" => Hold(_ => 1, 0),
            "memo-write" or "memo-replay" => Memo(cell.Int("turns"), cell.Int("result_bytes"), holds: cell.Entry == "memo-replay"),
            _ => throw new ArgumentException($"There is no workload for the entry '{cell.Entry}'."),
        };

        JsonObject Do(string step, string next) => Step(step, next, attempts, delayMs);

        SuiteProgram Publishable(string[] fields, string[] jobs, params (string, string, JsonObject[])[] workflows) => Compile(fields, jobs, capacity, perTenant, workflows);

        SuiteWorkload ForkJoin(int width)
        {
            string[] arms = [.. Enumerable.Range(0, width).Select(arm => $"arm-{arm}")];
            string[] jobs = ["prepare", .. arms, "finalize"];
            var program = Publishable([], jobs, (Main, "prepare",
                [Do("prepare", "fork"), Fork("fork", arms), .. arms.Select(arm => Do(arm, "join")), Join("join", arms, "finalize"), Do("finalize", End)]));
            return new SuiteWorkload(program, jobs, Fresh, Plain((step, state) => step switch
            {
                "prepare" => (long)state.Index * width,
                "finalize" => state.Value + width,
                _ => state.Value + int.Parse(step.AsSpan(4), CultureInfo.InvariantCulture),
            }), run =>
            {
                long start = (long)run * width;
                long sum = (start * width) + (width * (width - 1) / 2);
                return new RunFacts(sum + width, new("prepare", 0, start), new("finalize", sum, sum + width))
                {
                    Arms = [.. arms.Select((arm, a) => new StepFact(arm, start, start + a))],
                };
            });
        }

        SuiteWorkload BranchLoop()
        {
            const int Reviews = 3;
            const int Rounds = 2;
            string[] jobs = ["validate", "process", "review", "audit", "approve"];
            var program = Publishable(["escalated"], jobs,
                (Main, "validate",
                [
                    Do("validate", "route"), Branch("route", Field("state", "escalated"), "reviews", "rounds"),
                    Loop("rounds", Rounds, "process", End), Do("process", "rounds"),
                    Loop("reviews", Reviews, "review", "escalate"), Do("review", "reviews"), Child("escalate", Escalation, End),
                ]),
                (Escalation, "audit", [Do("audit", "approve"), Do("approve", End)]));
            return new SuiteWorkload(program, jobs, run => Fresh(run) with { Escalated = false }, async (step, _) => step.Name == "validate"
                ? step.State with { Value = step.State.Index * 10L, Escalated = step.State.Index % 10 >= 7 }
                : step.State with { Value = step.State.Value + 1 }, run =>
            {
                long value = run * 10L;
                bool escalated = run % 10 >= 7;
                StepFact[] loop = [.. Enumerable.Range(0, escalated ? Reviews : Rounds).Select(turn => new StepFact(escalated ? "review" : "process", value + turn, value + turn + 1))];
                long last = value + loop.Length;
                return new RunFacts(escalated ? last + 2 : last, [new("validate", 0, value), .. loop])
                {
                    Child = escalated ? new RunFacts(last + 2, new("audit", last, last + 1), new("approve", last + 1, last + 2)) : null,
                };
            }) { Ends = (step, state) => step == "approve" || (step == "process" && state.Value == (state.Index * 10L) + Rounds) };
        }

        SuiteWorkload Saga(int chargeAttempts, Func<int, bool> retried, Func<int, bool> compensated)
        {
            string[] jobs = ["reserve", "charge", "fulfill", "release"];
            var program = Publishable([], jobs, (Main, "reserve",
                [Compensated(Do("reserve", "charge"), "release"), Step("charge", "fulfill", chargeAttempts, delayMs), Do("fulfill", End)]));
            return new SuiteWorkload(program, jobs, Fresh, (step, _) =>
            {
                int run = step.State.Index;
                if (step.Name == "charge" && (compensated(run) || (retried(run) && step.Context.Attempt == 1)))
                {
                    throw new InvalidOperationException("The charge was declined.");
                }

                return ValueTask.FromResult(step.State with
                {
                    Value = step.Name switch { "reserve" => 1000L + run, "charge" => 2000L + run, "fulfill" => 3000L + run, _ => -(1000L + run) },
                });
            }, run =>
            {
                if (compensated(run))
                {
                    return new RunFacts(-(1000L + run), new("reserve", 0, 1000L + run), new("charge", 1000L + run, 1000L + run))
                    {
                        Status = "Failed",
                        Undo = new("release", 1000L + run, -(1000L + run)),
                    };
                }

                int chargeAttempts = retried(run) ? 2 : 1;
                return new RunFacts(3000L + run, new("reserve", 0, 1000L + run), new("charge", 1000L + run, 2000L + run, chargeAttempts), new("fulfill", 2000L + run, 3000L + run));
            }) { Ends = (step, _) => step is "fulfill" or "release" };
        }

        SuiteWorkload Waiting(string table, string first, string last, JsonObject wait, string[] fields, Func<SuiteState, long> apply, Func<int, long> result)
        {
            string[] jobs = [first, last];
            return new SuiteWorkload(
                Publishable(fields, jobs, (Main, first, [Do(first, Wait), wait, Do(last, End)])),
                jobs,
                run => Fresh(run) with { Due = fields.Contains("due") ? 0 : null, Nap = fields.Contains("nap") ? Duration(0) : null, Signal = fields.Contains("signal") ? 0 : null },
                (step, _) =>
                {
                    if (step.Name == last)
                    {
                        return ValueTask.FromResult(step.State with { Value = apply(step.State) });
                    }

                    string? nap = step.State.Due is { } due ? Duration(Math.Max(0, due - DateTimeOffset.UtcNow.ToUnixTimeMilliseconds())) : null;
                    return ValueTask.FromResult(step.State with { Value = step.State.Index, Nap = nap });
                },
                run => new RunFacts(result(run), new(first, 0, run), new(last, run, result(run)))) { WakeStep = last, WaitTable = table };
        }

        SuiteWorkload Order()
        {
            string[] jobs = ["process"];
            return new SuiteWorkload(Publishable([], jobs, (Main, "process", [Do("process", End)])), jobs, run => new SuiteState(run, SuiteOutbox.Amount(run)), async (step, cancellationToken) =>
            {
                await step.Site.EmitAsync(step, cancellationToken);
                return step.State;
            }, run => new RunFacts(SuiteOutbox.Amount(run), new StepFact("process", SuiteOutbox.Amount(run), SuiteOutbox.Amount(run))));
        }

        SuiteWorkload Work(string[] jobs, Func<string, SuiteState, long> value)
        {
            int waitMs = cell.Int("handler_delay_ms");
            string kind = cell.Text("payload_kind");
            int bytes = cell.Int("payload_bytes");
            JsonObject[] steps = [.. jobs.Select((job, at) => Do(job, at + 1 < jobs.Length ? jobs[at + 1] : End))];
            return new SuiteWorkload(Publishable(["payload"], jobs, (Main, jobs[0], steps)), jobs, run => Fresh(run) with { Payload = SuitePayload.Create(kind, seed, run, bytes) }, async (step, cancellationToken) =>
            {
                await SuiteDelay.WaitAsync(waitMs, cancellationToken);
                return step.State with { Value = value(step.Name, step.State) };
            }, run =>
            {
                List<StepFact> facts = [];
                foreach (string job in jobs)
                {
                    long before = facts.Count == 0 ? 0 : facts[^1].After;
                    facts.Add(new StepFact(job, before, value(job, new SuiteState(run, before))));
                }

                return new RunFacts(facts[^1].After, [.. facts]);
            });
        }

        SuiteWorkload Hold(Func<int, int> attempts, int holdMs)
        {
            string[] jobs = ["prepare", "hold", "finish"];
            var program = Publishable([], jobs, (Main, "prepare", [Do("prepare", "hold"), Do("hold", "finish"), Do("finish", End)]));
            return new SuiteWorkload(program, jobs, Fresh, async (step, cancellationToken) =>
            {
                if (step.Name == "hold")
                {
                    await step.Site.HoldAsync(step, holdMs, cancellationToken);
                }

                return step.State with { Value = step.Name == "prepare" ? step.State.Index : step.State.Value + 1 };
            }, run => new RunFacts(run + 2, new("prepare", 0, run), new("hold", run, run + 1, attempts(run)), new("finish", run + 1, run + 2)));
        }

        SuiteWorkload Memo(int turns, int resultBytes, bool holds)
        {
            string[] jobs = ["turns"];
            return new SuiteWorkload(Publishable([], jobs, (Main, "turns", [Do("turns", End)])), jobs, Fresh, async (step, cancellationToken) =>
            {
                int run = step.State.Index;
                int ran = 0;
                string[] results = new string[turns];
                long start = Stopwatch.GetTimestamp();
                for (int turn = 0; turn < turns; turn++)
                {
                    int index = turn;
                    results[turn] = await step.Context.RunAsync(
                        TurnKey(turn),
                        _ =>
                        {
                            ran++;
                            return ValueTask.FromResult(TurnPayload(seed, run, index, turns, resultBytes));
                        },
                        cancellationToken: cancellationToken);
                }

                double elapsedMs = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
                if (Enumerable.Range(0, turns).Any(turn => results[turn] != TurnPayload(seed, run, turn, turns, resultBytes)))
                {
                    throw new InvalidOperationException($"A turn of run {run} returned another payload.");
                }

                await step.Site.TurnsDoneAsync(step, elapsedMs, ran);
                if (holds)
                {
                    await step.Site.HoldAsync(step, 0, cancellationToken);
                }

                return step.State with { Value = turns };
            }, run => new RunFacts(turns, new StepFact("turns", 0, turns, holds ? 2 : 1)));
        }
    }

    public static long SignalOf(int run) => 100L + run;

    public static string TurnKey(int turn) => string.Create(CultureInfo.InvariantCulture, $"turn-{turn}");

    public static string TurnPayload(int seed, int run, int turn, int turns, int bytes) => SuitePayload.Create("json", seed, (run * turns) + turn, bytes);

    private static SuiteState Fresh(int run) => new(run, 0);

    private static Func<SuiteStep, CancellationToken, ValueTask<SuiteState>> Plain(Func<string, SuiteState, long> value) =>
        (step, _) => ValueTask.FromResult(step.State with { Value = value(step.Name, step.State) });
}
