using System.Text.Json;

namespace Bifrost.Tests.Traces;

/// <summary>
/// The authoring side of the corpus. It writes the program and the script of every trace.
/// The corpus file <c>golden-traces.json</c> is the source of truth: a capture run adds what the code did, and the
/// replay tests read only that file. Generated histories take their script from a seed that the file records.
/// </summary>
public static class TraceCatalog
{
    private const string Local = "local";
    private const string Planner = "planner";

    /// <summary>Every trace of the corpus, without recorded behaviour.</summary>
    public static IReadOnlyList<TraceDocument> All()
    {
        var list = new List<TraceDocument>
        {
            StepEnd(),
            BranchCase(),
            BranchOtherwise(),
            LoopGuardExit(),
            LoopMaxExit(),
            DispatchSuccess(),
            DispatchFailureRouted(),
            DispatchFailureUnhandled(),
            DispatchFailureTerminalReducer(),
            DispatchOutcomeEdge("cancelled", "cancel"),
            DispatchOutcomeEdge("superseded", "supersede"),
            DispatchOutcomeTerminal("cancelled", "cancel"),
            DispatchOutcomeTerminal("superseded", "supersede"),
            DispatchOutcomeTerminal("review", "review"),
            DispatchRetryKeys(),
            DispatchRetryExhausted(),
            DispatchRetryLongKey(),
            DispatchExpiredRouted(),
            DispatchExpiredChain(3, "dispatch-expired-chain-3"),
            DispatchExpiredChain(66, "dispatch-expired-chain-limit"),
            Approval("approved"),
            Approval("rejected"),
            Approval("timeout"),
            SleepStep(),
            SignalDelivered(),
            SignalTimeout(),
            ForkJoin(),
            ForkArmFailureRollback(),
            SagaReverseCompensation(),
            LoopCompensationMultiVisit(),
            SubworkflowCall(),
            SubworkflowChildFailure(),
            FirstChildSelection(),
        };
        for (long seed = 1; seed <= 6; seed++)
        {
            list.Add(GeneratedSaga(seed));
            list.Add(GeneratedChain(seed));
        }

        return list;
    }

    private static JsonElement X(string json)
    {
        using var document = JsonDocument.Parse(json);
        return document.RootElement.Clone();
    }

    private static JsonElement Append(int digit) => X($"[\"add\",[\"mul\",\"s\",10],{digit}]");

    private static TraceNode Step(string key, int digit, string? next) =>
        new() { Key = key, Kind = "step", Expr = Append(digit), Next = next };

    private static TraceNode End(string key) => new() { Key = key, Kind = "end" };

    private static TraceNode Dispatch(
        string key,
        string? onSuccess,
        TraceEdge? failure = null,
        string deadline = "far",
        long add = 0,
        int? retry = null,
        string? operation = null,
        TraceCompensation? compensation = null,
        string request = "\"s\"",
        string success = "[\"add\",[\"mul\",\"s\",10],\"r\"]") => new()
    {
        Key = key,
        Kind = "dispatch",
        Expr = X(request),
        Deadline = deadline,
        Add = add,
        Retry = retry,
        Operation = operation,
        Compensation = compensation,
        Success = new TraceEdge { Expr = X(success), Next = onSuccess },
        Failure = failure,
    };

    private static TraceEdge Route(int digit, string? next) => new() { Expr = Append(digit), Next = next };

    private static TraceDocument Doc(string name, string description, long initial, string[] hosts, params TraceNode[] nodes) => new()
    {
        Name = name,
        Description = description,
        Hosts = hosts,
        Initial = initial,
        Workflows = [new TraceWorkflow { Name = "main", Entry = nodes[0].Key, Nodes = nodes }],
    };

    private static TraceDocument WithScript(TraceDocument document, params (string Node, string[] Outcomes)[] script) =>
        document with { Script = script.ToDictionary(s => s.Node, s => s.Outcomes) };

    private static TraceDocument StepEnd() => Doc(
        "step-end", "Two steps then an end node. The state records each step.", 1, [Local, Planner],
        Step("a", 2, "b"), Step("b", 3, "done"), End("done"));

    private static TraceDocument BranchCase() => Doc(
        "branch-case", "The second case matches. The first matching case wins, in declaration order.", 5, [Local, Planner],
        new TraceNode
        {
            Key = "pick",
            Kind = "branch",
            Cases =
            [
                new TraceCase { Guard = X("[\"lt\",\"s\",3]"), Next = "x" },
                new TraceCase { Guard = X("[\"lt\",\"s\",9]"), Next = "y" },
            ],
            Otherwise = "z",
        },
        Step("x", 1, "done"), Step("y", 2, "done"), Step("z", 3, "done"), End("done"));

    private static TraceDocument BranchOtherwise() => Doc(
        "branch-otherwise", "No case matches, so the fallback edge is taken.", 50, [Local, Planner],
        new TraceNode
        {
            Key = "pick",
            Kind = "branch",
            Cases =
            [
                new TraceCase { Guard = X("[\"lt\",\"s\",3]"), Next = "x" },
                new TraceCase { Guard = X("[\"lt\",\"s\",9]"), Next = "y" },
            ],
            Otherwise = "z",
        },
        Step("x", 1, "done"), Step("y", 2, "done"), Step("z", 3, "done"), End("done"));

    private static TraceDocument LoopGuardExit() => Doc(
        "loop-guard-exit", "The guard turns false before the iteration limit, so the loop exits on its guard.", 1, [Local, Planner],
        new TraceNode { Key = "again", Kind = "loop", Max = 9, Guard = X("[\"lt\",\"s\",1000]"), Body = "body", Exit = "after" },
        Step("body", 2, "again"), Step("after", 9, "done"), End("done"));

    private static TraceDocument LoopMaxExit() => Doc(
        "loop-max-exit", "The guard stays true, so the loop exits at its iteration limit and the counter resets.", 1, [Local, Planner],
        new TraceNode { Key = "again", Kind = "loop", Max = 3, Guard = X("[\"lt\",0,1]"), Body = "body", Exit = "after" },
        Step("body", 2, "again"), Step("after", 9, "done"), End("done"));

    private static TraceDocument DispatchSuccess() => WithScript(Doc(
        "dispatch-success", "A dispatch succeeds. The reducer folds the job result into the state.", 3, [Local, Planner],
        Dispatch("d", "done", add: 5, success: "[\"add\",[\"mul\",\"s\",100],\"r\"]"), End("done")),
        ("d", ["ok"]));

    private static TraceDocument DispatchFailureRouted() => WithScript(Doc(
        "dispatch-failure-routed", "A failed job takes the failure edge, reduces the state and continues.", 3, [Local, Planner],
        Dispatch("d", "done", failure: Route(7, "recover")), Step("recover", 1, "done"), End("done")),
        ("d", ["fail"]));

    private static TraceDocument DispatchFailureUnhandled() => WithScript(Doc(
        "dispatch-failure-unhandled", "A failed job with no failure edge ends the run as failed and keeps the state.", 3, [Local, Planner],
        Dispatch("d", "done"), End("done")),
        ("d", ["fail"]));

    private static TraceDocument DispatchFailureTerminalReducer() => WithScript(Doc(
        "dispatch-failure-terminal-reducer", "A failure edge that reduces the state but has no target ends the run as failed with the reduced state.", 3, [Local, Planner],
        Dispatch("d", "done", failure: Route(4, null)), End("done")),
        ("d", ["fail"]));

    private static TraceDocument DispatchOutcomeEdge(string edge, string outcome)
    {
        var routed = Route(edge.Length % 9 + 1, "recover");
        var node = edge switch
        {
            "cancelled" => Dispatch("d", "done") with { Cancelled = routed },
            _ => Dispatch("d", "done") with { Superseded = routed },
        };
        return WithScript(Doc(
            "dispatch-" + edge + "-routed", $"The job outcome '{outcome}' takes its own edge and continues.", 3, [Planner],
            node, Step("recover", 1, "done"), End("done")),
            ("d", [outcome]));
    }

    private static TraceDocument DispatchOutcomeTerminal(string edge, string outcome) => WithScript(Doc(
        "dispatch-" + edge + "-terminal", $"The job outcome '{outcome}' has no routed edge, so the run ends with that outcome. A routed failure edge beside it is not taken.", 3, [Planner],
        Dispatch("d", "done", failure: Route(5, "recover")), Step("recover", 1, "done"), End("done")),
        ("d", [outcome]));

    private static TraceDocument DispatchRetryKeys() => WithScript(Doc(
        "dispatch-retry-keys", "Two attempts fail and the third succeeds. Each retry key is the operation key plus an attempt suffix.", 3, [Local],
        Dispatch("d", "done", retry: 3, operation: "order-100"), End("done")),
        ("d", ["fail", "fail", "ok"]));

    private static TraceDocument DispatchRetryExhausted() => WithScript(Doc(
        "dispatch-retry-exhausted", "Every attempt fails, so the failure edge is taken after the last attempt.", 3, [Local],
        Dispatch("d", "done", failure: Route(6, "recover"), retry: 2, operation: "order-200"), Step("recover", 1, "done"), End("done")),
        ("d", ["fail", "fail"]));

    private static TraceDocument DispatchRetryLongKey() => WithScript(Doc(
        "dispatch-retry-long-key", "An operation key near the identifier limit keeps a prefix, a digest and the attempt suffix.", 3, [Local],
        Dispatch("d", "done", retry: 2, operation: new string('k', 124)), End("done")),
        ("d", ["fail", "ok"]));

    private static TraceDocument DispatchExpiredRouted() => WithScript(Doc(
        "dispatch-expired-routed", "A dispatch whose deadline has passed never runs its job. It folds into its failure edge.", 3, [Local, Planner],
        Dispatch("d", "done", failure: Route(8, "recover"), deadline: "expired"), Step("recover", 1, "done"), End("done")),
        ("d", ["ok"]));

    private static TraceDocument DispatchExpiredChain(int length, string name)
    {
        var nodes = new List<TraceNode>();
        for (int i = 0; i < length; i++)
        {
            string next = i + 1 < length ? "d" + (i + 1) : "recover";
            nodes.Add(Dispatch("d" + i, "done", failure: Route(i % 9 + 1, next), deadline: "expired"));
        }

        nodes.Add(Step("recover", 1, "done"));
        nodes.Add(End("done"));
        return Doc(
            name, $"{length} dispatches in a row have an expired deadline. The planner folds them in one transition up to its hop limit.", 1, [Planner],
            [.. nodes]) with { Script = Enumerable.Range(0, length).ToDictionary(i => "d" + i, _ => new[] { "ok" }) };
    }

    private static TraceDocument Approval(string decision) => Doc(
        "approval-" + decision, $"An approval node that gets the decision '{decision}'. A timeout takes the rejected edge.", 4, [Local],
        new TraceNode { Key = "gate", Kind = "approval", Approved = "yes", Rejected = "no" },
        Step("yes", 1, "done"), Step("no", 2, "done"), End("done")) with { Approvals = [decision] };

    private static TraceDocument SleepStep() => Doc(
        "sleep-step", "A sleep node with a zero duration passes the state through to its successor.", 6, [Local],
        Step("a", 1, "nap"),
        new TraceNode { Key = "nap", Kind = "sleep", Next = "b" },
        Step("b", 2, "done"), End("done"));

    private static TraceDocument SignalDelivered() => Doc(
        "signal-delivered", "A signal that arrived before the wait is consumed from the buffer and its payload reaches the reducer.", 3, [Local],
        new TraceNode
        {
            Key = "wait",
            Kind = "signal",
            SignalName = "go",
            TimeoutSeconds = 60,
            OnSignal = new TraceEdge { Expr = X("[\"add\",[\"mul\",\"s\",100],\"r\"]"), Next = "yes" },
            OnTimeout = Route(9, "no"),
        },
        Step("yes", 1, "done"), Step("no", 2, "done"), End("done")) with { Signals = new() { ["wait"] = "deliver:7" } };

    private static TraceDocument SignalTimeout() => Doc(
        "signal-timeout", "No signal arrives, so the wait times out on a clock that the test moves, and the timeout edge is taken.", 3, [Local],
        new TraceNode
        {
            Key = "wait",
            Kind = "signal",
            SignalName = "go",
            TimeoutSeconds = 60,
            OnSignal = new TraceEdge { Expr = X("[\"add\",[\"mul\",\"s\",100],\"r\"]"), Next = "yes" },
            OnTimeout = Route(9, "no"),
        },
        Step("yes", 1, "done"), Step("no", 2, "done"), End("done")) with { Signals = new() { ["wait"] = "timeout" } };

    private static TraceDocument ForkJoin() => WithScript(Doc(
        "fork-join-sum", "Two arms run at the same time and the join merges their states by sum.", 5, [Local],
        new TraceNode { Key = "split", Kind = "fork", Arms = ["left", "right"], Next = "meet" },
        Step("left", 1, "meet"),
        Dispatch("right", "meet", add: 1, success: "\"r\""),
        new TraceNode { Key = "meet", Kind = "join", Sources = ["left", "right"], Merge = "sum", Next = "done" },
        End("done")) with { Unordered = true },
        ("right", ["ok"]));

    private static TraceDocument ForkArmFailureRollback() => WithScript(Doc(
        "fork-arm-failure-rollback", "An arm fails with no failure edge. The run fails with the state from before the fork, then the earlier visit is rolled back.", 2, [Local],
        Dispatch(
            "reserve",
            "split",
            add: 10,
            compensation: new TraceCompensation { Request = X("[\"add\",\"s\",\"q\"]"), Apply = X("[\"add\",[\"mul\",\"s\",10],\"r\"]") },
            success: "[\"add\",\"s\",\"r\"]"),
        new TraceNode { Key = "split", Kind = "fork", Arms = ["left", "right"], Next = "meet" },
        Step("left", 1, "meet"),
        Dispatch("right", "meet"),
        new TraceNode { Key = "meet", Kind = "join", Sources = ["left", "right"], Merge = "sum", Next = "done" },
        End("done")) with { Unordered = true },
        ("reserve", ["ok"]), ("right", ["fail"]));

    private static TraceCompensation Undo() => new()
    {
        Request = X("[\"add\",[\"mul\",\"s\",0],\"q\"]"),
        Apply = X("[\"add\",[\"mul\",\"s\",10],\"r\"]"),
    };

    private static TraceDocument SagaReverseCompensation() => WithScript(Doc(
        "saga-reverse-compensation", "Three compensable steps, the third fails. The first two are compensated in reverse order of their visits.", 1, [Local],
        Dispatch("one", "two", compensation: Undo(), success: "[\"add\",[\"mul\",\"s\",10],1]"),
        Dispatch("two", "three", compensation: Undo(), success: "[\"add\",[\"mul\",\"s\",10],2]"),
        Dispatch("three", "done"),
        End("done")),
        ("one", ["ok"]), ("two", ["ok"]), ("three", ["fail"]));

    private static TraceDocument LoopCompensationMultiVisit() => WithScript(Doc(
        "loop-compensation-multi-visit", "A compensable dispatch inside a loop is visited twice and then a later job fails. Each visit is compensated, newest first.", 1, [Local],
        new TraceNode { Key = "again", Kind = "loop", Max = 2, Guard = X("[\"lt\",0,1]"), Body = "charge", Exit = "boom" },
        Dispatch("charge", "again", compensation: Undo(), success: "[\"add\",[\"mul\",\"s\",10],5]"),
        Dispatch("boom", "done"),
        End("done")),
        ("charge", ["ok", "ok"]), ("boom", ["fail"]));

    private static TraceDocument SubworkflowCall()
    {
        var child = new TraceWorkflow { Name = "child", Entry = "c1", Nodes = [Step("c1", 1, "cend"), End("cend")] };
        var parent = new TraceWorkflow
        {
            Name = "main",
            Entry = "call",
            Nodes =
            [
                new TraceNode
                {
                    Key = "call",
                    Kind = "subworkflow",
                    Child = "child",
                    Input = X("\"s\""),
                    Completion = X("[\"add\",[\"mul\",\"s\",100],\"r\"]"),
                    Next = "after",
                },
                Step("after", 1, "done"),
                End("done"),
            ],
        };
        return new TraceDocument
        {
            Name = "subworkflow-call",
            Description = "A parent calls a child and folds the child state back. It guards the fix of defect B-7, where the local runner stopped the parent at the call.",
            Hosts = [Local],
            Initial = 1,
            Workflows = [child, parent],
        };
    }

    private static TraceDocument SubworkflowChildFailure()
    {
        var child = new TraceWorkflow { Name = "child", Entry = "c1", Nodes = [Dispatch("c1", "cend"), End("cend")] };
        var parent = new TraceWorkflow
        {
            Name = "main",
            Entry = "call",
            Nodes =
            [
                new TraceNode
                {
                    Key = "call",
                    Kind = "subworkflow",
                    Child = "child",
                    Input = X("\"s\""),
                    Completion = X("[\"add\",[\"mul\",\"s\",100],\"r\"]"),
                    Next = "after",
                },
                Step("after", 1, "done"),
                End("done"),
            ],
        };
        return new TraceDocument
        {
            Name = "subworkflow-child-failure",
            Description = "A child fails with no failure edge. The parent fails with the state from before the call.",
            Hosts = [Local],
            Initial = 4,
            Workflows = [child, parent],
            Script = new() { ["c1"] = ["fail"] },
        };
    }

    private static TraceDocument FirstChildSelection()
    {
        var child = new TraceWorkflow
        {
            Name = "item",
            Entry = "run",
            Nodes = [Dispatch("run", "fin", success: "\"r\""), End("fin")],
        };
        TraceSelectionRow Row(long? when, string[] eligible, params TraceStart[] starts) => new() { When = when, Eligible = eligible, Starts = starts };
        var parent = new TraceWorkflow
        {
            Name = "main",
            Entry = "collect",
            Nodes =
            [
                new TraceNode
                {
                    Key = "collect",
                    Kind = "firstchild",
                    Child = "item",
                    Limit = 2,
                    Completion = X("[\"add\",[\"mul\",\"s\",10],\"r\"]"),
                    Next = "done",
                    Selection =
                    [
                        Row(0, ["A", "B"], new TraceStart("A", 1), new TraceStart("B", 2)),
                        Row(2, ["A", "C"], new TraceStart("C", 3)),
                        Row(23, ["A", "D"], new TraceStart("D", 4)),
                        Row(21, ["C", "D"], new TraceStart("D", 4)),
                        Row(234, ["A"]),
                        Row(null, [], []) with { Complete = true },
                    ],
                },
                End("done"),
            ],
        };
        return new TraceDocument
        {
            Name = "first-child-selection",
            Description = "A parent keeps at most two children open, picks the first eligible one to finish, and folds it. Child A is held until three folds ran.",
            Hosts = [Local],
            Initial = 0,
            Workflows = [child, parent],
            Script = new() { ["run"] = ["ok", "ok", "ok", "ok"] },
            Gates = new() { ["1"] = 3 },
            Unordered = true,
        };
    }

    private static Func<long, long> Rng(long seed)
    {
        ulong state = (ulong)seed * 0x9E3779B97F4A7C15UL + 1;
        return bound =>
        {
            state += 0x9E3779B97F4A7C15UL;
            ulong z = state;
            z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
            z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
            z ^= z >> 31;
            return (long)(z % (ulong)bound);
        };
    }

    private static TraceDocument GeneratedSaga(long seed)
    {
        var next = Rng(seed);
        var nodes = new List<TraceNode>();
        var script = new Dictionary<string, string[]>();
        for (int i = 0; i < 4; i++)
        {
            string key = "s" + i;
            int digit = i + 1;
            nodes.Add(Dispatch(
                key,
                i + 1 < 4 ? "s" + (i + 1) : "done",
                retry: 2,
                compensation: Undo(),
                success: $"[\"add\",[\"mul\",\"s\",10],{digit}]"));
            script[key] = [.. Enumerable.Range(0, 2).Select(_ => next(3) == 0 ? "fail" : "ok")];
        }

        nodes.Add(End("done"));
        return Doc(
            $"generated-saga-{seed}", "A chain of four compensable dispatches with two attempts each and a seeded script.", 1 + next(8), [Local],
            [.. nodes]) with { Seed = seed, Script = script };
    }

    private static TraceDocument GeneratedChain(long seed)
    {
        var next = Rng(seed + 1000);
        var nodes = new List<TraceNode>();
        var script = new Dictionary<string, string[]>();
        for (int i = 0; i < 5; i++)
        {
            string key = "c" + i;
            string following = i + 1 < 5 ? "c" + (i + 1) : "done";
            nodes.Add(Dispatch(
                key,
                following,
                failure: next(2) == 0 ? Route((int)(i + 1), following) : null,
                add: next(5),
                success: $"[\"add\",[\"mul\",\"s\",10],{(i % 8) + 1}]"));
            script[key] = [next(3) == 0 ? "fail" : "ok"];
        }

        nodes.Add(End("done"));
        return Doc(
            $"generated-chain-{seed}", "A chain of five dispatches with random failure routing and a seeded script.", 1 + next(8), [Local, Planner],
            [.. nodes]) with { Seed = seed, Script = script };
    }
}
