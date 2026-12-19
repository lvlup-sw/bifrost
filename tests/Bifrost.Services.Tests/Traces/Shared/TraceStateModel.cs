using System.Text.Json;

namespace Bifrost.Tests.Traces;

/// <summary>What the independent model says a trace must do.</summary>
public sealed record TraceModelResult(string Terminal, long State, bool RolledBack, IReadOnlyList<string> Visits);

/// <summary>
/// A small state model of the trace language. It reads only the data of a trace and its script.
/// It does not reference the product assemblies, so a defect in the code under test cannot hide in it.
/// It states the intended behaviour: where the present code differs, the trace file names the deviation.
/// </summary>
public static class TraceStateModel
{
    private const long Modulus = 1_000_000_007;

    /// <summary>Runs the whole trace and returns the expected terminal outcome, final state and node visits.</summary>
    public static TraceModelResult Run(TraceDocument document)
    {
        var run = new ModelRun(document);
        var (terminal, state) = run.Execute(document.Workflow, document.Initial);
        bool rolledBack = false;
        if (terminal == "Failure" && run.Compensable.Count > 0)
        {
            for (int i = run.Compensable.Count - 1; i >= 0; i--)
            {
                var (workflow, node, sequence) = run.Compensable[i];
                var comp = run.Node(workflow, node).Compensation!;
                run.Visit(workflow, node);
                long request = Eval(comp.Request, state, 0, sequence);
                state = Eval(comp.Apply, state, request, 0);
            }

            rolledBack = true;
        }

        return new TraceModelResult(terminal, state, rolledBack, run.Visits);
    }

    private static long Wrap(long value) => ((value % Modulus) + Modulus) % Modulus;

    private static long Eval(JsonElement e, long s, long r, long q)
    {
        switch (e.ValueKind)
        {
            case JsonValueKind.Number:
                return e.GetInt64();
            case JsonValueKind.String:
                return e.GetString() == "s" ? s : e.GetString() == "r" ? r : q;
            default:
                long a = Eval(e[1], s, r, q);
                long b = Eval(e[2], s, r, q);
                return e[0].GetString() switch
                {
                    "add" => Wrap(a + b),
                    "sub" => Wrap(a - b),
                    _ => Wrap(a * b),
                };
        }
    }

    private static bool Holds(JsonElement e, long s)
    {
        long a = Eval(e[1], s, 0, 0);
        long b = Eval(e[2], s, 0, 0);
        return e[0].GetString() switch
        {
            "lt" => a < b,
            "le" => a <= b,
            "gt" => a > b,
            "ge" => a >= b,
            "eq" => a == b,
            _ => a != b,
        };
    }

    private sealed class ModelRun(TraceDocument document)
    {
        private readonly Dictionary<string, int> scriptCursor = [];
        private int approvalCursor;

        public List<string> Visits { get; } = [];

        public List<(string Workflow, string Node, long Sequence)> Compensable { get; } = [];

        public TraceNode Node(string workflow, string node) =>
            document.Workflows.Single(w => w.Name == workflow).Nodes.Single(n => n.Key == node);

        public void Visit(string workflow, string node)
        {
            string label = workflow + "." + node;
            if (Visits.Count == 0 || Visits[^1] != label)
            {
                Visits.Add(label);
            }
        }

        public (string Terminal, long State) Execute(string workflow, long state)
        {
            var definition = document.Workflows.Single(w => w.Name == workflow);
            string? current = definition.Entry;
            var loops = new Dictionary<string, int>();
            while (current is not null)
            {
                var node = definition.Nodes.Single(n => n.Key == current);
                switch (node.Kind)
                {
                    case "end":
                        return ("Success", state);

                    case "step":
                        Visit(workflow, node.Key);
                        state = Eval(node.Expr!.Value, state, 0, 0);
                        current = node.Next;
                        break;

                    case "branch":
                        Visit(workflow, node.Key);
                        current = node.Otherwise;
                        foreach (var branchCase in node.Cases)
                        {
                            if (Holds(branchCase.Guard, state))
                            {
                                current = branchCase.Next;
                                break;
                            }
                        }

                        break;

                    case "loop":
                        int count = loops.GetValueOrDefault(node.Key);
                        if (count < node.Max)
                        {
                            Visit(workflow, node.Key);
                        }

                        if (count < node.Max && Holds(node.Guard!.Value, state))
                        {
                            loops[node.Key] = count + 1;
                            current = node.Body;
                        }
                        else
                        {
                            loops[node.Key] = 0;
                            current = node.Exit;
                        }

                        break;

                    case "dispatch":
                        var outcome = Dispatch(workflow, node, ref state);
                        if (outcome.Terminal is not null)
                        {
                            return (outcome.Terminal, state);
                        }

                        current = outcome.Next;
                        break;

                    case "approval":
                        string decision = document.Approvals[approvalCursor++];
                        current = decision == "approved" ? node.Approved : node.Rejected;
                        break;

                    case "subworkflow":
                        Visit(workflow, node.Key);
                        long childInput = Eval(node.Input!.Value, state, 0, 0);
                        var (childTerminal, childState) = Execute(node.Child!, childInput);
                        if (childTerminal != "Success")
                        {
                            return (childTerminal, state);
                        }

                        Visit(workflow, node.Key);
                        state = Eval(node.Completion!.Value, state, childState, 0);
                        current = node.Next;
                        break;

                    case "sleep":
                        Visit(workflow, node.Key);
                        current = node.Next;
                        break;

                    case "signal":
                        Visit(workflow, node.Key);
                        string signal = document.Signals[node.Key];
                        if (signal.StartsWith("deliver:", StringComparison.Ordinal))
                        {
                            long payload = long.Parse(signal.AsSpan(8), System.Globalization.CultureInfo.InvariantCulture);
                            state = node.OnSignal?.Expr is { } onSignal ? Eval(onSignal, state, payload, 0) : state;
                            current = node.OnSignal?.Next;
                        }
                        else
                        {
                            state = node.OnTimeout?.Expr is { } onTimeout ? Eval(onTimeout, state, 0, 0) : state;
                            current = node.OnTimeout?.Next;
                        }

                        break;

                    case "fork":
                        var armStates = new List<long>();
                        string join = node.Next!;
                        foreach (string arm in node.Arms)
                        {
                            var armRun = ExecuteFrom(workflow, arm, state, join);
                            if (armRun.Terminal != "Success")
                            {
                                return (armRun.Terminal, state);
                            }

                            armStates.Add(armRun.State);
                        }

                        var joinNode = definition.Nodes.Single(n => n.Key == join);
                        Visit(workflow, joinNode.Key);
                        long sum = armStates.Aggregate(0L, (acc, v) => (acc + v) % Modulus);
                        state = joinNode.Merge == "seed-plus-sum" ? (state + sum) % Modulus : sum;
                        current = joinNode.Next;
                        break;

                    case "firstchild":
                        state = FirstChild(workflow, node, state);
                        current = node.Next;
                        break;

                    default:
                        throw new InvalidOperationException($"The model does not know '{node.Kind}'.");
                }
            }

            return ("Success", state);
        }

        private (string Terminal, long State) ExecuteFrom(string workflow, string entry, long state, string stopAt)
        {
            var definition = document.Workflows.Single(w => w.Name == workflow);
            string? current = entry;
            while (current is not null && current != stopAt)
            {
                var node = definition.Nodes.Single(n => n.Key == current);
                switch (node.Kind)
                {
                    case "step":
                        Visit(workflow, node.Key);
                        state = Eval(node.Expr!.Value, state, 0, 0);
                        current = node.Next;
                        break;
                    case "dispatch":
                        var outcome = Dispatch(workflow, node, ref state);
                        if (outcome.Terminal is not null)
                        {
                            return (outcome.Terminal, state);
                        }

                        current = outcome.Next;
                        break;
                    default:
                        throw new InvalidOperationException($"The model does not run '{node.Kind}' inside a fork arm.");
                }
            }

            return ("Success", state);
        }

        private (string? Terminal, string? Next) Dispatch(string workflow, TraceNode node, ref long state)
        {
            Visit(workflow, node.Key);
            if (node.Deadline == "expired")
            {
                return Route(node.Failure, "Failure", ref state);
            }

            string[] script = document.Script[node.Key];
            int attempts = node.Retry ?? 1;
            long request = Eval(node.Expr!.Value, state, 0, 0);
            int cursor = scriptCursor.GetValueOrDefault(node.Key);
            string outcome = "fail";
            for (int attempt = 1; attempt <= attempts; attempt++)
            {
                outcome = script[cursor++];
                if (outcome != "fail")
                {
                    break;
                }
            }

            scriptCursor[node.Key] = cursor;

            switch (outcome)
            {
                case "ok":
                    long result = Wrap(request + node.Add);
                    if (node.Compensation is not null)
                    {
                        Compensable.Add((workflow, node.Key, Compensable.Count + 1));
                    }

                    state = node.Success?.Expr is { } success ? Eval(success, state, result, 0) : state;
                    return (null, node.Success?.Next);
                case "cancel":
                    return Route(node.Cancelled, "Cancelled", ref state);
                case "supersede":
                    return Route(node.Superseded, "Superseded", ref state);
                case "review":
                    return Route(node.Review, "ReviewRequired", ref state);
                default:
                    return Route(node.Failure, "Failure", ref state);
            }
        }

        private static (string? Terminal, string? Next) Route(TraceEdge? edge, string terminal, ref long state)
        {
            if (edge?.Expr is { } expr)
            {
                state = Eval(expr, state, 0, 0);
            }

            return edge?.Next is { } next ? (null, next) : (terminal, null);
        }

        private long FirstChild(string workflow, TraceNode node, long state)
        {
            var active = new List<(string Key, int Gate, int Order, long Result)>();
            int order = 0;
            while (true)
            {
                Visit(workflow, node.Key);
                var row = node.Selection.FirstOrDefault(r => r.When == state) ?? node.Selection.First(r => r.When is null);
                if (row.Complete)
                {
                    return state;
                }

                foreach (var start in row.Starts)
                {
                    var (_, childState) = Execute(node.Child!, start.Input);
                    active.Add((start.Key, document.Gates.GetValueOrDefault(start.Input.ToString(System.Globalization.CultureInfo.InvariantCulture)), order++, childState));
                }

                var winner = active
                    .Where(a => row.Eligible.Contains(a.Key))
                    .OrderBy(a => a.Gate)
                    .ThenBy(a => a.Order)
                    .First();
                active.Remove(winner);
                state = Eval(node.Completion!.Value, state, winner.Result, 0);
            }
        }
    }
}
