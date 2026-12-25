using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Tests.Traces;

/// <summary>A deliberate fault for a broken-control test.</summary>
public enum TraceMutation
{
    /// <summary>No fault.</summary>
    None,

    /// <summary>Every branch and loop guard answers the opposite.</summary>
    FlipGuards,
}

/// <summary>
/// Interprets the bindings of a compiled trace program from the data of the trace and records each call by id.
/// Both hosts use it, so a replay differs between hosts only in how the host walks the graph.
/// </summary>
public sealed class TraceBindings : IContinuationBindings
{
    private readonly Dictionary<(string Workflow, string Node), TraceNode> nodes = [];
    private readonly ConcurrentQueue<string> calls = new();
    private readonly Func<DateTimeOffset> now;
    private readonly Lock foldGate = new();
    private readonly List<(int Count, TaskCompletionSource Signal)> foldWaiters = [];
    private int folds;

    /// <summary>A deliberate fault that the broken-control tests inject into guard evaluation. None in a real replay.</summary>
    public TraceMutation Mutation { get; init; }

    /// <summary>Creates the bindings of a trace. <paramref name="now"/> is the instant that a deadline is measured from.</summary>
    public TraceBindings(TraceDocument document, Func<DateTimeOffset> now)
    {
        this.now = now;
        foreach (var workflow in document.Workflows)
        {
            foreach (var node in workflow.Nodes)
            {
                this.nodes[(workflow.Name, node.Key)] = node;
            }
        }
    }

    /// <summary>The binding ids in call order.</summary>
    public IReadOnlyCollection<string> Calls => this.calls.ToArray();

    /// <summary>Completes when the fold binding of a first-child wait has run <paramref name="count"/> times.</summary>
    public Task WhenFoldsAsync(int count, CancellationToken cancellationToken)
    {
        TaskCompletionSource signal;
        lock (this.foldGate)
        {
            if (this.folds >= count)
            {
                return Task.CompletedTask;
            }

            signal = new(TaskCreationOptions.RunContinuationsAsynchronously);
            this.foldWaiters.Add((count, signal));
        }

        return signal.Task.WaitAsync(cancellationToken);
    }

    /// <summary>
    /// Records a call that another evaluator made for a binding of this trace, as if these bindings had made it.
    /// A replay in portable form uses it, where the expressions of the program do the work of these bindings.
    /// </summary>
    public void Observe(string id)
    {
        this.calls.Enqueue(id);
        if (id.EndsWith(".fold", StringComparison.Ordinal))
        {
            this.NoteFold();
        }
    }

    /// <inheritdoc />
    public JsonElement Invoke(BindingReference binding, ImmutableArray<JsonElement> arguments) =>
        this.Evaluate(binding, arguments, this.now());

    /// <summary>Evaluates a binding for a given instant.</summary>
    public JsonElement Evaluate(BindingReference binding, ImmutableArray<JsonElement> arguments, DateTimeOffset instant)
    {
        this.calls.Enqueue(binding.Id);
        string[] parts = binding.Id.Split('.');
        var node = this.nodes[(parts[1], parts[2])];
        string role = parts[3];
        long s = arguments.Length > 0 && arguments[0].ValueKind == JsonValueKind.Number ? arguments[0].GetInt64() : 0;
        switch (role)
        {
            case "step":
            case "request":
                return Number(TraceEval.Number(node.Expr!.Value, s));
            case "input":
                return Number(TraceEval.Number(node.Input!.Value, s));
            case "deadline":
                var deadline = node.Deadline == "expired" ? instant.AddMinutes(-1) : instant.AddDays(1);
                return JsonSerializer.SerializeToElement(deadline);
            case "operation":
                return JsonSerializer.SerializeToElement(node.Operation);
            case "success":
                return Number(Reduce(node.Success, s, arguments[1].GetInt64()));
            case "failure":
                return Number(Reduce(node.Failure, s, 0));
            case "cancelled":
                return Number(Reduce(node.Cancelled, s, 0));
            case "superseded":
                return Number(Reduce(node.Superseded, s, 0));
            case "review":
                return Number(Reduce(node.Review, s, 0));
            case "duration":
                return JsonSerializer.SerializeToElement("00:00:00");
            case "signaled":
                return Number(Reduce(node.OnSignal, s, arguments[1].GetInt64()));
            case "timedout":
                return Number(Reduce(node.OnTimeout, s, 0));
            case "guard":
                return JsonSerializer.SerializeToElement(this.Guarded(TraceEval.Truth(node.Guard!.Value, s)));
            case "merge":
                long sum = 0;
                foreach (var arm in arguments[1].EnumerateArray())
                {
                    sum = (sum + arm.GetProperty("state").GetInt64()) % TraceEval.Modulus;
                }

                return Number(node.Merge == "seed-plus-sum" ? (s + sum) % TraceEval.Modulus : sum);
            case "completion":
                return Number(TraceEval.Number(node.Completion!.Value, s, arguments[1].GetInt64()));
            case "undo-request":
                long sequence = arguments[1].GetProperty("sequence").GetInt64();
                return Number(TraceEval.Number(node.Compensation!.Request, s, 0, sequence));
            case "undo-apply":
                return Number(TraceEval.Number(node.Compensation!.Apply, s, arguments[1].GetInt64()));
            case "select":
                return Select(node, s);
            case "fold":
                long child = arguments[1].GetProperty("state").GetInt64();
                var folded = Number(TraceEval.Number(node.Completion!.Value, s, child));
                this.NoteFold();
                return folded;
            default:
                if (role.StartsWith("case", StringComparison.Ordinal))
                {
                    int index = int.Parse(role.AsSpan(4), System.Globalization.CultureInfo.InvariantCulture);
                    return JsonSerializer.SerializeToElement(this.Guarded(TraceEval.Truth(node.Cases[index].Guard, s)));
                }

                throw new InvalidOperationException($"Unknown binding role '{role}'.");
        }
    }

    private bool Guarded(bool truth) => this.Mutation == TraceMutation.FlipGuards ? !truth : truth;

    private static long Reduce(TraceEdge? edge, long s, long r) =>
        edge?.Expr is { } expr ? TraceEval.Number(expr, s, r) : s;

    private static JsonElement Number(long value) => JsonSerializer.SerializeToElement(value);

    private static JsonElement Select(TraceNode node, long s)
    {
        var row = node.Selection.FirstOrDefault(r => r.When == s) ?? node.Selection.First(r => r.When is null);
        var plan = new Dictionary<string, object>
        {
            ["starts"] = row.Starts.Select(start => new Dictionary<string, object> { ["key"] = start.Key, ["input"] = start.Input }).ToArray(),
            ["eligible"] = row.Eligible,
            ["complete"] = row.Complete,
        };
        return JsonSerializer.SerializeToElement(plan);
    }

    private void NoteFold()
    {
        lock (this.foldGate)
        {
            this.folds++;
            foreach (var waiter in this.foldWaiters.Where(w => w.Count <= this.folds).ToArray())
            {
                this.foldWaiters.Remove(waiter);
                waiter.Signal.TrySetResult();
            }
        }
    }
}
