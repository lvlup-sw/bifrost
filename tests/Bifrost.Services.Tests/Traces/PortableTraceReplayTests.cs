using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Tests.Traces;

namespace Bifrost.Services.Tests.Traces;

/// <summary>
/// Replays the golden traces as format 4 programs on the local runner (task 2.6, DR-3, DR-4). The golden entries of the corpus hold
/// what the legacy catalog of each trace did. The same trace in portable form must do the same: the same terminal
/// outcome, state, operation keys, rollback and order of function calls. The two forms differ only in how a function
/// position is evaluated.
/// </summary>
public sealed class PortableTraceReplayTests
{
    private const string Host = "local";

    /// <summary>The corpus of the local host, loaded from the embedded files.</summary>
    public static IEnumerable<Func<TraceDocument>> LocalTraces() =>
        TraceFiles.LoadAll(typeof(PortableTraceReplayTests).Assembly)
            .Where(trace => trace.Hosts.Contains(Host))
            .Select<TraceDocument, Func<TraceDocument>>(trace => () => trace);

    /// <summary>The portable form of a trace does what the golden trace recorded for the legacy form.</summary>
    [Test]
    [MethodDataSource(nameof(LocalTraces))]
    public async Task PortableFormReplaysTheGoldenTrace(TraceDocument trace)
    {
        using var cancel = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var observed = await LocalTraceHost.ReplayAsync(trace, cancel.Token, portable: true);
        await TraceChecks.AssertEqualAsync(trace.Golden[Host], observed, trace.Name);
    }

    /// <summary>
    /// A broken control: with every guard expression negated, each trace that has a guard must stop matching its golden entry.
    /// </summary>
    [Test]
    public async Task NegatedGuardExpressionFailsTheReplayOfEveryGuardedTrace()
    {
        var guarded = TraceFiles.LoadAll(typeof(PortableTraceReplayTests).Assembly)
            .Where(trace => trace.Hosts.Contains(Host) && trace.Workflows.SelectMany(w => w.Nodes).Any(n => n.Kind is "branch" or "loop"))
            .ToArray();
        await Assert.That(guarded.Length).IsGreaterThanOrEqualTo(4);
        foreach (var trace in guarded)
        {
            using var cancel = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            TraceObservation? broken;
            try
            {
                broken = await LocalTraceHost.ReplayAsync(trace, cancel.Token, TraceMutation.FlipGuards, portable: true);
            }
            catch (TraceScriptExhaustedException)
            {
                continue;
            }

            var golden = trace.Golden[Host];
            bool detected = broken.Terminal != golden.Terminal || broken.State != golden.State
                || string.Join(",", broken.Calls) != string.Join(",", golden.Calls);
            await Assert.That(detected).IsTrue().Because(trace.Name + " does not notice a negated guard");
        }
    }

    /// <summary>
    /// Every trace of the local host has a portable form: each function of its catalog lowers to an expression, so the
    /// program has no binding of the host. The merge of a join reads the state of each arm with a <c>member</c> read of
    /// an element of <c>arms</c>, so the sum of the arms is portable.
    /// </summary>
    [Test]
    public async Task EveryLocalTraceLowersToAProgramWithoutHostFunctions()
    {
        var local = TraceFiles.LoadAll(typeof(PortableTraceReplayTests).Assembly).Where(trace => trace.Hosts.Contains(Host)).ToArray();
        foreach (var trace in local)
        {
            var lowered = TracePortableProgram.Lower(trace, TraceProgramBuilder.Build(trace).Service, TraceMutation.None);

            await Assert.That(lowered.Service.Graph.FormatVersion).IsEqualTo(4).Because(trace.Name);
            await Assert.That(lowered.Service.Coordinator.Bindings).IsEmpty().Because(trace.Name);
            await Assert.That(lowered.LegacyIds.Count).IsGreaterThan(0).Because(trace.Name);
        }

        await Assert.That(local.Length).IsEqualTo(38);
    }

    /// <summary>The merge of the fork-join trace adds the state of each arm, which it reads with one <c>member</c> read for each arm.</summary>
    [Test]
    public async Task TheJoinMergeReadsTheStateOfEachArm()
    {
        var trace = TraceFiles.LoadAll(typeof(PortableTraceReplayTests).Assembly).Single(t => t.Name == "fork-join-sum");
        var lowered = TracePortableProgram.Lower(trace, TraceProgramBuilder.Build(trace).Service, TraceMutation.None);
        var merge = lowered.Service.Graph.Workflows.SelectMany(workflow => workflow.Nodes).Single(node => node.Kind == NodeKind.Join).Function!;
        static string Arm(int position) =>
            "{\"kind\":\"member\",\"operand\":{\"kind\":\"binary\",\"left\":{\"input\":\"arms\",\"kind\":\"field\",\"path\":[]},\"op\":\"index\","
            + "\"right\":{\"kind\":\"literal\",\"value\":{\"type\":\"integer\",\"value\":" + position.ToString(CultureInfo.InvariantCulture) + "}}},\"path\":[\"state\"]}";

        await Assert.That(merge.Expression).IsEqualTo("{\"kind\":\"binary\",\"left\":" + Arm(0) + ",\"op\":\"add\",\"right\":" + Arm(1) + "}");
    }
}

/// <summary>A trace as a compiled format 4 program.</summary>
/// <param name="Service">The compiled program.</param>
/// <param name="LegacyIds">For each expression position of the program, the binding id of the legacy catalog at the same position.</param>
public sealed record PortableTrace(CompiledService Service, IReadOnlyDictionary<string, string> LegacyIds);

/// <summary>
/// Writes the format 4 document of a trace. It takes the structure from the legacy catalog that the trace compiles to,
/// and puts an expression at each position where the legacy catalog names a function of the host.
/// </summary>
/// <remarks>
/// The expression language has no multiplication, so a product with a constant becomes a sum. It has no modulus,
/// so a state is the exact integer. A deadline has no clock input, so it is a constant instant in the past or in the future.
/// </remarks>
public static class TracePortableProgram
{
    private const string Past = "2000-01-01T00:00:00.000Z";
    private const string Future = "9000-01-01T00:00:00.000Z";
    private const string NumberShape = "{\"type\":\"integer\"}";

    /// <summary>Lowers a trace and compiles the result. Fails the test when the compiler rejects the document.</summary>
    public static PortableTrace Lower(TraceDocument document, CompiledService legacy, TraceMutation mutation)
    {
        EnsureWithinPortableEquivalenceDomain(document);
        var nodes = document.Workflows.SelectMany(w => w.Nodes.Select(n => (Key: (w.Name, n.Key), Node: n))).ToDictionary(e => e.Key, e => e.Node);
        JsonNode? Expression(BindingReference? function) =>
            function is null ? null : Lowered(function.Id, nodes, mutation);

        var graph = legacy.Graph;
        var root = new JsonObject
        {
            ["serviceKey"] = graph.ServiceKey,
            ["formatVersion"] = 4,
            ["schemas"] = new JsonArray(new JsonObject
            {
                ["id"] = TraceProgramBuilder.NumberSchema,
                ["digest"] = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(NumberShape))),
                ["shape"] = JsonNode.Parse(NumberShape),
            }),
            ["pools"] = new JsonArray([.. graph.Pools.Select(pool => (JsonNode)new JsonObject
            {
                ["key"] = pool.Key,
                ["ordering"] = pool.Ordering.ToString(),
                ["capacity"] = pool.Capacity,
                ["perTenantConcurrency"] = pool.PerTenantConcurrency,
                ["minimumCapacity"] = pool.MinimumCapacity,
                ["maximumCapacity"] = pool.MaximumCapacity,
            })]),
            ["jobs"] = new JsonArray([.. graph.Jobs.Select(job => (JsonNode)Compact(new JsonObject
            {
                ["key"] = Key(job.Key),
                ["pool"] = job.Pool,
                ["inputSchema"] = job.InputSchema,
                ["resultSchema"] = job.ResultSchema,
                ["recovery"] = job.Recovery.ToString(),
                ["dependency"] = job.Dependency,
                ["receiptRetention"] = Span(job.ReceiptRetention),
                ["handler"] = job.Handler?.Id,
                ["standaloneRetry"] = Retry(job.StandaloneRetry),
            }))]),
            ["workflows"] = new JsonArray([.. graph.Workflows.Select(workflow => (JsonNode)new JsonObject
            {
                ["key"] = Key(workflow.Key),
                ["stateSchema"] = workflow.StateSchema,
                ["entry"] = workflow.Entry,
                ["steps"] = new JsonArray([.. workflow.Nodes.Select(node => (JsonNode)Step(node, Expression))]),
            })]),
            ["schedules"] = new JsonArray(),
            ["requiredCapabilities"] = new JsonArray([.. graph.RequiredCapabilities.Select(name => (JsonNode)name)]),
            ["roleContracts"] = new JsonArray([.. graph.RoleContracts.Select(role => (JsonNode)new JsonObject
            {
                ["role"] = role.Role.ToString(),
                ["schemaVersion"] = role.SchemaVersion,
                ["requiredCapabilities"] = new JsonArray([.. role.RequiredCapabilities.Select(name => (JsonNode)name)]),
            })]),
            ["imports"] = new JsonArray(),
        };

        var compilation = ServiceCompiler.CompileJson(root.ToJsonString());
        var service = compilation.Service
            ?? throw new InvalidOperationException("The portable form of '" + document.Name + "' does not compile: " + string.Join("; ", compilation.Diagnostics));
        var ids = new Dictionary<string, string>(StringComparer.Ordinal);
        if (graph.Workflows.Length != service.Graph.Workflows.Length)
        {
            throw new InvalidOperationException("The portable form of '" + document.Name + "' does not have the workflow count of the legacy form.");
        }

        for (int index = 0; index < graph.Workflows.Length; index++)
        {
            var legacyFunctions = Functions(graph.Workflows[index]).ToArray();
            var portableFunctions = Functions(service.Graph.Workflows[index]).ToArray();
            if (legacyFunctions.Length != portableFunctions.Length)
            {
                throw new InvalidOperationException("The portable form of '" + document.Name + "' does not have the function positions of the legacy form.");
            }

            for (int fnIndex = 0; fnIndex < legacyFunctions.Length; fnIndex++)
            {
                var was = legacyFunctions[fnIndex];
                var now = portableFunctions[fnIndex];
                if ((was is null) != (now is null))
                {
                    throw new InvalidOperationException("The portable form of '" + document.Name + "' does not have the function positions of the legacy form.");
                }

                if (was is null)
                {
                    continue;
                }

                ids[now!.Id] = was.Id;
            }
        }

        return new PortableTrace(service, ids);
    }

    /// <summary>The function positions of a workflow in a fixed order, which is the same for both forms of a trace.</summary>
    private static IEnumerable<BindingReference?> Functions(WorkflowDefinition workflow)
    {
        foreach (var node in workflow.Nodes)
        {
            yield return node.Function;
            yield return node.Dispatch?.Request;
            yield return node.Dispatch?.Operation;
            yield return node.Dispatch?.Deadline;
            foreach (var edge in node.Edges)
            {
                yield return edge.Function;
            }

            yield return node.Subworkflow?.Input;
            yield return node.Subworkflow?.Completion;
            yield return node.Compensation?.Function;
            yield return node.Compensation?.Dispatch?.Request;
            yield return node.Compensation?.Dispatch?.Operation;
            yield return node.Compensation?.Dispatch?.Deadline;
            yield return node.Compensation?.Dispatch?.OnSuccess;
        }
    }

    private static JsonObject Step(NodeDefinition node, Func<BindingReference?, JsonNode?> expression)
    {
        var step = new JsonObject { ["kind"] = node.Kind.ToString(), ["key"] = node.Key };
        if (node.Kind != NodeKind.End)
        {
            step["routes"] = new JsonArray([.. node.Edges.Select(edge => (JsonNode)Compact(new JsonObject
            {
                ["kind"] = edge.Kind.ToString(),
                ["label"] = edge.Label,
                ["target"] = edge.Target,
                ["expression"] = expression(edge.Function),
            }))]);
        }

        switch (node.Kind)
        {
            case NodeKind.Step:
                step["expression"] = expression(node.Function);
                break;
            case NodeKind.Sleep:
                step["duration"] = expression(node.Function);
                break;
            case NodeKind.Join:
                step["joinSources"] = new JsonArray([.. node.JoinSources.Select(source => (JsonNode)source)]);
                step["merge"] = expression(node.Function);
                break;
            case NodeKind.Loop:
                step["maxIterations"] = node.MaxIterations;
                break;
            case NodeKind.Approval:
                step["approvalGrant"] = node.ApprovalGrant;
                break;
            case NodeKind.Signal:
                step["signal"] = new JsonObject { ["signalName"] = node.Signal!.SignalName, ["payloadSchema"] = node.Signal.PayloadSchema };
                break;
            case NodeKind.Dispatch:
                step["dispatch"] = Compact(new JsonObject
                {
                    ["job"] = Key(node.Dispatch!.Job),
                    ["request"] = expression(node.Dispatch.Request),
                    ["operation"] = expression(node.Dispatch.Operation),
                    ["deadline"] = expression(node.Dispatch.Deadline),
                });
                break;
            case NodeKind.Subworkflow:
                var call = node.Subworkflow!;
                step["subworkflow"] = call.MaxOutstanding is { } limit
                    ? new JsonObject
                    {
                        ["kind"] = "FirstChild",
                        ["workflow"] = Key(call.Workflow),
                        ["maxOutstanding"] = limit,
                        ["select"] = expression(call.Input),
                        ["completion"] = expression(call.Completion),
                    }
                    : new JsonObject
                    {
                        ["kind"] = "Single",
                        ["workflow"] = Key(call.Workflow),
                        ["input"] = expression(call.Input),
                        ["completion"] = expression(call.Completion),
                    };
                break;
        }

        step["retry"] = Retry(node.Retry);
        if (node.Kind != NodeKind.Sleep)
        {
            step["timeout"] = Span(node.Timeout);
        }

        if (node.Compensation is { } compensation)
        {
            step["compensation"] = Compact(new JsonObject
            {
                ["key"] = compensation.Key,
                ["expression"] = expression(compensation.Function),
                ["dispatch"] = compensation.Dispatch is not { } undo ? null : Compact(new JsonObject
                {
                    ["job"] = Key(undo.Job),
                    ["request"] = expression(undo.Request),
                    ["operation"] = expression(undo.Operation),
                    ["deadline"] = expression(undo.Deadline),
                    ["onSuccess"] = expression(undo.OnSuccess),
                    ["retry"] = Retry(undo.Retry),
                }),
            });
        }

        return Compact(step);
    }

    /// <summary>Removes each member without a value. A format 4 document leaves an absent member out, and never writes null.</summary>
    private static JsonObject Compact(JsonObject value)
    {
        foreach (string name in value.Where(member => member.Value is null).Select(member => member.Key).ToArray())
        {
            value.Remove(name);
        }

        return value;
    }

    private static JsonObject Key(VersionedKey key) => new() { ["name"] = key.Name, ["version"] = key.Version };

    private static JsonNode? Retry(RetryPolicy? retry) =>
        retry is null ? null : new JsonObject { ["maxAttempts"] = retry.MaxAttempts, ["delay"] = Span(retry.Delay) };

    private static JsonNode? Span(TimeSpan? span)
    {
        if (span is not { } value)
        {
            return null;
        }

        long milliseconds = value.Ticks / TimeSpan.TicksPerMillisecond;
        string fraction = (milliseconds % 1000).ToString("000", CultureInfo.InvariantCulture).TrimEnd('0');
        return "PT" + (milliseconds / 1000).ToString(CultureInfo.InvariantCulture) + (fraction.Length == 0 ? string.Empty : "." + fraction) + "S";
    }

    /// <summary>Gives the expression of one legacy binding of a trace. The binding id names the workflow, the node and the role.</summary>
    private static JsonNode Lowered(string id, Dictionary<(string Workflow, string Node), TraceNode> nodes, TraceMutation mutation)
    {
        string[] parts = id.Split('.');
        var node = nodes[(parts[1], parts[2])];
        string role = parts[3];
        JsonNode Reduced(TraceEdge? edge, JsonNode? second) => edge?.Expr is { } expr ? Number(expr, second) : Field("state");
        JsonNode Guarded(JsonElement guard) => mutation == TraceMutation.FlipGuards
            ? new JsonObject { ["kind"] = "unary", ["op"] = "not", ["operand"] = Truth(guard) }
            : Truth(guard);
        switch (role)
        {
            case "step":
            case "request":
                return Number(node.Expr!.Value, null);
            case "input":
                return Number(node.Input!.Value, null);
            case "deadline":
                return Literal("instant", node.Deadline == "expired" ? Past : Future);
            case "operation":
                return Literal("string", node.Operation!);
            case "duration":
                return Literal("duration", "PT0S");
            case "success":
                return Reduced(node.Success, Field("result"));
            case "failure":
                return Reduced(node.Failure, null);
            case "cancelled":
                return Reduced(node.Cancelled, null);
            case "superseded":
                return Reduced(node.Superseded, null);
            case "review":
                return Reduced(node.Review, null);
            case "signaled":
                return Reduced(node.OnSignal, Field("payload"));
            case "timedout":
                return Reduced(node.OnTimeout, null);
            case "guard":
                return Guarded(node.Guard!.Value);
            case "completion":
            case "fold":
                return Number(node.Completion!.Value, Field("child", "state"));
            case "undo-request":
                return Number(node.Compensation!.Request, null, Field("compensation", "sequence"));
            case "undo-apply":
                return Number(node.Compensation!.Apply, Field("result"));
            case "select":
                return Selection(node);
            case "merge":
                return Merge(node);
            default:
                return Guarded(node.Cases[int.Parse(role.AsSpan(4), CultureInfo.InvariantCulture)].Guard);
        }
    }

    /// <summary>
    /// Lowers the merge of a join: the sum of the state of each arm, and with <c>seed-plus-sum</c> also the state. The
    /// join has one arm for each source, and a <c>member</c> read gives the state of the arm at a position of <c>arms</c>.
    /// </summary>
    private static JsonNode Merge(TraceNode node)
    {
        JsonNode Arm(int position) => new JsonObject
        {
            ["kind"] = "member",
            ["operand"] = Binary("index", Field("arms"), Integer(position)),
            ["path"] = new JsonArray("state"),
        };

        JsonNode sum = Arm(0);
        for (int position = 1; position < node.Sources.Length; position++)
        {
            sum = Binary("add", sum, Arm(position));
        }

        return node.Merge == "seed-plus-sum" ? Binary("add", Field("state"), sum) : sum;
    }

    /// <summary>Lowers the selector table of a first-child wait: a chain of choices on the state, with the default row last.</summary>
    private static JsonNode Selection(TraceNode node)
    {
        JsonNode Row(TraceSelectionRow row) => new JsonObject
        {
            ["kind"] = "object",
            ["members"] = new JsonObject
            {
                ["starts"] = List(row.Starts.Select(start => (JsonNode)new JsonObject
                {
                    ["kind"] = "object",
                    ["members"] = new JsonObject { ["key"] = Literal("string", start.Key), ["input"] = Integer(start.Input) },
                })),
                ["eligible"] = List(row.Eligible.Select(key => Literal("string", key))),
                ["complete"] = Literal("boolean", row.Complete),
            },
        };

        JsonNode chain = Row(node.Selection.First(row => row.When is null));
        foreach (var row in node.Selection.Where(row => row.When is not null).Reverse())
        {
            chain = new JsonObject
            {
                ["kind"] = "if",
                ["condition"] = Binary("equal", Field("state"), Integer(row.When!.Value)),
                ["then"] = Row(row),
                ["else"] = chain,
            };
        }

        return chain;
    }

    /// <summary>Lowers an integer expression of a trace. <c>s</c> is the state, <c>r</c> and <c>q</c> are the inputs that the caller gives.</summary>
    private static JsonNode Number(JsonElement expression, JsonNode? r, JsonNode? q = null) =>
        expression.ValueKind == JsonValueKind.Number
            ? Integer(NormalizeMod(expression.GetInt64()))
            : NumberRaw(expression, r, q);

    private static JsonNode NumberRaw(JsonElement expression, JsonNode? r, JsonNode? q)
    {
        switch (expression.ValueKind)
        {
            case JsonValueKind.Number:
                return Integer(expression.GetInt64());
            case JsonValueKind.String:
                return expression.GetString() switch
                {
                    "s" => Field("state"),
                    "r" => r?.DeepClone() ?? Integer(0),
                    _ => q?.DeepClone() ?? Integer(0),
                };
            default:
                string op = expression[0].GetString() ?? throw new InvalidOperationException("Operator name is required.");
                if (TryConstantFold(expression, out var folded))
                {
                    return Integer(folded);
                }

                if (op == "mul")
                {
                    bool leftConstant = expression[1].ValueKind == JsonValueKind.Number;
                    return Product(Number(expression[leftConstant ? 2 : 1], r, q), NormalizeMod(expression[leftConstant ? 1 : 2].GetInt64()));
                }

                var left = Number(expression[1], r, q);
                var right = Number(expression[2], r, q);
                return op == "add"
                    ? ReduceRange(Binary("add", left, right), 0, 1)
                    : ReduceRange(Binary("subtract", left, right), -1, 0);
        }
    }

    private static long NormalizeMod(long value) => ((value % TraceEval.Modulus) + TraceEval.Modulus) % TraceEval.Modulus;

    private static bool TryConstantFold(JsonElement expression, out long value)
    {
        value = 0;
        if (expression.ValueKind != JsonValueKind.Array
            || expression[1].ValueKind != JsonValueKind.Number
            || expression[2].ValueKind != JsonValueKind.Number)
        {
            return false;
        }

        value = TraceEval.Number(expression, 0);
        return true;
    }

    private const long MaxInlineReducedMultiplier = 4;

    private static void EnsureWithinPortableEquivalenceDomain(TraceDocument document)
    {
        long maxObservedState = Math.Abs(document.Initial);
        foreach (var observation in document.Golden.Values)
        {
            maxObservedState = Math.Max(maxObservedState, Math.Abs(observation.State));
        }

        foreach (var node in document.Workflows.SelectMany(w => w.Nodes))
        {
            CheckExpressionDomain(node.Expr, maxObservedState);
            CheckExpressionDomain(node.Input, maxObservedState);
            CheckExpressionDomain(node.Completion, maxObservedState);
            CheckExpressionDomain(node.Success?.Expr, maxObservedState);
            CheckExpressionDomain(node.Failure?.Expr, maxObservedState);
            CheckExpressionDomain(node.Cancelled?.Expr, maxObservedState);
            CheckExpressionDomain(node.Superseded?.Expr, maxObservedState);
            CheckExpressionDomain(node.Review?.Expr, maxObservedState);
            CheckExpressionDomain(node.OnSignal?.Expr, maxObservedState);
            CheckExpressionDomain(node.OnTimeout?.Expr, maxObservedState);
            CheckExpressionDomain(node.Compensation?.Request, maxObservedState);
            CheckExpressionDomain(node.Compensation?.Apply, maxObservedState);
            foreach (var branchCase in node.Cases)
            {
                CheckExpressionDomain(branchCase.Guard, maxObservedState);
            }

            CheckExpressionDomain(node.Guard, maxObservedState);
        }
    }

    private static void CheckExpressionDomain(JsonElement? element, long maxStateBound)
    {
        if (element is not { ValueKind: JsonValueKind.Array } array)
        {
            return;
        }

        string op = array[0].GetString() ?? string.Empty;
        if (op == "mul")
        {
            bool leftConstant = array[1].ValueKind == JsonValueKind.Number;
            long factor = NormalizeMod(array[leftConstant ? 1 : 2].GetInt64());
            if (factor > MaxInlineReducedMultiplier && maxStateBound > 0 && maxStateBound >= TraceEval.Modulus / factor)
            {
                throw new NotSupportedException(
                    $"Trace multiplication factor {factor} with state bound {maxStateBound} exceeds the single-modulus portable equivalence domain.");
            }
        }

        for (int i = 1; i < array.GetArrayLength(); i++)
        {
            CheckExpressionDomain(array[i], maxStateBound);
        }
    }

    /// <summary>Writes a product with a non-negative constant in <c>[0, Modulus)</c> without using multiplication.</summary>
    private static JsonNode Product(JsonNode value, long times)
    {
        if (times <= 1)
        {
            return times == 1 ? value : Integer(0);
        }

        return times <= MaxInlineReducedMultiplier
            ? ReduceRange(UnreducedProduct(value, times), 0, times - 1)
            : UnreducedProduct(value, times);
    }

    private static JsonNode UnreducedProduct(JsonNode value, long times)
    {
        if (times <= 1)
        {
            return times == 1 ? value : Integer(0);
        }

        if (times % 2 == 1)
        {
            return Binary("add", UnreducedProduct(value.DeepClone(), times - 1), value);
        }

        var half = UnreducedProduct(value, times / 2);
        return Binary("add", half, half.DeepClone());
    }

    private static JsonNode ReduceRange(JsonNode raw, long lowMultiple, long highMultiple)
    {
        if (lowMultiple == highMultiple)
        {
            return lowMultiple switch
            {
                0 => raw.DeepClone(),
                > 0 => Binary("subtract", raw.DeepClone(), Integer(lowMultiple * TraceEval.Modulus)),
                _ => Binary("add", raw.DeepClone(), Integer((-lowMultiple) * TraceEval.Modulus)),
            };
        }

        long midMultiple = lowMultiple + ((highMultiple - lowMultiple + 1) / 2);
        return new JsonObject
        {
            ["kind"] = "if",
            ["condition"] = Binary("greater-than-or-equal", raw.DeepClone(), Integer(midMultiple * TraceEval.Modulus)),
            ["then"] = ReduceRange(raw, midMultiple, highMultiple),
            ["else"] = ReduceRange(raw, lowMultiple, midMultiple - 1),
        };
    }

    private static JsonNode Truth(JsonElement guard) => Binary(
        guard[0].GetString() switch
        {
            "lt" => "less-than",
            "le" => "less-than-or-equal",
            "gt" => "greater-than",
            "ge" => "greater-than-or-equal",
            "eq" => "equal",
            _ => "not-equal",
        },
        NumberRaw(guard[1], null, null),
        NumberRaw(guard[2], null, null));

    private static JsonObject Field(string input, params string[] path) => new()
    {
        ["kind"] = "field",
        ["input"] = input,
        ["path"] = new JsonArray([.. path.Select(segment => (JsonNode)segment)]),
    };

    private static JsonObject Binary(string op, JsonNode left, JsonNode right) =>
        new() { ["kind"] = "binary", ["op"] = op, ["left"] = left, ["right"] = right };

    private static JsonObject Integer(long value) => Literal("integer", value);

    private static JsonObject Literal(string type, JsonNode value) =>
        new() { ["kind"] = "literal", ["value"] = new JsonObject { ["type"] = type, ["value"] = value } };

    private static JsonObject List(IEnumerable<JsonNode> items) => new() { ["kind"] = "array", ["items"] = new JsonArray([.. items]) };
}
