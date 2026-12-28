// -----------------------------------------------------------------------
// <copyright file="PortableCheckTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests.Portable;

/// <summary>
/// Tests of the static checks of format 4 (task 2.7, DR-3, DR-4, DR-15): the type checker, the one-pass check of an
/// application input, and the static cost model with the budget of a transition.
/// </summary>
public sealed class PortableCheckTests
{
    private const string Order = """{"total":"10.25","count":3,"tags":["a"],"note":null,"ok":true,"ratio":1.50,"tenant":"t1","customer":"c1"}""";

    private const int Programs = 240;

    private static readonly string[] StateIds = ["small", "ascii", "escaped"];

    /// <summary>Gets the name of every shared fixture.</summary>
    /// <returns>The names.</returns>
    public static IEnumerable<string> FixtureNames() => PortableDeclarationFixtures.Load().Select(fixture => fixture.Name);

    /// <summary>
    /// The host gives the verdict of each shared fixture. A valid document is accepted. A wrong-type document is refused
    /// with exactly the id and the JSON pointer that the fixture states. A document that JSON Schema and Zod refuse is
    /// refused by the closed contract of the reader, and a document that they accept passes it: the host refuses such a
    /// document only with a type fault, a route fault or an unsupported feature. The contracts tests prove that the
    /// stated schema verdict is the verdict of the emitted Zod module.
    /// </summary>
    /// <param name="name">The fixture name.</param>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    [MethodDataSource(nameof(FixtureNames))]
    public async Task TheHostGivesTheVerdictOfEachFixture(string name)
    {
        var fixture = PortableDeclarationFixtures.Load().Single(candidate => candidate.Name == name);
        var fault = Verdict(fixture.Document, fixture.Root);

        string[] typeLevel = ["BF102", "BF105", "BF108"];
        bool schemaAccepted = fault is null || typeLevel.Contains(fault.Code);

        await Assert.That(schemaAccepted).IsEqualTo(fixture.SchemaValid).Because($"{name}: the .NET schema verdict is the Zod verdict.");
        if (fixture.Valid && fixture.FirstFeature is { } feature)
        {
            await Assert.That(fault is null ? "accepted" : $"{fault.Code} {fault.Source?.JsonPointer}").IsEqualTo("BF102 /features/0").Because($"{name}: this host supports no feature '{feature}'.");
        }
        else if (fixture.Valid)
        {
            await Assert.That(fault).IsNull().Because(name);
        }
        else if (fixture.ErrorId is { } id)
        {
            await Assert.That(fault is null ? "accepted" : $"{fault.Code} {fault.Source?.JsonPointer}").IsEqualTo($"{id} {fixture.ErrorPath}");
        }
        else
        {
            await Assert.That(fault).IsNotNull().Because(name);
        }
    }

    /// <summary>
    /// The type checker refuses a changed valid document, and it checks a run migration and a schema adapter only
    /// against a source that it can read: with no source store it leaves them to the host that migrates or adapts, and
    /// with a store that does not hold the source it refuses them with <c>BF104</c>.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task TheTypeCheckerFailsOnABrokenDocumentAndOnAMissingSource()
    {
        var step = Node("step-expression/valid");
        step["workflows"]![1]!["steps"]![0]!["expression"] = JsonNode.Parse("""{"kind":"literal","value":{"type":"boolean","value":true}}""");
        string migration = Node("run-migration/wrong-type").ToJsonString();
        var adapter = PortableDeclarationFixtures.Load().Single(fixture => fixture.Name == "schema-adapter/wrong-type");
        string canonicalAdapter = Canonical(adapter.Document);

        await Assert.That(Code(step.ToJsonString())).IsEqualTo("BF105 /workflows/1/steps/0/expression");
        await Assert.That(Code(migration)).IsEqualTo("BF105 /workflows/1/migrations/0/state");
        await Assert.That(Code(migration, static _ => null)).IsEqualTo("BF104 /workflows/1/migrations/0/state");
        await Assert.That(Code(migration, null)).IsEqualTo("accepted");
        await Assert.That(PortableServiceReader.CheckSchemaAdapter(canonicalAdapter, static _ => null)?.Code).IsEqualTo("BF104");
        await Assert.That(PortableServiceReader.CheckSchemaAdapter(canonicalAdapter, null)).IsNull();
    }

    /// <summary>
    /// An expression nested deeper than 32, and a path of more than 32 member names, are refused with <c>BF131</c> at the
    /// position, before the evaluator compiles them. A nesting of exactly 32 is accepted.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task NestingAndPathsOverTheLimitAreRefused()
    {
        string Nested(int levels)
        {
            string expression = """{"kind":"literal","value":{"type":"boolean","value":true}}""";
            for (int level = 1; level < levels; level++)
            {
                expression = """{"kind":"unary","op":"not","operand":""" + expression + "}";
            }

            return expression;
        }

        string WithGuard(string guard)
        {
            var document = Node("branch-case/valid");
            document["workflows"]![1]!["steps"]![0]!["routes"]![0]!["expression"] = JsonNode.Parse(guard);
            return document.ToJsonString();
        }

        string path = "[" + string.Join(",", Enumerable.Range(0, 33).Select(index => "\"m" + index.ToString(CultureInfo.InvariantCulture) + "\"")) + "]";

        await Assert.That(Code(WithGuard(Nested(32)))).IsEqualTo("accepted");
        await Assert.That(Code(WithGuard(Nested(33)))).IsEqualTo("BF131 /workflows/1/steps/0/routes/0/expression");
        await Assert.That(Code(WithGuard("""{"kind":"binary","op":"equal","left":{"kind":"field","input":"state","path":""" + path
            + """},"right":{"kind":"literal","value":{"type":"null"}}}"""))).IsEqualTo("BF131 /workflows/1/steps/0/routes/0/expression");
    }

    /// <summary>
    /// A test against the null literal takes any value that can be null, an array or an object included, because the
    /// evaluator defines null against every value and the generator lowers <c>x is null</c> on a nullable object. A value
    /// that cannot be null, and null against null, are refused with <c>BF105</c>.
    /// </summary>
    /// <param name="left">The left operand.</param>
    /// <param name="verdict">The verdict.</param>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    [Arguments("""{"kind":"field","input":"state","path":["tags"]}""", "accepted")]
    [Arguments("""{"kind":"field","input":"state","path":["note"]}""", "accepted")]
    [Arguments("""{"kind":"field","input":"state","path":["count"]}""", "BF105 /workflows/1/steps/0/routes/0/expression")]
    [Arguments("""{"kind":"literal","value":{"type":"null"}}""", "BF105 /workflows/1/steps/0/routes/0/expression")]
    public async Task ATestAgainstNullTakesAnyValueThatCanBeNull(string left, string verdict)
    {
        var document = Node("branch-case/valid");
        document["workflows"]![1]!["steps"]![0]!["routes"]![0]!["expression"] = JsonNode.Parse(
            """{"kind":"binary","op":"equal","left":""" + left + ""","right":{"kind":"literal","value":{"type":"null"}}}""");

        await Assert.That(Code(document.ToJsonString())).IsEqualTo(verdict);
    }

    /// <summary>
    /// The node count of the cost model is exact: for each expression of the shared fixtures and of the generated
    /// programs, it equals the number of operations that the evaluator compiles from the expression.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task TheNodeCountIsTheSizeOfTheCompiledProgram()
    {
        var compared = 0;
        var documents = PortableDeclarationFixtures.Load()
            .Where(fixture => fixture.Valid && fixture.Root == PortableServiceReader.DefinitionRoot && fixture.FirstFeature is null)
            .Select(fixture => CanonicalGraphJsonConformance.FixtureDocument(fixture.Name).ToJsonString())
            .Concat(Enumerable.Range(1, 40).Select(seed => Generated(seed).ToJsonString()));
        foreach (var document in documents)
        {
            var compilation = ServiceCompiler.CompileJson(document, null, PortableDeclarationFixtures.Programs());
            if (compilation.Service is not { } service)
            {
                continue;
            }

            var functions = new PortableFunctions(service);
            foreach (var (binding, state) in Positions(service.Graph))
            {
                if (binding?.Expression is null)
                {
                    continue;
                }

                await Assert.That(PortableCostModel.Operations(binding.Expression!, state))
                    .IsEqualTo((long)functions.Program(binding).Ops.Length).Because(binding.Id);
                compared++;
            }
        }

        await Assert.That(compared).IsGreaterThan(300);
    }

    /// <summary>
    /// The one-pass input check accepts an input that fits its schema and refuses, each with its kind and pointer, a
    /// size over the limit, a repeated member name, the character U+0000 in a value and in a name, a number with an
    /// exponent, a value of another type, a missing required member, a member that a closed object does not declare,
    /// a value outside an enum, a string over its length, an integer outside its bounds, a decimal not in its one form,
    /// and an array over its item count. A number with a zero fraction is an integer, as JSON Schema and Zod read it.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task OnePassRefusesEachFaultOfAnInput()
    {
        var fixture = PortableDeclarationFixtures.Load().Single(candidate => candidate.Name == "features-absent/valid");
        using var document = JsonDocument.Parse(fixture.Document);
        var shape = PortableShape.Read(document.RootElement.GetProperty("schemas")[0].GetProperty("shape"));

        string Check(string json, long limit = PortableLimits.MaximumInputBytes) =>
            PortableInputCheck.Check(Encoding.UTF8.GetBytes(json), shape, limit)?.ToString() ?? "accepted";

        await Assert.That(Check(Order)).IsEqualTo("accepted");
        await Assert.That(Check(Order.Replace("\"count\":3", "\"count\":3.0", StringComparison.Ordinal))).IsEqualTo("accepted");
        await Assert.That(Check(Order, 10)).IsEqualTo("Size ");
        await Assert.That(Check(Order.Replace("\"ok\":true", "\"ok\":true,\"ok\":false", StringComparison.Ordinal))).IsEqualTo("Duplicate /ok");
        await Assert.That(Check(Order.Replace("\"t1\"", "\"t\\u00001\"", StringComparison.Ordinal))).IsEqualTo("Nul /tenant");
        await Assert.That(Check("""{"a\u0000":1}""")).IsEqualTo("Nul /a\0");
        await Assert.That(Check(Order.Replace("\"ratio\":1.50", "\"ratio\":15e-1", StringComparison.Ordinal))).IsEqualTo("Exponent /ratio");
        await Assert.That(Check(Order.Replace("\"ok\":true", "\"ok\":1", StringComparison.Ordinal))).IsEqualTo("Schema /ok");
        await Assert.That(Check(Order.Replace(",\"customer\":\"c1\"", string.Empty, StringComparison.Ordinal))).IsEqualTo("Schema ");
        await Assert.That(Check(Order.Replace("\"ok\":true", "\"ok\":true,\"extra\":1", StringComparison.Ordinal))).IsEqualTo("Schema /extra");
        await Assert.That(Check(Order.Replace("[\"a\"]", "[\"a\",\"z\"]", StringComparison.Ordinal))).IsEqualTo("Schema /tags/1");
        await Assert.That(Check(Order.Replace("\"note\":null", "\"note\":\"" + new string('n', 65) + "\"", StringComparison.Ordinal))).IsEqualTo("Schema /note");
        await Assert.That(Check(Order.Replace("\"count\":3", "\"count\":-1", StringComparison.Ordinal))).IsEqualTo("Schema /count");
        await Assert.That(Check(Order.Replace("10.25", "10.250", StringComparison.Ordinal))).IsEqualTo("Schema /total");
        await Assert.That(Check(Order.Replace("[\"a\"]", "[\"a\",\"b\",\"a\",\"b\",\"a\"]", StringComparison.Ordinal))).IsEqualTo("Schema /tags/4");
        await Assert.That(Check(Order.Replace("\"tenant\":\"t1\"", "\"tenant\":\"t1", StringComparison.Ordinal))).StartsWith("Syntax");
        await Assert.That(PortableInputCheck.Check("""{"a":1e3}"""u8, null)?.Kind).IsEqualTo(PortableInputFaultKind.Exponent);
        byte[] malformedUtf8String = [0x22, 0xFF, 0x22];
        await Assert.That(PortableInputCheck.Check(malformedUtf8String, null)?.Kind).IsEqualTo(PortableInputFaultKind.Syntax);
        await Assert.That(PortableInputCheck.Check(malformedUtf8String, PortableShape.PlainText)?.Kind).IsEqualTo(PortableInputFaultKind.Syntax);
    }

    /// <summary>
    /// Property: no program that publication accepts passes a limit at run time. For each generated program, the static
    /// cost model either refuses it with <c>BF131</c> or gives a bound of each transition. The program then runs on the
    /// planner and the evaluator with a small state and with states at their limit of 256 KiB, made of long strings and of
    /// escaped control characters. A run starts with its entry walk, and the expired-dispatch fold then joins up to 64
    /// expired dispatches in the same transition. Before each hop the fold asks the budget whether the bound of the hop
    /// still fits. No transition throws a limit failure, each hop stays within its static bound, and the transition
    /// stays within the limits. A refused program has <c>BF131</c> with the JSON pointer of the place where its
    /// transition starts. Each seed is in the failure message.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task NoAcceptedProgramPassesTheLimitAtRunTime()
    {
        var outcome = RunProperty(useFits: true);

        Console.WriteLine(
            $"Cost model property: {outcome.Accepted} accepted, {outcome.Refused} refused, {outcome.Hops} hops, {outcome.Stopped} folds stopped "
            + $"before a hop that did not fit, largest transition {outcome.MostNodes} nodes and {outcome.MostBytes} bytes, "
            + $"largest ratio of measured to bound {outcome.WorstRatio.ToString("F3", CultureInfo.InvariantCulture)}.");

        await Assert.That(outcome.Violations).IsEmpty();
        await Assert.That(outcome.Accepted).IsGreaterThan(Programs / 3);
        await Assert.That(outcome.Refused).IsGreaterThan(0);
        await Assert.That(outcome.Hops).IsGreaterThan(Programs);
        await Assert.That(outcome.Stopped).IsGreaterThan(0);
        await Assert.That(outcome.MostBytes).IsLessThanOrEqualTo(PortableLimits.MaximumBytes);
    }

    /// <summary>
    /// Broken control of the property: a fold that does not ask the budget before a hop meets the byte limit at run time,
    /// so the property can fail.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task AFoldThatIgnoresTheBudgetMeetsTheLimit()
    {
        var outcome = RunProperty(useFits: false);

        await Assert.That(outcome.Violations.Any(violation => violation.Contains("Limit", StringComparison.Ordinal))).IsTrue();
    }

    private static PropertyOutcome RunProperty(bool useFits)
    {
        var outcome = new PropertyOutcome();
        var states = new Dictionary<string, JsonElement>(StringComparer.Ordinal)
        {
            ["small"] = Json(Order),
            ["ascii"] = Json(State(new string('a', 120_000), new string('b', 120_000))),
            ["escaped"] = Json(State(string.Concat(Enumerable.Repeat("\\u0001", 20_000)), string.Concat(Enumerable.Repeat("\\u001f", 20_000)))),
        };

        for (int seed = 1; seed <= Programs; seed++)
        {
            ProcessPrograms(useFits, outcome, states, seed);
        }

        return outcome;

        static void ProcessPrograms(bool useFits, PropertyOutcome outcome, Dictionary<string, JsonElement> states, int seed)
        {
            var compilation = ServiceCompiler.CompileJson(Generated(seed).ToJsonString());
            if (compilation.Service is not { } service)
            {
                if (compilation.Diagnostics.Any(diagnostic => diagnostic.Code != "BF131" || string.IsNullOrEmpty(diagnostic.Source?.JsonPointer)))
                {
                    outcome.Violations.Add($"seed {seed}: {string.Join("; ", compilation.Diagnostics)}");
                }

                outcome.Refused++;
                return;
            }

            outcome.Accepted++;
            var workflow = service.Graph.Workflows[0];
            var cost = PortableCostModel.Analyze(service.Graph, workflow);
            var planner = new WorkflowPlanner(service.Transitions[0], new PortableFunctions(service));
            foreach (var id in StateIds)
            {
                RunOne(seed, id, planner, workflow, cost, states[id], useFits, outcome);
            }
        }
    }

    private static void RunOne(
        int seed, string stateId, WorkflowPlanner planner, WorkflowDefinition workflow, PortableWorkflowCost cost, JsonElement state, bool useFits, PropertyOutcome outcome)
    {
        var identities = new Identities();
        var dispatch = workflow.Nodes.Single(node => node.Kind == NodeKind.Dispatch);
        _ = planner.Table.TryGetNodeIndex(dispatch.Key, out int dispatchSlot);
        var failure = new WorkflowDispatchOutcome(EdgeKind.Failure, default, "expired", "the admission deadline passed", 0);
        var hopBound = cost.Hop(dispatch.Key, EdgeKind.Failure);
        using var scope = PortableBudget.Begin();
        var budget = scope.Budget;
        string where = $"seed {seed}, state {stateId}";
        try
        {
            var cursor = planner.Enter(state);
            Advance(planner, ref cursor, dispatch, dispatchSlot, identities);
            Within(where + ", entry", budget.Nodes, budget.Bytes, cost.Entry, outcome);
            for (int hop = 0; hop < PortableLimits.MaximumFoldHops && cursor.Node == dispatchSlot; hop++)
            {
                if (ProcessBudget(useFits, outcome, hopBound, budget))
                {
                    break;
                }

                long nodes = budget.Nodes;
                long bytes = budget.Bytes;
                var edge = planner.Edge(in planner.Table.SlotAt(dispatchSlot), EdgeKind.Failure, out int target);
                cursor.State = planner.Reduce(edge!, cursor.State, in failure);
                cursor.Node = planner.Target(edge, target);
                Advance(planner, ref cursor, dispatch, dispatchSlot, identities);
                outcome.Hops++;
                Within($"{where}, hop {hop}", budget.Nodes - nodes, budget.Bytes - bytes, hopBound, outcome);
            }
        }
        catch (PortableEvaluationException error) when (error.Kind != PortableFaultKind.Limit)
        {
            outcome.DataFaults++;
        }
        catch (PortableEvaluationException error)
        {
            outcome.Violations.Add($"{where}: {error.Kind} {error.Message}");
        }

        outcome.MostNodes = Math.Max(outcome.MostNodes, budget.Nodes);
        outcome.MostBytes = Math.Max(outcome.MostBytes, budget.Bytes);
        if (budget.Nodes > PortableLimits.MaximumNodes || budget.Bytes > PortableLimits.MaximumBytes)
        {
            outcome.Violations.Add($"{where}: the transition used {budget.Nodes} nodes and {budget.Bytes} bytes.");
        }

        static bool ProcessBudget(bool useFits, PropertyOutcome outcome, PortableHopBound hopBound, PortableBudget budget)
        {
            if (!(useFits && !budget.Fits(hopBound)))
            {
                return false;
            }

            outcome.Stopped++;
            return true;
        }
    }

    /// <summary>Walks to the next node that waits, and prepares the dispatch when the walk stops at it.</summary>
    private static void Advance(WorkflowPlanner planner, ref PlanCursor cursor, NodeDefinition dispatch, int dispatchSlot, Identities identities)
    {
        while (planner.Walk(ref cursor))
        {
        }

        if (cursor.Node == dispatchSlot)
        {
            _ = planner.PrepareDispatch(dispatch.Dispatch!, dispatch.Key, cursor.State, identities);
        }
    }

    private static void Within(string where, long nodes, long bytes, PortableHopBound bound, PropertyOutcome outcome)
    {
        if (nodes > bound.Nodes || bytes > bound.Bytes)
        {
            outcome.Violations.Add($"{where}: measured {nodes} nodes and {bytes} bytes, bound {bound}.");
        }

        if (bound.Bytes > 0)
        {
            outcome.WorstRatio = Math.Max(outcome.WorstRatio, (decimal)bytes / bound.Bytes);
        }
    }

    /// <summary>Gives each function position of a program that carries an expression, with the flag that the evaluator compiles it with.</summary>
    private static IEnumerable<(BindingReference Binding, bool State)> Positions(ServiceDefinition graph)
    {
        foreach (var pool in graph.Pools)
        {
            yield return (pool.Tenant!, false);
            yield return (pool.FairnessKey!, false);
        }

        foreach (var schedule in graph.Schedules)
        {
            yield return (schedule.Input!, false);
        }

        foreach (var workflow in graph.Workflows)
        {
            foreach (var node in workflow.Nodes)
            {
                yield return (node.Function!, node.Kind is NodeKind.Step or NodeKind.Join);
                foreach (var edge in node.Edges)
                {
                    yield return (edge.Function!, edge.Kind is not (EdgeKind.Case or EdgeKind.Iterate));
                }

                yield return (node.Dispatch?.Request!, false);
                yield return (node.Dispatch?.Operation!, false);
                yield return (node.Dispatch?.Deadline!, false);
                yield return (node.Subworkflow?.Input!, false);
                yield return (node.Subworkflow?.Completion!, true);
                yield return (node.Compensation?.Function!, true);
                yield return (node.Compensation?.Dispatch?.Request!, false);
                yield return (node.Compensation?.Dispatch?.Operation!, false);
                yield return (node.Compensation?.Dispatch?.Deadline!, false);
                yield return (node.Compensation?.Dispatch?.OnSuccess!, true);
                yield return (node.Emit?.Projection!, false);
            }
        }
    }

    private static string State(string tenant, string customer) =>
        "{\"total\":\"10.25\",\"count\":3,\"tags\":[\"a\"],\"note\":null,\"ok\":true,\"ratio\":1.50,\"tenant\":\"" + tenant + "\",\"customer\":\"" + customer + "\"}";

    private static JsonElement Json(string json)
    {
        var reader = new Utf8JsonReader(Encoding.UTF8.GetBytes(json));
        return JsonElement.ParseValue(ref reader);
    }

    private static JsonObject Node(string fixture) => CanonicalGraphJsonConformance.FixtureDocument(fixture);

    private static string Canonical(byte[] document) =>
        CanonicalGraphJson.TryCanonicalize(document, out var canonical, out _) ? Encoding.UTF8.GetString(canonical) : throw new InvalidOperationException();

    private static CompilerDiagnostic? Verdict(byte[] document, string root)
    {
        if (root == PortableServiceReader.SchemaAdapterRoot)
        {
            return PortableServiceReader.CheckSchemaAdapter(Canonical(document), PortableDeclarationFixtures.Shapes());
        }

        _ = ServiceCompiler.ReadPortableJson(Encoding.UTF8.GetString(document), PortableDeclarationFixtures.Programs(), out var diagnostic);
        return diagnostic;
    }

    private static string Code(string document) => Code(document, PortableDeclarationFixtures.Programs());

    private static string Code(string document, Func<string, string?>? programs)
    {
        var compilation = ServiceCompiler.CompileJson(document, null, programs);
        return compilation.Diagnostics.Length == 0
            ? "accepted"
            : string.Join("; ", compilation.Diagnostics.Select(diagnostic => $"{diagnostic.Code} {diagnostic.Source?.JsonPointer}"));
    }

    /// <summary>
    /// Generates one program from its seed: a chain of pure steps, branches and loops over the order state, then a
    /// dispatch whose deadline has passed and whose failure route goes back to the start of the chain.
    /// </summary>
    private static JsonObject Generated(int seed)
    {
        var random = new Random(seed);
        var expressions = new Expressions(random);
        int pure = random.Next(1, 12);
        var steps = new JsonArray();
        for (int index = 0; index < pure; index++)
        {
            string key = "p" + index.ToString(CultureInfo.InvariantCulture);
            string next = index + 1 < pure ? "p" + (index + 1).ToString(CultureInfo.InvariantCulture) : "d";
            switch (random.Next(10))
            {
                case < 6:
                    steps.Add(Step(key, next, expressions.Step()));
                    break;
                case < 8:
                    var routes = new JsonArray();
                    int cases = random.Next(1, 3);
                    ProcessCases(expressions, next, routes, cases);

                    routes.Add(Route("Otherwise", "otherwise", next, null));
                    steps.Add(new JsonObject { ["kind"] = "Branch", ["key"] = key, ["routes"] = routes });
                    break;
                default:
                    string body = "b" + index.ToString(CultureInfo.InvariantCulture);
                    int maximum = random.Next(8) == 0 ? random.Next(50, 400) : random.Next(1, 6);
                    steps.Add(new JsonObject
                    {
                        ["kind"] = "Loop",
                        ["key"] = key,
                        ["maxIterations"] = maximum,
                        ["routes"] = new JsonArray(Route("Iterate", "again", body, expressions.Truth(2)), Route("Exit", "exit", next, null)),
                    });
                    steps.Add(Step(body, key, expressions.Step()));
                    break;
            }
        }

        string Field(string input, params string[] path) =>
            "{\"kind\":\"field\",\"input\":\"" + input + "\",\"path\":[" + string.Join(",", path.Select(segment => "\"" + segment + "\"")) + "]}";

        string reducer = "{\"kind\":\"update\",\"target\":" + Field("state") + ",\"set\":[{\"path\":[\"customer\"],\"value\":"
            + (random.Next(2) == 0 ? "{\"kind\":\"text\",\"parts\":[" + Field("state", "customer") + "," + Field("failure", "code") + "]}" : Field("failure", "code")) + "}]}";
        steps.Add(new JsonObject
        {
            ["kind"] = "Dispatch",
            ["key"] = "d",
            ["dispatch"] = new JsonObject
            {
                ["job"] = new JsonObject { ["name"] = "charge", ["version"] = 1 },
                ["request"] = JsonNode.Parse(Field("state")),
                ["operation"] = JsonNode.Parse("""{"kind":"literal","value":{"type":"string","value":"op"}}"""),
                ["deadline"] = JsonNode.Parse("""{"kind":"literal","value":{"type":"instant","value":"2020-01-01T00:00:00.000Z"}}"""),
            },
            ["routes"] = new JsonArray(
                Route("Success", "success", "done", Field("result")),
                Route("Failure", "failure", "p0", reducer),
                Route("Cancelled", "cancelled", "done", null),
                Route("Superseded", "superseded", "done", null),
                new JsonObject { ["kind"] = "ReviewRequired", ["label"] = "review" }),
        });
        steps.Add(new JsonObject { ["kind"] = "End", ["key"] = "done" });

        var document = Node("features-absent/valid");
        document["workflows"] = new JsonArray(new JsonObject
        {
            ["key"] = new JsonObject { ["name"] = "generated", ["version"] = 1 },
            ["stateSchema"] = "order.v1",
            ["entry"] = "p0",
            ["steps"] = steps,
        });
        return document;

        static void ProcessCases(Expressions expressions, string next, JsonArray routes, int cases)
        {
            for (int item = 0; item < cases; item++)
            {
                routes.Add(Route("Case", "c" + item.ToString(CultureInfo.InvariantCulture), next, expressions.Truth(2)));
            }
        }
    }

    private static JsonObject Step(string key, string next, string expression) => new()
    {
        ["kind"] = "Step",
        ["key"] = key,
        ["routes"] = new JsonArray(Route("Next", "next", next, null)),
        ["expression"] = JsonNode.Parse(expression),
    };

    private static JsonObject Route(string kind, string label, string? target, string? expression)
    {
        var route = new JsonObject { ["kind"] = kind, ["label"] = label };
        if (target is not null)
        {
            route["target"] = target;
        }

        if (expression is not null)
        {
            route["expression"] = JsonNode.Parse(expression);
        }

        return route;
    }

    /// <summary>The counters and the faults of one run of the property.</summary>
    private sealed class PropertyOutcome
    {
        public List<string> Violations { get; } = [];

        public int Accepted { get; set; }

        public int Refused { get; set; }

        public int Hops { get; set; }

        public int Stopped { get; set; }

        public int DataFaults { get; set; }

        public long MostNodes { get; set; }

        public long MostBytes { get; set; }

        public decimal WorstRatio { get; set; }
    }

    /// <summary>Gives a new identity for each request.</summary>
    private sealed class Identities : IWorkflowIdentitySource
    {
        private int next;

        public Guid Next(WorkflowIdentityRole role, VersionedKey workflow, string node) => new(++this.next, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1);
    }

    /// <summary>Generates well-typed expressions over the order state, as JSON text.</summary>
    /// <param name="random">The source of choices, from the seed of the program.</param>
    private sealed class Expressions(Random random)
    {
        public string Step()
        {
            switch (random.Next(6))
            {
                case 0:
                    return "{\"kind\":\"if\",\"condition\":" + this.Truth(2) + ",\"then\":" + this.Update() + ",\"else\":" + Field("state") + "}";
                case 1:
                    return "{\"kind\":\"object\",\"members\":{\"total\":" + Field("state", "total") + ",\"count\":" + this.Integer(2)
                        + ",\"tenant\":" + this.Text(2) + ",\"customer\":" + this.Text(2) + "}}";
                default:
                    return this.Update();
            }
        }

        public string Truth(int depth)
        {
            switch (depth <= 0 ? random.Next(2) : random.Next(7))
            {
                case 0:
                    return Literal("boolean", random.Next(2) == 0 ? "true" : "false");
                case 1:
                    return Binary("less-than", this.Integer(depth - 1), this.Integer(depth - 1));
                case 2:
                    return Binary("equal", this.Text(depth - 1), this.Text(depth - 1));
                case 3:
                    return "{\"kind\":\"unary\",\"op\":\"not\",\"operand\":" + this.Truth(depth - 1) + "}";
                case 4:
                    return "{\"kind\":\"all\",\"operands\":[" + this.Truth(depth - 1) + "," + this.Truth(depth - 1) + "]}";
                case 5:
                    return "{\"kind\":\"any\",\"operands\":[" + this.Truth(depth - 1) + "," + this.Truth(depth - 1) + "]}";
                default:
                    return Binary("greater-than", Field("state", "count"), Literal("integer", random.Next(10).ToString(CultureInfo.InvariantCulture)));
            }
        }

        private static string Field(string input, params string[] path) =>
            "{\"kind\":\"field\",\"input\":\"" + input + "\",\"path\":[" + string.Join(",", path.Select(segment => "\"" + segment + "\"")) + "]}";

        private static string Literal(string type, string value) => "{\"kind\":\"literal\",\"value\":{\"type\":\"" + type + "\",\"value\":" + value + "}}";

        private static string Binary(string op, string left, string right) =>
            "{\"kind\":\"binary\",\"op\":\"" + op + "\",\"left\":" + left + ",\"right\":" + right + "}";

        private string Update()
        {
            var members = new[] { "count", "tenant", "customer", "note" }.Where(_ => random.Next(2) == 0).DefaultIfEmpty("count").ToArray();
            return "{\"kind\":\"update\",\"target\":" + Field("state") + ",\"set\":["
                + string.Join(",", members.Select(member => "{\"path\":[\"" + member + "\"],\"value\":" + (member == "count" ? this.Integer(2) : this.Text(random.Next(3))) + "}"))
                + "]}";
        }

        private string Integer(int depth)
        {
            switch (depth <= 0 ? random.Next(2) : random.Next(4))
            {
                case 0:
                    return Literal("integer", random.Next(10).ToString(CultureInfo.InvariantCulture));
                case 1:
                    return Field("state", "count");
                case 2:
                    return Binary("add", this.Integer(depth - 1), this.Integer(depth - 1));
                default:
                    return "{\"kind\":\"if\",\"condition\":" + this.Truth(depth - 1) + ",\"then\":" + this.Integer(depth - 1) + ",\"else\":" + this.Integer(depth - 1) + "}";
            }
        }

        private string Text(int depth)
        {
            switch (depth <= 0 ? random.Next(10) % 5 : random.Next(20))
            {
                case < 8:
                    return Literal("string", random.Next(2) == 0 ? "\"x\"" : "\"long-literal-value\"");
                case 8 or 9:
                    return Field("state", "tenant");
                case 10 or 11:
                    return Field("state", "customer");
                case < 15:
                    return "{\"kind\":\"unary\",\"op\":\"integer-to-string\",\"operand\":" + this.Integer(depth - 1) + "}";
                case < 18:
                    return "{\"kind\":\"text\",\"parts\":[" + this.Text(depth - 1) + "," + this.Text(depth - 1) + "]}";
                default:
                    return "{\"kind\":\"if\",\"condition\":" + this.Truth(depth - 1) + ",\"then\":" + this.Text(depth - 1) + ",\"else\":" + this.Text(depth - 1) + "}";
            }
        }
    }
}
