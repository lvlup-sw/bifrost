using System.Collections.Immutable;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests.Portable;

/// <summary>
/// Tests of the flat plan and the evaluator of portable expressions (task 2.6, DR-3, DR-4, DR-15).
/// </summary>
public sealed class PortableEvaluatorTests
{
    private const string Order = """{"total":"10.25","count":3,"tags":["a"],"note":null,"ok":true,"ratio":1.50,"tenant":"t1","customer":"c1"}""";
    private const string Other = """{"total":"1","count":9,"tenant":"t2","customer":"c2"}""";
    private const string CounterShape =
        """{"closed":true,"properties":{"count":{"type":"integer"},"note":{"type":"string"}},"required":["count","note"],"type":"object"}""";

    private const string Counter = """{"count":1000,"note":"x"}""";
    private const int Rounds = 200;

    private static readonly Guid Call = new("0f8fad5b-d9cb-469f-a165-70867728950e");
    private static readonly CompensationContext Undo = new("inv-1", "effect-1", Call, 2, "charge");
    private static readonly int[] NodeCounts = [1, 6, 100];

    /// <summary>The second input and the expected result of each function position of the shared fixtures.</summary>
    private static readonly Dictionary<string, (Func<JsonElement> Second, string Expected)> Positions = new(StringComparer.Ordinal)
    {
        ["step-expression"] = (None, Order.Replace("\"note\":null", "\"note\":\"n-3\"", StringComparison.Ordinal)),
        ["branch-case"] = (None, "true"),
        ["loop-guard"] = (None, "false"),
        ["sleep-duration"] = (None, "\"PT1S\""),
        ["sleep-until"] = (() => PortableInputs.DatabaseClock(new DateTimeOffset(2026, 12, 17, 0, 0, 0, TimeSpan.Zero)), "\"2026-12-17T00:00:05.000Z\""),
        ["dispatch-request"] = (None, Order),
        ["dispatch-operation"] = (None, "\"charge-1\""),
        ["dispatch-deadline"] = (None, "\"2026-12-17T00:01:00.000Z\""),
        ["outcome-success"] = (() => Json(Other), Other),
        ["outcome-failure"] = (() => PortableInputs.Failure("declined", null), Order.Replace("\"note\":null", "\"note\":\"declined\"", StringComparison.Ordinal)),
        ["outcome-cancelled"] = (() => PortableInputs.Cancellation(null), Order),
        ["outcome-superseded"] = (() => PortableInputs.Supersession(7), Order.Replace("\"count\":3", "\"count\":7", StringComparison.Ordinal)),
        ["outcome-review"] = (() => PortableInputs.Review("check", "see log"), Order.Replace("\"note\":null", "\"note\":\"see log\"", StringComparison.Ordinal)),
        ["signal-reducer"] = (() => Json(Other), Other),
        ["signal-timeout"] = (None, Order.Replace("\"note\":null", "\"note\":\"timed out\"", StringComparison.Ordinal)),
        ["subworkflow-input"] = (None, Order),
        ["subworkflow-completion"] = (() => PortableInputs.Child(null, Call, EdgeKind.Success, Json(Other)), Other),
        ["first-child-completion"] = (() => PortableInputs.Child("c1", Call, EdgeKind.Success, Json(Other)), Other[..^1] + ",\"note\":\"c1\"}"),
        ["first-child-select"] = (None, "{\"complete\":false,\"eligible\":[],\"starts\":[{\"input\":" + Order + ",\"key\":\"c1\"}]}"),
        ["join-merge"] = (() => Json("[{\"arm\":\"left\",\"outcome\":\"Success\",\"state\":" + Order + "},{\"arm\":\"right\",\"outcome\":\"Failure\",\"state\":" + Order + "}]"),
            Order.Replace("\"count\":3", "\"count\":2", StringComparison.Ordinal)),
        ["join-merge-member"] = (() => Json("[{\"arm\":\"left\",\"outcome\":\"Success\",\"state\":" + Other + "},{\"arm\":\"right\",\"outcome\":\"Failure\",\"state\":" + Order + "}]"), Other),
        ["member-one-form"] = (None, Order),
        ["if-object-unify"] = (None, Order),
        ["compensation-reducer"] = (() => PortableInputs.Compensation(Undo), Order.Replace("\"note\":null", "\"note\":\"charge\"", StringComparison.Ordinal)),
        ["compensation-request"] = (() => PortableInputs.Compensation(Undo), Order.Replace("\"note\":null", "\"note\":\"effect-1\"", StringComparison.Ordinal)),
        ["compensation-operation"] = (() => PortableInputs.Compensation(Undo), "\"refund-inv-1\""),
        ["compensation-deadline"] = (() => PortableInputs.Compensation(Undo), "\"2026-12-18T00:00:00.000Z\""),
        ["compensation-on-success"] = (() => Json(Other), Other),
        ["terminal-emission"] = (
            () => PortableInputs.Receipt(new CompletionReceipt(
                Call, Call, "t1", "scope", 1, new VersionedKey("parent", 2), new string('a', 64), "activation", "finish", 5, null, null, null, null, null)),
            "{\"big\":\"-90071992547409910\",\"count\":3,\"end\":\"finish\",\"runId\":\"" + Call.ToString("D") + "\"}"),
        ["pool-tenant"] = (None, "\"t1\""),
        ["pool-fairness"] = (None, "\"c1\""),
        ["schedule-input"] = (None, "{\"count\":4,\"customer\":\"nightly\",\"tenant\":\"t1\",\"total\":\"0\"}"),
    };

    /// <summary>Gets the names of the valid fixtures that hold an expression of a service position.</summary>
    /// <returns>The names.</returns>
    public static IEnumerable<string> PositionFixtures() => PortableDeclarationFixtures.Load()
        .Where(fixture => fixture.Valid && fixture.Root == PortableServiceReader.DefinitionRoot && Positions.ContainsKey(fixture.Case))
        .Select(fixture => fixture.Name);

    /// <summary>
    /// The expression of each function position of the shared fixtures gives its expected result. Each named input
    /// has the wire shape of the contract: the builders of the planner make it, and the expression reads it.
    /// An update keeps the bytes of the members that it does not set, such as the number <c>1.50</c>.
    /// </summary>
    /// <param name="name">The fixture name.</param>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    [MethodDataSource(nameof(PositionFixtures))]
    public async Task EachFunctionPositionEvaluatesItsWireInputs(string name)
    {
        var fixture = PortableDeclarationFixtures.Load().Single(candidate => candidate.Name == name);
        var functions = new PortableFunctions(Compile(CanonicalGraphJsonConformance.FixtureDocument(name).ToJsonString()));
        var (second, expected) = Positions[fixture.Case];
        var function = new BindingReference(PortableServiceReader.ExpressionId(fixture.Pointer), [], string.Empty) { Expression = "{}" };
        var first = fixture.Case switch
        {
            "schedule-input" => PortableInputs.Occurrence(new ScheduleOccurrence("nightly", 4, new DateTimeOffset(2026, 12, 17, 0, 0, 0, TimeSpan.Zero))),
            _ => Json(Order),
        };

        var result = functions.Invoke(function, [first, second()]);

        await Assert.That(result.GetRawText()).IsEqualTo(expected);
    }

    /// <summary>Every case of the shared fixtures that holds an expression has an entry in the table of this class.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task TheTableCoversEveryExpressionPositionOfTheFixtures()
    {
        string[] elsewhere = ["approval-route", "run-migration", "schema-adapter"];
        var cases = PortableDeclarationFixtures.Load()
            .Where(fixture => fixture.Valid && fixture.Pointer.Length != 0 && !fixture.Name.StartsWith("features-", StringComparison.Ordinal)
                && !fixture.Name.StartsWith("instant-", StringComparison.Ordinal) && !fixture.Name.StartsWith("duration-", StringComparison.Ordinal)
                && !fixture.Name.StartsWith("decimal-", StringComparison.Ordinal))
            .Select(fixture => fixture.Case)
            .ToArray();

        await Assert.That(cases.Except(Positions.Keys).Except(elsewhere)).IsEmpty();
        await Assert.That(Positions.Keys.Except(cases)).IsEmpty();
        await Assert.That(Positions.Count).IsEqualTo(32);
    }

    /// <summary>
    /// A <c>member</c> read follows the rules of a field path on the value of its operand: an element of <c>arms</c>, a
    /// constructed object or a choice. An optional member that is absent and a read through null give null, a required
    /// member that is absent fails, and a decimal string of a constructed member reads as a decimal. The plan refuses the
    /// longer form of a read and an empty path.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task AMemberReadFollowsTheFieldRulesOnTheValueOfItsOperand()
    {
        const string ArmShape =
            """{"type":"array","items":{"type":"object","closed":true,"required":["arm","state"],"properties":{"arm":{"type":"string"},"state":{"type":"object","required":["total"],"properties":{"total":{"type":"string","format":"decimal"},"note":{"type":"string","nullable":true}}}}}}""";
        const string Arms = """[{"arm":"a","state":{"total":"1.25"}},{"arm":"b","state":null},{"arm":"c","state":{"note":"x"}}]""";
        string[] inputs = ["state", "arms"];
        string Arm(int position, params string[] path) =>
            "{\"kind\":\"member\",\"operand\":" + Binary("index", Field("arms"), Literal("integer", position.ToString(CultureInfo.InvariantCulture)))
            + ",\"path\":[" + string.Join(",", path.Select(segment => "\"" + segment + "\"")) + "]}";
        string Run(string expression) => Evaluate(expression, inputs, ["{}", Arms], [null, ArmShape]);

        var sum = Run(Binary("add", Arm(0, "state", "total"), Literal("decimal", "\"0.75\"")));
        var absent = Run(Arm(0, "state", "note"));
        var throughNull = Run(Arm(1, "state", "note"));
        var whole = Run(Arm(0, "state"));
        var missing = Fault(() => Run(Arm(2, "state", "total")));
        var notObject = Fault(() => Run(Arm(0, "arm", "x")));
        var made = Run(Binary(
            "add",
            "{\"kind\":\"member\",\"operand\":{\"kind\":\"object\",\"members\":{\"t\":" + Literal("decimal", "\"2.5\"") + "}},\"path\":[\"t\"]}",
            Literal("decimal", "\"0.5\"")));

        await Assert.That(sum).IsEqualTo("\"2\"");
        await Assert.That(absent).IsEqualTo("null");
        await Assert.That(throughNull).IsEqualTo("null");
        await Assert.That(whole).IsEqualTo("""{"total":"1.25"}""");
        await Assert.That(missing).IsEqualTo(PortableFaultKind.Missing);
        await Assert.That(notObject).IsEqualTo(PortableFaultKind.Type);
        await Assert.That(made).IsEqualTo("\"3\"");
        await Assert.That(() => Run("{\"kind\":\"member\",\"operand\":" + Field("arms") + ",\"path\":[\"x\"]}")).Throws<PortablePlanException>();
        await Assert.That(() => Run("{\"kind\":\"member\",\"operand\":" + Binary("index", Field("arms"), Literal("integer", "0")) + ",\"path\":[]}"))
            .Throws<PortablePlanException>();
    }

    /// <summary>A run migration and a schema adapter evaluate their one input, and a sleep gives its duration to the planner.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task MigrationAdapterAndSleepEvaluate()
    {
        var migrating = Compile(CanonicalGraphJsonConformance.FixtureDocument("run-migration/valid").ToJsonString());
        var migrated = new PortableFunctions(migrating).Migrate(migrating.Graph.Workflows[1].Migrations[0], Json(Order));

        var adapter = PortableDeclarationFixtures.Load().Single(fixture => fixture.Name == "schema-adapter/valid");
        using var document = JsonDocument.Parse(adapter.Document);
        string adapted = Evaluate(document.RootElement.GetProperty("expression").GetRawText(), ["payload"], [Order]);

        var sleeping = Compile(CanonicalGraphJsonConformance.FixtureDocument("sleep-duration/valid").ToJsonString());
        var planner = new WorkflowPlanner(sleeping.Transitions[1], new PortableFunctions(sleeping));
        var nap = sleeping.Graph.Workflows[1].Nodes.Single(node => node.Kind == NodeKind.Sleep);
        var slow = planner.SleepDuration(nap.Key, nap, Json(Order.Replace("10.25", "10.5", StringComparison.Ordinal)));

        await Assert.That(migrated.GetRawText()).IsEqualTo(Order);
        await Assert.That(adapted).IsEqualTo(Order.Replace("\"ok\":true", "\"ok\":false", StringComparison.Ordinal));
        await Assert.That(planner.SleepDuration(nap.Key, nap, Json(Order))).IsEqualTo(TimeSpan.FromSeconds(1));
        await Assert.That(slow).IsEqualTo(TimeSpan.FromMilliseconds(1));
    }

    /// <summary>
    /// Each named input that the platform makes has the wire shape of the contract. A member without a value is absent,
    /// never null. The <c>child</c> input of a single call has no key. An instant has three fraction digits and <c>Z</c>.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task NamedInputsHaveTheWireShapeOfTheContract()
    {
        var at = new DateTimeOffset(2026, 12, 17, 8, 30, 0, 250, TimeSpan.FromHours(2));
        var receipt = new CompletionReceipt(
            Call, Call, "t1", "s1", 3, new VersionedKey("flow", 2), "digest", "activation", "done", 9,
            new TerminalApproval(Call, "gate", "approvers", Call, "Approved", null, at), null, Call, 4, null);
        string id = Call.ToString("D");

        await Assert.That(PortableInputs.Failure("declined", null).GetRawText()).IsEqualTo("{\"code\":\"declined\"}");
        await Assert.That(PortableInputs.Failure("declined", "no funds").GetRawText()).IsEqualTo("{\"code\":\"declined\",\"detail\":\"no funds\"}");
        await Assert.That(PortableInputs.Cancellation(null).GetRawText()).IsEqualTo("{}");
        await Assert.That(PortableInputs.Cancellation("stop").GetRawText()).IsEqualTo("{\"reason\":\"stop\"}");
        await Assert.That(PortableInputs.Supersession(7).GetRawText()).IsEqualTo("{\"generation\":7}");
        await Assert.That(PortableInputs.Review("check", null).GetRawText()).IsEqualTo("{\"code\":\"check\"}");
        await Assert.That(PortableInputs.Child(null, Call, EdgeKind.Success, Json("5")).GetRawText())
            .IsEqualTo("{\"callId\":\"" + id + "\",\"outcome\":\"Success\",\"state\":5}");
        await Assert.That(PortableInputs.Child("a", Call, EdgeKind.Failure, Json("5")).GetRawText())
            .IsEqualTo("{\"key\":\"a\",\"callId\":\"" + id + "\",\"outcome\":\"Failure\",\"state\":5}");
        await Assert.That(PortableInputs.Compensation(new CompensationContext("inv-1", string.Empty, Call, 2)).GetRawText())
            .IsEqualTo("{\"invocationId\":\"inv-1\",\"effectId\":\"inv-1\",\"rollbackId\":\"" + id + "\",\"sequence\":2}");
        await Assert.That(PortableInputs.Occurrence(new ScheduleOccurrence("nightly", 4, at)).GetRawText())
            .IsEqualTo("{\"schedule\":\"nightly\",\"generation\":4,\"occursAt\":\"2026-12-17T06:30:00.250Z\"}");
        await Assert.That(PortableInputs.Receipt(receipt).GetRawText()).IsEqualTo(
            "{\"emissionId\":\"" + id + "\",\"runId\":\"" + id + "\",\"tenant\":\"t1\",\"scope\":\"s1\",\"generation\":3,"
            + "\"workflow\":{\"name\":\"flow\",\"version\":2},\"graphDigest\":\"digest\",\"activationId\":\"activation\",\"end\":\"done\",\"revision\":9,"
            + "\"approval\":{\"cursorId\":\"" + id + "\",\"node\":\"gate\",\"grant\":\"approvers\",\"decisionId\":\"" + id
            + "\",\"outcome\":\"Approved\",\"decidedAt\":\"2026-12-17T06:30:00.250Z\"},\"workId\":\"" + id + "\",\"outcomeRevision\":4}");
        await Assert.That(() => PortableInputs.Occurrence(new ScheduleOccurrence("nightly", 4, at.AddTicks(1)))).Throws<PortableEvaluationException>();
        await Assert.That(PortableInputs.ArmOutcome("succeeded")).IsEqualTo("Success");
        await Assert.That(new WorkflowDispatchOutcome(EdgeKind.Failure, default, null, null, 1).ReducerArgument(portable: true).GetRawText())
            .IsEqualTo("{\"code\":\"failed\"}");
        await Assert.That(new WorkflowDispatchOutcome(EdgeKind.Failure, default, null, null, 1).ReducerArgument().GetRawText())
            .IsEqualTo("{\"code\":\"failed\",\"detail\":null}");
    }

    /// <summary>
    /// Arithmetic is exact. A sum of decimals is the decimal sum, an integer past 2^53 keeps every digit, and an
    /// integer of any size adds without a limit. A binary floating-point type gives a different answer in each case.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task ArithmeticIsExactAndNoOperatorUsesBinaryFloatingPoint()
    {
        string state = """{"a":"0.1","b":"0.2","n":0.1,"m":0.2,"big":"9007199254740993","huge":"340282366920938463463374607431768211455000000000000000001"}""";
        string[] inputs = ["state"];

        await Assert.That(Evaluate(Binary("equal", Binary("add", Field("state", "a"), Field("state", "b")), Literal("decimal", "\"0.3\"")), inputs, [state])).IsEqualTo("true");
        await Assert.That(Evaluate(Binary("equal", Binary("add", Field("state", "n"), Field("state", "m")), Literal("decimal", "\"0.3\"")), inputs, [state])).IsEqualTo("true");
        await Assert.That(Evaluate(Binary("add", Field("state", "a"), Field("state", "b")), inputs, [state])).IsEqualTo("\"0.3\"");
        await Assert.That(Evaluate(Binary("add", Field("state", "big"), Literal("integer", "1")), inputs, [state])).IsEqualTo("\"9007199254740994\"");
        await Assert.That(Evaluate(Binary("add", Field("state", "huge"), Field("state", "huge")), inputs, [state]))
            .IsEqualTo("\"680564733841876926926749214863536422910000000000000000002\"");
        await Assert.That(Evaluate(Binary("subtract", Literal("integer-string", "\"170141183460469231731687303715884105727\""), Literal("integer", "-1")), inputs, [state]))
            .IsEqualTo("\"170141183460469231731687303715884105728\"");
        await Assert.That(Evaluate(Binary("less-than", Literal("decimal", "\"0.1\""), Literal("integer", "1")), inputs, [state])).IsEqualTo("true");
        await Assert.That(Evaluate(Unary("integer-to-string", Binary("add", Field("state", "big"), Literal("integer", "1"))), inputs, [state])).IsEqualTo("\"9007199254740994\"");
        await Assert.That(Evaluate(Binary("subtract", Literal("instant", "\"2026-12-17T00:00:00.000Z\""), Literal("instant", "\"2026-12-16T23:59:59.250Z\"")), inputs, [state]))
            .IsEqualTo("\"PT0.75S\"");
        await Assert.That(Evaluate(Binary("add", Literal("duration", "\"PT1.5S\""), Literal("duration", "\"PT0.5S\"")), inputs, [state])).IsEqualTo("\"PT2S\"");

        var decimalOverflow = Fault(() => Evaluate(Binary("add", Literal("decimal", "\"999999999999999999.5\""), Literal("decimal", "\"0.5\"")), inputs, [state]));
        var negativeDuration = Fault(() => Evaluate(Binary("subtract", Literal("duration", "\"PT1S\""), Literal("duration", "\"PT2S\"")), inputs, [state]));
        var finer = Fault(() => Evaluate(Field("state", "x"), inputs, ["""{"x":0.12345678901}"""]));
        var words = Fault(() => Evaluate(Binary("less-than", Literal("string", "\"a\""), Literal("string", "\"b\"")), inputs, [state]));
        await Assert.That(decimalOverflow).IsEqualTo(PortableFaultKind.Overflow);
        await Assert.That(negativeDuration).IsEqualTo(PortableFaultKind.Overflow);
        await Assert.That(finer).IsEqualTo(PortableFaultKind.Form);
        await Assert.That(words).IsEqualTo(PortableFaultKind.Type);

        var floating = new Regex(@"\b(double|float|Double|Single|Half|NFloat)\b|Math\.(Pow|Round|Floor|Ceiling)|From(Milliseconds|Seconds|Minutes|Hours|Days)\(", RegexOptions.CultureInvariant);
        string folder = Path.Combine(TestRepository.Root, "src", "Bifrost", "Execution", "Portable");
        string[] sources = Directory.GetFiles(folder, "*.cs");
        await Assert.That(sources.Length).IsGreaterThanOrEqualTo(4);
        foreach (string source in sources)
        {
            var found = floating.Matches(await File.ReadAllTextAsync(source)).Select(match => Path.GetFileName(source) + ": " + match.Value).ToArray();
            await Assert.That(found).IsEmpty();
        }

        await Assert.That(floating.IsMatch("TimeSpan.FromSeconds(1.5)")).IsTrue();
        await Assert.That(floating.IsMatch("double x")).IsTrue();
    }

    /// <summary>
    /// A value is written in the form that the pinned schema gives its place, and a value that does not fit fails.
    /// Without a schema a value has its own form: an integer is a JSON number in the safe range and a string outside it.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task ResultsHaveTheFormOfTheirSchema()
    {
        const string Shape =
            """{"type":"object","closed":true,"properties":{"count":{"type":"integer"},"big":{"type":"string","format":"integer"},"total":{"type":"string","format":"decimal"},"ratio":{"type":"number"},"due":{"type":"string","format":"instant"},"wait":{"type":"string","format":"duration"}},"required":["count"]}""";
        const string State = """{"count":5,"big":"7","total":"2.5","ratio":0.50,"due":"2026-12-17T00:00:00.000Z","wait":"PT1S","other":1.250}""";
        string[] inputs = ["state"];
        string Run(string expression, bool state = true) => Evaluate(expression, inputs, [State], [Shape], Shape, state);
        string seven = Binary("add", Field("state", "count"), Literal("integer", "2"));

        await Assert.That(Run(Update(Field("state"), ("count", seven), ("big", seven), ("total", seven), ("ratio", seven))))
            .IsEqualTo("""{"count":7,"big":"7","total":"7","ratio":7,"due":"2026-12-17T00:00:00.000Z","wait":"PT1S","other":1.250}""");
        await Assert.That(Run(Update(Field("state"), ("total", Binary("add", Field("state", "total"), Field("state", "ratio"))), ("ratio", Binary("add", Field("state", "total"), Field("state", "ratio"))))))
            .IsEqualTo("""{"count":5,"big":"7","total":"3","ratio":3,"due":"2026-12-17T00:00:00.000Z","wait":"PT1S","other":1.250}""");
        await Assert.That(Run(Update(Field("state"), ("due", Binary("add", Field("state", "due"), Field("state", "wait"))), ("wait", Binary("add", Field("state", "wait"), Field("state", "wait"))))))
            .IsEqualTo("""{"count":5,"big":"7","total":"2.5","ratio":0.50,"due":"2026-12-17T00:00:01.000Z","wait":"PT2S","other":1.250}""");
        await Assert.That(Run(Update(Field("state"), ("added", Literal("integer-string", "\"9007199254740993\"")), ("count", Field("state", "big")))))
            .IsEqualTo("""{"count":7,"big":"7","total":"2.5","ratio":0.50,"due":"2026-12-17T00:00:00.000Z","wait":"PT1S","other":1.250,"added":"9007199254740993"}""");
        await Assert.That(Run(Update(Field("state"), ("count", seven)), state: false))
            .IsEqualTo("""{"count":7,"big":"7","total":"2.5","ratio":0.50,"due":"2026-12-17T00:00:00.000Z","wait":"PT1S","other":1.250}""");

        var unsafeCount = Fault(() => Run(Update(Field("state"), ("count", Literal("integer-string", "\"9007199254740992\"")))));
        var fractionCount = Fault(() => Run(Update(Field("state"), ("count", Field("state", "total")))));
        var textCount = Fault(() => Run(Update(Field("state"), ("count", Literal("string", "\"x\"")))));
        var missing = Fault(() => Evaluate(Field("state", "count"), inputs, ["{}"], [Shape], null));
        var absentParent = Fault(() => Run(Update(Field("state"), ("nowhere.inside", seven))));
        await Assert.That(unsafeCount).IsEqualTo(PortableFaultKind.Overflow);
        await Assert.That(fractionCount).IsEqualTo(PortableFaultKind.Type);
        await Assert.That(textCount).IsEqualTo(PortableFaultKind.Type);
        await Assert.That(missing).IsEqualTo(PortableFaultKind.Missing);
        await Assert.That(absentParent).IsEqualTo(PortableFaultKind.Missing);
        await Assert.That(Evaluate(Field("state", "big"), inputs, ["{}"], [Shape], null)).IsEqualTo("null");
    }

    /// <summary>
    /// A result is the same before and after a <c>jsonb</c> round trip of the inputs (DR-3). PostgreSQL <c>jsonb</c>
    /// sorts the members of an object, keeps the last of a repeated member, removes white space and writes a number
    /// without an exponent. Operators work on decoded values, so none of these changes a result.
    /// A control proves that the comparison can fail.
    /// </summary>
    /// <param name="expression">The expression.</param>
    /// <param name="state">True to evaluate the expression as a step, which changes the state in place.</param>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    [MethodDataSource(nameof(RoundTripExpressions))]
    public async Task ResultsAreEqualBeforeAndAfterAJsonbRoundTrip(string expression, bool state)
    {
        const string Stored = """
            { "zeta" : 1e2, "b":{"y":"2.5" ,"x":1.50, "deep":{"k":[1, 2.0, 3e0]}}, "count": 100.0, "label":"café \"q\"",
              "big":"12345678901234567890", "ratio": 2.5E-1, "flag":true, "none":null, "count": 7, "a":"0.75", "list":[ {"v":1}, {"v":2} ] }
            """;
        const string Second = """{ "state": {"n": 1.0e1, "s":"x"}, "callId":"c", "outcome":"Success" }""";
        string[] inputs = ["state", "child"];

        string before = Evaluate(expression, inputs, [Stored, Second], state: state);
        string after = Evaluate(expression, inputs, [Jsonb(Stored), Jsonb(Second)], state: state);

        await Assert.That(Jsonb(after)).IsEqualTo(Jsonb(before));
        await Assert.That(Jsonb(Stored)).IsNotEqualTo(Stored);
        await Assert.That(Jsonb("""{"b":1e2,"a":1.50,"b":2}""")).IsEqualTo("""{"a":1.50,"b":2}""");
        await Assert.That(Jsonb("""[1.5e1,1E-2,-0,100.0,1e2]""")).IsEqualTo("[15,0.01,0,100.0,100]");
        await Assert.That(Jsonb(Evaluate(Field("state", "count"), inputs, [Stored, Second]))).IsNotEqualTo(Jsonb(Evaluate(Field("state", "zeta"), inputs, [Stored, Second])));
    }

    /// <summary>Gets the expressions of the round-trip test: each kind and each operator, as a value and as a step.</summary>
    /// <returns>The expressions.</returns>
    public static IEnumerable<Func<(string Expression, bool State)>> RoundTripExpressions()
    {
        string count = Field("state", "count");
        string[] values =
        [
            Field("state"),
            Field("state", "b"),
            Field("state", "b", "deep", "k"),
            Field("child", "state"),
            Binary("add", count, Field("state", "zeta")),
            Binary("add", Field("state", "b", "x"), Field("state", "ratio")),
            Binary("subtract", Field("state", "a"), Field("state", "b", "y")),
            Binary("add", Field("state", "big"), Field("child", "state", "n")),
            Binary("equal", Field("state", "zeta"), Literal("integer", "100")),
            Binary("equal", Field("state", "label"), Literal("string", "\"caf\\u00e9 \\\"q\\\"\"")),
            Binary("not-equal", Field("state", "none"), Field("state", "absent")),
            Binary("less-than-or-equal", Field("state", "ratio"), Field("state", "a")),
            Binary("greater-than", Binary("index", Field("state", "b", "deep", "k"), Literal("integer", "2")), Field("state", "b", "x")),
            Unary("length", Field("state", "list")),
            Unary("not", Field("state", "flag")),
            Unary("integer-to-string", count),
            "{\"kind\":\"all\",\"operands\":[" + Field("state", "flag") + "," + Binary("greater-than-or-equal", count, Literal("integer", "7")) + "]}",
            "{\"kind\":\"any\",\"operands\":[" + Unary("not", Field("state", "flag")) + "," + Binary("equal", count, Literal("integer", "100")) + "]}",
            "{\"kind\":\"if\",\"condition\":" + Field("state", "flag") + ",\"then\":" + Field("state", "b") + ",\"else\":" + Field("state", "list") + "}",
            "{\"kind\":\"text\",\"parts\":[" + Field("state", "label") + "," + Unary("integer-to-string", count) + "," + Field("child", "state", "s") + "]}",
            "{\"kind\":\"object\",\"members\":{\"n\":" + count + ",\"copy\":" + Field("state", "b") + ",\"sum\":" + Binary("add", Field("state", "zeta"), Field("state", "ratio")) + "}}",
            "{\"kind\":\"array\",\"items\":[" + Field("state", "zeta") + "," + Field("state", "list") + "," + Field("child") + "]}",
            Update(Field("state"), ("count", Binary("add", count, Literal("integer", "1"))), ("b.x", Field("state", "ratio")), ("fresh", Field("child", "state", "n"))),
            Update(Field("state"), ("b", Field("child", "state")), ("b.n", count), ("zeta", Field("state", "big"))),
            Update(Field("state", "b"), ("deep.k", Unary("length", Field("state", "list"))), ("y", Binary("add", Field("state", "b", "y"), Field("state", "a")))),
            Update(Update(Field("state"), ("count", Field("state", "zeta"))), ("count", Binary("add", count, count)), ("b.deep", Field("state", "list"))),
            "{\"kind\":\"if\",\"condition\":" + Binary("equal", count, Literal("integer", "7")) + ",\"then\":" + Update(Field("state"), ("flag", Unary("not", Field("state", "flag")))) + ",\"else\":" + Field("state") + "}",
        ];
        foreach (string expression in values)
        {
            yield return () => (expression, false);
            yield return () => (expression, true);
        }
    }

    /// <summary>
    /// A walk of pure nodes parses nothing, writes the state once and parses that text once, for any number of nodes.
    /// Its allocation is equal for 1, 6 and 100 pure nodes, on the planner and on the local runner (DR-4, DR-15).
    /// A legacy walk of the same shape allocates for each node, so the comparison can fail.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task AllocationIsEqualForOneSixAndOneHundredPureNodesWithOneParseAndOneWrite()
    {
        var walk = new long[NodeCounts.Length];
        var run = new long[NodeCounts.Length];
        var identity = new long[NodeCounts.Length];
        var typed = new long[NodeCounts.Length];
        var writes = new long[NodeCounts.Length];
        var parses = new long[NodeCounts.Length];
        var results = new string[NodeCounts.Length];
        for (int index = 0; index < NodeCounts.Length; index++)
        {
            int nodes = NodeCounts[index];
            var service = Compile(CounterDocument(nodes));
            var functions = new PortableFunctions(service);
            var planner = new WorkflowPlanner(service.Transitions.Single(), functions);
            var state = Json(Counter);
            walk[index] = Measure(() => WalkAll(planner, state));
            results[index] = WalkAll(planner, state).GetRawText();
            long writesBefore = functions.Counters.Writes;
            long parsesBefore = functions.Counters.Parses;
            _ = WalkAll(planner, state);
            writes[index] = functions.Counters.Writes - writesBefore;
            parses[index] = functions.Counters.Parses - parsesBefore;

            run[index] = await MeasureRunsAsync(service, functions, state);
            identity[index] = await MeasureRunsAsync(LegacyCounter(nodes), new IdentityBindings(), state);
            typed[index] = await MeasureRunsAsync(LegacyCounter(nodes), new TypedBindings(), state);
        }

        Console.WriteLine($"Allocation in bytes for 1, 6 and 100 pure nodes. Portable walk: {string.Join(", ", walk)}. "
            + $"Portable run on the local runner: {string.Join(", ", run)}. Legacy run with a function that returns its argument: {string.Join(", ", identity)}. "
            + $"Legacy run with a typed C# function: {string.Join(", ", typed)}.");

        await Assert.That(results).IsEquivalentTo(["""{"count":1001,"note":"x"}""", """{"count":1006,"note":"x"}""", """{"count":1100,"note":"x"}"""]);
        await Assert.That(writes).IsEquivalentTo(new long[] { 1, 1, 1 });
        await Assert.That(parses).IsEquivalentTo(new long[] { 1, 1, 1 });
        await Assert.That(walk[1]).IsEqualTo(walk[0]);
        await Assert.That(walk[2]).IsEqualTo(walk[0]);
        await Assert.That(run[1]).IsEqualTo(run[0]);
        await Assert.That(run[2]).IsEqualTo(run[0]);
        await Assert.That(identity[1]).IsEqualTo(identity[0]);
        await Assert.That(identity[2]).IsEqualTo(identity[0]);
        await Assert.That(typed[2]).IsGreaterThan(run[2]);
    }

    /// <summary>
    /// A guard reads the state as the earlier steps of the same walk left it, and the walk still writes the state once.
    /// When a step fails, the cursor keeps the node that failed and the state from before that node.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task GuardsReadThroughTheChangesOfTheWalkAndAFailedStepKeepsTheStateBeforeIt()
    {
        string count = Field("state", "count");
        string increment = Update(Field("state"), ("count", Binary("add", count, Literal("integer", "1"))));
        var looping = Compile(Document(
            "again",
            Step("Loop", "again", "\"maxIterations\":50", Route("Iterate", "body", Binary("less-than", count, Literal("integer", "1003"))), Route("Exit", "pick", null)),
            Step("Step", "body", "\"expression\":" + increment, Route("Next", "again", null)),
            Step("Branch", "pick", null, Route("Case", "low", Binary("less-than", count, Literal("integer", "1003"))), Route("Case", "high", Binary("equal", count, Literal("integer", "1003"))), Route("Otherwise", "done", null)),
            Step("Step", "low", "\"expression\":" + Field("state"), Route("Next", "done", null)),
            Step("Step", "high", "\"expression\":" + Update(Field("state"), ("note", Literal("string", "\"high\""))), Route("Next", "done", null)),
            "{\"kind\":\"End\",\"key\":\"done\"}"));
        var functions = new PortableFunctions(looping);
        var planner = new WorkflowPlanner(looping.Transitions.Single(), functions);

        var final = WalkAll(planner, Json(Counter));

        var failing = Compile(Document(
            "one",
            Step("Step", "one", "\"expression\":" + increment, Route("Next", "two", null)),
            Step("Step", "two", "\"expression\":" + Update(Field("state"), ("count", Binary("add", count, Literal("integer-string", "\"9007199254740991\"")))), Route("Next", "done", null)),
            "{\"kind\":\"End\",\"key\":\"done\"}"));
        var failingPlanner = new WorkflowPlanner(failing.Transitions.Single(), new PortableFunctions(failing));
        var cursor = failingPlanner.Enter(Json(Counter));
        PortableEvaluationException? thrown = null;
        try
        {
            failingPlanner.Walk(ref cursor);
        }
        catch (PortableEvaluationException exception)
        {
            thrown = exception;
        }

        await Assert.That(final.GetRawText()).IsEqualTo("""{"count":1003,"note":"high"}""");
        await Assert.That(functions.Counters.Writes).IsEqualTo(1L);
        await Assert.That(thrown?.Kind).IsEqualTo(PortableFaultKind.Overflow);
        await Assert.That(failingPlanner.Table.TryGetNodeIndex("two", out int two) && cursor.Node == two).IsTrue();
        await Assert.That(cursor.State.GetRawText()).IsEqualTo("""{"count":1001,"note":"x"}""");
    }

    /// <summary>
    /// A walk that holds its changes in the frame gives the state that step-by-step evaluation gives, where each step
    /// writes its whole result. The steps set nested members, read an object whose members changed, replace an object
    /// that has changed members, build the state anew, and set more members than the frame lists at one time.
    /// A walk with one changed step gives another state, so the comparison can fail. The steps copy members of the state
    /// several times, so for a state at its limit of 256 KiB the whole chain can write more than 4 MiB in one transition,
    /// and publication refuses it with <c>BF131</c>. The chain therefore runs as two walks, and each walk writes once.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task AWalkGivesTheStateOfStepByStepEvaluation()
    {
        const string Start = """{"count":1000,"note":"x","a":{"x":1,"y":{"z":2}},"list":[1,2]}""";
        string shape = WideShape();
        string count = Field("state", "count");
        string one = Literal("integer", "1");
        string many = Update(Field("state"), [.. Enumerable.Range(0, 70).Select(index => ("m" + index, Binary("add", count, Literal("integer", index.ToString(CultureInfo.InvariantCulture)))))]);
        string[] steps =
        [
            Update(Field("state"), ("a.x", Binary("add", count, one))),
            Update(Field("state"), ("copy", Field("state", "a"))),
            Update(Field("state"), ("a.y.z", Field("state", "a", "x")), ("count", Binary("add", count, one))),
            Update(Field("state"), ("a", "{\"kind\":\"object\",\"members\":{\"x\":" + count + ",\"y\":{\"kind\":\"object\",\"members\":{\"z\":" + Unary("length", Field("state", "list")) + "}}}}")),
            Update(Field("state"), ("a.y.z", Binary("add", Field("state", "a", "x"), one))),
            "{\"kind\":\"if\",\"condition\":" + Binary("greater-than", count, Literal("integer", "1000")) + ",\"then\":"
                + Update(Field("state"), ("note", "{\"kind\":\"text\",\"parts\":[" + Field("state", "note") + "," + Literal("string", "\"!\"") + "]}")) + ",\"else\":" + Field("state") + "}",
            Update(Field("state"), ("list", "{\"kind\":\"array\",\"items\":[" + count + "," + Field("state", "a", "x") + "]}")),
            Update(Field("state"), ("n", Unary("length", Field("state", "list"))), ("first", Binary("index", Field("state", "list"), Literal("integer", "0")))),
            Field("state"),
            "{\"kind\":\"object\",\"members\":{\"count\":" + count + ",\"note\":" + Field("state", "note") + ",\"a\":" + Field("state", "a") + ",\"list\":" + Field("state", "list") + "}}",
            Update(Field("state"), ("a.x", count)),
            Update(Update(Field("state"), ("count", Literal("integer", "5"))), ("note", Literal("string", "\"z\""))),
            many,
            Update(Field("state"), ("m3", Field("state", "m69")), ("a.y.z", Field("state", "m69"))),
        ];

        string expected = Start;
        foreach (string step in steps)
        {
            expected = Evaluate(step, ["state"], [expected], [shape], shape);
        }

        string Chain(IEnumerable<string> expressions)
        {
            string[] chain = [.. expressions];
            return ShapedDocument(shape, "s0", [
                .. chain.Select((expression, index) => Step("Step", "s" + index, "\"expression\":" + expression, Route("Next", index + 1 < chain.Length ? "s" + (index + 1) : "done", null))),
                "{\"kind\":\"End\",\"key\":\"done\"}"]);
        }

        string Walked(string[] expressions)
        {
            string state = Start;
            long writes = 0;
            foreach (var part in new[] { expressions.Take(7), expressions.Skip(7) })
            {
                var service = Compile(Chain(part));
                var functions = new PortableFunctions(service);
                state = WalkAll(new WorkflowPlanner(service.Transitions.Single(), functions), Json(state)).GetRawText();
                writes += functions.Counters.Writes;
            }

            return writes + " " + Jsonb(state);
        }

        string[] changed = [.. steps];
        changed[2] = Field("state");

        await Assert.That(Walked(steps)).IsEqualTo("2 " + Jsonb(expected));
        await Assert.That(Walked(changed)).IsNotEqualTo("2 " + Jsonb(expected));
        await Assert.That(ServiceCompiler.CompileJson(Chain(steps)).Diagnostics.Select(diagnostic => diagnostic.Code)).IsEquivalentTo(["BF131"]);
        await Assert.That(Jsonb(expected)).Contains("\"m69\":74").And.Contains("\"m3\":74").And.Contains("\"a\":{\"x\":1001,\"y\":{\"z\":74}}");
    }

    /// <summary>
    /// Gives the canonical schema of the state of <see cref="AWalkGivesTheStateOfStepByStepEvaluation"/>. It declares each
    /// member that a step reads or sets, so the steps pass the static type check.
    /// </summary>
    private static string WideShape()
    {
        const string Integer = """{"type":"integer"}""";
        const string Nullable = """{"type":"integer","nullable":true}""";
        const string Nested = """{"type":"object","closed":true,"properties":{"x":{"type":"integer"},"y":{"type":"object","closed":true,"properties":{"z":{"type":"integer","nullable":true}},"required":["z"]}},"required":["x","y"]}""";
        var members = new List<string>
        {
            "\"count\":" + Integer,
            "\"note\":{\"type\":\"string\"}",
            "\"a\":" + Nested,
            "\"copy\":" + Nested,
            "\"list\":{\"type\":\"array\",\"items\":" + Integer + "}",
            "\"n\":" + Integer,
            "\"first\":" + Integer,
        };
        members.AddRange(Enumerable.Range(0, 70).Select(index => "\"m" + index.ToString(CultureInfo.InvariantCulture) + "\":" + Nullable));
        string shape = "{\"type\":\"object\",\"closed\":true,\"properties\":{" + string.Join(",", members) + "},\"required\":[\"a\",\"count\",\"list\",\"note\"]}";
        return CanonicalGraphJson.TryCanonicalize(Encoding.UTF8.GetBytes(shape), out var canonical, out _)
            ? Encoding.UTF8.GetString(canonical)
            : throw new InvalidOperationException("The schema has no canonical form.");
    }

    /// <summary>A document that names an input that its position does not have, or an operator outside the contract, gives no plan.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task AnExpressionOutsideItsPositionGivesNoPlan()
    {
        await Assert.That(() => Evaluate(Field("result"), ["state"], [Counter])).Throws<PortablePlanException>();
        await Assert.That(() => Evaluate(Binary("multiply", Field("state"), Field("state")), ["state"], [Counter])).Throws<PortablePlanException>();
        string deep = Field("state");
        for (int level = 0; level < PortableProgram.MaximumDepth; level++)
        {
            deep = Unary("not", deep);
        }

        await Assert.That(() => Evaluate(deep, ["state"], [Counter])).Throws<PortablePlanException>();
    }

    [Test]
    public async Task SumShapeInferenceMakeUpdateParentCheckAndWriterDurationBoundsMatchContract()
    {
        const string InputShape =
            """{"closed":true,"properties":{"b":{"maximum":255,"minimum":0,"type":"integer"},"d":{"format":"duration","type":"string"},"nested":{"nullable":true,"properties":{"x":{"type":"integer"}},"required":["x"],"type":"object"},"t":{"format":"instant","type":"string"}},"required":["b","d","t"],"type":"object"}""";
        const string InputArg = """{"b":200,"d":"PT5S","nested":null,"t":"2026-03-01T10:00:00.000Z"}""";

        string durationPlusInstantMember =
            "{\"kind\":\"member\",\"operand\":{\"kind\":\"object\",\"members\":{\"when\":"
            + Binary("add", Field("state", "d"), Field("state", "t"))
            + "}},\"path\":[\"when\"]}";
        await Assert.That(Evaluate(durationPlusInstantMember, ["state"], [InputArg], [InputShape]))
            .IsEqualTo("\"2026-03-01T10:00:05.000Z\"");

        string byteSumArray = "{\"kind\":\"array\",\"items\":[" + Binary("add", Field("state", "b"), Literal("integer", "100")) + "]}";
        await Assert.That(Evaluate(byteSumArray, ["state"], [InputArg], [InputShape]))
            .IsEqualTo("[300]");

        string makeUpdateMissingParent = Update(
            "{\"kind\":\"object\",\"members\":{\"nested\":" + Field("state", "nested") + "}}",
            ("nested.x", Literal("integer", "1")));
        await Assert.That(Fault(() => Evaluate(makeUpdateMissingParent, ["state"], [InputArg], [InputShape])))
            .IsEqualTo(PortableFaultKind.Missing);

        await Assert.That(() => PortableServiceWriter.Duration(TimeSpan.FromMilliseconds(PortableText.MaximumDuration + 1)))
            .Throws<InvalidOperationException>();
    }

    private static JsonElement None() => default;

    private static JsonElement Json(string json)
    {
        var reader = new Utf8JsonReader(Encoding.UTF8.GetBytes(json));
        return JsonElement.ParseValue(ref reader);
    }

    private static CompiledService Compile(string document)
    {
        var compilation = ServiceCompiler.CompileJson(document);
        return compilation.Service ?? throw new InvalidOperationException(string.Join("; ", compilation.Diagnostics));
    }

    /// <summary>Evaluates one expression with the evaluator, apart from any service.</summary>
    private static string Evaluate(string expression, string[] inputs, string[] arguments, string?[]? shapes = null, string? result = null, bool state = false)
    {
        using var document = JsonDocument.Parse(expression);
        var inputShapes = new PortableShape?[inputs.Length];
        for (int index = 0; shapes is not null && index < shapes.Length; index++)
        {
            inputShapes[index] = shapes[index] is { } shape ? PortableShape.Read(Json(shape)) : null;
        }

        var program = PortableProgram.Compile("test", document.RootElement, inputs, inputShapes, result is null ? null : PortableShape.Read(Json(result)), state);
        var frame = PortableFrame.Rent(new PortableCounters(), Json(arguments[0]), arguments.Length > 1 ? Json(arguments[1]) : default);
        try
        {
            return frame.Evaluate(program).GetRawText();
        }
        finally
        {
            frame.Return();
        }
    }

    private static PortableFaultKind? Fault(Func<string> evaluate)
    {
        try
        {
            _ = evaluate();
            return null;
        }
        catch (PortableEvaluationException exception)
        {
            return exception.Kind;
        }
    }

    private static string Field(string input, params string[] path) =>
        "{\"kind\":\"field\",\"input\":\"" + input + "\",\"path\":[" + string.Join(",", path.Select(segment => "\"" + segment + "\"")) + "]}";

    private static string Literal(string type, string value) => "{\"kind\":\"literal\",\"value\":{\"type\":\"" + type + "\",\"value\":" + value + "}}";

    private static string Unary(string op, string operand) => "{\"kind\":\"unary\",\"op\":\"" + op + "\",\"operand\":" + operand + "}";

    private static string Binary(string op, string left, string right) =>
        "{\"kind\":\"binary\",\"op\":\"" + op + "\",\"left\":" + left + ",\"right\":" + right + "}";

    /// <summary>Writes an update. Each path is a list of member names with a period between them.</summary>
    private static string Update(string target, params (string Path, string Value)[] set) =>
        "{\"kind\":\"update\",\"target\":" + target + ",\"set\":[" + string.Join(",", set.Select(member =>
            "{\"path\":[" + string.Join(",", member.Path.Split('.').Select(segment => "\"" + segment + "\"")) + "],\"value\":" + member.Value + "}")) + "]}";

    private static string Route(string kind, string target, string? expression) =>
        "{\"kind\":\"" + kind + "\",\"label\":\"" + kind.ToLowerInvariant() + "-" + target + "\",\"target\":\"" + target + "\""
        + (expression is null ? string.Empty : ",\"expression\":" + expression) + "}";

    private static string Step(string kind, string key, string? members, params string[] routes) =>
        "{\"kind\":\"" + kind + "\",\"key\":\"" + key + "\",\"routes\":[" + string.Join(",", routes) + "]" + (members is null ? string.Empty : "," + members) + "}";

    /// <summary>Writes a format 4 service with one workflow over the counter state and no job.</summary>
    private static string Document(string entry, params string[] steps) => ShapedDocument(CounterShape, entry, steps);

    /// <summary>Writes a format 4 service with one workflow whose state has the given schema.</summary>
    private static string ShapedDocument(string shape, string entry, params string[] steps) =>
        "{\"serviceKey\":\"counter\",\"formatVersion\":4,\"schemas\":[{\"id\":\"counter.v1\",\"digest\":\""
        + Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(shape))) + "\",\"shape\":" + shape + "}],"
        + "\"pools\":[],\"jobs\":[],\"workflows\":[{\"key\":{\"name\":\"count\",\"version\":1},\"stateSchema\":\"counter.v1\",\"entry\":\"" + entry
        + "\",\"steps\":[" + string.Join(",", steps) + "]}],\"schedules\":[],\"requiredCapabilities\":[],\"roleContracts\":[],\"imports\":[]}";

    /// <summary>Writes a format 4 service whose workflow is a chain of steps. Each step adds one to the count.</summary>
    internal static string CounterDocument(int nodes)
    {
        string increment = Update(Field("state"), ("count", Binary("add", Field("state", "count"), Literal("integer", "1"))));
        var steps = Enumerable.Range(0, nodes)
            .Select(index => Step("Step", "s" + index, "\"expression\":" + increment, Route("Next", index + 1 < nodes ? "s" + (index + 1) : "done", null)))
            .Append("{\"kind\":\"End\",\"key\":\"done\"}");
        return Document("s0", [.. steps]);
    }

    /// <summary>Builds the legacy catalog of the same chain of steps. Its functions are named bindings of the host.</summary>
    private static CompiledService LegacyCounter(int nodes)
    {
        var svc = Service.Create("counter-legacy");
        var workflow = svc.Workflow("count", 1, new Schema<CounterState>("counter.v1"));
        for (int index = 0; index < nodes; index++)
        {
            workflow.Step("s" + index, "count.increment", Increment, index + 1 < nodes ? "s" + (index + 1) : "done");
        }

        workflow.End("done");
        workflow.Entry("s0");
        var compiled = ServiceCompiler.Compile(svc.Build());
        return compiled.Service ?? throw new InvalidOperationException(string.Join("; ", compiled.Diagnostics));
    }

    private static CounterState Increment(CounterState state) => state with { Count = state.Count + 1 };

    private static JsonElement WalkAll(WorkflowPlanner planner, JsonElement state)
    {
        var cursor = planner.Enter(state);
        while (planner.Walk(ref cursor))
        {
        }

        return cursor.State;
    }

    /// <summary>
    /// Gives the bytes that one call allocates on this thread: the smallest of many calls after a warm-up.
    /// A collection of another test can empty a shared buffer pool, and the next call then allocates a buffer again.
    /// Such a call allocates more, never less, so the smallest call is the steady cost.
    /// </summary>
    private static long Measure(Action action)
    {
        for (int round = 0; round < 20; round++)
        {
            action();
        }

        long least = long.MaxValue;
        for (int round = 0; round < Rounds; round++)
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            action();
            least = Math.Min(least, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        return least;
    }

    /// <summary>Gives the bytes that one run of the workflow allocates on the local runner. A run of pure nodes completes on the calling thread.</summary>
    private static async Task<long> MeasureRunsAsync(CompiledService service, IContinuationBindings functions, JsonElement state)
    {
        var empty = ServiceCompiler.Compile(new ServiceDefinition("counter-pool", 1, [], [], [], [], [], [], [])).Service
            ?? throw new InvalidOperationException("Empty counter-pool service must compile.");
        await using var dispatcher = new LocalDispatcher(
            empty.Dispatcher, new WorkerBindings(empty.Worker, empty.Digest).Build(), empty.Digest, new Dictionary<string, LocalPoolLimits>());
        var runner = new LocalWorkflowRunner(service, functions, dispatcher, new LocalWorkflowJobs());
        var workflow = new VersionedKey("count", 1);
        var scope = new LocalWorkflowScope { Tenant = "tenant", Scope = "scope" };
        return Measure(() =>
        {
            var task = runner.RunJsonAsync(workflow, scope, state);
            if (!task.IsCompletedSuccessfully || task.Result.Outcome != EdgeKind.Success)
            {
                throw new InvalidOperationException("A run of pure nodes must complete on the calling thread.");
            }
        });
    }

    /// <summary>
    /// Rewrites JSON text as PostgreSQL <c>jsonb</c> stores it and gives it back: members sorted by the length and then
    /// by the bytes of the name, the last of a repeated member, no white space, and each number without an exponent.
    /// </summary>
    private static string Jsonb(string json)
    {
        using var document = JsonDocument.Parse(json);
        var text = new StringBuilder();
        WriteJsonb(document.RootElement, text);
        return text.ToString();
    }

    private static void WriteJsonb(JsonElement value, StringBuilder text)
    {
        switch (value.ValueKind)
        {
            case JsonValueKind.Object:
                var members = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
                foreach (var member in value.EnumerateObject())
                {
                    members[member.Name] = member.Value;
                }

                text.Append('{');
                bool first = true;
                ProcessOrderBy(text, members, ref first);

                text.Append('}');
                break;
            case JsonValueKind.Array:
                text.Append('[');
                int index = 0;
                foreach (var item in value.EnumerateArray())
                {
                    text.Append(index++ == 0 ? string.Empty : ",");
                    WriteJsonb(item, text);
                }

                text.Append(']');
                break;
            case JsonValueKind.Number:
                text.Append(Numeric(value.GetRawText()));
                break;
            case JsonValueKind.String:
                text.Append(JsonSerializer.Serialize(value.GetString()));
                break;
            default:
                text.Append(value.GetRawText());
                break;
        }

        static void ProcessOrderBy(StringBuilder text, Dictionary<string, JsonElement> members, ref bool first)
        {
            foreach (var (name, member) in members
                .OrderBy(member => Encoding.UTF8.GetByteCount(member.Key))
                .ThenBy(member => member.Key, Comparer<string>.Create((left, right) => Encoding.UTF8.GetBytes(left).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(right)))))
            {
                text.Append(first ? string.Empty : ",").Append(JsonSerializer.Serialize(name)).Append(':');
                WriteJsonb(member, text);
                first = false;
            }
        }
    }

    /// <summary>Writes a JSON number as the PostgreSQL type <c>numeric</c> prints it: no exponent, and the scale of the input kept.</summary>
    private static string Numeric(string token)
    {
        bool negative = token.StartsWith('-');
        string body = negative ? token[1..] : token;
        int exponentAt = body.IndexOfAny(['e', 'E']);
        int exponent = exponentAt < 0 ? 0 : int.Parse(body[(exponentAt + 1)..], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture);
        string mantissa = exponentAt < 0 ? body : body[..exponentAt];
        int point = mantissa.IndexOf('.', StringComparison.Ordinal);
        string digits = point < 0 ? mantissa : mantissa[..point] + mantissa[(point + 1)..];
        int scale = (point < 0 ? 0 : mantissa.Length - point - 1) - exponent;
        if (scale < 0)
        {
            digits += new string('0', -scale);
            scale = 0;
        }

        digits = digits.PadLeft(scale + 1, '0');
        string whole = digits[..^scale].TrimStart('0');
        string fraction = digits[^scale..];
        string printed = (whole.Length == 0 ? "0" : whole) + (scale == 0 ? string.Empty : "." + fraction);
        return negative && printed.Any(character => character is >= '1' and <= '9') ? "-" + printed : printed;
    }

    /// <summary>The state of the legacy counter workflow.</summary>
    private sealed record CounterState(long Count, string Note);

    /// <summary>A legacy function that does no work: it returns the state that it reads.</summary>
    private sealed class IdentityBindings : IContinuationBindings
    {
        public JsonElement Invoke(BindingReference binding, ReadOnlySpan<JsonElement> arguments) => arguments[0];
    }

    /// <summary>A legacy function as generated C# does it: it reads the state into a record, applies the function and writes the record.</summary>
    private sealed class TypedBindings : IContinuationBindings
    {
        public JsonElement Invoke(BindingReference binding, ReadOnlySpan<JsonElement> arguments) =>
            JsonSerializer.SerializeToElement(
                Increment(arguments[0].Deserialize<CounterState>(JsonSerializerOptions.Web) ?? throw new InvalidOperationException("Expected non-null CounterState.")),
                JsonSerializerOptions.Web);
    }
}
