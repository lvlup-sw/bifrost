// =============================================================================
// <copyright file="ServiceDeclarationTests.PortableLowering.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Bifrost.Contracts.Generated;
using Bifrost.Execution.Continuation;
using Bifrost.Execution.Portable;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Tests.Shared;

namespace Bifrost.Generators.Tests.Services;

/// <summary>
/// The portable back end of the checked tree (task 2.9, DR-6). One catalog holds each accepted form at a function
/// position. Each lowered expression must give the same JSON through the evaluator as the C# binding gives, for every
/// sample state. Each form that has no portable equivalent must give one AGWF diagnostic at its exact span. Two delays
/// split the steps of the catalog into transitions that fit the limits of the cost model, so the document compiles.
/// </summary>
public sealed partial class ServiceDeclarationTests
{
    private const string PortableCountStep = "static s => s with { Count = checked(s.Count + 1) }";
    private const string PortableAdvance = "=> s with { Count = checked(s.Count + s.Items.Length) };";
    private const string PortablePause = "Delay(\"pause\", static s => s.Flag ? TimeSpan.FromMinutes(5) : TimeSpan.FromSeconds(30))";

    private const string PortableService = """
        #nullable enable
        using System;
        using System.Collections.Immutable;
        using System.Text.Json.Serialization;
        using Bifrost.Services;
        using Bifrost.Services.Routes;

        namespace Domain
        {
            public enum Stage { New, Paid, Shipped }

            public sealed record Line(string Sku, int Qty);

            public sealed record State(string Id, int Count, long Big, decimal Total, string? Note, DateTimeOffset Due, TimeSpan Wait,
                Stage Stage, bool Flag, int[] Items, ImmutableArray<string> Tags, Line? Line, Line[] Lines,
                [property: JsonPropertyName("ext_ref")] string Ref, double Ratio);

            public sealed record Request(string Id, int Units, ImmutableArray<string> Tags);

            public sealed record Receipt(string Code, decimal Fee);

            [Workflow("flow", 1, "shop.state")]
            public sealed class Shopping : Workflow<State>
            {
                public override WorkflowPlan<State> Flow =>
                [
                    Step("count", static s => s with { Count = checked(s.Count + 1) }),
                    Step("total", static s => s with { Total = s.Total + 1.25m - -0.5m }),
                    Step("label", static s => s with { Note = $"{s.Id}-{s.Count}:{s.Big}" + "!" }),
                    Step("later", static s => s with { Due = s.Due + TimeSpan.FromHours(2) }),
                    Step("order", static s => s with { Flag = s.Due < s.Due + s.Wait && s.Items.Length > 1 }),
                    Step("index", static s => s with { Count = s.Items[0], Ref = s.Tags[1] }),
                    Delay("rest", static s => TimeSpan.FromSeconds(1)),
                    Step("element", static s => s with { Count = s.Lines.Length > 0 ? s.Lines[0].Qty : -1, Note = s.Lines.Length > 0 ? s.Lines[0].Sku : s.Note }),
                    Step("stage", static s => s with { Stage = s.Stage switch { Stage.New => Stage.Paid, Stage.Paid => Stage.Shipped, _ => Stage.New } }),
                    Delay("nap", static s => TimeSpan.FromSeconds(2)),
                    Step("make", static s => s with { Note = s.Note ?? "none", Line = new Line(s.Id + "!", checked(-s.Count)) }),
                    Step("test", static s => s with { Flag = !(s.Count is > 3) || s.Note is null, Wait = s.Wait - TimeSpan.FromSeconds(1) }),
                    Step("choose", static s => s.Flag ? s with { Big = checked(s.Big - 7) } : s with { Ref = "x" }),
                    Step("advance", Advance),
                    Step("nested", static s => s with { Line = s.Line is null ? null : s.Line with { Qty = checked(s.Line.Qty + 1) } }),
                    Step("compare", static s => s with { Flag = s.Wait >= TimeSpan.FromMinutes(1) && s.Due != default, Big = -12 }),
                    Step("reset", static s => s with { Note = default, Big = default, Wait = TimeSpan.FromMinutes(1.5) }),
                    Delay("pause", static s => s.Flag ? TimeSpan.FromMinutes(5) : TimeSpan.FromSeconds(30)),
                    Dispatch(Shop.Send,
                        request: static s => new Request(s.Id, checked(s.Count + 1), s.Tags),
                        deadline: static s => s.Due - TimeSpan.FromDays(1),
                        onSuccess: static (s, receipt) => s with { Note = receipt.Code, Total = s.Total - receipt.Fee },
                        onFailure: static (s, failure) => s with { Note = failure.Code, Flag = failure.Detail != null }),
                    Switch("route",
                    [
                        When("many", static s => s.Count >= 10 || s.Tags.Length == 0, [Step("manyStep", static s => s with { Flag = true })]),
                    ],
                    otherwise: [Step("fewStep", static s => s with { Flag = false })]),
                    Branch("lane", static s => s.Count > 100 ? Stage.Shipped : s.Stage,
                    [
                        When(Stage.New, "fresh", [Finish("freshDone")]),
                        When(Stage.Paid, "paid", [Finish("paidDone")]),
                        When(Stage.Shipped, "sent", [Finish("sentDone")]),
                    ]),
                ];

                [Binding("portable:advance")]
                private static State Advance(State s) => s with { Count = checked(s.Count + s.Items.Length) };
            }
        }

        [Service("portable", Portable = true), IncludesWorkflow(typeof(Domain.Shopping))]
        public static partial class Shop
        {
            public static Pool Pool { get; } = new("pool");
            public static Job<Domain.Request, Domain.Receipt> Send { get; } = new("send", 1)
                { InputSchema = "shop.request", ResultSchema = "shop.receipt", Pool = Pool, HandlerKey = "send" };
        }
        """;

    private const string PortableStateSchema = """
        {"type":"object","required":["id","count","big","total","due","wait","stage","flag","items","tags","lines","ext_ref","ratio"],
         "properties":{"id":{"type":"string"},"count":{"type":"integer"},"big":{"type":"integer"},"total":{"type":"number"},
         "note":{"type":"string"},"due":{"type":"string","format":"instant"},"wait":{"type":"string","format":"duration"},
         "stage":{"type":"integer"},"flag":{"type":"boolean"},"items":{"type":"array","items":{"type":"integer"}},
         "tags":{"type":"array","items":{"type":"string"}},
         "line":{"type":"object","properties":{"sku":{"type":"string"},"qty":{"type":"integer"}}},
         "lines":{"type":"array","items":{"type":"object","properties":{"sku":{"type":"string"},"qty":{"type":"integer"}}}},
         "ext_ref":{"type":"string"},"ratio":{"type":"number"}}}
        """;

    private static readonly string[] PortableStates =
    [
        """{"id":"a1","count":2,"big":40,"total":10.5,"note":null,"due":"2026-03-01T10:00:00.000Z","wait":"PT90S","stage":0,"flag":false,"items":[3,4],"tags":["x","y"],"line":null,"lines":[{"sku":"k","qty":1}],"ext_ref":"r","ratio":0.5}""",
        """{"id":"b2","count":11,"big":-5,"total":0.25,"note":"hello","due":"2027-12-31T23:59:59.999Z","wait":"PT1.5S","stage":1,"flag":true,"items":[7],"tags":["p","q","r"],"line":{"sku":"s","qty":9},"lines":[],"ext_ref":"t","ratio":2}""",
        """{"id":"c3","count":150,"big":9007199254740000,"total":-3,"note":"x","due":"2000-02-29T00:00:00.000Z","wait":"PT86400S","stage":2,"flag":false,"items":[1,2,3],"tags":["","z"],"line":{"sku":"","qty":-1},"lines":[],"ext_ref":"","ratio":-1.25}""",
    ];

    [Test]
    public async Task PortableLoweringGivesTheJsonOfTheCSharpBindingForEachAcceptedForm()
    {
        var (graph, adapter, expressions) = CompilePortable(PortableService);
        var bindings = RoleArtifacts.Requirements(graph.Coordinator).Bindings.ToDictionary(b => b.Id, StringComparer.Ordinal);
        await Assert.That(expressions.Keys.Order(StringComparer.Ordinal)).IsEquivalentTo(bindings.Keys.Order(StringComparer.Ordinal));
        await Assert.That(expressions.ContainsKey("portable:advance")).IsTrue();
        using var schema = JsonDocument.Parse(PortableStateSchema);
        var state = PortableShape.Read(schema.RootElement);
        var receipt = JsonSerializer.SerializeToElement(new { code = "ok", fee = 0.75m });
        var failure = JsonSerializer.SerializeToElement(new { code = "E1", detail = "boom" });
        var compared = 0;
        foreach (var (id, text) in expressions)
        {
            var (inputs, second, result, isState) = PortablePosition(id, state, receipt, failure);
            using var expression = JsonDocument.Parse(text);
            var program = PortableProgram.Compile(id, expression.RootElement, inputs.AsSpan(), [state, null], result, isState);
            foreach (var sample in PortableStates)
            {
                using var document = JsonDocument.Parse(sample);
                var arguments = inputs.Length == 1 ? [document.RootElement] : ImmutableArray.Create(document.RootElement, second);
                var expected = adapter.Invoke(bindings[id], arguments.AsSpan());
                var frame = PortableFrame.Rent(new PortableCounters(), arguments[0], inputs.Length > 1 ? arguments[1] : default);
                string actual;
                ProcessSample(result, program, frame, out actual);

                await Assert.That(actual).IsEqualTo(PortableDifferential.Decoded(result, expected, portable: false)).Because(id + " over " + sample + " lowered to " + text);
                compared++;
            }
        }

        await Assert.That(compared).IsEqualTo(expressions.Count * PortableStates.Length);

        static void ProcessSample(PortableShape? result, PortableProgram program, PortableFrame frame, out string actual)
        {
            try
            {
                actual = PortableDifferential.Decoded(result, frame.Evaluate(program), portable: true);
            }
            finally
            {
                frame.Return();
            }
        }
    }

    /// <summary>
    /// A duration subtraction whose result is negative has no value in the contract, so both paths fail: the evaluator
    /// faults with an overflow, and the C# binding fails because the profile converter refuses to write a negative
    /// duration. The same step with a positive result gives one value on both paths.
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task ANegativeDurationResultFailsOnBothPaths()
    {
        var (graph, adapter, expressions) = CompilePortable(PortableService);
        var bindings = RoleArtifacts.Requirements(graph.Coordinator).Bindings.ToDictionary(b => b.Id, StringComparer.Ordinal);
        var (id, text) = expressions.Single(entry => entry.Key.EndsWith(":test:run", StringComparison.Ordinal));
        using var schema = JsonDocument.Parse(PortableStateSchema);
        var state = PortableShape.Read(schema.RootElement);
        using var expression = JsonDocument.Parse(text);
        var program = PortableProgram.Compile(id, expression.RootElement, new[] { "state" }.AsSpan(), [state], state, state: true);

        string Portable(JsonElement input)
        {
            var frame = PortableFrame.Rent(new PortableCounters(), input, default);
            try
            {
                return PortableDifferential.Canonical(frame.Evaluate(program));
            }
            finally
            {
                frame.Return();
            }
        }

        using var positive = JsonDocument.Parse(PortableStates[1]);
        using var negative = JsonDocument.Parse(PortableStates[1].Replace("\"wait\":\"PT1.5S\"", "\"wait\":\"PT0.5S\"", StringComparison.Ordinal));
        await Assert.That(negative.RootElement.GetProperty("wait").GetString()).IsEqualTo("PT0.5S");

        await Assert.That(Portable(positive.RootElement)).IsEqualTo(PortableDifferential.Canonical(adapter.Invoke(bindings[id], [positive.RootElement])));
        await Assert.That(() => Portable(negative.RootElement)).Throws<PortableEvaluationException>();
        await Assert.That(() => adapter.Invoke(bindings[id], [negative.RootElement])).Throws<Exception>();

        var options = new JsonSerializerOptions(JsonSerializerOptions.Web);
        options.Converters.Add(new Bifrost.Services.Compilation.PortableDurationConverter());
        await Assert.That(() => JsonSerializer.Serialize(TimeSpan.FromMilliseconds(-1500), options)).Throws<JsonException>();
        await Assert.That(JsonSerializer.Serialize(TimeSpan.FromMilliseconds(1500), options)).IsEqualTo("\"PT1.5S\"");
    }

    private const string PortableJoinService = """
        #nullable enable
        using System;
        using System.Collections.Immutable;
        using Bifrost.Services;
        using Bifrost.Services.Routes;

        namespace Domain
        {
            public sealed record Tally(int Count, string? Note);

            [Workflow("tally", 1, "tally.state")]
            public sealed class Tallying : Workflow<Tally>
            {
                public override WorkflowPlan<Tally> Flow =>
                [
                    Parallel(
                        "fork",
                        "join",
                        [
                            [Step("left", static s => s with { Count = checked(s.Count + 1) })],
                            [Step("right", static s => s with { Count = checked(s.Count + 2) })],
                        ],
                        static (s, arms) => s with { Count = checked(arms[0].State.Count + arms[1].State.Count), Note = arms[1].Outcome + "/" + arms[1].Arm }),
                    Finish("done"),
                ];
            }
        }

        [Service("portable", Portable = true), IncludesWorkflow(typeof(Domain.Tallying))]
        public static partial class Shop
        {
        }
        """;

    /// <summary>
    /// A join merge that reads <c>arms[i].State</c> lowers to a <c>member</c> read of an element of <c>arms</c>, with one
    /// longer path for a chain of members, and the evaluator gives the JSON of the C# binding (DR-3, DR-6).
    /// </summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task AJoinMergeThatReadsTheStateOfAnArmLowersToAMemberRead()
    {
        var (graph, adapter, expressions) = CompilePortable(PortableJoinService);
        var bindings = RoleArtifacts.Requirements(graph.Coordinator).Bindings.ToDictionary(b => b.Id, StringComparer.Ordinal);
        var (id, text) = expressions.Single(entry => entry.Value.Contains("\"arms\"", StringComparison.Ordinal));
        var arm0 = "{\"kind\":\"member\",\"operand\":{\"kind\":\"binary\",\"left\":{\"input\":\"arms\",\"kind\":\"field\",\"path\":[]},"
            + "\"op\":\"index\",\"right\":{\"kind\":\"literal\",\"value\":{\"type\":\"integer\",\"value\":0}}},\"path\":[\"state\",\"count\"]}";
        await Assert.That(text).Contains(arm0);
        await Assert.That(text).Contains("\"path\":[\"outcome\"]}");

        using var state = JsonDocument.Parse("""{"count":5,"note":null}""");
        using var arms = JsonDocument.Parse("""[{"arm":"left","outcome":"Success","state":{"count":6,"note":null}},{"arm":"right","outcome":"Failure","state":{"count":7,"note":"x"}}]""");
        var expected = adapter.Invoke(bindings[id], [state.RootElement, arms.RootElement]);
        using var expression = JsonDocument.Parse(text);
        var program = PortableProgram.Compile(id, expression.RootElement, new[] { "state", "arms" }.AsSpan(), [null, null], null, state: true);
        var frame = PortableFrame.Rent(new PortableCounters(), state.RootElement, arms.RootElement);
        string actual;
        try
        {
            actual = PortableDifferential.Canonical(frame.Evaluate(program));
        }
        finally
        {
            frame.Return();
        }

        await Assert.That(actual).IsEqualTo(PortableDifferential.Canonical(expected));
        await Assert.That(actual).IsEqualTo("{\"count\":13,\"note\":\"Failure/right\"}");
    }

    [Test]
    [Arguments(PortableCountStep, "static s => s with { Count = s.Count + 1 }", AgwfCodes.PortableArithmeticNotChecked, "s.Count + 1")]
    [Arguments(PortableCountStep, "static s => s with { Count = checked(s.Count * 2) }", AgwfCodes.BindingNotPortable, "s.Count * 2")]
    [Arguments(PortableCountStep, "static s => s with { Count = checked(s.Count / 2) }", AgwfCodes.BindingNotPortable, "s.Count / 2")]
    [Arguments(PortableCountStep, "static s => s with { Count = checked(s.Count % 2) }", AgwfCodes.BindingNotPortable, "s.Count % 2")]
    [Arguments(PortableCountStep, "static s => s with { Count = (int)s.Big }", AgwfCodes.BindingNotPortable, "(int)s.Big")]
    [Arguments(PortableCountStep, "static s => s with { Flag = s.Ratio > 0.5 }", AgwfCodes.BindingNotPortable, "s.Ratio")]
    [Arguments(PortableCountStep, "static s => s with { Count = ~s.Count }", AgwfCodes.BindingNotPortable, "~s.Count")]
    [Arguments(PortableCountStep, "static s => s with { Note = s.Id + s.Note }", AgwfCodes.BindingNotPortable, "s.Note")]
    [Arguments(PortableAdvance, "=> s with { Note = s.Id.ToUpperInvariant() };", AgwfCodes.BindingNotPortable, "s.Id.ToUpperInvariant()")]
    [Arguments(PortableAdvance, "{ return s; }", AgwfCodes.BindingNotPortable, "Advance")]
    [Arguments(PortablePause, "Delay(\"pause\", static s => TimeSpan.FromSeconds(s.Count))", AgwfCodes.BindingNotPortable, "TimeSpan.FromSeconds(s.Count)")]
    public async Task PortableLoweringReportsEachFormWithoutAPortableEquivalentAtItsSpan(string original, string replacement, string id, string span)
    {
        var source = PortableService.Replace(original, replacement, StringComparison.Ordinal);
        await Assert.That(source).IsNotEqualTo(PortableService);
        var diagnostic = Run(source).Diagnostics.ExceptReviewReducers().Single();
        await Assert.That(diagnostic.Id).IsEqualTo(id);
        await Assert.That(source.Substring(diagnostic.Location.SourceSpan.Start, diagnostic.Location.SourceSpan.Length)).IsEqualTo(span);

        var legacy = Run(source.Replace("Portable = true", "Portable = false", StringComparison.Ordinal));
        await Assert.That(legacy.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(legacy.GeneratedTrees.Any(tree => tree.FilePath.Contains("BifrostPortableExpressions", StringComparison.Ordinal))).IsFalse();
    }

    private static (ImmutableArray<string> Inputs, JsonElement Second, PortableShape? Result, bool State) PortablePosition(
        string id, PortableShape state, JsonElement receipt, JsonElement failure) => id[(id.LastIndexOf(':') + 1)..] switch
        {
            "onSuccess" => (["state", "result"], receipt, state, true),
            "onFailure" => (["state", "failure"], failure, state, true),
            "duration" => (["state"], default, PortableShape.DurationText, false),
            "deadline" => (["state"], default, PortableShape.InstantText, false),
            "request" => (["state"], default, null, false),
            _ when id.Contains(":guard:", StringComparison.Ordinal) => (["state"], default, PortableShape.Truth, false),
            _ => (["state"], default, state, true),
        };

    private static (CompiledService Graph, IContinuationBindings Adapter, IReadOnlyDictionary<string, string> Expressions) CompilePortable(string source)
    {
        var run = GenerateWithOutput(new RoleOptions("Coordinator"), [("Shop.cs", source)], out var output);
        using var stream = new MemoryStream();
        var emitted = output.Emit(stream);
        if (!emitted.Success || run.Diagnostics.ExceptReviewReducers().Any())
        {
            throw new InvalidOperationException(string.Join("\n", run.Diagnostics.Concat(emitted.Diagnostics)));
        }

        var assembly = System.Reflection.Assembly.Load(stream.ToArray());
        var graph = (CompiledService)assembly.GetType("Shop")!.GetProperty("CompiledService")!.GetValue(null)!;
        var options = new JsonSerializerOptions(JsonSerializerOptions.Web);
        options.Converters.Add(new Bifrost.Services.Compilation.PortableInstantConverter());
        options.Converters.Add(new Bifrost.Services.Compilation.PortableDurationConverter());
        var adapter = (IContinuationBindings)Activator.CreateInstance(assembly.GetType("ShopContinuationBindings", true)!, options)!;
        var expressions = (IReadOnlyDictionary<string, string>)assembly.GetType("ShopPortableExpressions", true)!
            .GetProperty("Expressions", System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.NonPublic)!.GetValue(null)!;
        return (graph, adapter, expressions);
    }

    private sealed record PortableFixture(string Name, string[] Files, string? Module = null, string? Source = null);

    /// <summary>The catalogs of the route fixtures. Each opts in to portable workflows, and each lowers or has a listed reason.</summary>
    private static readonly PortableFixture[] PortableFixtures =
    [
        new("portable-forms", [], Source: PortableService),
        new("assurance", ["AssuranceRoutes.cs.txt", "AssuranceBindings.cs.txt"]),
        new("catalog", ["CatalogRoutes.cs.txt", "CatalogBindings.cs.txt"], "catalog-module.service.json"),
        new("compensation-dispatch", ["CompensationDispatchRoutes.cs.txt"]),
        new("first-child", ["FirstChildRoutes.cs.txt"]),
        new("order-export", ["OrderExportRoutes.cs.txt"]),
        new("sleep-signal", ["SleepSignalRoutes.cs.txt"]),
        new("workflow-policies", ["WorkflowPoliciesRoutes.cs.txt", "WorkflowPoliciesBindings.cs.txt"]),
    ];

    private static string Portabilize(string source) =>
        System.Text.RegularExpressions.Regex.Replace(source, "\\[Service\\((\"[^\"]*\")\\)", "[Service($1, Portable = true)");

    /// <summary>The result of the generator for one fixture: a document, or the diagnostics that say why there is none.</summary>
    private sealed record PortableCorpusEntry(
        string? Document, string[] Reasons, System.Reflection.Assembly? Assembly, CompiledService? Legacy, IContinuationBindings? Adapter);

    private static PortableCorpusEntry LowerFixture(PortableFixture fixture)
    {
        (string, string)[] sources = [(fixture.Name + ".cs", Portabilize(fixture.Source ?? string.Join("\n", fixture.Files.Select(Fixture))))];
        AdditionalText[] files = fixture.Module is null ? [] : [new ModuleFile("shared.service.json", Fixture(fixture.Module), 7)];
        var run = GenerateWithOutput(new RoleOptions("Coordinator"), sources, out var output, files);
        var diagnostics = run.Diagnostics.ExceptReviewReducers().ToArray();
        if (diagnostics.Length > 0)
        {
            if (diagnostics.Any(d => d.Id is not (AgwfCodes.BindingNotPortable or AgwfCodes.PortableArithmeticNotChecked)))
            {
                throw new InvalidOperationException(string.Join("\n", diagnostics));
            }

            return new(null, [.. diagnostics.Select(d => d.Id + " " + d.GetMessage(System.Globalization.CultureInfo.InvariantCulture)).Order(StringComparer.Ordinal)], null, null, null);
        }

        using var stream = new MemoryStream();
        var emitted = output.Emit(stream);
        if (!emitted.Success)
        {
            throw new InvalidOperationException(string.Join("\n", emitted.Diagnostics));
        }

        stream.Position = 0;
        var assembly = new System.Runtime.Loader.AssemblyLoadContext(null, isCollectible: true).LoadFromStream(stream);
        var holder = assembly.GetTypes().Single(type => type.Name.EndsWith("PortableExpressions", StringComparison.Ordinal));
        var document = (string)holder.GetProperty("Document", System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.NonPublic)!.GetValue(null)!;
        var catalog = assembly.GetTypes().Single(type => type.GetProperty("CompiledService") is not null);
        var legacy = (CompiledService)catalog.GetProperty("CompiledService")!.GetValue(null)!;
        var options = new JsonSerializerOptions(JsonSerializerOptions.Web);
        options.Converters.Add(new Bifrost.Services.Compilation.PortableInstantConverter());
        options.Converters.Add(new Bifrost.Services.Compilation.PortableDurationConverter());
        var adapter = (IContinuationBindings)Activator.CreateInstance(assembly.GetType(catalog.FullName + "ContinuationBindings", true)!, options)!;
        return new(document, [], assembly, legacy, adapter);
    }

    private static string PortableGoldenPath => Path.Combine(AppContext.BaseDirectory, "Services", "RouteFixtures", "portable-documents.json");

    private static string GoldenText(PortableCorpusEntry entry)
    {
        var node = new System.Text.Json.Nodes.JsonObject();
        if (entry.Document is null)
        {
            node["reasons"] = new System.Text.Json.Nodes.JsonArray([.. entry.Reasons.Select(r => (System.Text.Json.Nodes.JsonNode)r)]);
        }
        else
        {
            node["digest"] = PortablePlatform.Sha256Hex(Encoding.UTF8.GetBytes(entry.Document));
            node["document"] = System.Text.Json.Nodes.JsonNode.Parse(entry.Document);
        }

        return node.ToJsonString();
    }

    /// <summary>
    /// Each route fixture lowers to a golden format 4 document, or is listed with its reason. A document that changes is
    /// a new digest, so it must change the golden file with it (DR-6). Set BIFROST_GOLDEN_OUT to a path to write the new file.
    /// </summary>
    [Test]
    public async Task EachRouteFixtureLowersToItsGoldenDocumentOrIsListedWithItsReason()
    {
        var actual = new System.Text.Json.Nodes.JsonObject();
        foreach (var fixture in PortableFixtures)
        {
            actual[fixture.Name] = System.Text.Json.Nodes.JsonNode.Parse(GoldenText(LowerFixture(fixture)));
        }

        if (Environment.GetEnvironmentVariable("BIFROST_GOLDEN_OUT") is { Length: > 0 } output)
        {
            File.WriteAllText(output, actual.ToJsonString(new JsonSerializerOptions { WriteIndented = true }) + "\n");
        }

        using var golden = JsonDocument.Parse(File.ReadAllText(PortableGoldenPath));
        await Assert.That(golden.RootElement.EnumerateObject().Select(p => p.Name).Order(StringComparer.Ordinal))
            .IsEquivalentTo(PortableFixtures.Select(f => f.Name).Order(StringComparer.Ordinal));
        foreach (var fixture in PortableFixtures)
        {
            var expected = PortableDifferential.Canonical(golden.RootElement.GetProperty(fixture.Name));
            var observed = PortableDifferential.Canonical(JsonSerializer.SerializeToElement(actual[fixture.Name]));
            await Assert.That(observed).IsEqualTo(expected).Because(fixture.Name);
        }
    }

    /// <summary>
    /// The functions of a lowered catalog give the same results as the C# bindings, when the document runs as a format 4
    /// program (DR-6). A position with an input that no pinned schema describes, such as a failure, is counted and listed.
    /// </summary>
    [Test]
    public async Task EachLoweredFixtureGivesTheResultsOfItsBindingsInTheDocument()
    {
        var compared = 0;
        var skipped = 0;
        foreach (var fixture in PortableFixtures)
        {
            var entry = LowerFixture(fixture);
            if (entry.Document is null)
            {
                continue;
            }

            var modules = fixture.Module is null
                ? null
                : new Dictionary<VersionedKey, ServiceDefinition> { [new("catalog-shared", 7)] = ServiceCompiler.CompileJson(Fixture(fixture.Module)).Service!.Graph };
            var compiled = ServiceCompiler.CompileJson(entry.Document, modules);
            await Assert.That(compiled.Diagnostics).IsEmpty().Because(fixture.Name);
            await Assert.That(compiled.Service!.Graph.FormatVersion).IsEqualTo(4);
            var outcome = PortableDifferential.Compare(fixture.Name, entry.Legacy!.Graph, entry.Adapter!, compiled.Service);
            await Assert.That(outcome.Differences).IsEmpty();
            compared += outcome.Compared;
            skipped += outcome.Skipped.Count;
        }

        await Assert.That(compared).IsGreaterThan(40);
        await Assert.That(skipped).IsGreaterThan(0);
    }

    private const string PortableDictionaryState = """
        using System.Collections.Generic;
        using Bifrost.Services;
        using Bifrost.Services.Routes;

        namespace Domain
        {
            public sealed record Tally(Dictionary<string, int> Counts);

            [Workflow("tally", 1, "tally.state")]
            public sealed class Counting : Workflow<Tally>
            {
                public override WorkflowPlan<Tally> Flow => [Step("keep", static s => s), Finish("done")];
            }
        }

        [Service("tally", Portable = true), IncludesWorkflow(typeof(Domain.Counting))]
        public static partial class Tallies
        {
        }
        """;

    private const string PortableInstallRelative = """
        using System;
        using Bifrost.Services;
        using Bifrost.Services.Routes;

        [Service("later", Portable = true)]
        internal static partial class Later
        {
            internal static Pool Reports { get; } = new("reports");

            internal static Job<string, string> Report { get; } = new("report", 1)
                { InputSchema = "report.input", ResultSchema = "report.output", Pool = Reports, HandlerKey = "report.run" };

            internal static InstallRelativeSchedule<string> Daily { get; } = new("daily", 1)
                { Target = Report, OnceAfterInstall = TimeSpan.FromHours(1), Input = Project };

            [Binding("report.project")]
            internal static string Project(ScheduleOccurrence occurrence) => "x";
        }
        """;

    /// <summary>
    /// A catalog that opts in gives one diagnostic, and no document, when a schema has no portable shape or a schedule
    /// has no instant until installation. The same catalog without the opt-in gives neither.
    /// </summary>
    [Test]
    [Arguments(nameof(PortableDictionaryState), "a schema type with no portable shape")]
    [Arguments(nameof(PortableInstallRelative), "a schedule that starts a time after the installation")]
    public async Task APortableCatalogRefusesASchemaOrScheduleThatHasNoPortableForm(string name, string reason)
    {
        var source = name == nameof(PortableDictionaryState) ? PortableDictionaryState : PortableInstallRelative;
        var diagnostic = Run(source).Diagnostics.ExceptReviewReducers().Single();
        await Assert.That(diagnostic.Id).IsEqualTo(AgwfCodes.BindingNotPortable);
        await Assert.That(diagnostic.GetMessage(System.Globalization.CultureInfo.InvariantCulture)).Contains(reason);

        var legacy = Run(source.Replace(", Portable = true", string.Empty, StringComparison.Ordinal));
        await Assert.That(legacy.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(legacy.GeneratedTrees.Any(tree => tree.FilePath.Contains("BifrostPortableExpressions", StringComparison.Ordinal))).IsFalse();
    }

    [Test]
    public async Task DefaultCatalogLowersToPortableDocumentWithoutExplicitOptIn()
    {
        var defaultSource = PortableService.Replace(", Portable = true", string.Empty, StringComparison.Ordinal);
        var defaultRun = Run(defaultSource);
        await Assert.That(defaultRun.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(defaultRun.GeneratedTrees.Any(tree => tree.FilePath.Contains("BifrostPortableExpressions", StringComparison.Ordinal))).IsTrue();
    }

    [Test]
    public async Task PortableCatalogLowersInheritedRecordsPortableConvertersAndMinValueLiterals()
    {
        const string Source = """
            using System;
            using System.Text.Json.Serialization;
            using Bifrost.Services;
            using Bifrost.Services.Compilation;
            using Bifrost.Services.Routes;

            namespace Domain
            {
                public abstract record BaseEntry(int Floor);

                public sealed record ChildEntry(
                    int Floor,
                    long WideFloor,
                    [property: JsonConverter(typeof(PortableInstantConverter))] DateTimeOffset Stamp,
                    [property: JsonConverter(typeof(PortableDurationConverter))] TimeSpan Span) : BaseEntry(Floor);

                [Workflow("inh", 1, "inh.state")]
                public sealed class InheritedFlow : Workflow<ChildEntry>
                {
                    public override WorkflowPlan<ChildEntry> Flow =>
                    [
                        Step("reset", static s => new ChildEntry(-2147483648, -9223372036854775808L, s.Stamp, s.Span)),
                        Finish("done"),
                    ];
                }
            }

            [Service("inh", Portable = true), IncludesWorkflow(typeof(Domain.InheritedFlow))]
            public static partial class InheritedCatalog
            {
            }
            """;

        var run = Run(Source);
        await Assert.That(run.Diagnostics.ExceptReviewReducers()).IsEmpty();
        var compiled = ServiceCompiler.CompileJson(PortableJson(run));
        await Assert.That(compiled.Diagnostics).IsEmpty();
        await Assert.That(compiled.Service).IsNotNull();
    }
}
