using System.Text.Json;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Tests.Shared;

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    private static string Fixture(string name) =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Services", "RouteFixtures", name))
            .Replace("\r\n", "\n", StringComparison.Ordinal);

    private static string Source(string name) => Fixture(name + ".cs.txt") + "\n" + Fixture("AssuranceBindings.cs.txt");

    [Test]
    [Arguments("Coordinator", false)]
    [Arguments("Dispatcher", false)]
    [Arguments("Worker", false)]
    [Arguments("Coordinator", true)]
    [Arguments("Dispatcher", true)]
    [Arguments("Worker", true)]
    public async Task ReviewAndRepairEmitIdenticalArtifacts(string role, bool emit)
    {
        var routes = RunForRole(role, TerminalSource("AssuranceRoutes", emit));
        await Assert.That(routes.Diagnostics.ExceptReviewReducers()).IsEmpty();
        var canonical = PortableJson(routes);
        var golden = Fixture(emit ? "emitting.service.json" : "assurance.service.json");
        await Assert.That((ServiceCompiler.CompileJson(golden).Service ?? throw new InvalidOperationException("Expected non-null value.")).PortableJson).IsEqualTo(canonical);
        var imported = RunForRole(role, string.Empty, new TestFile("assurance.service.json", golden));
        await Assert.That(imported.Diagnostics).IsEmpty();
        await Assert.That(RoleArtifact(imported)).IsEqualTo(RoleArtifact(routes));

        var service = TestValue.Required(ServiceCompiler.CompileJson(canonical).Service);
        await Assert.That(service.Graph.Workflows.Length).IsEqualTo(2);
        var repair = service.Transitions.Single(t => t.Key.Name == "repair-finding");
        await Assert.That(repair.Entry).IsEqualTo("authorize-repair");
        await Assert.That(repair.Nodes["approve-patch"].Timeout).IsEqualTo(TimeSpan.FromHours(24));
        await Assert.That(repair.Nodes["prepare-patch"].Edges.Length).IsEqualTo(5);
    }

    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task SharedMessageContractPreservesAllArtifacts(string role)
    {
        var native = TerminalSource("AssuranceRoutes", true);
        const string literal = "new(\"assurance.patch-authorized.v1\", 1)";
        var typed = native.Replace(literal, "new(Contracts.Authorized)", StringComparison.Ordinal) +
            "\ninternal static class Contracts { public static MessageContract<string> Authorized { get; } = " + literal + "; }";
        var declared = RunForRole(role, typed);
        await Assert.That(declared.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(Artifacts(declared)).IsEqualTo(Artifacts(RunForRole(role, native)));

        var mutable = typed.Replace("static class Contracts {", "static class Contracts { static Contracts() { Authorized = new(\"other.v1\", 2); }", StringComparison.Ordinal);
        var rejected = RunForRole(role, mutable);
        await Assert.That(rejected.Diagnostics.ExceptReviewReducers().Single().Id).IsEqualTo("BF002");
    }

    [Test]
    [Arguments("Coordinator", "2", true)]
    [Arguments("Coordinator", "1", false)]
    [Arguments("Worker", "1", true)]
    [Arguments("Worker", "2", false)]
    public async Task GeneratedAndImportedTerminalRolesRequireTheirOwnSchema(string role, string schema, bool supported)
    {
        var options = new RoleOptions(role, schema);
        var declared = RunWithOptions(options, [("Assurance.cs", TerminalSource("AssuranceRoutes", true))]);
        var imported = RunWithOptions(options, [], new TestFile("assurance.service.json", Fixture("emitting.service.json")));
        foreach (var result in new[] { declared, imported })
        {
            await Assert.That(result.Diagnostics.ExceptReviewReducers().IsEmpty).IsEqualTo(supported);
            if (supported)
            {
                await Assert.That(RoleArtifact(result)).IsNotNull();
            }
            else
            {
                await Assert.That(result.Diagnostics.ExceptReviewReducers().Single().Id).IsEqualTo("BF102");
                await Assert.That(result.GeneratedTrees).IsEmpty();
            }
        }
    }

    private static string TerminalSource(string name, bool emit)
    {
        var source = Source(name);
        if (!emit)
        {
            return source;
        }

        foreach (var (state, property, contract) in new[]
        {
            ("ReviewState", "Assessed", "review-assessed"),
            ("RepairState", "Authorized", "patch-authorized"),
            ("RepairState", "Closed", "repair-closed"),
        })
        {
            var schema = $"\"assurance.{contract}.v1\"";
            var binding = $"\"assurance.emit-{contract}\"";
            source = source.Replace($"End<{state}> {property} {{ get; }} = new();",
                $"End<{state}, string> {property} {{ get; }} = new({schema}, 1) {{ Emit = Emit{property}.Project }};", StringComparison.Ordinal);
            source += $"\ninternal static class Emit{property} {{ [Bifrost.Services.Routes.Binding({binding})] " +
                $"public static string Project({state} state, CompletionReceipt receipt) => receipt.End; }}";
        }

        return source;
    }

    [Test]
    public async Task ClrRenamesAndPropertyOrderPreserveArtifacts()
    {
        var source = Source("AssuranceRoutes");
        const string member = "[Node(\"publication-authorized\")]\n    public End<RepairState> Authorized { get; } = new();";
        var moved = source.Replace(member, "", StringComparison.Ordinal)
            .Replace("[Node(\"authorize-repair\")]", member + "\n    [Node(\"authorize-repair\")]", StringComparison.Ordinal)
            .Replace("BuildCandidate", "GenerateCandidate", StringComparison.Ordinal)
            .Replace("AttachPatch", "SavePatch", StringComparison.Ordinal);
        var output = Run(moved);
        await Assert.That(output.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(Artifacts(output)).IsEqualTo(Artifacts(Run(source)));
    }

    [Test]
    public async Task MovingWorkflowToAnotherFilePreservesArtifactsAndReportsItsOwnErrors()
    {
        var original = Fixture("AssuranceRoutes.cs.txt");
        var split = original.IndexOf("[Workflow(\"repair-finding", StringComparison.Ordinal);
        var repair = original[..original.IndexOf("[Service(", StringComparison.Ordinal)] + original[split..];
        var catalog = original[..split];
        var bindings = Fixture("AssuranceBindings.cs.txt");
        var result = RunWithSources("Worker", [("Catalog.cs", catalog), ("Repair.cs", repair), ("Bindings.cs", bindings)]);
        await Assert.That(result.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(Artifacts(result)).IsEqualTo(Artifacts(Run(Source("AssuranceRoutes"))));

        var invalid = repair.Replace("Then(ApprovePatch)", "Then(AuthorizeSpend)", StringComparison.Ordinal);
        var errors = RunWithSources("Worker", [("Catalog.cs", catalog), ("Repair.cs", invalid), ("Bindings.cs", bindings)]);
        var location = errors.Diagnostics.ExceptReviewReducers().Single(diagnostic => diagnostic.Id == "BF002").Location;
        await Assert.That((location.SourceTree ?? throw new InvalidOperationException("Expected non-null value.")).FilePath).IsEqualTo("Repair.cs");
        await Assert.That(invalid.Substring(location.SourceSpan.Start, location.SourceSpan.Length)).Contains("Then");
    }

    [Test]
    [Arguments("assurance.repair.apply", "assurance.repair.admin")]
    [Arguments("FromHours(24)", "FromHours(12)")]
    [Arguments("new(\"prepare-patch\", 1)", "new(\"prepare-patch\", 2)")]
    [Arguments("FinishWith(Authorized)", "FinishWith(Closed)")]
    [Arguments("repair.attach-patch", "repair.attach-v2")]
    public async Task SemanticEditsChangeGraphOrRejectUnreachableNode(string before, string after)
    {
        var source = Source("AssuranceRoutes");
        var result = Run(source.Replace(before, after, StringComparison.Ordinal));
        if (before == "FinishWith(Authorized)")
        {
            await Assert.That(result.Diagnostics.ExceptReviewReducers().Single().GetMessage()).Contains("reachable");
            return;
        }

        await Assert.That(result.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(PortableJson(result)).IsNotEqualTo(PortableJson(Run(source)));
    }

    [Test]
    [Arguments("Assurance.Repair,", "new(\"foreign\", 1) { InputSchema = \"input\", ResultSchema = \"output\", Pool = Assurance.Repairs, HandlerKey = \"other\" },")]
    [Arguments("Request = Bindings.RepairRequest", "Request = state => Bindings.RepairRequest(state)")]
    [Arguments("Then(ApprovePatch)", "Then(AuthorizeSpend)")]
    [Arguments("Timeout = TimeSpan.FromHours(24)", "Timeout = TimeSpan.FromHours(DateTime.UtcNow.Hour)")]
    [Arguments("[Node(\"approve-patch\")]", "[Node(\"authorize-repair\")]")]
    [Arguments("ApprovePatch { get; } = new()", "ApprovePatch => new()")]
    [Arguments("PendingCapacity = new() { Default = 8, Minimum = 1, Maximum = 32 }", "PendingCapacity = new PendingCapacity { Default = 8, Minimum = 1, Maximum = 32 } with { Maximum = 64 }")]
    [Arguments("flow.StartWith(AuthorizeSpend)", "flow.StartWith(new RepairFinding().AuthorizeSpend)")]
    [Arguments(".IfRejectedOrTimedOut(Closed)", "")]
    [Arguments("class Assurance\n{", "class Assurance\n{\n    static Assurance() { }")]
    [Arguments("repair.attach-patch", "assurance.select-evidence")]
    [Arguments("public Approval ApprovePatch", "public static Approval ApprovePatch")]
    [Arguments("[Node(\"approve-patch\")]", "")]
    [Arguments("FromHours(24)", "FromHours(-1)")]
    [Arguments("[Node(\"approve-patch\")]", "[Node]")]
    [Arguments("repair-finding\", 1,", "repair-finding\", MissingVersion,")]
    [Arguments("Routes.Binding(\"repair.attach-patch\")", "Routes.Binding(null)")]
    [Arguments("class Assurance\n{", "class Assurance\n{\n    public static void Define() { }")]
    public async Task InvalidRoutesReportAuthoringErrors(string before, string after)
    {
        var source = Source("AssuranceRoutes");
        await Assert.That(source).Contains(before);
        var result = Run(source.Replace(before, after, StringComparison.Ordinal));
        await Assert.That(result.Diagnostics.Any(d => d.Id.StartsWith("BF", StringComparison.Ordinal))).IsTrue();
        await Assert.That(result.Diagnostics.Any(d => d.Id == "CS8785")).IsFalse();
        await Assert.That(result.GeneratedTrees).IsEmpty();
    }

    private const string PaymentChoice = """
        s.Code switch
        {
            "authorized" => Decision.Authorized,
            "declined" => Decision.Declined,
            _ => Decision.RequiresReview,
        }
        """;

    private const string PaymentRoutes = """
        Branch("payment", static s => SELECTOR,
        [
            When(Decision.Authorized, "accept", [Finish("paid")]),
            When(Decision.Declined, "decline", [Finish("refused")]),
            When(Decision.RequiresReview, "review", [Finish("manual")]),
        ])
        """;

    private static string PaymentBranch(string routes = PaymentRoutes) => InlineService
        .Replace("public sealed record State", "public enum Decision { Authorized, Declined, RequiresReview }\n    public sealed record State", StringComparison.Ordinal)
        .Replace("public override WorkflowPlan<State>", "private static Decision Choose(State s) => " + PaymentChoice + ";\n        public override WorkflowPlan<State>", StringComparison.Ordinal)
        .Replace("Code = receipt.Code }),", "Code = receipt.Code }, ifFailed: Finish(\"attempt-failed\")),", StringComparison.Ordinal)
        .Replace("Finish(\"done\")", routes.Replace("SELECTOR", PaymentChoice, StringComparison.Ordinal), StringComparison.Ordinal);

    [Test]
    public async Task TypedBranchMatchesNamedSelectorAndEquivalentPredicateSwitch()
    {
        var inline = PaymentBranch();
        var named = PaymentBranch(PaymentRoutes.Replace("static s => SELECTOR", "Choose", StringComparison.Ordinal));
        var expanded = PaymentBranch("""
            Switch("payment",
            [
                When("accept", static s => s.Code == "authorized", [Finish("paid")]),
                When("decline", static s => s.Code == "declined", [Finish("refused")]),
            ], otherwise: [Finish("manual")], otherwiseLabel: "review")
            """);
        var (reference, _, _, _) = CompileInline(expanded);
        foreach (var source in new[] { inline, named })
        {
            var (service, adapter, _, _) = CompileInline(source);
            await Assert.That(service.PortableJson).IsEqualTo(reference.PortableJson);
            await Assert.That(service.Digest).IsEqualTo(reference.Digest);
            var table = service.Transitions.Single();
            var success = table.FindEdge("send", EdgeKind.Success) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(success.Target).IsEqualTo("payment");
            await Assert.That((table.FindEdge("send", EdgeKind.Failure) ?? throw new InvalidOperationException("Expected non-null value.")).Target).IsEqualTo("attempt-failed");
            var state = JsonSerializer.SerializeToElement(new { id = "invoice", deadline = DateTimeOffset.UnixEpoch });
            foreach (var (code, expected) in new[] { ("authorized", "paid"), ("declined", "refused"), ("inconclusive", "manual") })
            {
                var receipt = JsonSerializer.SerializeToElement(new { code });
                var committed = adapter.Invoke(success.Function ?? throw new InvalidOperationException("Expected non-null value."), [state, receipt]);
                await Assert.That(committed.GetProperty("code").GetString()).IsEqualTo(code);
                var selected = ProcessTable(adapter, table, committed);
                await Assert.That(selected.Target).IsEqualTo(expected);
            }

            foreach (var role in new[] { "Coordinator", "Dispatcher", "Worker" })
            {
                await Assert.That(Artifacts(RunForRole(role, source))).IsEqualTo(Artifacts(RunForRole(role, expanded)));
            }
        }

        static EdgeDefinition? ProcessTable(
            Execution.Continuation.IContinuationBindings? adapter,
            WorkflowTransitionTable table,
            JsonElement committed)
        {
            var selected = table.SelectBranch("payment", guard => adapter.Invoke(guard, [committed]).GetBoolean());

            return selected;
        }
    }

    [Test]
    [Arguments("When(Decision.RequiresReview, \"review\", [Finish(\"manual\")]),", "", "Missing route", "[")]
    [Arguments("When(Decision.Declined", "When(Decision.Authorized", "Duplicate route", "Decision.Authorized")]
    [Arguments("\"decline\"", "\"accept\"", "Duplicate branch label", "\"accept\"")]
    [Arguments("\"declined\" =>", "\"declined\" when s.Id != null =>", "switch guards", "s.Id != null")]
    [Arguments("_ => Decision.RequiresReview,", "", "exhaustive switch", "s.Code switch")]
    public async Task TypedBranchDiagnosticsPointToInvalidDecisions(string before, string after, string expected, string span)
    {
        var source = PaymentBranch().Replace(before, after, StringComparison.Ordinal);
        var result = Run(source);
        var diagnostic = result.Diagnostics.Single(d => d.Id == "BF118");
        await Assert.That(diagnostic.GetMessage()).Contains(expected);
        var location = diagnostic.Location.SourceSpan;
        await Assert.That(source.Substring(location.Start, location.Length)).StartsWith(span);
        await Assert.That(result.GeneratedTrees).IsEmpty();
    }

    [Test]
    public async Task TypedBranchRejectsDuplicateDestinations()
    {
        var source = PaymentBranch()
            .Replace("public override WorkflowPlan<State>", "private WorkflowTerminalTarget<State> Done => Finish(\"same\"); public override WorkflowPlan<State>", StringComparison.Ordinal)
            .Replace("Finish(\"paid\")", "Done", StringComparison.Ordinal)
            .Replace("Finish(\"refused\")", "Done", StringComparison.Ordinal);
        var result = Run(source);
        await Assert.That(result.Diagnostics.Single(d => d.Id == "BF118").GetMessage()).Contains("Duplicate branch destination");
        await Assert.That(result.Diagnostics.Any(d => d.Id == "BF117")).IsTrue();
    }

    [Test]
    public async Task TypedBranchRejectsImpureNamedSelectorAndUnknownRuntimeDecision()
    {
        var named = PaymentBranch(PaymentRoutes.Replace("static s => SELECTOR", "Choose", StringComparison.Ordinal))
            .Replace("s.Code switch", "DateTimeOffset.UtcNow == s.Deadline ? Decision.Declined : s.Code switch", StringComparison.Ordinal);
        var error = Run(named).Diagnostics.Single(d => d.Id == "BF114");
        await Assert.That(named.Substring(error.Location.SourceSpan.Start, error.Location.SourceSpan.Length)).IsEqualTo("DateTimeOffset.UtcNow");

        var dynamic = PaymentBranch(PaymentRoutes.Replace("SELECTOR", "s.Code == null ? (Decision)99 : Decision.Authorized", StringComparison.Ordinal));
        var (service, adapter, _, _) = CompileInline(dynamic);
        var state = JsonSerializer.SerializeToElement(new { id = "invoice", deadline = DateTimeOffset.UnixEpoch });
        var table = service.Transitions.Single();
        var failure = Assert.Throws<InvalidOperationException>(() =>
            table.SelectBranch("payment", guard => adapter.Invoke(guard, [state]).GetBoolean()));
        await Assert.That(failure!.Message).Contains("undeclared route");
    }

    private static string RoleArtifact(GeneratorDriverRunResult result) =>
        result.GeneratedTrees.Single(t => Path.GetFileName(t.FilePath).StartsWith("BifrostService_", StringComparison.Ordinal)).ToString();

    private static string PortableJson(GeneratorDriverRunResult result) =>
        result.GeneratedTrees.Single(t => Path.GetFileName(t.FilePath).StartsWith("BifrostHandles_", StringComparison.Ordinal))
            .GetRoot().DescendantNodes().OfType<InvocationExpressionSyntax>()
            .Single(call => call.Expression.ToString().EndsWith(".CompileJson", StringComparison.Ordinal))
            .ArgumentList.Arguments.First().Expression.GetFirstToken().ValueText;

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task TypedBranchRefusesUnverifiedSelectorConversions(bool named)
    {
        var routes = named ? PaymentRoutes.Replace("static s => SELECTOR", "Choose", StringComparison.Ordinal) : PaymentRoutes;
        var source = PaymentBranch(routes)
            .Replace("public sealed record State", """
                public sealed record Token(string Id)
                {
                    public static implicit operator Decision(Token token) => DateTimeOffset.UtcNow.Second == 0 ? Decision.Authorized : Decision.Declined;
                }

                public sealed record State
                """, StringComparison.Ordinal)
            .Replace(PaymentChoice, "(s.Code == null ? null : new Token(s.Id)) ?? Decision.Declined", StringComparison.Ordinal);
        var run = RunForRole("Coordinator", source);
        await Assert.That(run.Diagnostics.Single().Id).IsEqualTo("BF114");
        await Assert.That(run.GeneratedTrees).IsEmpty();
    }
}
