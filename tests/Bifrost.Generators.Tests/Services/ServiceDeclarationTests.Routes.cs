using Microsoft.CodeAnalysis.CSharp.Syntax;
using Strategos.Services.Compilation;

namespace Strategos.Generators.Tests.Services;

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
        var fluent = RunForRole(role, TerminalSource("AssuranceFluent", emit));
        var routes = RunForRole(role, TerminalSource("AssuranceRoutes", emit));
        await Assert.That(fluent.Diagnostics).IsEmpty();
        await Assert.That(routes.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(routes)).IsEqualTo(Artifacts(fluent));
        var canonical = PortableJson(fluent);
        await Assert.That(PortableJson(routes)).IsEqualTo(canonical);
        var golden = Fixture(emit ? "emitting.service.json" : "assurance.service.json");
        await Assert.That(ServiceCompiler.CompileJson(golden).Service!.PortableJson).IsEqualTo(canonical);
        var imported = RunForRole(role, string.Empty, new TestFile("assurance.service.json", golden));
        await Assert.That(imported.Diagnostics).IsEmpty();
        await Assert.That(RoleArtifact(imported)).IsEqualTo(RoleArtifact(routes));

        var service = ServiceCompiler.CompileJson(canonical).Service!;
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
        await Assert.That(declared.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(declared)).IsEqualTo(Artifacts(RunForRole(role, native)));

        var mutable = typed.Replace("static class Contracts {", "static class Contracts { static Contracts() { Authorized = new(\"other.v1\", 2); }", StringComparison.Ordinal);
        var rejected = RunForRole(role, mutable);
        await Assert.That(rejected.Diagnostics.Single().Id).IsEqualTo("BF002");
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
            await Assert.That(result.Diagnostics.IsEmpty).IsEqualTo(supported);
            if (supported)
            {
                await Assert.That(RoleArtifact(result)).IsNotNull();
            }
            else
            {
                await Assert.That(result.Diagnostics.Single().Id).IsEqualTo("BF102");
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

        foreach (var (end, state, property, contract) in new[]
        {
            ("done", "ReviewState", "Assessed", "review-assessed"),
            ("publication-authorized", "RepairState", "Authorized", "patch-authorized"),
            ("closed-without-change", "RepairState", "Closed", "repair-closed"),
        })
        {
            var schema = $"\"assurance.{contract}.v1\"";
            var binding = $"\"assurance.emit-{contract}\"";
            source = source.Replace($"End<{state}> {property} {{ get; }} = new();",
                $"End<{state}, string> {property} {{ get; }} = new({schema}, 1) {{ Emit = Emit{property}.Project }};", StringComparison.Ordinal)
                .Replace($".End(\"{end}\")", $".End(\"{end}\", {binding}, new Schema<string>({schema}), 1, Emit{property}.Project)", StringComparison.Ordinal);
            source += $"\ninternal static class Emit{property} {{ [Strategos.Services.Routes.Binding({binding})] " +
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
        await Assert.That(output.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(output)).IsEqualTo(Artifacts(Run(source)));
    }

    [Test]
    public async Task MovingWorkflowToAnotherFilePreservesArtifactsAndReportsItsOwnErrors()
    {
        var original = Fixture("AssuranceRoutes.cs.txt");
        var split = original.IndexOf("[Routes.Workflow(\"repair-finding", StringComparison.Ordinal);
        var repair = original[..original.IndexOf("[Service(", StringComparison.Ordinal)] + original[split..];
        var catalog = original[..split];
        var bindings = Fixture("AssuranceBindings.cs.txt");
        var result = RunWithSources("Worker", [("Catalog.cs", catalog), ("Repair.cs", repair), ("Bindings.cs", bindings)]);
        await Assert.That(result.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(result)).IsEqualTo(Artifacts(Run(Source("AssuranceRoutes"))));

        var invalid = repair.Replace("Then(ApprovePatch)", "Then(AuthorizeSpend)", StringComparison.Ordinal);
        var errors = RunWithSources("Worker", [("Catalog.cs", catalog), ("Repair.cs", invalid), ("Bindings.cs", bindings)]);
        var location = errors.Diagnostics.Single(diagnostic => diagnostic.Id == "BF002").Location;
        await Assert.That(location.SourceTree!.FilePath).IsEqualTo("Repair.cs");
        await Assert.That(invalid.Substring(location.SourceSpan.Start, location.SourceSpan.Length)).Contains("Then");
    }

    [Test]
    [Arguments("assurance.repair.apply", "assurance.repair.admin")]
    [Arguments("FromHours(24)", "FromHours(12)")]
    [Arguments("new(\"prepare-patch\", 1,", "new(\"prepare-patch\", 2,")]
    [Arguments("FinishWith(Authorized)", "FinishWith(Closed)")]
    [Arguments("repair.attach-patch", "repair.attach-v2")]
    public async Task SemanticEditsChangeGraphOrRejectUnreachableNode(string before, string after)
    {
        var source = Source("AssuranceRoutes");
        var result = Run(source.Replace(before, after, StringComparison.Ordinal));
        if (before == "FinishWith(Authorized)")
        {
            await Assert.That(result.Diagnostics.Single().GetMessage()).Contains("reachable");
            return;
        }

        await Assert.That(result.Diagnostics).IsEmpty();
        await Assert.That(PortableJson(result)).IsNotEqualTo(PortableJson(Run(source)));
    }

    [Test]
    [Arguments("Assurance.Repair,", "new(\"foreign\", 1, \"input\", \"output\") { Pool = Assurance.Repairs, HandlerKey = \"other\" },")]
    [Arguments("Request = Bindings.RepairRequest", "Request = state => Bindings.RepairRequest(state)")]
    [Arguments("Then(ApprovePatch)", "Then(AuthorizeSpend)")]
    [Arguments("Timeout = TimeSpan.FromHours(24)", "Timeout = TimeSpan.FromHours(DateTime.UtcNow.Hour)")]
    [Arguments("[Node(\"approve-patch\")]", "[Node(\"authorize-repair\")]")]
    [Arguments("ApprovePatch { get; } = new()", "ApprovePatch => new()")]
    [Arguments("PendingCapacity = new(8, 1, 32)", "PendingCapacity = new(8, 1, 32) { Maximum = 64 }")]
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
    [Arguments("class Assurance\n{", "class Assurance\n{\n    [Service(\"other\")] static void Configure(ServiceBuilder service) { }")]
    public async Task InvalidRoutesReportAuthoringErrors(string before, string after)
    {
        var source = Source("AssuranceRoutes");
        await Assert.That(source).Contains(before);
        var result = Run(source.Replace(before, after, StringComparison.Ordinal));
        await Assert.That(result.Diagnostics.Any(d => d.Id.StartsWith("BF", StringComparison.Ordinal))).IsTrue();
        await Assert.That(result.Diagnostics.Any(d => d.Id == "CS8785")).IsFalse();
        await Assert.That(result.GeneratedTrees).IsEmpty();
    }

    private static string RoleArtifact(GeneratorDriverRunResult result) =>
        result.GeneratedTrees.Single(t => Path.GetFileName(t.FilePath).StartsWith("StrategosService_", StringComparison.Ordinal)).ToString();

    private static string PortableJson(GeneratorDriverRunResult result) =>
        result.GeneratedTrees.Single(t => Path.GetFileName(t.FilePath).StartsWith("StrategosHandles_", StringComparison.Ordinal))
            .GetRoot().DescendantNodes().OfType<InvocationExpressionSyntax>()
            .Single(call => call.Expression.ToString().EndsWith(".CompileJson", StringComparison.Ordinal))
            .ArgumentList.Arguments.First().Expression.GetFirstToken().ValueText;
}
