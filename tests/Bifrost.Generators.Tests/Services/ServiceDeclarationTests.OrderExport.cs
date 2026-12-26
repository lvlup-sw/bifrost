using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    private const string OrderExportDigest = "040978c2444c3f331654172e2fee4365d84ed1f3aa4bb0891b967ba544e8677e";

    [Test]
    [Arguments("Coordinator", "7ce0a48d369589460b4222e7b7b6832ae17e9acd6176124389832d76d55cf057",
        "26b0b029d33054f1376ed7eff6418a68feeaaf6ed65572ec3e593a7d838004bd", "0e36c05e99d8c10c93d9f95ffa3d4de935eaa6613e48f1c98dfb34835feb0fa4")]
    [Arguments("Dispatcher", "4641f6f5ffe0d1efc9d67b8a98e23d28588f0fcbacd8bc525ec45efaa666cab9",
        "62537fdb0da5e4443b9e12c34a2ace4db3c500dfea269145471fdb478996b5a6", "8f5d7c5e279acd5bb1f82eb5a7ed6b0a00ec2449b56cfdde2cf8b11cf093849d")]
    [Arguments("Worker", "604d99d6cf38a812007d2de13f791f106e3518884dd29479c6ced316bf8acb5b",
        "6888c011712964eb63a9674c3c1c770cbd3aba7d997bae1254a6f08756f3f9eb", "a733fae2ed913cd5b1616c4234c3ae0353cc2a6f038a1fa449414dc8e9ea7ea0")]
    public async Task OrderExportPreservesPublishedBytesAndControlFlow(string role, string manifestHash, string requirementsHash, string catalogHash)
    {
        var graphs = await VerifyServiceInputs(role, "OrderExport", "order-export", expectedHashes: [manifestHash, requirementsHash, catalogHash]);
        foreach (var graph in graphs)
        {
            await Assert.That(graph.Digest).IsEqualTo(OrderExportDigest);
            var flow = graph.Transitions.Single(t => t.Key.Name == "prepare-export");
            await Assert.That(flow.Entry).IsEqualTo("load-metadata");
            await Assert.That(flow.IsJoinReady("metadata-ready", new HashSet<string> { "load-window" })).IsFalse();
            await Assert.That(flow.IsJoinReady("metadata-ready", new HashSet<string> { "load-columns", "load-window" })).IsTrue();
            await Assert.That(flow.SelectLoop("page-orders", 4, _ => true).Target).IsEqualTo("consume-page");
            await Assert.That(flow.SelectLoop("page-orders", 5, _ => throw new InvalidOperationException()).Target).IsEqualTo("preview-policy");
            await Assert.That(flow.SelectBranch("preview-policy", _ => true).Target).IsEqualTo("preview");
            await Assert.That(flow.SelectBranch("preview-policy", _ => false).Target).IsEqualTo("write");
            await Assert.That((flow.FindEdge("preview-approval", EdgeKind.Approved) ?? throw new InvalidOperationException("Expected non-null value.")).Target).IsEqualTo("write");
            await Assert.That((flow.FindEdge("preview-approval", EdgeKind.Rejected) ?? throw new InvalidOperationException("Expected non-null value.")).Target).IsEqualTo("closed");
            var visit = new CompensationContext("visit", "effect");
            await Assert.That(((flow.FindCompensation("preview", visit) ?? throw new InvalidOperationException("Expected non-null value.")).Function ?? throw new InvalidOperationException("Expected non-null value.")).Id).IsEqualTo("orders.export.release-preview");
            await Assert.That(flow.FindCompensation("write", visit)).IsNull();
            await Assert.That(graph.Transitions.Single(t => t.Key.Name == "group-orders").Entry).IsEqualTo("grouping-done");
            await Assert.That(graph.Graph.Schedules.Single().Job).IsEqualTo(new VersionedKey("export-orders", 1));
        }
    }

    private static async Task<CompiledService[]> VerifyServiceInputs(
        string role, string source, string jsonName, string common = "", string[]? expectedHashes = null)
    {
        var routes = RunForRole(role, Fixture(source + "Routes.cs.txt") + common);
        var json = Fixture(jsonName + ".service.json");
        var imported = RunForRole(role, string.Empty, new TestFile(jsonName + ".service.json", json));
        foreach (var result in new[] { routes, imported })
        {
            await Assert.That(result.Diagnostics.ExceptReviewReducers()).IsEmpty();
        }

        var reference = ServiceCompiler.CompileJson(json).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var routeGraph = ServiceCompiler.CompileJson(PortableJson(routes)).Service ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(routeGraph.PortableJson).IsEqualTo(reference.PortableJson);
        await Assert.That(routeGraph.Digest).IsEqualTo(reference.Digest);
        await Assert.That(RoleArtifact(routes)).IsEqualTo(RoleArtifact(imported));
        if (expectedHashes is not null)
        {
            var constants = CSharpSyntaxTree.ParseText(RoleArtifact(imported)).GetRoot().DescendantNodes()
                .OfType<VariableDeclaratorSyntax>().Where(v => v.Initializer?.Value is LiteralExpressionSyntax)
                .ToDictionary(v => v.Identifier.Text, v => (v.Initializer ?? throw new InvalidOperationException("Expected non-null value.")).Value.GetFirstToken().ValueText, StringComparer.Ordinal);
            await Assert.That(constants["Role"]).IsEqualTo(role);
            await Assert.That(constants["GraphDigest"]).IsEqualTo(reference.Digest);
            var hashFields = new[] { "RoleManifestJson", "RequirementsJson", "JobCatalogJson" };
            await Assert.That(expectedHashes.Length).IsEqualTo(hashFields.Length);
            for (int index = 0; index < hashFields.Length; index++)
            {
                var field = hashFields[index];
                var expected = expectedHashes[index];
                var hash = SHA256.HashData(Encoding.UTF8.GetBytes(constants[field]));
                await Assert.That(Convert.ToHexStringLower(hash)).IsEqualTo(expected).Because(field);
            }
        }

        return [routeGraph, reference];
    }

    [Test]
    public async Task OrderExportPropertyOrderAndClrNamesAreIndependentOfPortableIdentity()
    {
        var source = Fixture("OrderExportRoutes.cs.txt");
        var tree = CSharpSyntaxTree.ParseText(source).GetCompilationUnitRoot();
        var workflow = tree.DescendantNodes().OfType<ClassDeclarationSyntax>().Single(c => c.Identifier.Text == "PrepareExport");
        var reversed = workflow.WithMembers(SyntaxFactory.List(workflow.Members.Reverse()));
        var moved = tree.ReplaceNode(workflow, reversed).ToFullString()
            .Replace("LoadWindow", "ReadRange", StringComparison.Ordinal);
        var result = Run(moved);
        await Assert.That(result.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That((ServiceCompiler.CompileJson(PortableJson(result)).Service ?? throw new InvalidOperationException("Expected non-null value.")).Digest).IsEqualTo(OrderExportDigest);
    }

    [Test]
    [Arguments(".ForkTo(LoadWindow, LoadColumns)", ".ForkTo(LoadColumns, LoadWindow)")]
    [Arguments("ReplayLimit = 2", "ReplayLimit = 3")]
    [Arguments("Target = Export,", "Target = Preview,")]
    public async Task OrderExportSemanticChangesAlterIdentity(string before, string after)
    {
        var source = Fixture("OrderExportRoutes.cs.txt");
        await Assert.That(source).Contains(before);
        var result = Run(source.Replace(before, after, StringComparison.Ordinal));
        await Assert.That(result.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That((ServiceCompiler.CompileJson(PortableJson(result)).Service ?? throw new InvalidOperationException("Expected non-null value.")).Digest).IsNotEqualTo(OrderExportDigest);
    }

    [Test]
    [Arguments("Then(PageOrders);", "Then(ConsumePage);")]
    [Arguments("ForkTo(LoadWindow, LoadColumns)", "ForkTo(LoadWindow, new PrepareExport().LoadColumns)")]
    public async Task OrderExportInvalidTopologyCannotEmitAnArtifact(string before, string after)
    {
        var source = Fixture("OrderExportRoutes.cs.txt");
        await Assert.That(source).Contains(before);
        var result = Run(source.Replace(before, after, StringComparison.Ordinal));
        await Assert.That(result.Diagnostics.Any(d => d.Id.StartsWith("BF", StringComparison.Ordinal))).IsTrue();
        await Assert.That(result.GeneratedTrees).IsEmpty();
    }

    [Test]
    public async Task InvalidJoinSourcesProduceTheSameGraphDiagnosticInBothInputs()
    {
        var routes = Fixture("OrderExportRoutes.cs.txt").Replace(
            "WaitFor(LoadWindow, LoadColumns)", "WaitFor(LoadWindow, ConsumePage)", StringComparison.Ordinal);
        var json = JsonNode.Parse(Fixture("order-export.service.json"))!;
        var prepare = json["workflows"]!.AsArray().Single(w => (w ?? throw new InvalidOperationException("Expected non-null value."))["key"]!["name"]!.GetValue<string>() == "prepare-export") ?? throw new InvalidOperationException("Expected non-null value.");
        var join = prepare["nodes"]!.AsArray().Single(n => (n ?? throw new InvalidOperationException("Expected non-null value."))["key"]!.GetValue<string>() == "metadata-ready") ?? throw new InvalidOperationException("Expected non-null value.");
        join["joinSources"] = new JsonArray("load-window", "consume-page");

        var imported = Run(string.Empty, new TestFile("order-export.service.json", json.ToJsonString()));
        var expected = imported.Diagnostics.Single();
        await Assert.That(expected.Id).IsEqualTo("BF108");
        foreach (var result in new[] { Run(routes), imported })
        {
            await Assert.That(result.Diagnostics.ExceptReviewReducers().Single().Id).IsEqualTo(expected.Id);
            await Assert.That(result.Diagnostics.ExceptReviewReducers().Single().GetMessage()).IsEqualTo(expected.GetMessage());
            await Assert.That(result.GeneratedTrees).IsEmpty();
        }
    }
}
