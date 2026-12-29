using System.Text.Json.Nodes;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Tests.Shared;

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task EveryNodeKindPreservesVisitPoliciesAndIndependentLabels(string role)
    {
        var golden = JsonNode.Parse(Fixture("order-export.service.json"))!;
        (golden["jobs"]!.AsArray().Single(job => (job ?? throw new InvalidOperationException("Expected non-null value."))["key"]!["name"]!.GetValue<string>() == "preview-orders") ?? throw new InvalidOperationException("Expected non-null value."))["recovery"] = "Idempotent";
        var workflow = golden["workflows"]!.AsArray().Single(w => (w ?? throw new InvalidOperationException("Expected non-null value."))["key"]!["name"]!.GetValue<string>() == "prepare-export") ?? throw new InvalidOperationException("Expected non-null value.");
        var nodes = workflow["nodes"]!.AsArray().ToDictionary(n => (n ?? throw new InvalidOperationException("Expected non-null value."))["key"]!.GetValue<string>(), n => (n ?? throw new InvalidOperationException("Expected non-null value.")));
        var compensation = nodes["preview"]["compensation"]!.DeepClone();
        foreach (var node in nodes.Values)
        {
            node["context"] = "export.context";
            node["diagnostic"] = "export.diagnostic";
            node["retry"] = new JsonObject { ["maxAttempts"] = 3, ["delay"] = "00:00:02" };
            node["timeout"] = "00:01:00";
            node["compensation"] = compensation.DeepClone();
        }

        nodes["load-metadata"]["edges"]![0]!["label"] = "window-arm";
        (nodes["write"]["edges"]!.AsArray().Single(e => (e ?? throw new InvalidOperationException("Expected non-null value."))["kind"]!.GetValue<string>() == "Success") ?? throw new InvalidOperationException("Expected non-null value."))["label"] = "file-ready";
        var cancelled = nodes["preview"]["edges"]!.AsArray()
            .Select(edge => TestValue.Required(edge))
            .Single(edge => edge["kind"]!.GetValue<string>() == "Cancelled");
        cancelled["target"] = "closed";
        cancelled["label"] = "abandoned";

        var routes = AddVisitPolicies(Fixture("OrderExportRoutes.cs.txt")
            .Replace("HandlerKey = \"orders.export.preview\"", "Recovery = JobRecovery.Idempotent, HandlerKey = \"orders.export.preview\"", StringComparison.Ordinal)
            .Replace(".ForkTo(LoadWindow, LoadColumns)", ".ForkTo(new Routes.ForkArm(\"window-arm\", LoadWindow), new Routes.ForkArm(\"load-columns\", LoadColumns))", StringComparison.Ordinal)
            .Replace("From(Write).FinishWith(Closed)", "From(Write).FinishWith(Closed, \"file-ready\")", StringComparison.Ordinal)
            .Replace("From(Preview).Then(", "From(Preview).IfCancelled(Closed, \"abandoned\").Then(", StringComparison.Ordinal));
        var expected = ServiceCompiler.CompileJson(golden.ToJsonString());
        await Assert.That(expected.Diagnostics).IsEmpty();
        var imported = RunForRole(role, "", new TestFile("visit-policies.service.json", golden.ToJsonString()));
        await Assert.That(imported.Diagnostics).IsEmpty();
        var result = RunForRole(role, routes);
        await Assert.That(result.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(PortableJson(result)).IsEqualTo((expected.Service ?? throw new InvalidOperationException("Expected non-null value.")).PortableJson);
        await Assert.That(RoleArtifact(result)).IsEqualTo(RoleArtifact(imported));
    }

    private static string AddVisitPolicies(string source)
    {
        var tree = CSharpSyntaxTree.ParseText(source).GetCompilationUnitRoot();
        var workflow = tree.DescendantNodes().OfType<ClassDeclarationSyntax>().Single(c => c.Identifier.Text == "PrepareExport");
        var nodes = workflow.Members.OfType<PropertyDeclarationSyntax>().ToArray();
        var updated = workflow.ReplaceNodes(nodes, (property, _) =>
        {
            var creation = (ImplicitObjectCreationExpressionSyntax)(property.Initializer ?? throw new InvalidOperationException("Expected non-null value.")).Value;
            var initializer = creation.Initializer ?? SyntaxFactory.InitializerExpression(SyntaxKind.ObjectInitializerExpression);
            var assignments = new List<string>
            {
                "Context = \"export.context\"", "Diagnostic = \"export.diagnostic\"",
                "Retry = new(3, TimeSpan.FromSeconds(2))", "Timeout = TimeSpan.FromMinutes(1)",
            };
            if (property.Identifier.ValueText != "Preview")
            {
                assignments.Add("Compensation = new(\"release-preview\", ExportFlow.ReleasePreview)");
            }

            var typed = property.Type is IdentifierNameSyntax
                ? property.WithType(SyntaxFactory.ParseTypeName(property.Type + "<ExportState>"))
                : property;
            return typed.WithInitializer(property.Initializer.WithValue(creation.WithInitializer(
                initializer.AddExpressions([.. assignments.Select(text => SyntaxFactory.ParseExpression(text))]))));
        });
        return tree.ReplaceNode(workflow, updated).NormalizeWhitespace().ToFullString();
    }

    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task NormalizationTwoFillsOmittedDispatchOutcomesAcrossInputs(string role)
    {
        var json = JsonNode.Parse(Fixture("assurance.service.json"))!;
        foreach (var flow in json["workflows"]!.AsArray())
        {
            foreach (var node in (flow ?? throw new InvalidOperationException("Expected non-null value."))["nodes"]!.AsArray().Where(n => (n ?? throw new InvalidOperationException("Expected non-null value."))["kind"]!.GetValue<string>() == "Dispatch"))
            {
                ProcessNode(node);
            }
        }

        await Assert.That(ServiceCompiler.CompileJson(json.ToJsonString()).IsSuccess).IsFalse();
        json["normalizationVersion"] = 2;
        var expected = ServiceCompiler.CompileJson(json.ToJsonString()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var imported = RunForRole(role, string.Empty, new TestFile("sparse.service.json", json.ToJsonString()));
        await Assert.That(imported.Diagnostics).IsEmpty();
        var routes = Source("AssuranceRoutes").Replace("public static Pool Reviews",
            "public static ServiceOptions Options { get; } = new() { NormalizationVersion = 2 }; public static Pool Reviews", StringComparison.Ordinal);
        var result = RunForRole(role, routes);
        await Assert.That(result.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(PortableJson(result)).IsEqualTo(expected.PortableJson);
        await Assert.That(RoleArtifact(result)).IsEqualTo(RoleArtifact(imported));

        static void ProcessNode(JsonNode? node)
        {
            var success = (node ?? throw new InvalidOperationException("Expected non-null value."))["edges"]!.AsArray().Single(e => (e ?? throw new InvalidOperationException("Expected non-null value."))["kind"]!.GetValue<string>() == "Success") ?? throw new InvalidOperationException("Expected non-null value.");
            node["edges"] = new JsonArray(success.DeepClone());
        }
    }
}
