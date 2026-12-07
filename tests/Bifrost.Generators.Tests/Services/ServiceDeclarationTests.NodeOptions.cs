using System.Text.Json.Nodes;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task EveryNodeKindPreservesVisitPoliciesAndIndependentLabels(string role)
    {
        var golden = JsonNode.Parse(Fixture("order-export.service.json"))!;
        var workflow = golden["workflows"]!.AsArray().Single(w => w!["key"]!["name"]!.GetValue<string>() == "prepare-export")!;
        var nodes = workflow["nodes"]!.AsArray().ToDictionary(n => n!["key"]!.GetValue<string>(), n => n!);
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
        nodes["write"]["edges"]!.AsArray().Single(e => e!["kind"]!.GetValue<string>() == "Success")!["label"] = "file-ready";
        var cancelled = nodes["preview"]["edges"]!.AsArray().Single(e => e!["kind"]!.GetValue<string>() == "Cancelled")!;
        cancelled["target"] = "closed";
        cancelled["label"] = "abandoned";

        var policies = string.Concat(nodes.Keys.Select(key => $$"""
            .WithPolicy("{{key}}", p => p.Context("export.context").Diagnostic("export.diagnostic")
                .Timeout(TimeSpan.FromMinutes(1)).Retry(3, TimeSpan.FromSeconds(2))
                .Compensate("release-preview", "orders.export.release-preview", ExportFlow.ReleasePreview))
            """));
        var fluent = "global using System;\n" + Fixture("OrderExportFluent.cs.txt")
            .Replace(".End(\"closed\");", ".End(\"closed\")" + policies +
                ".WithEdgeLabel(\"write\", EdgeKind.Success, \"file-ready\").WithEdgeLabel(\"preview\", EdgeKind.Cancelled, \"abandoned\");", StringComparison.Ordinal)
            .Replace(".Fork(\"load-metadata\", \"load-window\", \"load-columns\")",
                ".ForkArms(\"load-metadata\", new ForkArm(\"window-arm\", \"load-window\"), new ForkArm(\"load-columns\", \"load-columns\"))", StringComparison.Ordinal)
            .Replace(".OnSuccess(\"orders.export.attach-preview\"", ".RouteOutcome(EdgeKind.Cancelled, \"closed\").OnSuccess(\"orders.export.attach-preview\"", StringComparison.Ordinal);

        var routes = AddVisitPolicies(Fixture("OrderExportRoutes.cs.txt")
            .Replace(".ForkTo(LoadWindow, LoadColumns)", ".ForkTo(new Routes.ForkArm(\"window-arm\", LoadWindow), new Routes.ForkArm(\"load-columns\", LoadColumns))", StringComparison.Ordinal)
            .Replace("From(Write).FinishWith(Closed)", "From(Write).FinishWith(Closed, \"file-ready\")", StringComparison.Ordinal)
            .Replace("From(Preview).Then(", "From(Preview).IfCancelled(Closed, \"abandoned\").Then(", StringComparison.Ordinal));
        var expected = ServiceCompiler.CompileJson(golden.ToJsonString());
        await Assert.That(expected.Diagnostics).IsEmpty();
        var imported = RunForRole(role, "", new TestFile("visit-policies.service.json", golden.ToJsonString()));
        await Assert.That(imported.Diagnostics).IsEmpty();
        foreach (var source in new[] { fluent, routes })
        {
            var result = RunForRole(role, source);
            await Assert.That(result.Diagnostics).IsEmpty();
            await Assert.That(PortableJson(result)).IsEqualTo(expected.Service!.PortableJson);
            await Assert.That(RoleArtifact(result)).IsEqualTo(RoleArtifact(imported));
        }
    }

    private static string AddVisitPolicies(string source)
    {
        var tree = CSharpSyntaxTree.ParseText(source).GetCompilationUnitRoot();
        var workflow = tree.DescendantNodes().OfType<ClassDeclarationSyntax>().Single(c => c.Identifier.Text == "PrepareExport");
        var nodes = workflow.Members.OfType<PropertyDeclarationSyntax>().ToArray();
        var updated = workflow.ReplaceNodes(nodes, (property, _) =>
        {
            var creation = (ImplicitObjectCreationExpressionSyntax)property.Initializer!.Value;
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
            foreach (var node in flow!["nodes"]!.AsArray().Where(n => n!["kind"]!.GetValue<string>() == "Dispatch"))
            {
                var success = node!["edges"]!.AsArray().Single(e => e!["kind"]!.GetValue<string>() == "Success")!;
                node["edges"] = new JsonArray(success.DeepClone());
            }
        }

        await Assert.That(ServiceCompiler.CompileJson(json.ToJsonString()).IsSuccess).IsFalse();
        json["normalizationVersion"] = 2;
        var expected = ServiceCompiler.CompileJson(json.ToJsonString()).Service!;
        var imported = RunForRole(role, string.Empty, new TestFile("sparse.service.json", json.ToJsonString()));
        await Assert.That(imported.Diagnostics).IsEmpty();
        var fluent = Source("AssuranceFluent").Replace("var reviews =", "service.NormalizeWith(2); var reviews =", StringComparison.Ordinal);
        var routes = Source("AssuranceRoutes").Replace("public static Pool Reviews",
            "public static ServiceOptions Options { get; } = new() { NormalizationVersion = 2 }; public static Pool Reviews", StringComparison.Ordinal);
        foreach (var source in new[] { fluent, routes })
        {
            var result = RunForRole(role, source);
            await Assert.That(result.Diagnostics).IsEmpty();
            await Assert.That(PortableJson(result)).IsEqualTo(expected.PortableJson);
            await Assert.That(RoleArtifact(result)).IsEqualTo(RoleArtifact(imported));
        }
    }
}
