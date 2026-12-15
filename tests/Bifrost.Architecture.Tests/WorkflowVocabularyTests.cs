// =============================================================================
// <copyright file="WorkflowVocabularyTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;

using Bifrost.Generators;
using Bifrost.Tests.Shared;

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Bifrost.Architecture.Tests;

/// <summary>Checks source-generated handles and authored symbols with the same rules as compiled libraries.</summary>
public sealed class WorkflowVocabularyTests
{
    private static readonly string Source = File.ReadAllText(RepoTree.RequireFile("eng/api/workflow-vocabulary.yml"))
        .ReplaceLineEndings("\n");

    internal static readonly WorkflowVocabularyChecker Checker = new(JsonNode.Parse(Source)!);

    internal static readonly CSharpCompilation Compilation = CSharpCompilation.Create(
        "VocabularyConsumer",
        references: ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator)
            .Distinct(StringComparer.Ordinal).Select(path => MetadataReference.CreateFromFile(path)),
        options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

    [Test]
    public async Task GeneratedCatalogsExposeOnlyValidWorkflowHandles()
    {
        const string source = """
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            [Service("billing"), IncludesWorkflow<Reminder>]
            internal static partial class Billing { }

            [Workflow("invoice-reminder", 1, "invoice.state")]
            internal sealed class Reminder : Workflow<int>
            {
                public override WorkflowPlan<int> Flow => [Finish("done")];
            }
            """;
        foreach (var invalid in new[] { false, true })
        {
            var text = invalid ? source.Replace("invoice-reminder", "invoice-graph", StringComparison.Ordinal) : source;
            var input = Compilation.AddSyntaxTrees(CSharpSyntaxTree.ParseText(text));
            var driver = CSharpGeneratorDriver.Create(new WorkflowIncrementalGenerator());
            _ = driver.RunGeneratorsAndUpdateCompilation(input, out var output, out var diagnostics);
            await Assert.That(diagnostics).IsEmpty();
            await Assert.That(output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error)).IsEmpty();
            var members = WorkflowVocabularyChecker.Surface(output.Assembly.GlobalNamespace, consumer: true).ToArray();
            var handles = members.OfType<IPropertySymbol>().Where(p => p.ContainingType.Name == "Workflows").ToArray();
            await Assert.That(handles.Select(p => p.ContainingType.ContainingType.Name)).IsEquivalentTo(["Billing", "BillingContract"]);
            var expected = invalid ? "InvoiceGraphV1" : "InvoiceReminderV1";
            await Assert.That(handles.Select(p => p.Name)).IsEquivalentTo([expected, expected]);
            await Assert.That(members.Where(Checker.Violates).Select(m => m.Name)).IsEquivalentTo(invalid ? [expected, expected] : Array.Empty<string>());

            var catalog = handles.Single(handle => handle.ContainingType.ContainingType.Name == "Billing");
            var property = (PropertyDeclarationSyntax)catalog.DeclaringSyntaxReferences.Single().GetSyntax();
            var tree = property.SyntaxTree;
            var fields = SyntaxFactory.ParseMemberDeclaration($"public static readonly {property.Type} FieldEdge, HiddenGraph;")!;
            var replacement = tree.WithRootAndOptions(tree.GetRoot().ReplaceNode(property, fields), tree.Options);
            var changed = output.ReplaceSyntaxTree(tree, replacement);
            await Assert.That(changed.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error)).IsEmpty();
            var generatedFields = WorkflowVocabularyChecker.Surface(changed.Assembly.GlobalNamespace, consumer: true).OfType<IFieldSymbol>();
            await Assert.That(generatedFields.Where(Checker.Violates).Select(field => field.Name)).IsEquivalentTo(["FieldEdge", "HiddenGraph"]);
        }
    }

    [Test]
    public async Task CompiledDeclarationsIncludeProtectedExtensionsAndGeneratedHandles()
    {
        const string source = """
            using System.Threading.Tasks;
            using Bifrost.Contracts;
            using Bifrost.Services;
            using Bifrost.Services.Routes;
            public abstract class Author : Workflow<int>
            {
                protected static WorkflowPlan<int> DispatchAsync() => [];
                protected internal static WorkflowPlan<int> Prepare() => [];
                protected WorkflowPlan<int> GraphPlan => [];
                protected readonly WorkflowPlan<int> BadNode = [];
                private static WorkflowPlan<int> PrivateGraph() => [];
            }
            public static class Helpers
            {
                public static WorkflowPlan<int> ConnectEdge(this WorkflowPlan<int> plan) => plan;
                public static WorkflowPlan<int> Prepare(this WorkflowPlan<int> plan) => plan;
                public static void AddVertex(this SuccessRoute<int> route) { }
                public static void Send(this SuccessRoute<int> route) { }
                public static Task Dispatch(this Workflow<int> workflow) => Task.CompletedTask;
                public static void Delay(this Workflow<int> workflow) { }
                public static Task RunAsync() => Task.CompletedTask;
            }
            internal static class Catalog
            {
                public static class Workflows
                {
                    public static readonly WorkflowHandle<int> FieldEdge, HiddenGraph, ReminderV1;
                    public static WorkflowHandle<int> PropertyNode { get; }
                    public static WorkflowHandle<int> Mutable { get; set; }
                    public static string WrongShape => "";
                    public static WorkflowHandle<int> RunAsync { get; }
                }
            }
            namespace Bifrost.Ontology
            {
                public static class Graph { public static void Edge() { } }
            }
            """;
        await AssertViolationsAsync(source, ["DispatchAsync", "GraphPlan", "BadNode", "ConnectEdge", "AddVertex", "Send",
            "Dispatch", "Delay", "FieldEdge", "HiddenGraph", "PropertyNode", "Mutable", "WrongShape", "RunAsync"]);
    }

    internal static async Task AssertViolationsAsync(string source, string[] expected)
    {
        var input = Compilation.AddSyntaxTrees(CSharpSyntaxTree.ParseText(source));
        await Assert.That(input.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error)).IsEmpty();
        var members = WorkflowVocabularyChecker.Surface(input.Assembly.GlobalNamespace, consumer: true);
        await Assert.That(members.Where(Checker.Violates).Select(m => m.Name)).IsEquivalentTo(expected);
    }

    // The coverage job also runs on table-only commits. The quality job checks the full rendering.
    [Test]
    public async Task GuideIsGeneratedFromTheCurrentTable()
    {
        var guide = File.ReadAllText(RepoTree.RequireFile("docs/src/content/docs/guide/workflow-vocabulary.md"));
        await Assert.That(HasDigest(guide, Source)).IsTrue()
            .Because("Run python3 scripts/ci/workflow-vocabulary.py --write");
        await Assert.That(HasDigest(guide, Source.Replace("WatchAsync", "SubscribeAsync", StringComparison.Ordinal))).IsFalse();
    }

    private static bool HasDigest(string guide, string source)
    {
        var digest = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(source)));
        return guide.Contains($"<!-- Vocabulary SHA256 {digest} -->", StringComparison.Ordinal);
    }
}
