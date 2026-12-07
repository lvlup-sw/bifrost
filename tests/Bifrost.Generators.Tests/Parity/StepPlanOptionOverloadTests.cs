using Microsoft.CodeAnalysis.CSharp.Syntax;
using Strategos.Generators.Helpers;
using Strategos.Generators.Tests.Fixtures;

namespace Strategos.Generators.Tests.Parity;

/// <summary>Match Roslyn's actual overload binding for the declared and hand-authored executable definitions.</summary>
public sealed class StepPlanOptionOverloadTests
{
    private const string Inverse = "new WorkflowActionReference(\"claims\", \"payment\", \"refund\")";
    private const string Timeout = "TimeSpan.FromSeconds(42)";
    private const string SubstituteOptions = "new RunStep<State, Work> { Options = new() { OPTIONS } }";

    [Test]
    [Arguments("Compensation = new StepCompensation<State, Undo>()", "o.Compensate<Undo>()")]
    [Arguments("Compensation = new StepCompensation<State, Undo> { InverseAction = " + Inverse + " }", "o.Compensate<Undo>(" + Inverse + ")")]
    [Arguments("Compensation = new StepCompensation<State, Undo> { Timeout = " + Timeout + " }", "o.Compensate<Undo>(" + Timeout + ")")]
    [Arguments("Compensation = new StepCompensation<State, Undo> { Timeout = " + Timeout + ", InverseAction = " + Inverse + " }", "o.Compensate<Undo>(" + Inverse + ", " + Timeout + ")")]
    [Arguments("Retry = new() { MaxAttempts = 6 }", "o.WithRetry(6)")]
    [Arguments("Retry = new() { MaxAttempts = 6, InitialDelay = " + Timeout + " }", "o.WithRetry(6, " + Timeout + ")")]
    [Arguments("Action = " + Inverse + ", Timeout = " + Timeout, "o.Performs(" + Inverse + ").WithTimeout(" + Timeout + ")")]
    [Arguments("Validation = new() { Predicate = s => s.Amount >= 0, ErrorMessage = \"amount\" }", "o.ValidateState(s => s.Amount >= 0, \"amount\")")]
    [Arguments("RequiredConfidence = 0.8, OnLowConfidence = [new RunStep<State, Undo>(), new Complete<State>()]", "o.RequireConfidence(0.8).OnLowConfidence(p => p.Then<Undo>().Complete())")]
    [Arguments("Context = [new StateContext<State, int> { Selector = s => s.Amount }, new LiteralContext<State> { Text = \"rules\" }]", "o.WithContext(c => c.FromState(s => s.Amount).FromLiteral(\"rules\"))")]
    [Arguments("Context = [new RetrievalContext<State, Work> { Query = \"claims\", TopK = 3, MinRelevance = 0.4m }]", "o.WithContext(c => c.FromRetrieval<Work>(r => r.Query(\"claims\").TopK(3).MinRelevance(0.4m)))")]
    [Arguments("Context = [new RetrievalContext<State, Work> { QueryFrom = s => s.Amount.ToString(), Filters = [new FixedFilter<State> { Key = \"fixed\", Value = 2 }, new StateFilter<State, int> { Key = \"live\", Selector = s => s.Amount }] }]", "o.WithContext(c => c.FromRetrieval<Work>(r => r.Query(s => s.Amount.ToString()).Filter(\"fixed\", 2).Filter(\"live\", s => s.Amount)))")]
    public async Task ConfigurationBindsSameHistoricalOverloads(string properties, string configuration)
    {
        var plan = SubstituteOptions.Replace("OPTIONS", properties, StringComparison.Ordinal);
        var source = $$"""
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Strategos.Abstractions;
            using Strategos.Builders;
            using Strategos.Definitions;
            using Strategos.Steps;
            using Strategos.Steps.Declarations;

            public record State(Guid WorkflowId, int Amount) : IWorkflowState;
            public class Work : IWorkflowStep<State>
            {
                public Task<StepResult<State>> ExecuteAsync(State s, StepContext c, CancellationToken ct) =>
                    Task.FromResult(StepResult<State>.FromState(s));
            }
            public class Begin : Work;
            public class Undo : Work;
            public class End : Work;
            public static partial class Claims
            {
                public static StepPlan<State> Plan => new() { Steps = [new RunStep<State, Begin>(), {{plan}}, new RunStep<State, End>()] };
                public static WorkflowDefinition<State> Oracle => Workflow<State>.Create("claims").StartWith<Begin>().Then<Work>(o => {{configuration}}).Finally<End>();
            }
            """;
        var tree = CSharpSyntaxTree.ParseText(source);
        var compilation = CSharpCompilation.Create("Strategos.Generators.Tests", [tree], GeneratorTestHelper.GetCompileGraphReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        var model = compilation.GetSemanticModel(tree);
        var owner = tree.GetRoot().DescendantNodes().OfType<ClassDeclarationSyntax>().Single(c => c.Identifier.Text == "Claims");
        var descriptor = (IPropertySymbol)model.GetDeclaredSymbol(owner.Members.OfType<PropertyDeclarationSyntax>().First())!;
        var fluent = new StepPlanLowerer(model, owner, default).Lower(descriptor, "claims");
        var oracle = owner.Members.OfType<PropertyDeclarationSyntax>().Single(p => p.Identifier.ValueText == "Oracle");
        var rewritten = tree.GetRoot().ReplaceNode(oracle.ExpressionBody!.Expression, SyntaxFactory.ParseExpression(fluent));
        var generated = StepAnalysisGrammar.Attach(tree.WithRootAndOptions(rewritten, tree.Options));
        var lowered = compilation.ReplaceSyntaxTree(tree, generated)
            .GetSemanticModel(generated);
        var expected = BoundMethods(model, "Strategos.Builders");
        var actual = BoundMethods(lowered, "BifrostStepAnalysis");
        await Assert.That(actual.SequenceEqual(expected)).IsTrue()
            .Because($"Expected [{string.Join(", ", expected)}], generated [{string.Join(", ", actual)}]");
    }

    private static string[] BoundMethods(SemanticModel model, string operationNamespace)
    {
        var errors = model.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error).ToArray();
        if (errors.Length != 0) throw new InvalidOperationException(string.Join("\n", errors.Select(e => e.ToString())));

        var oracle = model.SyntaxTree.GetRoot().DescendantNodes().OfType<PropertyDeclarationSyntax>().Single(p => p.Identifier.Text == "Oracle");
        return oracle.DescendantNodes().OfType<InvocationExpressionSyntax>()
            .Select(call => model.GetSymbolInfo(call).Symbol as IMethodSymbol)
            .Where(method => method?.ContainingNamespace.ToDisplayString() == operationNamespace)
            .Select(method => method!.ToDisplayString().Replace(operationNamespace + ".", "", StringComparison.Ordinal))
            .Order(StringComparer.Ordinal).ToArray();
    }
}
