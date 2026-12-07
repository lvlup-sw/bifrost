using Microsoft.CodeAnalysis.CSharp.Syntax;
using Strategos.Generators.Helpers;
using Strategos.Generators.Tests.Fixtures;

namespace Strategos.Generators.Tests.Parity;

/// <summary>
/// Discover historical step continuation overloads from the referenced assembly and require migrated
/// declarations to bind each one. Separate runtime and saga tests check their effects and the
/// three inspectors that build an approval or an approval path independently.
/// </summary>
public sealed class StepPlanContinuationCoverageTests
{
    [Test]
    public async Task EveryHistoricalContinuationOverloadIsReachable()
    {
        var tree = CSharpSyntaxTree.ParseText(Declarations);
        var compilation = CSharpCompilation.Create("continuations", [tree], GeneratorTestHelper.GetCompileGraphReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        var model = compilation.GetSemanticModel(tree);
        var owner = tree.GetRoot().DescendantNodes().OfType<ClassDeclarationSyntax>().Single(c => c.Identifier.ValueText == "Claims");
        var plans = owner.Members.OfType<PropertyDeclarationSyntax>()
            .Select(property => (IPropertySymbol)model.GetDeclaredSymbol(property)!).Where(StepPlanLowerer.IsPlan);
        var loweredMembers = plans.Select(plan =>
        {
            var lowered = new StepPlanLowerer(model, owner, default).Lower(plan, "claims");
            return SyntaxFactory.ParseMemberDeclaration($"static WorkflowDefinition Build{plan.Name}() => {lowered};")!;
        }).ToArray();
        var rewritten = StepAnalysisGrammar.Attach(tree.WithRootAndOptions(tree.GetRoot().ReplaceNode(owner, owner.AddMembers(loweredMembers)), tree.Options));
        var bindings = compilation.ReplaceSyntaxTree(tree, rewritten)
            .GetSemanticModel(rewritten);
        var errors = bindings.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error).ToArray();
        if (errors.Length != 0) throw new InvalidOperationException(string.Join("\n", errors.Select(e => e.ToString())));

        var called = rewritten.GetRoot().DescendantNodes().OfType<MethodDeclarationSyntax>().Where(m => m.Identifier.Text.StartsWith("Build", StringComparison.Ordinal))
            .SelectMany(m => m.DescendantNodes().OfType<InvocationExpressionSyntax>())
            .Select(call => (IMethodSymbol)bindings.GetSymbolInfo(call).Symbol!)
            .Where(method => method.ContainingNamespace.ToDisplayString() == "BifrostStepAnalysis")
            .Select(method => (method.ReducedFrom ?? method).OriginalDefinition.GetDocumentationCommentId()!
                .Replace("BifrostStepAnalysis.BranchCase", "Strategos.Definitions.BranchCase", StringComparison.Ordinal)
                .Replace("BifrostStepAnalysis.", "Strategos.Builders.", StringComparison.Ordinal)).ToHashSet();
        var ns = compilation.GetTypeByMetadataName("Strategos.Builders.IWorkflowBuilder`1")!.ContainingNamespace;
        var expected = ns.GetTypeMembers()
            .Where(type => type.TypeKind == TypeKind.Interface || type.Name is "DiagnosticForkWorkflowBuilderExtensions" or "Workflow")
            .Append(compilation.GetTypeByMetadataName("Strategos.Definitions.BranchCase`2")!)
            .SelectMany(type => type.GetMembers().OfType<IMethodSymbol>())
            .Where(method => method.MethodKind == MethodKind.Ordinary
                && (method.ContainingType.Name != "BranchCase" || method.IsStatic))
            .Where(method => !(method.Name == "Build" && method.Parameters.Length == 0 &&
                method.ContainingType.Name is "IApprovalBuilder" or "IApprovalRejectionBuilder" or "IApprovalEscalationBuilder"))
            .Select(method => method.GetDocumentationCommentId()!).ToArray();
        await Assert.That(expected).IsNotEmpty();
        var missing = expected.Except(called).Order().ToArray();
        await Assert.That(missing).IsEmpty().Because(string.Join("\n", missing));
    }

    [Test]
    [Arguments("")]
    [Arguments("public static string Definition => \"custom topology\";")]
    [Arguments("public static string Create() => \"custom topology\";")]
    public async Task PublicConsumerDefiningTopologyWithoutAStepPlanGetsAMigrationDiagnostic(string member)
    {
        var source = CSharpSyntaxTree.ParseText($$"""
            using Strategos.Attributes;
            namespace Consumer;
            [Workflow("pay")]
            public static partial class Pay
            {
                {{member}}
            }
            """);
        var compilation = CSharpCompilation.Create("PublicConsumer", [source], GeneratorTestHelper.GetCompileGraphReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        var result = CSharpGeneratorDriver.Create(new WorkflowIncrementalGenerator())
            .RunGenerators(compilation).GetRunResult();
        await Assert.That(result.Diagnostics.Single().Id).IsEqualTo("BIFPLAN001");
        await Assert.That(result.GeneratedTrees.Any(tree => tree.FilePath.EndsWith("Saga.g.cs", StringComparison.Ordinal))).IsFalse();
    }

    [Test]
    public async Task OnlyGeneratorOwnedOperationSymbolsAreTrusted()
    {
        var authored = CSharpSyntaxTree.ParseText("namespace BifrostStepAnalysis { file interface IWorkflowBuilder<T> {} }");
        var analysis = StepAnalysisGrammar.Attach(CSharpSyntaxTree.ParseText(""));
        var compilation = CSharpCompilation.Create("grammar", [authored, analysis], GeneratorTestHelper.GetCompileGraphReferences());

        INamedTypeSymbol Operation(SyntaxTree tree) =>
            compilation.GetSemanticModel(tree).GetDeclaredSymbol(tree.GetRoot().DescendantNodes()
                .OfType<InterfaceDeclarationSyntax>().Single(type => type.Identifier.ValueText == "IWorkflowBuilder"))!;

        await Assert.That(StepAnalysisGrammar.IsOperationType(Operation(authored), "Strategos.Builders")).IsFalse();
        await Assert.That(StepAnalysisGrammar.IsOperationType(Operation(analysis), "Strategos.Builders")).IsTrue();
    }

    private const string Declarations = """
        using System;
        using System.Threading;
        using System.Threading.Tasks;
        using Strategos.Abstractions;
        using static BifrostStepAnalysis.DiagnosticForkWorkflowBuilderExtensions;
        using Strategos.Contracts.Generated;
        using WorkflowDefinition = Strategos.Definitions.WorkflowDefinition<State>;
        using Strategos.Steps;
        using Strategos.Steps.Declarations;

        public record State(Guid WorkflowId, int Amount) : IWorkflowState;
        public class Work : IWorkflowStep<State>
        {
            public Task<StepResult<State>> ExecuteAsync(State s, StepContext c, CancellationToken ct) => Task.FromResult(StepResult<State>.FromState(s));
        }
        public class Join : Work;
        public class Reviewer;
        public class Supervisor;
        public static class Claims
        {
            static RunStep<State, Work> Plain => new();
            static RunStep<State, Work> Named => new() { InstanceName = "occurrence" };
            static RunStep<State, Work> Configured => new() { Options = new() { RequiredConfidence = 0.7 } };
            static RunStep<State, Work> NamedConfigured => new() { InstanceName = "first", Options = new() { Timeout = TimeSpan.FromSeconds(5) } };
            static Complete<State> Finish => new();
            static OnFailure<State> Failure => new() { Steps = [Plain, Named, Configured, Finish] };
            static StepReview<State, Reviewer> Gate => new()
            {
                Prompt = "Review", PromptFrom = s => s.Amount.ToString(), Timeout = TimeSpan.FromDays(1),
                Options = [new() { Id = "yes", Label = "Yes", Description = "Approve" }],
                Metadata = [new() { Key = "x", Value = 9 }, new() { Key = "y", ValueFrom = s => s.Amount }],
                OnRejection = [Plain, Configured, Finish],
                OnTimeout = [Plain, Configured, new StepReview<State, Supervisor>(), Finish],
            };
            static Choose<State, int> Branch => new()
            {
                Select = s => s.Amount, Cases = [
                    new() { Value = 1, Steps = [Plain, Named, Configured, Gate, Finish] },
                    new() { Steps = [new Rejoin<State>()] }],
            };
            static ParallelPaths<State, Join> Fork => new() { Paths = [[Plain, Named, Configured, Failure], [Plain]] };
            static ParallelPaths<State, Join> ConfiguredFork => new() { Paths = [[Plain], [Named]], Options = new() };
            static Repeat<State> Loop => new()
            {
                Name = "loop", Until = s => s.Amount > 1,
                Body = [Plain, Named, Configured, Branch, Fork, ConfiguredFork,
                    new Repeat<State> { Name = "nested", Until = s => s.Amount == 2, Body = [Plain] }],
            };
            static DiagnosticFork<State> Diagnostic => new()
            {
                Anchors = ["first"], CompensationSeed = "undo", MaxForks = 2,
                Triggers = [
                    new() { Trigger = ForkTrigger.OperatorExplicit, Evidence = ["operator"] },
                    new() { Trigger = ForkTrigger.RatificationFailure, Evidence = ["stamp"] }],
            };
            static StepPlan<State> All => new() { Steps = [Plain, Plain, Named, Configured, Gate, Branch, Loop, Fork, ConfiguredFork, Failure, Diagnostic,
                new InlineStep<State> { Name = "lambda", Run = (s, c, t) => Task.FromResult(StepResult<State>.FromState(s)) }, Plain] };
            static StepPlan<State> Policies => new()
            {
                Steps =
                [
                    Plain,
                    new RunStep<State, Work> { Options = new()
                    {
                        Action = new Strategos.Definitions.WorkflowActionReference("orders", "order", "release"),
                        OnLowConfidence = [Plain],
                        Compensation = new StepCompensation<State, Work>(),
                        Validation = new() { Predicate = s => s.Amount > 0, ErrorMessage = "amount" },
                        Retry = new() { MaxAttempts = 2 },
                        Context = [
                            new LiteralContext<State> { Text = "guidelines" },
                            new StateContext<State, int> { Selector = s => s.Amount },
                            new RetrievalContext<State, Work> { Query = "static", TopK = 2, MinRelevance = 0.8m },
                            new RetrievalContext<State, Work> { QueryFrom = s => s.Amount.ToString(),
                                Filters = [new FixedFilter<State> { Key = "x", Value = 3 }, new StateFilter<State, int> { Key = "y", Selector = s => s.Amount }] }],
                    } },
                    new RunStep<State, Work> { Options = new() { Retry = new() { MaxAttempts = 2, InitialDelay = TimeSpan.FromSeconds(1) },
                        Compensation = new StepCompensation<State, Work> { Timeout = TimeSpan.FromSeconds(2) } } },
                    new RunStep<State, Work> { Options = new() { Compensation = new StepCompensation<State, Work>
                        { InverseAction = new Strategos.Definitions.WorkflowActionReference("a", "b", "c") } } },
                    new RunStep<State, Work> { Options = new() { Compensation = new StepCompensation<State, Work>
                        { InverseAction = new Strategos.Definitions.WorkflowActionReference("a", "b", "c"), Timeout = TimeSpan.FromSeconds(2) } } },
                    Plain,
                ],
            };
            static StepPlan<State> NamedEntry => new() { Steps = [Named, Configured] };
            static StepPlan<State> ConfiguredEntry => new() { Steps = [Configured, Plain] };
            static StepPlan<State> NamedConfiguredEntry => new() { Steps = [NamedConfigured, Plain] };
        }
        """;
}
