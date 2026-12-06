// -----------------------------------------------------------------------
// <copyright file="IncrementalCachingRegressionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;
using System.IO;
using System.Reflection.PortableExecutable;

namespace Strategos.Generators.Tests;

/// <summary>
/// Regression tests verifying structural sequence equality on generator models, zero
/// incremental <c>SourceOutput</c> re-emissions on unrelated method-body edits, line-span
/// diagnostic freshness, live <see cref="SyntaxTree"/> binding, and fail-closed ontology gating.
/// </summary>
public sealed class IncrementalCachingRegressionTests
{
    private const string WorkflowSource = """
        using System;
        using System.Collections.Generic;
        using System.Threading;
        using System.Threading.Tasks;
        using Strategos.Abstractions;
        using Strategos.Attributes;
        using Strategos.Steps;
        using Strategos.Steps.Declarations;

        namespace TestIncremental;

        [WorkflowState]
        public sealed partial record OrderState : IWorkflowState
        {
            public Guid WorkflowId { get; init; }
            public int StepCount { get; init; }
            [Append]
            public IReadOnlyList<string> AuditLog { get; init; } = [];
        }

        public sealed class ValidateOrderStep : IWorkflowStep<OrderState>
        {
            public Task<StepResult<OrderState>> ExecuteAsync(
                OrderState state,
                StepContext context,
                CancellationToken cancellationToken) =>
                Task.FromResult(StepResult<OrderState>.FromState(state with { StepCount = state.StepCount + 1 }));
        }

        public sealed class FulfillOrderStep : IWorkflowStep<OrderState>
        {
            public Task<StepResult<OrderState>> ExecuteAsync(
                OrderState state,
                StepContext context,
                CancellationToken cancellationToken) =>
                Task.FromResult(StepResult<OrderState>.FromState(state with { StepCount = state.StepCount + 1 }));
        }

        [Workflow("incremental-order-flow")]
        public static partial class IncrementalOrderWorkflow
        {
            public static StepPlan<OrderState> Plan { get; } = new()
            {
                Steps =
                [
                    new RunStep<OrderState, ValidateOrderStep>(),
                    new RunStep<OrderState, FulfillOrderStep>(),
                ],
            };
        }
        """;

    private const string UnrelatedBefore = """
        namespace TestIncremental;

        public static class UnrelatedHelper
        {
            public static int Compute(int value) => value + 1;
        }
        """;

    private const string UnrelatedAfter = """
        namespace TestIncremental;

        public static class UnrelatedHelper
        {
            public static int Compute(int value) => (value * 3) + 7;
        }
        """;

    /// <summary>
    /// Verifies that independently constructed <see cref="WorkflowModel"/> and <see cref="StateModel"/>
    /// instances with identical contents compare equal and produce identical hash codes.
    /// </summary>
    [Test]
    public async Task Models_WithIdenticalSequenceContents_AreStructurallyEqual()
    {
        var workflowA = CreateWorkflowModel();
        var workflowB = CreateWorkflowModel();
        var stateA = new StateModel(
            "OrderState",
            "TestIncremental",
            [new StatePropertyModel("AuditLog", "IReadOnlyList<string>", StatePropertyKind.Append)]);
        var stateB = new StateModel(
            "OrderState",
            "TestIncremental",
            [new StatePropertyModel("AuditLog", "IReadOnlyList<string>", StatePropertyKind.Append)]);

        await Assert.That(workflowA.Equals(workflowB)).IsTrue();
        await Assert.That(workflowA.GetHashCode()).IsEqualTo(workflowB.GetHashCode());
        await Assert.That(stateA.Equals(stateB)).IsTrue();
        await Assert.That(stateA.GetHashCode()).IsEqualTo(stateB.GetHashCode());
    }

    /// <summary>
    /// Verifies that a method-body edit in an unrelated syntax tree produces zero modified
    /// <c>SourceOutput</c> steps in both <see cref="WorkflowIncrementalGenerator"/> and
    /// <see cref="StateReducerIncrementalGenerator"/>.
    /// </summary>
    [Test]
    public async Task Generators_UnrelatedMethodBodyEdit_CachesAllSourceOutputs()
    {
        var workflowTree = CSharpSyntaxTree.ParseText(WorkflowSource, path: "Workflow.cs");
        var unrelatedTreeBefore = CSharpSyntaxTree.ParseText(UnrelatedBefore, path: "Unrelated.cs");
        var unrelatedTreeAfter = CSharpSyntaxTree.ParseText(UnrelatedAfter, path: "Unrelated.cs");

        var compilation = CSharpCompilation.Create(
            assemblyName: "IncrementalTestAssembly",
            syntaxTrees: [workflowTree, unrelatedTreeBefore],
            references: LoadManagedReferences(),
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            generators:
            [
                new WorkflowIncrementalGenerator().AsSourceGenerator(),
                new StateReducerIncrementalGenerator().AsSourceGenerator(),
            ],
            driverOptions: new GeneratorDriverOptions(
                IncrementalGeneratorOutputKind.None,
                trackIncrementalGeneratorSteps: true));

        driver = driver.RunGenerators(compilation);
        var initialRun = driver.GetRunResult();
        await Assert.That(initialRun.Diagnostics.Where(d => d.Severity == DiagnosticSeverity.Error)).IsEmpty();
        await Assert.That(initialRun.GeneratedTrees.Length).IsGreaterThan(0);

        var updatedCompilation = compilation.ReplaceSyntaxTree(unrelatedTreeBefore, unrelatedTreeAfter);
        driver = driver.RunGenerators(updatedCompilation);
        var incrementalRun = driver.GetRunResult();

        foreach (var generatorResult in incrementalRun.Results)
        {
            foreach (var outputStep in generatorResult.TrackedOutputSteps.Values.SelectMany(static s => s))
            {
                foreach (var (_, reason) in outputStep.Outputs)
                {
                    await Assert.That(reason).IsEqualTo(IncrementalStepRunReason.Cached);
                }
            }
        }
    }

    /// <summary>
    /// Verifies that swapping spaces and newlines before a diagnostic without changing its
    /// character <c>TextSpan</c> updates reported line numbers, and that editing below the
    /// declaration binds diagnostics to the active compilation's <see cref="SyntaxTree"/>.
    /// </summary>
    [Test]
    public async Task Diagnostics_SameSpanLineShiftAndBelowEdit_ReportFreshLineAndLiveSyntaxTree()
    {
        const string initial = "using Strategos.Attributes;  \nnamespace TestIncremental;\n[Workflow(\"\")]\npublic static partial class BadWorkflow { }\n// tail-1";
        const string shiftedLineSameSpan = "using Strategos.Attributes;\n \nnamespace TestIncremental;\n[Workflow(\"\")]\npublic static partial class BadWorkflow { }\n// tail-1";
        const string editedBelow = "using Strategos.Attributes;\n \nnamespace TestIncremental;\n[Workflow(\"\")]\npublic static partial class BadWorkflow { }\n// tail-2-updated";

        var tree1 = CSharpSyntaxTree.ParseText(initial, path: "Bad.cs");
        var tree2 = CSharpSyntaxTree.ParseText(shiftedLineSameSpan, path: "Bad.cs");
        var tree3 = CSharpSyntaxTree.ParseText(editedBelow, path: "Bad.cs");

        var compilation1 = CSharpCompilation.Create(
            "LineShiftAssembly",
            [tree1],
            LoadManagedReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        GeneratorDriver driver = CSharpGeneratorDriver.Create([new WorkflowIncrementalGenerator().AsSourceGenerator()]);
        driver = driver.RunGenerators(compilation1);
        var diag1 = driver.GetRunResult().Diagnostics.Single(d => d.Id == "AGWF001");
        var line1 = diag1.Location.GetLineSpan().StartLinePosition.Line;
        await Assert.That(line1).IsEqualTo(2);
        await Assert.That(ReferenceEquals(diag1.Location.SourceTree, tree1)).IsTrue();

        var compilation2 = compilation1.ReplaceSyntaxTree(tree1, tree2);
        driver = driver.RunGenerators(compilation2);
        var diag2 = driver.GetRunResult().Diagnostics.Single(d => d.Id == "AGWF001");
        await Assert.That(diag2.Location.SourceSpan).IsEqualTo(diag1.Location.SourceSpan);
        await Assert.That(diag2.Location.GetLineSpan().StartLinePosition.Line).IsEqualTo(3);
        await Assert.That(ReferenceEquals(diag2.Location.SourceTree, tree2)).IsTrue();

        var compilation3 = compilation2.ReplaceSyntaxTree(tree2, tree3);
        driver = driver.RunGenerators(compilation3);
        var diag3 = driver.GetRunResult().Diagnostics.Single(d => d.Id == "AGWF001");
        await Assert.That(ReferenceEquals(diag3.Location.SourceTree, tree3)).IsTrue();

        var unpathedPrepended = CSharpSyntaxTree.ParseText("namespace TestIncremental; public static class Prepended { }\n");
        var unpathedBad = CSharpSyntaxTree.ParseText(initial);
        var unpathedInitial = CSharpCompilation.Create(
            "UnpathedOrdinalShiftAssembly",
            [unpathedBad],
            LoadManagedReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        GeneratorDriver unpathedDriver = CSharpGeneratorDriver.Create([new WorkflowIncrementalGenerator().AsSourceGenerator()]);
        unpathedDriver = unpathedDriver.RunGenerators(unpathedInitial);
        var unpathedShifted = CSharpCompilation.Create(
            "UnpathedOrdinalShiftAssembly",
            [unpathedPrepended, unpathedBad],
            LoadManagedReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        unpathedDriver = unpathedDriver.RunGenerators(unpathedShifted);
        var unpathedDiag = unpathedDriver.GetRunResult().Diagnostics.Single(d => d.Id == "AGWF001");
        await Assert.That(ReferenceEquals(unpathedDiag.Location.SourceTree, unpathedBad)).IsTrue();
    }

    /// <summary>
    /// Verifies that standalone null-conditional, verbatim, parenthesized, and type-aliased
    /// workflow bindings without a local <c>DomainOntology</c> subclass still activate fail-closed proof analysis.
    /// </summary>
    [Test]
    [Arguments("builder?.BoundToWorkflow(\"incremental-order-flow\")")]
    [Arguments("builder.@BoundToWorkflow(\"incremental-order-flow\")")]
    [Arguments("(builder!.BoundToWorkflow)(\"incremental-order-flow\")")]
    public async Task ProofGate_StandaloneConditionalOrVerbatimBoundToWorkflow_FailsClosed(string callExpression)
    {
        var helperSource = $$"""
            using Strategos.Ontology.Builder;

            namespace TestIncremental;

            public static class StandaloneBindingHelper
            {
                public static void Configure<T>(IActionBuilder<T>? builder) where T : class
                {
                    {{callExpression}};
                }
            }
            """;

        var wfTree = CSharpSyntaxTree.ParseText(WorkflowSource, path: "Workflow.cs");
        var helperTree = CSharpSyntaxTree.ParseText(helperSource, path: "Helper.cs");
        var compilation = CSharpCompilation.Create(
            "StandaloneProofAssembly",
            [wfTree, helperTree],
            LoadManagedReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        GeneratorDriver driver = CSharpGeneratorDriver.Create([new WorkflowIncrementalGenerator().AsSourceGenerator()]);
        driver = driver.RunGenerators(compilation);
        var errors = driver.GetRunResult().Diagnostics.Where(d => d.Severity == DiagnosticSeverity.Error).ToArray();
        await Assert.That(errors).IsNotEmpty();
    }

    /// <summary>
    /// Verifies that type-aliased unrooted <c>ActionDescriptor</c> constructions carrying workflow
    /// binding initializers still activate fail-closed proof analysis.
    /// </summary>
    [Test]
    public async Task ProofGate_TypeAliasedUnrootedActionDescriptor_FailsClosed()
    {
        const string aliasedDescriptorSource = """
            using Strategos.Ontology.Descriptors;
            using AliasedActionDescriptor = Strategos.Ontology.Descriptors.ActionDescriptor;

            namespace TestIncremental;

            public static class UnrootedAliasFactory
            {
                public static AliasedActionDescriptor Create() =>
                    new global::TestIncremental.UnrootedAliasFactory_Alias(
                        new ActionSubject("commerce", "Order"),
                        "submit",
                        "Submits order")
                    {
                        BindingType = ActionBindingType.Workflow,
                        BoundWorkflow = new WorkflowBindingReference("incremental-order-flow"),
                    };
            }
            """;

        var aliasSource = aliasedDescriptorSource.Replace(
            "global::TestIncremental.UnrootedAliasFactory_Alias",
            "AliasedActionDescriptor");
        var wfTree = CSharpSyntaxTree.ParseText(WorkflowSource, path: "Workflow.cs");
        var aliasTree = CSharpSyntaxTree.ParseText(aliasSource, path: "Alias.cs");
        var compilation = CSharpCompilation.Create(
            "AliasedDescriptorProofAssembly",
            [wfTree, aliasTree],
            LoadManagedReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        GeneratorDriver driver = CSharpGeneratorDriver.Create([new WorkflowIncrementalGenerator().AsSourceGenerator()]);
        driver = driver.RunGenerators(compilation);
        var errors = driver.GetRunResult().Diagnostics.Where(d => d.Severity == DiagnosticSeverity.Error).ToArray();
        await Assert.That(errors).IsNotEmpty();
    }

    private static WorkflowModel CreateWorkflowModel()
    {
        var stepA = StepModel.Create(
            "ValidateOrderStep",
            "TestIncremental.ValidateOrderStep",
            retry: new RetryModel(3, TimeSpan.FromSeconds(1)),
            timeout: new TimeoutModel(TimeSpan.FromSeconds(30)),
            compensation: new CompensationModel("TestIncremental.UndoOrderStep"));
        var stepB = StepModel.Create("FulfillOrderStep", "TestIncremental.FulfillOrderStep");
        var forkPath0 = ForkPathModel.Create(
            0,
            [StepModel.Create("PackOrderStep", "TestIncremental.PackOrderStep")],
            hasFailureHandler: false,
            isTerminalOnFailure: false);
        var forkPath1 = ForkPathModel.Create(
            1,
            [StepModel.Create("InvoiceOrderStep", "TestIncremental.InvoiceOrderStep")],
            hasFailureHandler: false,
            isTerminalOnFailure: false);
        var fork = ForkModel.Create("fork-0", "ValidateOrderStep", [forkPath0, forkPath1], "FulfillOrderStep");
        var loop = LoopModel.Create(
            "retryLoop",
            "incremental-order-flow-retryLoop",
            3,
            [StepModel.Create("AmendOrderStep", "TestIncremental.AmendOrderStep", loopName: "retryLoop")],
            "FulfillOrderStep");
        var branch = BranchModel.Create(
            "incremental-order-flow-StepCount",
            "ValidateOrderStep",
            "StepCount",
            "int",
            false,
            false,
            [BranchCaseModel.Create("1", "Case1", ["ValidateOrderStep"], true)],
            "FulfillOrderStep");
        var approval = ApprovalModel.Create("ManagerReview", "TestIncremental.OfficerApprover", "ValidateOrderStep");

        return new WorkflowModel(
            WorkflowName: "incremental-order-flow",
            PascalName: "IncrementalOrderFlow",
            Namespace: "TestIncremental",
            StepNames: ["ValidateOrderStep", "PackOrderStep", "FulfillOrderStep"],
            StateTypeName: "OrderState",
            Steps: [stepA, stepB],
            Loops: [loop],
            Branches: [branch],
            ApprovalPoints: [approval],
            Forks: [fork])
        {
            MainFlowStepPhaseNames = ["ValidateOrderStep", "FulfillOrderStep"],
            ForwardStepPhaseNames = ["ValidateOrderStep", "PackOrderStep", "FulfillOrderStep"],
            ForwardStepTypeNames = ["ValidateOrderStep", "PackOrderStep", "FulfillOrderStep"],
            TopologyClosureFailures = ImmutableArray<string>.Empty,
        };
    }

    private static List<MetadataReference> LoadManagedReferences()
    {
        var references = new List<MetadataReference>();
        var seen = new HashSet<string>(StringComparer.Ordinal);

        if (AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") is string tpa)
        {
            foreach (var path in tpa.Split(Path.PathSeparator))
            {
                TryAddManagedAssembly(path, seen, references);
            }
        }

        foreach (var path in Directory.EnumerateFiles(AppContext.BaseDirectory, "*.dll"))
        {
            TryAddManagedAssembly(path, seen, references);
        }

        return references;
    }

    private static void TryAddManagedAssembly(string path, HashSet<string> seen, List<MetadataReference> references)
    {
        if (!File.Exists(path) || !seen.Add(path))
        {
            return;
        }

        using var stream = File.OpenRead(path);
        using var peReader = new PEReader(stream);
        if (peReader.HasMetadata)
        {
            references.Add(MetadataReference.CreateFromFile(path));
        }
    }
}
