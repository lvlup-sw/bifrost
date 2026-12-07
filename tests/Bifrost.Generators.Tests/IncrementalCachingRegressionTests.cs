// -----------------------------------------------------------------------
// <copyright file="IncrementalCachingRegressionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// -----------------------------------------------------------------------

using System.Collections.Immutable;
using System.IO;
using System.Reflection.PortableExecutable;
using System.Text;

using Microsoft.CodeAnalysis.Text;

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

    /// <summary>
    /// Verifies that in a full-stack compilation combining <c>[Workflow]</c>, <c>[WorkflowState]</c>,
    /// <c>.workflow.json</c> imports, <c>[Service]</c> declarations, and <c>DomainOntology</c>
    /// action-refinement proofs, editing an unrelated C# method body or a workflow step's
    /// <c>ExecuteAsync</c> body leaves every <c>SourceOutput</c> step 100% <c>Cached</c>.
    /// </summary>
    [Test]
    public async Task FullStackCompilation_UnrelatedAndStepBodyEdits_CacheAllOutputsAndProofs()
    {
        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var stateAndServiceTree = CSharpSyntaxTree.ParseText(FullStackStateAndServiceSource, parseOptions, path: "StateAndService.cs");
        var stepTreeBefore = CSharpSyntaxTree.ParseText(FullStackStepsSourceBefore, parseOptions, path: "Steps.cs");
        var stepTreeAfter = CSharpSyntaxTree.ParseText(FullStackStepsSourceAfter, parseOptions, path: "Steps.cs");
        var ontologyWorkflowTree = CSharpSyntaxTree.ParseText(FullStackOntologyAndWorkflowSource, parseOptions, path: "OntologyWorkflow.cs");
        var unrelatedTreeBefore = CSharpSyntaxTree.ParseText(UnrelatedBefore, parseOptions, path: "Unrelated.cs");
        var unrelatedTreeAfter = CSharpSyntaxTree.ParseText(UnrelatedAfter, parseOptions, path: "Unrelated.cs");

        var additionalTexts = ImmutableArray.Create<AdditionalText>(
            new InMemoryAdditionalText("Workflows/imported-gate-flow.workflow.json", FullStackImportedWorkflowJson));

        var compilation = CSharpCompilation.Create(
            assemblyName: "FullStackIncrementalSuite",
            syntaxTrees: [stateAndServiceTree, stepTreeBefore, ontologyWorkflowTree, unrelatedTreeBefore],
            references: LoadManagedReferences(),
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            generators:
            [
                new WorkflowIncrementalGenerator().AsSourceGenerator(),
                new StateReducerIncrementalGenerator().AsSourceGenerator(),
            ],
            additionalTexts: additionalTexts,
            parseOptions: parseOptions,
            driverOptions: new GeneratorDriverOptions(
                IncrementalGeneratorOutputKind.None,
                trackIncrementalGeneratorSteps: true));

        driver = driver.RunGenerators(compilation);
        var initialRun = driver.GetRunResult();
        var initialErrors = initialRun.Diagnostics
            .Where(static d => d.Severity == DiagnosticSeverity.Error || d.Id == "CS8785")
            .ToArray();
        await Assert.That(initialErrors).IsEmpty();
        await Assert.That(initialRun.GeneratedTrees.Length).IsGreaterThanOrEqualTo(20);

        var afterUnrelatedEdit = compilation.ReplaceSyntaxTree(unrelatedTreeBefore, unrelatedTreeAfter);
        driver = driver.RunGenerators(afterUnrelatedEdit);
        var unrelatedRun = driver.GetRunResult();
        await AssertAllOutputStepsCachedAsync(unrelatedRun);

        var afterStepBodyEdit = afterUnrelatedEdit.ReplaceSyntaxTree(stepTreeBefore, stepTreeAfter);
        driver = driver.RunGenerators(afterStepBodyEdit);
        var stepBodyRun = driver.GetRunResult();
        await AssertAllOutputStepsCachedAsync(stepBodyRun);
    }

    /// <summary>
    /// Verifies that genuine semantic edits to <c>DomainOntology.Define</c> or step moniker types
    /// properly invalidate the incremental caches and surface proof/moniker diagnostics.
    /// </summary>
    [Test]
    public async Task FullStackCompilation_OntologyOrStepTypeChange_InvalidatesCacheAndSurfacesDiagnostics()
    {
        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var stateAndServiceTree = CSharpSyntaxTree.ParseText(FullStackStateAndServiceSource, parseOptions, path: "StateAndService.cs");
        var stepTree = CSharpSyntaxTree.ParseText(FullStackStepsSourceBefore, parseOptions, path: "Steps.cs");
        var ontologyWorkflowTree = CSharpSyntaxTree.ParseText(FullStackOntologyAndWorkflowSource, parseOptions, path: "OntologyWorkflow.cs");

        var additionalTexts = ImmutableArray.Create<AdditionalText>(
            new InMemoryAdditionalText("Workflows/imported-gate-flow.workflow.json", FullStackImportedWorkflowJson));

        var compilation = CSharpCompilation.Create(
            assemblyName: "FullStackInvalidationSuite",
            syntaxTrees: [stateAndServiceTree, stepTree, ontologyWorkflowTree],
            references: LoadManagedReferences(),
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            generators:
            [
                new WorkflowIncrementalGenerator().AsSourceGenerator(),
                new StateReducerIncrementalGenerator().AsSourceGenerator(),
            ],
            additionalTexts: additionalTexts,
            parseOptions: parseOptions);

        driver = driver.RunGenerators(compilation);
        await Assert.That(driver.GetRunResult().Diagnostics.Where(static d => d.Severity == DiagnosticSeverity.Error)).IsEmpty();

        var brokenOntologySource = FullStackOntologyAndWorkflowSource.Replace(
            "order.Stage == 2 && order.Verified == 1",
            "order.Stage == 99 && order.Verified == 1");
        var brokenOntologyTree = CSharpSyntaxTree.ParseText(brokenOntologySource, parseOptions, path: "OntologyWorkflow.cs");
        var brokenOntologyCompilation = compilation.ReplaceSyntaxTree(ontologyWorkflowTree, brokenOntologyTree);

        driver = driver.RunGenerators(brokenOntologyCompilation);
        var ontologyErrors = driver.GetRunResult().Diagnostics.Where(static d => d.Severity == DiagnosticSeverity.Error).ToArray();
        await Assert.That(ontologyErrors).IsNotEmpty();

        var restoredCompilation = brokenOntologyCompilation.ReplaceSyntaxTree(brokenOntologyTree, ontologyWorkflowTree);
        driver = driver.RunGenerators(restoredCompilation);
        await Assert.That(driver.GetRunResult().Diagnostics.Where(static d => d.Severity == DiagnosticSeverity.Error)).IsEmpty();

        var collidingStepTree = CSharpSyntaxTree.ParseText(
            """
            using System.Threading;
            using System.Threading.Tasks;
            using Strategos.Abstractions;
            using Strategos.Steps;

            namespace CollidingNamespace;

            public sealed class ImportedCompleteStep : IWorkflowStep<TestIncremental.FullStackOrderState>
            {
                public Task<StepResult<TestIncremental.FullStackOrderState>> ExecuteAsync(
                    TestIncremental.FullStackOrderState state,
                    StepContext context,
                    CancellationToken cancellationToken) =>
                    Task.FromResult(StepResult<TestIncremental.FullStackOrderState>.FromState(state));
            }
            """,
            parseOptions,
            path: "CollidingStep.cs");

        var ambiguousCompilation = restoredCompilation.AddSyntaxTrees(collidingStepTree);
        driver = driver.RunGenerators(ambiguousCompilation);
        var ambiguousErrors = driver.GetRunResult().Diagnostics.Where(static d => d.Severity == DiagnosticSeverity.Error).ToArray();
        await Assert.That(ambiguousErrors).IsNotEmpty();
    }

    /// <summary>
    /// Verifies that a <c>partial</c> workflow step whose first <c>DeclaringSyntaxReference</c> omits a
    /// base list and whose second declaration declares <c>: IWorkflowStep&lt;TState&gt;</c> is indexed
    /// without false-positive <c>AGWF025</c> errors during <c>.workflow.json</c> import.
    /// </summary>
    [Test]
    public async Task JsonWorkflowImport_PartialStepWithoutBaseListOnFirstDeclaration_ResolvesWithoutAgwf025()
    {
        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        const string stateSource = """
            using System;
            using Strategos.Abstractions;
            using Strategos.Attributes;

            namespace PartialStepSuite;

            [WorkflowState]
            public sealed partial record PartialImportState : IWorkflowState
            {
                public Guid WorkflowId { get; init; }
                public int Count { get; init; }
            }
            """;
        const string part1NoBaseList = """
            namespace PartialStepSuite;

            public sealed partial class SplitPartialStep
            {
                private static int Delta => 1;
            }

            public sealed partial class SplitTerminalStep
            {
                private static int Delta => 2;
            }
            """;
        const string part2WithBaseList = """
            using System.Threading;
            using System.Threading.Tasks;
            using Strategos.Abstractions;
            using Strategos.Steps;

            namespace PartialStepSuite;

            public sealed partial class SplitPartialStep : IWorkflowStep<PartialImportState>
            {
                public Task<StepResult<PartialImportState>> ExecuteAsync(
                    PartialImportState state,
                    StepContext context,
                    CancellationToken cancellationToken) =>
                    Task.FromResult(StepResult<PartialImportState>.FromState(state with { Count = state.Count + Delta }));
            }

            public sealed partial class SplitTerminalStep : IWorkflowStep<PartialImportState>
            {
                public Task<StepResult<PartialImportState>> ExecuteAsync(
                    PartialImportState state,
                    StepContext context,
                    CancellationToken cancellationToken) =>
                    Task.FromResult(StepResult<PartialImportState>.FromState(state with { Count = state.Count + Delta }));
            }
            """;
        const string workflowJson = """
            {
              "schemaVersion": "1.0",
              "name": "partial-step-import",
              "steps": [
                { "kind": "skill", "stepId": "s1", "stepName": "SplitPartialStep", "isTerminal": false, "stepType": "SplitPartialStep" },
                { "kind": "skill", "stepId": "s2", "stepName": "SplitTerminalStep", "isTerminal": true, "stepType": "SplitTerminalStep" }
              ],
              "transitions": [
                { "transitionId": "t1", "fromStepId": "s1", "toStepId": "s2", "isDefault": false }
              ],
              "branchPoints": [],
              "loops": [],
              "forkPoints": [],
              "failureHandlers": [],
              "approvalPoints": [],
              "gates": [],
              "entryStepId": "s1",
              "terminalStepId": "s2"
            }
            """;

        var compilation = CSharpCompilation.Create(
            assemblyName: "PartialStepImportSuite",
            syntaxTrees:
            [
                CSharpSyntaxTree.ParseText(stateSource, parseOptions, path: "State.cs"),
                CSharpSyntaxTree.ParseText(part1NoBaseList, parseOptions, path: "Steps.Part1.cs"),
                CSharpSyntaxTree.ParseText(part2WithBaseList, parseOptions, path: "Steps.Part2.cs"),
            ],
            references: LoadManagedReferences(),
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            generators: [new WorkflowIncrementalGenerator().AsSourceGenerator()],
            additionalTexts: ImmutableArray.Create<AdditionalText>(
                new InMemoryAdditionalText("Workflows/partial-step-import.workflow.json", workflowJson)),
            parseOptions: parseOptions);

        driver = driver.RunGenerators(compilation);
        var runResult = driver.GetRunResult();
        var errors = runResult.Diagnostics.Where(static d => d.Severity == DiagnosticSeverity.Error).ToArray();

        await Assert.That(errors).IsEmpty();
        await Assert.That(runResult.GeneratedTrees.Any(static t => t.FilePath.EndsWith("PartialStepImportSaga.g.cs", StringComparison.Ordinal))).IsTrue();
    }

    /// <summary>
    /// Verifies that distinct accessible <c>IWorkflowStep&lt;TState&gt;</c> types sharing the exact same
    /// <c>Namespace.TypeName</c> and <c>TState.Name</c> across local + referenced assemblies (and across two
    /// referenced assemblies) are not collapsed and reliably emit <c>AGWF026</c> (<c>AmbiguousStepMoniker</c>).
    /// </summary>
    [Test]
    public async Task JsonWorkflowImport_IdenticalNamespacedStepAcrossAssemblies_ReportsAgwf026Ambiguity()
    {
        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var baseRefs = LoadManagedReferences();
        const string sharedStepPluginSource = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Strategos.Abstractions;
            using Strategos.Steps;

            namespace SharedPluginNamespace;

            public sealed record SharedOrderState(Guid WorkflowId) : IWorkflowState;

            public sealed class DuplicateStep : IWorkflowStep<SharedOrderState>
            {
                public Task<StepResult<SharedOrderState>> ExecuteAsync(
                    SharedOrderState state,
                    StepContext context,
                    CancellationToken cancellationToken) =>
                    Task.FromResult(StepResult<SharedOrderState>.FromState(state));
            }

            public sealed class UniqueTerminalStep : IWorkflowStep<SharedOrderState>
            {
                public Task<StepResult<SharedOrderState>> ExecuteAsync(
                    SharedOrderState state,
                    StepContext context,
                    CancellationToken cancellationToken) =>
                    Task.FromResult(StepResult<SharedOrderState>.FromState(state));
            }
            """;
        const string secondPluginDuplicateOnly = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Strategos.Abstractions;
            using Strategos.Steps;

            namespace SharedPluginNamespace;

            public sealed record SharedOrderState(Guid WorkflowId) : IWorkflowState;

            public sealed class DuplicateStep : IWorkflowStep<SharedOrderState>
            {
                public Task<StepResult<SharedOrderState>> ExecuteAsync(
                    SharedOrderState state,
                    StepContext context,
                    CancellationToken cancellationToken) =>
                    Task.FromResult(StepResult<SharedOrderState>.FromState(state));
            }
            """;
        const string workflowJson = """
            {
              "schemaVersion": "1.0",
              "name": "cross-assembly-ambiguous",
              "steps": [
                { "kind": "skill", "stepId": "s1", "stepName": "DuplicateStep", "isTerminal": false, "stepType": "DuplicateStep" },
                { "kind": "skill", "stepId": "s2", "stepName": "UniqueTerminalStep", "isTerminal": true, "stepType": "UniqueTerminalStep" }
              ],
              "transitions": [
                { "transitionId": "t1", "fromStepId": "s1", "toStepId": "s2", "isDefault": false }
              ],
              "branchPoints": [],
              "loops": [],
              "forkPoints": [],
              "failureHandlers": [],
              "approvalPoints": [],
              "gates": [],
              "entryStepId": "s1",
              "terminalStepId": "s2"
            }
            """;

        var pluginRefA = EmitMetadataReference("SharedStepPluginA", sharedStepPluginSource, parseOptions, baseRefs);
        var pluginRefB = EmitMetadataReference("SharedStepPluginB", secondPluginDuplicateOnly, parseOptions, baseRefs);

        var localAndRefCompilation = CSharpCompilation.Create(
            assemblyName: "HostWithLocalCollision",
            syntaxTrees: [CSharpSyntaxTree.ParseText(secondPluginDuplicateOnly, parseOptions, path: "LocalDuplicate.cs")],
            references: [.. baseRefs, pluginRefA],
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        GeneratorDriver localRefDriver = CSharpGeneratorDriver.Create(
            generators: [new WorkflowIncrementalGenerator().AsSourceGenerator()],
            additionalTexts: ImmutableArray.Create<AdditionalText>(
                new InMemoryAdditionalText("Workflows/cross-assembly-ambiguous.workflow.json", workflowJson)),
            parseOptions: parseOptions);
        localRefDriver = localRefDriver.RunGenerators(localAndRefCompilation);
        var localRefAmbiguous = localRefDriver.GetRunResult().Diagnostics.Where(static d => d.Id == "AGWF026").ToArray();
        await Assert.That(localRefAmbiguous).IsNotEmpty();

        var twoRefsCompilation = CSharpCompilation.Create(
            assemblyName: "HostWithTwoPluginCollisions",
            syntaxTrees: [CSharpSyntaxTree.ParseText("namespace HostOnly; public static class Marker { }", parseOptions, path: "Marker.cs")],
            references: [.. baseRefs, pluginRefA, pluginRefB],
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        GeneratorDriver twoRefsDriver = CSharpGeneratorDriver.Create(
            generators: [new WorkflowIncrementalGenerator().AsSourceGenerator()],
            additionalTexts: ImmutableArray.Create<AdditionalText>(
                new InMemoryAdditionalText("Workflows/cross-assembly-ambiguous.workflow.json", workflowJson)),
            parseOptions: parseOptions);
        twoRefsDriver = twoRefsDriver.RunGenerators(twoRefsCompilation);
        var twoRefsAmbiguous = twoRefsDriver.GetRunResult().Diagnostics.Where(static d => d.Id == "AGWF026").ToArray();
        await Assert.That(twoRefsAmbiguous).IsNotEmpty();
    }

    /// <summary>
    /// Verifies that adding a descriptor assignment inside a static constructor in an unattributed
    /// <c>partial</c> workflow declaration invalidates the incremental cache and reports <c>BIFPLAN001</c>,
    /// and that shifting lines in an unattributed partial <c>StepPlan</c> file updates <c>ForkModel</c>
    /// locations to the live <see cref="SyntaxTree"/>.
    /// </summary>
    [Test]
    public async Task StepPlan_SplitPartialStaticCtorAndForkLineShift_InvalidatesCacheAndTracksLiveSyntaxTree()
    {
        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var refs = LoadManagedReferences();

        const string coreSource = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Strategos.Abstractions;
            using Strategos.Attributes;
            using Strategos.Steps;

            namespace SplitPartialWorkflowSuite;

            [WorkflowState]
            public sealed partial record SplitFlowState : IWorkflowState
            {
                public Guid WorkflowId { get; init; }
                public int Stage { get; init; }
            }

            public sealed class SplitFlowAggregate
            {
                public int Stage { get; init; }
            }

            public sealed class EntryFlowStep : IWorkflowStep<SplitFlowState>
            {
                public Task<StepResult<SplitFlowState>> ExecuteAsync(
                    SplitFlowState state,
                    StepContext context,
                    CancellationToken cancellationToken) =>
                    Task.FromResult(StepResult<SplitFlowState>.FromState(state));
            }

            public sealed class ArmLeftStep : IWorkflowStep<SplitFlowState>
            {
                public Task<StepResult<SplitFlowState>> ExecuteAsync(
                    SplitFlowState state,
                    StepContext context,
                    CancellationToken cancellationToken) =>
                    Task.FromResult(StepResult<SplitFlowState>.FromState(state));
            }

            public sealed class ArmRightStep : IWorkflowStep<SplitFlowState>
            {
                public Task<StepResult<SplitFlowState>> ExecuteAsync(
                    SplitFlowState state,
                    StepContext context,
                    CancellationToken cancellationToken) =>
                    Task.FromResult(StepResult<SplitFlowState>.FromState(state));
            }

            public sealed class JoinFlowStep : IWorkflowStep<SplitFlowState>
            {
                public Task<StepResult<SplitFlowState>> ExecuteAsync(
                    SplitFlowState state,
                    StepContext context,
                    CancellationToken cancellationToken) =>
                    Task.FromResult(StepResult<SplitFlowState>.FromState(state));
            }
            """;

        const string staticCtorPart1 = """
            using Strategos.Attributes;
            using Strategos.Steps.Declarations;

            namespace SplitPartialWorkflowSuite;

            [Workflow("split-static-ctor-flow")]
            public static partial class SplitStaticCtorWorkflow
            {
                public static StepPlan<SplitFlowState> Plan { get; private set; } = new()
                {
                    Steps =
                    [
                        new RunStep<SplitFlowState, EntryFlowStep>(),
                        new RunStep<SplitFlowState, JoinFlowStep>(),
                    ],
                };
            }
            """;

        const string staticCtorPart1GetOnly = """
            using Strategos.Attributes;
            using Strategos.Steps.Declarations;

            namespace SplitPartialWorkflowSuite;

            [Workflow("split-static-ctor-flow")]
            public static partial class SplitStaticCtorWorkflow
            {
                public static StepPlan<SplitFlowState> Plan { get; } = new()
                {
                    Steps =
                    [
                        new RunStep<SplitFlowState, EntryFlowStep>(),
                        new RunStep<SplitFlowState, JoinFlowStep>(),
                    ],
                };
            }
            """;

        const string staticCtorPart2Empty = """
            namespace SplitPartialWorkflowSuite;

            public static partial class SplitStaticCtorWorkflow
            {
                static SplitStaticCtorWorkflow()
                {
                }
            }
            """;

        const string staticCtorPart2Reassign = """
            using Strategos.Steps.Declarations;

            namespace SplitPartialWorkflowSuite;

            public static partial class SplitStaticCtorWorkflow
            {
                static SplitStaticCtorWorkflow()
                {
                    Plan = new()
                    {
                        Steps =
                        [
                            new RunStep<SplitFlowState, EntryFlowStep>(),
                            new RunStep<SplitFlowState, JoinFlowStep>(),
                        ],
                    };
                }
            }
            """;

        var coreTree = CSharpSyntaxTree.ParseText(coreSource, parseOptions, path: "Core.cs");
        var ctorPart1Tree = CSharpSyntaxTree.ParseText(staticCtorPart1GetOnly, parseOptions, path: "Workflow.Part1.cs");
        var ctorPart2TreeBefore = CSharpSyntaxTree.ParseText(staticCtorPart2Empty, parseOptions, path: "Workflow.Part2.cs");
        var ctorPart2TreeAfter = CSharpSyntaxTree.ParseText(staticCtorPart2Reassign, parseOptions, path: "Workflow.Part2.cs");
        _ = staticCtorPart1;

        var ctorCompilation1 = CSharpCompilation.Create(
            assemblyName: "SplitStaticCtorSuite",
            syntaxTrees: [coreTree, ctorPart1Tree, ctorPart2TreeBefore],
            references: refs,
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        GeneratorDriver ctorDriver = CSharpGeneratorDriver.Create(
            generators: [new WorkflowIncrementalGenerator().AsSourceGenerator()],
            parseOptions: parseOptions);
        ctorDriver = ctorDriver.RunGenerators(ctorCompilation1);
        await Assert.That(ctorDriver.GetRunResult().Diagnostics.Where(static d => d.Severity == DiagnosticSeverity.Error)).IsEmpty();

        var ctorCompilation2 = ctorCompilation1.ReplaceSyntaxTree(ctorPart2TreeBefore, ctorPart2TreeAfter);
        ctorDriver = ctorDriver.RunGenerators(ctorCompilation2);
        var bifplanDiags = ctorDriver.GetRunResult().Diagnostics.Where(static d => d.Id == "BIFPLAN001").ToArray();
        await Assert.That(bifplanDiags).IsNotEmpty();

        const string forkPart1 = """
            using Strategos.Attributes;

            namespace SplitPartialWorkflowSuite;

            [Workflow("split-fork-location-flow")]
            public static partial class SplitForkLocationWorkflow
            {
            }
            """;

        const string forkPart2V1 = """
            using Strategos.Definitions;
            using Strategos.Steps.Declarations;

            namespace SplitPartialWorkflowSuite;

            public static partial class SplitForkLocationWorkflow
            {
                public static StepPlan<SplitFlowState> Plan { get; } = new()
                {
                    Steps =
                    [
                        new RunStep<SplitFlowState, EntryFlowStep>
                        {
                            Options = new() { Action = new WorkflowActionReference("split", "Order", "entry") },
                        },
                        new ParallelPaths<SplitFlowState, JoinFlowStep>
                        {
                            Paths =
                            [
                                [
                                    new RunStep<SplitFlowState, ArmLeftStep>
                                    {
                                        Options = new() { Action = new WorkflowActionReference("split", "Order", "left") },
                                    },
                                ],
                                [
                                    new RunStep<SplitFlowState, ArmRightStep>
                                    {
                                        Options = new() { Action = new WorkflowActionReference("split", "Order", "right") },
                                    },
                                ],
                            ],
                            Options = new() { Action = new WorkflowActionReference("split", "Order", "join") },
                        },
                        new RunStep<SplitFlowState, JoinFlowStep>(),
                    ],
                };
            }
            """;

        var forkPart2V2 = "\n\n\n" + forkPart2V1;

        const string conflictingForkOntology = """
            using Strategos.Ontology;
            using Strategos.Ontology.Builder;

            namespace SplitPartialWorkflowSuite;

            public sealed class SplitForkOntology : DomainOntology
            {
                public override string DomainName => "split";

                protected override void Define(IOntologyBuilder builder)
                {
                    builder.Object<SplitFlowAggregate>("Order", obj =>
                    {
                        obj.Action("process")
                            .Requires(order => order.Stage == 0)
                            .Ensures(order => order.Stage == 2)
                            .Modifies(order => order.Stage)
                            .BoundToWorkflow("split-fork-location-flow");

                        obj.Action("entry")
                            .Requires(order => order.Stage == 0)
                            .Ensures(order => order.Stage == 1)
                            .Modifies(order => order.Stage);

                        obj.Action("left")
                            .Requires(order => order.Stage == 1)
                            .Ensures(order => order.Stage == 2)
                            .Modifies(order => order.Stage);

                        obj.Action("right")
                            .Requires(order => order.Stage == 1)
                            .Ensures(order => order.Stage == 2)
                            .Modifies(order => order.Stage);

                        obj.Action("join")
                            .Requires(order => order.Stage == 2)
                            .Ensures(order => order.Stage == 2);
                    });
                }
            }
            """;

        var forkPart1Tree = CSharpSyntaxTree.ParseText(forkPart1, parseOptions, path: "Fork.Part1.cs");
        var forkPart2Tree1 = CSharpSyntaxTree.ParseText(forkPart2V1, parseOptions, path: "Fork.Part2.cs");
        var forkPart2Tree2 = CSharpSyntaxTree.ParseText(forkPart2V2, parseOptions, path: "Fork.Part2.cs");
        var ontologyTree = CSharpSyntaxTree.ParseText(conflictingForkOntology, parseOptions, path: "ForkOntology.cs");

        var forkCompilation1 = CSharpCompilation.Create(
            assemblyName: "SplitForkLocationSuite",
            syntaxTrees: [coreTree, forkPart1Tree, forkPart2Tree1, ontologyTree],
            references: refs,
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        GeneratorDriver forkDriver = CSharpGeneratorDriver.Create(
            generators: [new WorkflowIncrementalGenerator().AsSourceGenerator()],
            parseOptions: parseOptions);
        forkDriver = forkDriver.RunGenerators(forkCompilation1);
        var forkDiag1 = forkDriver.GetRunResult().Diagnostics.First(d => ReferenceEquals(d.Location.SourceTree, forkPart2Tree1));
        var initialForkLine = forkDiag1.Location.GetLineSpan().StartLinePosition.Line;

        var forkCompilation2 = forkCompilation1.ReplaceSyntaxTree(forkPart2Tree1, forkPart2Tree2);
        forkDriver = forkDriver.RunGenerators(forkCompilation2);
        var forkDiag2 = forkDriver.GetRunResult().Diagnostics.First(d => d.Id == forkDiag1.Id);

        await Assert.That(ReferenceEquals(forkDiag2.Location.SourceTree, forkPart2Tree2)).IsTrue();
        await Assert.That(forkDiag2.Location.GetLineSpan().StartLinePosition.Line).IsEqualTo(initialForkLine + 3);
    }

    /// <summary>
    /// Verifies that when <c>DomainOntology.Define</c> references a cross-tree <c>ObjectType&lt;T&gt;</c>
    /// specification in an unattributed static class without a base list or <c>BoundToWorkflow</c> call,
    /// stamp-preserving line-shift edits and helper method-body edits in <c>Spec.cs</c> (followed by
    /// workflow edits) invalidate the cached <c>OntologyActionCatalog</c>, never throw
    /// <see cref="ArgumentException"/> in <c>GeneratorDriver.FilterDiagnostics</c>, and report
    /// <c>AGWF044</c> against the live <c>Spec.cs</c> <see cref="SyntaxTree"/> with updated line spans.
    /// </summary>
    [Test]
    public async Task ProofGate_CrossTreeObjectTypeSpecLineShiftAndMethodEdit_ReportsLiveAgwf044WithoutException()
    {
        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var refs = LoadManagedReferences();

        const string ontologySource = """
            using Strategos.Ontology;
            using Strategos.Ontology.Builder;

            namespace CrossTreeSpecSuite;

            public sealed class OrderAggregate
            {
                public int Stage { get; init; }
            }

            public sealed class OrdersOntology : DomainOntology
            {
                public override string DomainName => "orders";

                protected override void Define(IOntologyBuilder builder)
                {
                    builder.Object<OrderAggregate>("Order", obj =>
                    {
                        obj.Action("fulfill")
                            .Requires(order => order.Stage == 0)
                            .Ensures(order => order.Stage == 2)
                            .Modifies(order => order.Stage)
                            .BoundToWorkflow("cross-tree-spec-flow");
                    });

                    builder.Object<OrderAggregate>("Order", ExternalSpec.Orders.Configure);
                }
            }
            """;

        const string specSourceV1 = """
            using Strategos.Ontology.Builder;

            namespace CrossTreeSpecSuite;

            public static class ExternalSpec
            {
                public static ObjectType<OrderAggregate> Orders { get; } = new(obj =>
                {
                    obj.Action("receive")
                        .Requires(order => order.Stage == 0)
                        .Ensures(order => order.Stage == 1)
                        .Modifies(order => order.Stage);

                    obj.Action("bad-undo")
                        .Requires(order => order.Stage == 9)
                        .Ensures(order => order.Stage == 0)
                        .Modifies(order => order.Stage);

                    obj.Action("complete")
                        .Requires(order => order.Stage == 1)
                        .Ensures(order => order.Stage == 2)
                        .Modifies(order => order.Stage);
                });

                public static int Helper(int value) => value + 1;
            }
            """;

        var specSourceV2LineShifted = "\n\n\n\n" + specSourceV1;
        var specSourceV3MethodBodyEdited = specSourceV2LineShifted.Replace(
            "value + 1;",
            "(value * 13) + 7;");

        const string workflowSourceV1 = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Strategos.Abstractions;
            using Strategos.Attributes;
            using Strategos.Definitions;
            using Strategos.Steps;
            using Strategos.Steps.Declarations;

            namespace CrossTreeSpecSuite;

            [WorkflowState]
            public sealed partial record SpecFlowState : IWorkflowState
            {
                public Guid WorkflowId { get; init; }
                public int Stage { get; init; }
            }

            public sealed class ReceiveSpecStep : IWorkflowStep<SpecFlowState>
            {
                public Task<StepResult<SpecFlowState>> ExecuteAsync(
                    SpecFlowState state,
                    StepContext context,
                    CancellationToken cancellationToken) =>
                    Task.FromResult(StepResult<SpecFlowState>.FromState(state));
            }

            public sealed class UndoReceiveSpecStep : IWorkflowStep<SpecFlowState>
            {
                public Task<StepResult<SpecFlowState>> ExecuteAsync(
                    SpecFlowState state,
                    StepContext context,
                    CancellationToken cancellationToken) =>
                    Task.FromResult(StepResult<SpecFlowState>.FromState(state));
            }

            public sealed class CompleteSpecStep : IWorkflowStep<SpecFlowState>
            {
                public Task<StepResult<SpecFlowState>> ExecuteAsync(
                    SpecFlowState state,
                    StepContext context,
                    CancellationToken cancellationToken) =>
                    Task.FromResult(StepResult<SpecFlowState>.FromState(state));
            }

            [Workflow("cross-tree-spec-flow", 1)]
            public static partial class CrossTreeSpecWorkflow
            {
                public static StepPlan<SpecFlowState> Plan { get; } = new()
                {
                    Steps =
                    [
                        new RunStep<SpecFlowState, ReceiveSpecStep>
                        {
                            Options = new()
                            {
                                Action = new WorkflowActionReference("orders", "Order", "receive"),
                                Compensation = new StepCompensation<SpecFlowState, UndoReceiveSpecStep>
                                {
                                    InverseAction = new WorkflowActionReference("orders", "Order", "bad-undo"),
                                },
                            },
                        },
                        new RunStep<SpecFlowState, CompleteSpecStep>
                        {
                            Options = new()
                            {
                                Action = new WorkflowActionReference("orders", "Order", "complete"),
                            },
                        },
                    ],
                };
            }
            """;

        var workflowSourceV2 = workflowSourceV1.Replace(
            "[Workflow(\"cross-tree-spec-flow\", 1)]",
            "[Workflow(\"cross-tree-spec-flow\", 2)]");

        var ontTree = CSharpSyntaxTree.ParseText(ontologySource, parseOptions, path: "Ont.cs");
        var specTree1 = CSharpSyntaxTree.ParseText(specSourceV1, parseOptions, path: "Spec.cs");
        var specTree2 = CSharpSyntaxTree.ParseText(specSourceV2LineShifted, parseOptions, path: "Spec.cs");
        var specTree3 = CSharpSyntaxTree.ParseText(specSourceV3MethodBodyEdited, parseOptions, path: "Spec.cs");
        var wfTree1 = CSharpSyntaxTree.ParseText(workflowSourceV1, parseOptions, path: "Workflow.cs");
        var wfTree2 = CSharpSyntaxTree.ParseText(workflowSourceV2, parseOptions, path: "Workflow.cs");

        var compilation1 = CSharpCompilation.Create(
            assemblyName: "CrossTreeObjectSpecSuite",
            syntaxTrees: [ontTree, specTree1, wfTree1],
            references: refs,
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            generators:
            [
                new WorkflowIncrementalGenerator().AsSourceGenerator(),
                new StateReducerIncrementalGenerator().AsSourceGenerator(),
            ],
            parseOptions: parseOptions);

        driver = driver.RunGenerators(compilation1);
        var diag1 = driver.GetRunResult().Diagnostics.Single(static d => d.Id == "AGWF044");
        var line1 = diag1.Location.GetLineSpan().StartLinePosition.Line;
        await Assert.That(ReferenceEquals(diag1.Location.SourceTree, specTree1)).IsTrue();

        var compilation2 = compilation1.ReplaceSyntaxTree(specTree1, specTree2);
        driver = driver.RunGenerators(compilation2);
        var diag2 = driver.GetRunResult().Diagnostics.Single(static d => d.Id == "AGWF044");
        await Assert.That(ReferenceEquals(diag2.Location.SourceTree, specTree2)).IsTrue();
        await Assert.That(diag2.Location.GetLineSpan().StartLinePosition.Line).IsEqualTo(line1 + 4);

        var compilation3 = compilation2.ReplaceSyntaxTree(specTree2, specTree3);
        driver = driver.RunGenerators(compilation3);
        var diag3 = driver.GetRunResult().Diagnostics.Single(static d => d.Id == "AGWF044");
        await Assert.That(ReferenceEquals(diag3.Location.SourceTree, specTree3)).IsTrue();
        await Assert.That(diag3.Location.GetLineSpan().StartLinePosition.Line).IsEqualTo(line1 + 4);

        var compilation4 = compilation3.ReplaceSyntaxTree(wfTree1, wfTree2);
        driver = driver.RunGenerators(compilation4);
        var diag4 = driver.GetRunResult().Diagnostics.Single(static d => d.Id == "AGWF044");
        await Assert.That(ReferenceEquals(diag4.Location.SourceTree, specTree3)).IsTrue();
        await Assert.That(diag4.Location.GetLineSpan().StartLinePosition.Line).IsEqualTo(line1 + 4);
    }

    private static MetadataReference EmitMetadataReference(
        string assemblyName,
        string source,
        CSharpParseOptions parseOptions,
        List<MetadataReference> references)
    {
        var compilation = CSharpCompilation.Create(
            assemblyName: assemblyName,
            syntaxTrees: [CSharpSyntaxTree.ParseText(source, parseOptions, path: assemblyName + ".cs")],
            references: references,
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        using var peStream = new MemoryStream();
        var emitResult = compilation.Emit(peStream);
        if (!emitResult.Success)
        {
            var msg = string.Join("; ", emitResult.Diagnostics.Where(static d => d.Severity == DiagnosticSeverity.Error));
            throw new InvalidOperationException("Failed to emit test reference '" + assemblyName + "': " + msg);
        }

        return MetadataReference.CreateFromImage(peStream.ToArray());
    }

    private const string FullStackStateAndServiceSource = """
        using System;
        using System.Collections.Generic;
        using System.Collections.Immutable;
        using System.Globalization;
        using Strategos.Abstractions;
        using Strategos.Attributes;
        using Strategos.Services;
        using Strategos.Services.Routes;

        namespace TestIncremental;

        public sealed class OrderAggregate
        {
            public int Stage { get; set; }
            public int Verified { get; set; }
        }

        [WorkflowState]
        public sealed partial record FullStackOrderState : IWorkflowState
        {
            public Guid WorkflowId { get; init; }
            public int StepCount { get; init; }
            [Append]
            public IReadOnlyList<string> AuditLog { get; init; } = [];
            [Merge]
            public IReadOnlyDictionary<string, int> Metrics { get; init; } = ImmutableDictionary<string, int>.Empty;
        }

        internal static class FullStackServiceBindings
        {
            [Binding("test.tenant")]
            public static string Tenant(int value) => value.ToString(CultureInfo.InvariantCulture);

            [Binding("test.group")]
            public static string Group(string value) => value;

            [Binding("test.input")]
            public static int Input(ScheduleOccurrence occurrence) => occurrence.OccursAt.Day;
        }

        [Service("test-full-stack-service")]
        internal static partial class FullStackServiceCatalog
        {
            public static ServiceOptions Options { get; } = new()
            {
                NormalizationVersion = 2,
                RequiredCapabilities = ["durable-store"],
                RoleContracts =
                [
                    new(ServiceRole.Coordinator, 1, ["coord"]),
                    new(ServiceRole.Dispatcher, 1, ["dispatch"]),
                    new(ServiceRole.Worker, 1, ["worker"]),
                ],
            };

            public static Pool Work { get; } = new("work")
            {
                Ordering = PoolOrdering.TenantRotationRelaxedPriority,
                PendingCapacity = new(12, 2, 32),
                PerTenantConcurrency = 4,
                Tenant = new PoolKeySelector<int>("test.request", FullStackServiceBindings.Tenant),
                FairnessKey = new PoolKeySelector<string>("test.scope", FullStackServiceBindings.Group),
            };

            public static Job<int, string> DispatchOrder { get; } = new("dispatch-order", 1, "test.request", "test.result")
            {
                Pool = Work,
                HandlerKey = "test.dispatch",
                Recovery = JobRecovery.Idempotent,
                ReceiptRetention = TimeSpan.FromDays(1),
                StandaloneRetry = new(3, TimeSpan.FromSeconds(2)),
            };

            public static Schedule<int> Sweep { get; } = new("sweep", 1)
            {
                Job = DispatchOrder,
                Cadence = CadenceDefinition.Every(TimeSpan.FromMinutes(5)),
                Missed = MissedOccurrencePolicy.Coalesce,
                Input = FullStackServiceBindings.Input,
            };
        }
        """;

    private const string FullStackStepsSourceBefore = """
        using System.Threading;
        using System.Threading.Tasks;
        using Strategos.Abstractions;
        using Strategos.Steps;

        namespace TestIncremental;

        public sealed class ReceiveOrderStep : IWorkflowStep<FullStackOrderState>
        {
            public Task<StepResult<FullStackOrderState>> ExecuteAsync(
                FullStackOrderState state,
                StepContext context,
                CancellationToken cancellationToken) =>
                Task.FromResult(StepResult<FullStackOrderState>.FromState(state with { StepCount = state.StepCount + 1 }));
        }

        public sealed class SettleOrderStep : IWorkflowStep<FullStackOrderState>
        {
            public Task<StepResult<FullStackOrderState>> ExecuteAsync(
                FullStackOrderState state,
                StepContext context,
                CancellationToken cancellationToken) =>
                Task.FromResult(StepResult<FullStackOrderState>.FromState(state with { StepCount = state.StepCount + 1 }));
        }

        public sealed class ImportedPrepareStep : IWorkflowStep<FullStackOrderState>
        {
            public Task<StepResult<FullStackOrderState>> ExecuteAsync(
                FullStackOrderState state,
                StepContext context,
                CancellationToken cancellationToken) =>
                Task.FromResult(StepResult<FullStackOrderState>.FromState(state));
        }

        public sealed class ImportedGateStep : IWorkflowStep<FullStackOrderState>
        {
            public Task<StepResult<FullStackOrderState>> ExecuteAsync(
                FullStackOrderState state,
                StepContext context,
                CancellationToken cancellationToken) =>
                Task.FromResult(StepResult<FullStackOrderState>.FromState(state));
        }

        public sealed class ImportedCompleteStep : IWorkflowStep<FullStackOrderState>
        {
            public Task<StepResult<FullStackOrderState>> ExecuteAsync(
                FullStackOrderState state,
                StepContext context,
                CancellationToken cancellationToken) =>
                Task.FromResult(StepResult<FullStackOrderState>.FromState(state));
        }
        """;

    private const string FullStackStepsSourceAfter = """
        using System.Threading;
        using System.Threading.Tasks;
        using Strategos.Abstractions;
        using Strategos.Steps;

        namespace TestIncremental;

        public sealed class ReceiveOrderStep : IWorkflowStep<FullStackOrderState>
        {
            public Task<StepResult<FullStackOrderState>> ExecuteAsync(
                FullStackOrderState state,
                StepContext context,
                CancellationToken cancellationToken) =>
                Task.FromResult(StepResult<FullStackOrderState>.FromState(state with { StepCount = state.StepCount + 42, AuditLog = ["received"] }));
        }

        public sealed class SettleOrderStep : IWorkflowStep<FullStackOrderState>
        {
            public Task<StepResult<FullStackOrderState>> ExecuteAsync(
                FullStackOrderState state,
                StepContext context,
                CancellationToken cancellationToken) =>
                Task.FromResult(StepResult<FullStackOrderState>.FromState(state with { StepCount = state.StepCount + 99 }));
        }

        public sealed class ImportedPrepareStep : IWorkflowStep<FullStackOrderState>
        {
            public Task<StepResult<FullStackOrderState>> ExecuteAsync(
                FullStackOrderState state,
                StepContext context,
                CancellationToken cancellationToken) =>
                Task.FromResult(StepResult<FullStackOrderState>.FromState(state));
        }

        public sealed class ImportedGateStep : IWorkflowStep<FullStackOrderState>
        {
            public Task<StepResult<FullStackOrderState>> ExecuteAsync(
                FullStackOrderState state,
                StepContext context,
                CancellationToken cancellationToken) =>
                Task.FromResult(StepResult<FullStackOrderState>.FromState(state));
        }

        public sealed class ImportedCompleteStep : IWorkflowStep<FullStackOrderState>
        {
            public Task<StepResult<FullStackOrderState>> ExecuteAsync(
                FullStackOrderState state,
                StepContext context,
                CancellationToken cancellationToken) =>
                Task.FromResult(StepResult<FullStackOrderState>.FromState(state));
        }
        """;

    private const string FullStackOntologyAndWorkflowSource = """
        using Strategos.Attributes;
        using Strategos.Definitions;
        using Strategos.Ontology;
        using Strategos.Ontology.Builder;
        using Strategos.Steps.Declarations;

        namespace TestIncremental;

        public sealed class FullStackOrdersOntology : DomainOntology
        {
            public override string DomainName => "orders";

            protected override void Define(IOntologyBuilder builder)
            {
                builder.Object<OrderAggregate>("Order", obj =>
                {
                    obj.Action("fulfill")
                        .Requires(order => order.Stage == 0)
                        .Ensures(order => order.Stage == 2 && order.Verified == 1)
                        .Modifies(order => order.Stage)
                        .Modifies(order => order.Verified)
                        .BoundToWorkflow("full-stack-bound-order");

                    obj.Action("receive")
                        .Requires(order => order.Stage == 0)
                        .Ensures(order => order.Stage == 1 && order.Verified == 1)
                        .Modifies(order => order.Stage)
                        .Modifies(order => order.Verified);

                    obj.Action("settle")
                        .Requires(order => order.Stage == 1 && order.Verified == 1)
                        .Ensures(order => order.Stage == 2)
                        .Modifies(order => order.Stage);
                });
            }
        }

        [Workflow("full-stack-bound-order")]
        public static partial class FullStackBoundOrderWorkflow
        {
            public static StepPlan<FullStackOrderState> Plan { get; } = new()
            {
                Steps =
                [
                    new RunStep<FullStackOrderState, ReceiveOrderStep>
                    {
                        Options = new() { Action = new WorkflowActionReference("orders", "Order", "receive") },
                    },
                    new RunStep<FullStackOrderState, SettleOrderStep>
                    {
                        Options = new() { Action = new WorkflowActionReference("orders", "Order", "settle") },
                    },
                ],
            };
        }
        """;

    private const string FullStackImportedWorkflowJson = """
        {
          "schemaVersion": "1.0",
          "name": "imported-gate-flow",
          "steps": [
            { "kind": "skill", "stepId": "s1", "stepName": "ImportedPrepareStep", "isTerminal": false, "stepType": "ImportedPrepareStep" },
            { "kind": "gate", "stepId": "s2", "stepName": "ImportedGateStep", "isTerminal": false, "stepType": "ImportedGateStep", "gateId": "g1" },
            { "kind": "skill", "stepId": "s3", "stepName": "ImportedCompleteStep", "isTerminal": true, "stepType": "ImportedCompleteStep" }
          ],
          "transitions": [
            { "transitionId": "t1", "fromStepId": "s1", "toStepId": "s2", "isDefault": false },
            { "transitionId": "t2", "fromStepId": "s2", "toStepId": "s3", "isDefault": false }
          ],
          "branchPoints": [],
          "loops": [],
          "forkPoints": [],
          "failureHandlers": [],
          "approvalPoints": [],
          "gates": [
            { "class": "rules", "id": "g1" }
          ],
          "entryStepId": "s1",
          "terminalStepId": "s3"
        }
        """;

    private static async Task AssertAllOutputStepsCachedAsync(GeneratorDriverRunResult runResult)
    {
        foreach (var generatorResult in runResult.Results)
        {
            foreach (var (stepName, steps) in generatorResult.TrackedOutputSteps)
            {
                foreach (var outputStep in steps)
                {
                    foreach (var (_, reason) in outputStep.Outputs)
                    {
                        if (reason != IncrementalStepRunReason.Cached && reason != IncrementalStepRunReason.Unchanged)
                        {
                            throw new InvalidOperationException(
                                $"Expected output step '{stepName}' to be Cached/Unchanged, but got '{reason}'.");
                        }
                    }
                }
            }
        }

        await Assert.That(runResult.Diagnostics.Where(static d => d.Severity == DiagnosticSeverity.Error)).IsEmpty();
    }

    private sealed class InMemoryAdditionalText(string path, string content) : AdditionalText
    {
        private readonly SourceText _text = SourceText.From(content, Encoding.UTF8);

        public override string Path { get; } = path;

        public override SourceText GetText(CancellationToken cancellationToken = default) => _text;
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
