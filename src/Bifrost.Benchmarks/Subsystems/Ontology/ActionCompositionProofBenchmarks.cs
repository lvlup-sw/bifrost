// =============================================================================
// <copyright file="ActionCompositionProofBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Diagnostics;
using System.Numerics;
using System.Reflection;
using System.Runtime.Loader;
using System.Text;

using BenchmarkDotNet.Attributes;

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;

using Strategos.Ontology.Descriptors;

namespace Strategos.Benchmarks.Subsystems.ActionProofs;

/// <summary>
/// Measures the exact finite-domain action-composition proof kernel and compile-time proof analyzers.
/// </summary>
/// <remarks>
/// These are observational benchmarks. They intentionally define no latency
/// threshold: correctness tests, rather than wall-clock measurements, gate CI.
/// </remarks>
[MemoryDiagnoser]
public class ActionCompositionProofBenchmarks
{
    private static readonly ActionSubject Subject = new("benchmarks", "Order");
    private static readonly AuthorityLattice EmptyLattice = new([], []);

    private ActionDescriptor upstream = null!;
    private ActionDescriptor provenDownstream = null!;
    private ActionDescriptor refutedDownstream = null!;
    private ActionDescriptor projection = null!;
    private ActionDescriptor chainStep1 = null!;
    private ActionDescriptor chainStep2 = null!;
    private ActionDescriptor chainStep3 = null!;
    private ActionDescriptor chainStep4 = null!;
    private ActionDescriptor forwardInverseAction = null!;
    private ActionDescriptor authoredInverseAction = null!;
    private ActionDescriptor refinementSpec = null!;
    private ActionDescriptor refinementImpl = null!;
    private ActionDescriptor diamondUpstream = null!;
    private ActionDescriptor diamondDownstream = null!;

    /// <summary>Gets or sets the number of constants that induce numeric domain cells.</summary>
    [Params(4, 16, 64)]
    public int ConstantCount { get; set; }

    /// <summary>Builds closed contracts whose integer domain has the requested partition width.</summary>
    [GlobalSetup]
    public void Setup()
    {
        var alternatives = Enumerable.Range(0, ConstantCount)
            .Select(value => Score(PredicateComparisonOperator.Equal, value))
            .ToArray();
        var producedValues = ActionPredicate.Any(alternatives);
        var enclosingRange = ActionPredicate.All(
            Score(PredicateComparisonOperator.GreaterThanOrEqual, 0),
            Score(PredicateComparisonOperator.LessThan, ConstantCount));
        var inclusiveRange = ActionPredicate.All(
            Score(PredicateComparisonOperator.GreaterThanOrEqual, 0),
            Score(PredicateComparisonOperator.LessThanOrEqual, ConstantCount - 1));
        var scoreAndStageFrame = new[]
        {
            ActionResource.Property("Score"),
            ActionResource.Property("Stage"),
        };

        upstream = Action(
            "choose-score",
            ensures: producedValues,
            frame: [ActionResource.Property("Score")]);
        provenDownstream = Action(
            "consume-range",
            requires: enclosingRange);
        refutedDownstream = Action(
            "consume-narrow-range",
            requires: Score(PredicateComparisonOperator.LessThan, ConstantCount - 1));
        projection = Action(
            "rewrite-score",
            requires: ActionPredicate.Any(
                producedValues,
                ActionPredicate.Property(
                    new PredicatePropertyReference("Region", PredicateScalarKind.String),
                    PredicateComparisonOperator.Equal,
                    PredicateLiteral.String("us"))),
            frame: [ActionResource.Property("Score")]);

        chainStep1 = Action(
            "validate-order",
            requires: ActionPredicate.All(
                Score(PredicateComparisonOperator.Equal, 0),
                Stage("draft")),
            ensures: ActionPredicate.All(producedValues, Stage("validated")),
            frame: scoreAndStageFrame);
        chainStep2 = Action(
            "price-order",
            requires: ActionPredicate.All(enclosingRange, Stage("validated")),
            ensures: ActionPredicate.All(producedValues, Stage("priced")),
            frame: scoreAndStageFrame);
        chainStep3 = Action(
            "reserve-order",
            requires: ActionPredicate.All(enclosingRange, Stage("priced")),
            ensures: ActionPredicate.All(producedValues, Stage("reserved")),
            frame: scoreAndStageFrame);
        chainStep4 = Action(
            "complete-order",
            requires: ActionPredicate.All(enclosingRange, Stage("reserved")),
            ensures: ActionPredicate.All(enclosingRange, Stage("completed")),
            frame: [ActionResource.Property("Stage")]);

        forwardInverseAction = Action(
            "promote-score",
            requires: ActionPredicate.All(
                Score(PredicateComparisonOperator.Equal, 0),
                Stage("draft")),
            ensures: ActionPredicate.All(producedValues, Stage("active")),
            frame: scoreAndStageFrame,
            compensatingActionName: "demote-score");
        authoredInverseAction = Action(
            "demote-score",
            requires: ActionPredicate.All(inclusiveRange, Stage("active")),
            ensures: ActionPredicate.All(
                Score(PredicateComparisonOperator.Equal, 0),
                Stage("draft")),
            frame: scoreAndStageFrame);

        refinementSpec = Action(
            "settle-order-spec",
            requires: ActionPredicate.All(producedValues, Stage("draft")),
            ensures: ActionPredicate.All(enclosingRange, Stage("settled")),
            frame: scoreAndStageFrame);
        refinementImpl = Action(
            "settle-order-impl",
            requires: ActionPredicate.All(enclosingRange, Stage("draft")),
            ensures: ActionPredicate.All(producedValues, Stage("settled")),
            frame: scoreAndStageFrame);

        var (builtDiamondUp, builtDiamondDown, _) = BuildDiamondContracts(branchCount: 2, routeWidth: Math.Max(2, Math.Min(ConstantCount / 2, 8)));
        diamondUpstream = builtDiamondUp;
        diamondDownstream = builtDiamondDown;
    }

    /// <summary>Proves a numeric disjunction implies its enclosing range.</summary>
    [Benchmark(Baseline = true)]
    public ActionCompositionAnalysis ProveNumericSeam() =>
        ActionCalculus.AnalyzeSequential(EmptyLattice, upstream, provenDownstream);

    /// <summary>Finds and minimizes the stable counterexample to an invalid seam.</summary>
    [Benchmark]
    public ActionCompositionAnalysis RefuteNumericSeam() =>
        ActionCalculus.AnalyzeSequential(EmptyLattice, upstream, refutedDownstream);

    /// <summary>Existentially projects a written property from a disjunction.</summary>
    [Benchmark]
    public ActionCompositionAnalysis ForgetWrittenResource() =>
        ActionCalculus.AnalyzeSequential(EmptyLattice, projection);

    /// <summary>Proves a 4-step sequential action chain with intermediate seam checks and frame union.</summary>
    [Benchmark]
    public ActionCompositionAnalysis ProveSequentialChain() =>
        ActionCalculus.AnalyzeSequential(EmptyLattice, chainStep1, chainStep2, chainStep3, chainStep4);

    /// <summary>Derives the mechanical inverse and proves equivalence against an authored inverse.</summary>
    [Benchmark]
    public ActionInverseAnalysis ProveActionInverse() =>
        ActionCalculus.AnalyzeInverse(forwardInverseAction, authoredInverseAction, EmptyLattice);

    /// <summary>Proves behavioral refinement between a specification action and an implementation action.</summary>
    [Benchmark]
    public ActionRefinementAnalysis ProveActionRefinement() =>
        ActionCalculus.AnalyzeRefinement(refinementSpec, refinementImpl, EmptyLattice);

    /// <summary>Proves a combinatorial diamond seam with shared multi-path resource constraints.</summary>
    [Benchmark]
    public ActionCompositionAnalysis ProveDiamondSeam() =>
        ActionCalculus.AnalyzeSequential(EmptyLattice, diamondUpstream, diamondDownstream);

    private static (ActionDescriptor Upstream, ActionDescriptor Downstream, ActionDescriptor RefutedDownstream) BuildDiamondContracts(
        int branchCount,
        int routeWidth)
    {
        var clauses = new List<ActionPredicate>(branchCount + (routeWidth * 2) + 8);
        var frame = new List<ActionResource>((branchCount * 2) + 4);
        for (var i = 0; i < branchCount; i++)
        {
            var leftBranch = $"Branch{i:D2}A";
            var rightBranch = $"Branch{i:D2}B";
            var leftRef = new PredicatePropertyReference(leftBranch, PredicateScalarKind.Boolean);
            var rightRef = new PredicatePropertyReference(rightBranch, PredicateScalarKind.Boolean);
            frame.Add(ActionResource.Property(leftBranch));
            frame.Add(ActionResource.Property(rightBranch));
            clauses.Add(ActionPredicate.Any(
                ActionPredicate.Property(leftRef, PredicateComparisonOperator.Equal, PredicateLiteral.Boolean(true)),
                ActionPredicate.Property(rightRef, PredicateComparisonOperator.Equal, PredicateLiteral.Boolean(true))));
        }

        var quotaRef = new PredicatePropertyReference("Quota", PredicateScalarKind.Integer);
        var routeRef = new PredicatePropertyReference("Route", PredicateScalarKind.Integer);
        var stageProp = new PredicatePropertyReference("StageCode", PredicateScalarKind.Integer);
        var tierRef = new PredicatePropertyReference("Tier", PredicateScalarKind.Integer);
        frame.Add(ActionResource.Property("Quota"));
        frame.Add(ActionResource.Property("Route"));
        frame.Add(ActionResource.Property("StageCode"));
        frame.Add(ActionResource.Property("Tier"));

        clauses.Add(ActionPredicate.Any(
            ActionPredicate.Property(stageProp, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(1)),
            ActionPredicate.Property(stageProp, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(2))));
        clauses.Add(ActionPredicate.Any(
            ActionPredicate.Property(tierRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(1)),
            ActionPredicate.Property(tierRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(2))));

        var stage1Routes = new List<ActionPredicate>(routeWidth + 1)
        {
            ActionPredicate.Property(stageProp, PredicateComparisonOperator.NotEqual, PredicateLiteral.Integer(1)),
        };
        var stage2Routes = new List<ActionPredicate>(routeWidth + 1)
        {
            ActionPredicate.Property(stageProp, PredicateComparisonOperator.NotEqual, PredicateLiteral.Integer(2)),
        };

        for (var r = 0; r < routeWidth; r++)
        {
            var routeVal1 = 10 + r;
            var routeVal2 = 10 + (routeWidth / 2) + r;
            stage1Routes.Add(ActionPredicate.Property(routeRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(routeVal1)));
            stage2Routes.Add(ActionPredicate.Property(routeRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(routeVal2)));

            clauses.Add(ActionPredicate.Any(
                ActionPredicate.Property(stageProp, PredicateComparisonOperator.NotEqual, PredicateLiteral.Integer(1)),
                ActionPredicate.Property(routeRef, PredicateComparisonOperator.NotEqual, PredicateLiteral.Integer(routeVal1)),
                ActionPredicate.Property(quotaRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(100 + r))));
            clauses.Add(ActionPredicate.Any(
                ActionPredicate.Property(stageProp, PredicateComparisonOperator.NotEqual, PredicateLiteral.Integer(2)),
                ActionPredicate.Property(routeRef, PredicateComparisonOperator.NotEqual, PredicateLiteral.Integer(routeVal2)),
                ActionPredicate.Property(quotaRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(200 + r))));
        }

        clauses.Add(ActionPredicate.Any(stage1Routes));
        clauses.Add(ActionPredicate.Any(stage2Routes));

        var upstreamAction = Action(
            "diamond-upstream",
            ensures: ActionPredicate.All(clauses),
            frame: frame);

        var validQuota = ActionPredicate.Property(quotaRef, PredicateComparisonOperator.GreaterThanOrEqual, PredicateLiteral.Integer(100));
        var downstreamAction = Action(
            "diamond-downstream",
            requires: ActionPredicate.Any(
                ActionPredicate.All(
                    ActionPredicate.Property(tierRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(1)),
                    validQuota),
                ActionPredicate.All(
                    ActionPredicate.Property(tierRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(2)),
                    validQuota)));

        var strictQuota = ActionPredicate.Property(quotaRef, PredicateComparisonOperator.LessThan, PredicateLiteral.Integer(200 + routeWidth - 1));
        var refutedAction = Action(
            "diamond-refuted",
            requires: ActionPredicate.Any(
                ActionPredicate.All(
                    ActionPredicate.Property(tierRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(1)),
                    strictQuota),
                ActionPredicate.All(
                    ActionPredicate.Property(tierRef, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(2)),
                    strictQuota)));

        return (upstreamAction, downstreamAction, refutedAction);
    }

    private static ActionDescriptor Action(
        string name,
        ActionPredicate? requires = null,
        ActionPredicate? ensures = null,
        IReadOnlyList<ActionResource>? frame = null,
        string? compensatingActionName = null) => new(Subject, name, name)
        {
            Preconditions = requires is null
                ? []
                : [new ActionPrecondition(requires, requires.Expression)],
            Ensures = ensures is null
                ? []
                : [new ActionGuarantee(ensures)],
            TouchedResources = frame ?? [],
            CompensatingActionName = compensatingActionName,
        };

    private static ActionPredicate Score(
        PredicateComparisonOperator comparison,
        int value) => ActionPredicate.Property(
            new PredicatePropertyReference("Score", PredicateScalarKind.Integer),
            comparison,
            PredicateLiteral.Integer(new BigInteger(value)));

    private static ActionPredicate Stage(string value) => ActionPredicate.Property(
        new PredicatePropertyReference("Stage", PredicateScalarKind.String),
        PredicateComparisonOperator.Equal,
        PredicateLiteral.String(value));

    /// <summary>
    /// Measures deep combinatorial diamond branching (16 to 32 independent diamond branches
    /// coupled with multi-path shared resource constraints) where naive DPLL suffers exponential
    /// chronological backtracking while 2-watched-literal 1-UIP CDCL backjumps in O(1) conflicts.
    /// </summary>
    [MemoryDiagnoser]
    public class CombinatorialDiamondProofs
    {
        private ActionDescriptor upstream = null!;
        private ActionDescriptor provenDownstream = null!;
        private ActionDescriptor refutedDownstream = null!;

        /// <summary>Gets or sets the number of independent combinatorial diamond branches.</summary>
        [Params(16, 24, 32)]
        public int DiamondBranches { get; set; }

        /// <summary>Builds the diamond upstream, valid downstream, and refuted downstream contracts.</summary>
        [GlobalSetup]
        public void Setup()
        {
            (upstream, provenDownstream, refutedDownstream) = BuildDiamondContracts(DiamondBranches, routeWidth: 8);
        }

        /// <summary>Proves a deep combinatorial diamond seam over shared resource constraints.</summary>
        [Benchmark(Baseline = true)]
        public ActionCompositionAnalysis ProveCombinatorialDiamond() =>
            ActionCalculus.AnalyzeSequential(EmptyLattice, upstream, provenDownstream);

        /// <summary>Finds and minimizes a counterexample in a deep combinatorial diamond seam.</summary>
        [Benchmark]
        public ActionCompositionAnalysis RefuteCombinatorialDiamond() =>
            ActionCalculus.AnalyzeSequential(EmptyLattice, upstream, refutedDownstream);
    }

    /// <summary>
    /// Measures Roslyn compile-time ontology and workflow-binding proof analyzers on both
    /// fresh uncached compilations and pre-bound compilations across mixed and app-only inputs.
    /// </summary>
    [MemoryDiagnoser]
    public class CompileTimeAnalyzers
    {
        private SyntaxTree[] mixedPostGeneratorTrees = null!;
        private SyntaxTree[] appOnlyTrees = null!;
        private MetadataReference[] metadataReferences = null!;
        private CSharpCompilationOptions compilationOptions = null!;
        private CSharpCompilation mixedInputCompilation = null!;
        private CSharpCompilation mixedPostGeneratorCompilation = null!;
        private CSharpCompilation appOnlyCompilation = null!;
        private ImmutableArray<DiagnosticAnalyzer> ontologyAnalyzers;
        private ISourceGenerator workflowSourceGenerator = null!;

        /// <summary>Validates Release analyzer/generator builds and prepares benchmark inputs.</summary>
        [GlobalSetup]
        public void Setup()
        {
            var repoRoot = LocateRepositoryRoot();
            var ontologyAnalyzerPath = ResolveReleaseComponentAssembly(
                repoRoot,
                "src/Bifrost.Ontology.Generators",
                "Strategos.Ontology.Generators.dll");
            var workflowGeneratorPath = ResolveReleaseComponentAssembly(
                repoRoot,
                "src/Bifrost.Generators",
                "Strategos.Generators.dll");

            LoadSiblingAssemblies(Path.GetDirectoryName(workflowGeneratorPath)!);
            var ontologyAnalyzerAssembly = AssemblyLoadContext.Default.LoadFromAssemblyPath(ontologyAnalyzerPath);
            var workflowGeneratorAssembly = AssemblyLoadContext.Default.LoadFromAssemblyPath(workflowGeneratorPath);
            EnsureJitOptimizedReleaseAssembly(ontologyAnalyzerAssembly, ontologyAnalyzerPath);
            EnsureJitOptimizedReleaseAssembly(workflowGeneratorAssembly, workflowGeneratorPath);

            var analyzerType = ontologyAnalyzerAssembly.GetType(
                "Strategos.Ontology.Generators.Analyzers.OntologyDefinitionAnalyzer",
                throwOnError: true)!;
            var generatorType = workflowGeneratorAssembly.GetType(
                "Strategos.Generators.WorkflowIncrementalGenerator",
                throwOnError: true)!;

            ontologyAnalyzers = [(DiagnosticAnalyzer)Activator.CreateInstance(analyzerType)!];
            workflowSourceGenerator = ((IIncrementalGenerator)Activator.CreateInstance(generatorType)!).AsSourceGenerator();

            appOnlyTrees = Enumerable.Range(0, 25)
                .Select(BuildAppServiceSyntaxTree)
                .ToArray();
            var ontologyAndWorkflowTree = CSharpSyntaxTree.ParseText(
                BuildOntologyAndStepPlanSource(),
                path: "OrdersOntologyAndWorkflow.cs");
            SyntaxTree[] mixedInputTrees = [ontologyAndWorkflowTree, .. appOnlyTrees];
            metadataReferences = BuildMetadataReferences().ToArray();
            compilationOptions = new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary);

            var validationMixed = CSharpCompilation.Create(
                "ValidationMixedCompilation",
                syntaxTrees: mixedInputTrees,
                references: metadataReferences,
                options: compilationOptions);
            var validationAppOnly = CSharpCompilation.Create(
                "ValidationAppOnlyCompilation",
                syntaxTrees: appOnlyTrees,
                references: metadataReferences,
                options: compilationOptions);
            EnsureZeroErrors(validationMixed.GetDiagnostics(), "MixedConsumerCompilation");
            EnsureZeroErrors(validationAppOnly.GetDiagnostics(), "AppOnlyConsumerCompilation");

            var generatorRunResult = CSharpGeneratorDriver
                .Create(workflowSourceGenerator)
                .RunGeneratorsAndUpdateCompilation(
                    validationMixed,
                    out _,
                    out var generatorDiagnostics)
                .GetRunResult();
            EnsureZeroErrors(generatorDiagnostics, "MixedConsumerCompilation.Generators");
            var proofCatalogTree = generatorRunResult.GeneratedTrees.Single(
                static tree => tree.FilePath.EndsWith("StrategosProofCatalog.g.cs", StringComparison.Ordinal));
            mixedPostGeneratorTrees = [ontologyAndWorkflowTree, proofCatalogTree, .. appOnlyTrees];
            var validationPostGen = CSharpCompilation.Create(
                "ValidationMixedPostGeneratorCompilation",
                syntaxTrees: mixedPostGeneratorTrees,
                references: metadataReferences,
                options: compilationOptions);
            EnsureZeroErrors(validationPostGen.GetDiagnostics(), "MixedConsumerCompilation.PostGenerators");

            mixedInputCompilation = CSharpCompilation.Create(
                "MixedConsumerCompilation",
                syntaxTrees: mixedInputTrees,
                references: metadataReferences,
                options: compilationOptions);
            mixedPostGeneratorCompilation = CSharpCompilation.Create(
                "MixedPostGeneratorCompilation",
                syntaxTrees: mixedPostGeneratorTrees,
                references: metadataReferences,
                options: compilationOptions);
            appOnlyCompilation = CSharpCompilation.Create(
                "AppOnlyConsumerCompilation",
                syntaxTrees: appOnlyTrees,
                references: metadataReferences,
                options: compilationOptions);
        }

        /// <summary>Runs OntologyDefinitionAnalyzer on a fresh uncached mixed compilation (cold semantic models).</summary>
        [Benchmark(Baseline = true)]
        public ImmutableArray<Diagnostic> OntologyAnalyzerFreshMixedCompilation() =>
            CSharpCompilation
                .Create(
                    "FreshMixedConsumerCompilation",
                    syntaxTrees: mixedPostGeneratorTrees,
                    references: metadataReferences,
                    options: compilationOptions)
                .WithAnalyzers(ontologyAnalyzers)
                .GetAnalyzerDiagnosticsAsync()
                .GetAwaiter()
                .GetResult();

        /// <summary>Runs OntologyDefinitionAnalyzer on a fresh uncached 25-file app-only compilation (cold semantic models).</summary>
        [Benchmark]
        public ImmutableArray<Diagnostic> OntologyAnalyzerFreshAppOnlyCompilation() =>
            CSharpCompilation
                .Create(
                    "FreshAppOnlyConsumerCompilation",
                    syntaxTrees: appOnlyTrees,
                    references: metadataReferences,
                    options: compilationOptions)
                .WithAnalyzers(ontologyAnalyzers)
                .GetAnalyzerDiagnosticsAsync()
                .GetAwaiter()
                .GetResult();

        /// <summary>Runs OntologyDefinitionAnalyzer on a reused mixed compilation instance.</summary>
        [Benchmark]
        public ImmutableArray<Diagnostic> OntologyAnalyzerMixedCompilation() =>
            mixedPostGeneratorCompilation
                .WithAnalyzers(ontologyAnalyzers)
                .GetAnalyzerDiagnosticsAsync()
                .GetAwaiter()
                .GetResult();

        /// <summary>Runs OntologyDefinitionAnalyzer on a reused 25-file app-only compilation instance.</summary>
        [Benchmark]
        public ImmutableArray<Diagnostic> OntologyAnalyzerAppOnlyCompilation() =>
            appOnlyCompilation
                .WithAnalyzers(ontologyAnalyzers)
                .GetAnalyzerDiagnosticsAsync()
                .GetAwaiter()
                .GetResult();

        /// <summary>Runs WorkflowIncrementalGenerator + WorkflowBindingProofAnalyzer on mixed ontology/StepPlan source.</summary>
        [Benchmark]
        public GeneratorDriverRunResult WorkflowBindingProofMixedCompilation() =>
            CSharpGeneratorDriver
                .Create(workflowSourceGenerator)
                .RunGenerators(mixedInputCompilation)
                .GetRunResult();

        /// <summary>Runs WorkflowIncrementalGenerator + WorkflowBindingProofAnalyzer on 25 app files with 0 ontologies/workflows.</summary>
        [Benchmark]
        public GeneratorDriverRunResult WorkflowBindingProofAppOnlyCompilation() =>
            CSharpGeneratorDriver
                .Create(workflowSourceGenerator)
                .RunGenerators(appOnlyCompilation)
                .GetRunResult();

        private static string LocateRepositoryRoot()
        {
            foreach (var start in new[] { AppContext.BaseDirectory, Directory.GetCurrentDirectory() })
            {
                var directory = new DirectoryInfo(start);
                while (directory is not null)
                {
                    if (File.Exists(Path.Combine(directory.FullName, "bifrost.slnx")))
                    {
                        return directory.FullName;
                    }

                    directory = directory.Parent;
                }
            }

            throw new DirectoryNotFoundException("Could not locate repository root containing bifrost.slnx.");
        }

        private static string ResolveReleaseComponentAssembly(string repoRoot, string relativeProjectDir, string dllName)
        {
            var projectDir = Path.Combine(repoRoot, relativeProjectDir);
            var releaseCandidate = Path.Combine(projectDir, "bin", "Release", "netstandard2.0", dllName);
            if (!File.Exists(releaseCandidate))
            {
                throw new FileNotFoundException(
                    $"Release analyzer/generator assembly '{dllName}' was not found at '{releaseCandidate}'. Build '{relativeProjectDir}' with -c Release before benchmarking.",
                    releaseCandidate);
            }

            var dllTimestampUtc = File.GetLastWriteTimeUtc(releaseCandidate);
            EnsureSourcesNotNewerThanAssembly(projectDir, dllTimestampUtc, dllName, releaseCandidate);
            EnsureSourcesNotNewerThanAssembly(Path.Combine(repoRoot, "src", "Shared"), dllTimestampUtc, dllName, releaseCandidate);
            return releaseCandidate;
        }

        private static void EnsureSourcesNotNewerThanAssembly(
            string sourceRoot,
            DateTime dllTimestampUtc,
            string dllName,
            string dllPath)
        {
            if (!Directory.Exists(sourceRoot))
            {
                return;
            }

            foreach (var sourceFile in Directory.EnumerateFiles(sourceRoot, "*.cs", SearchOption.AllDirectories))
            {
                var relative = Path.GetRelativePath(sourceRoot, sourceFile);
                if (relative.StartsWith("bin" + Path.DirectorySeparatorChar, StringComparison.OrdinalIgnoreCase)
                    || relative.StartsWith("obj" + Path.DirectorySeparatorChar, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                var sourceTimestampUtc = File.GetLastWriteTimeUtc(sourceFile);
                if (sourceTimestampUtc > dllTimestampUtc)
                {
                    throw new InvalidOperationException(
                        $"Stale Release assembly '{dllName}' ('{dllPath}'): source file '{sourceFile}' is newer than the binary. Rebuild in Release mode first.");
                }
            }
        }

        private static void EnsureJitOptimizedReleaseAssembly(Assembly assembly, string assemblyPath)
        {
            var debuggable = assembly.GetCustomAttribute<DebuggableAttribute>();
            if (debuggable is { IsJITOptimizerDisabled: true })
            {
                throw new InvalidOperationException(
                    $"Assembly '{assemblyPath}' was compiled with JIT optimizations disabled (Debug build). Release build is required for benchmarking.");
            }
        }

        private static void LoadSiblingAssemblies(string directory)
        {
            foreach (var dll in Directory.EnumerateFiles(directory, "*.dll"))
            {
                var name = Path.GetFileNameWithoutExtension(dll);
                if (AppDomain.CurrentDomain.GetAssemblies().Any(loaded =>
                        string.Equals(loaded.GetName().Name, name, StringComparison.OrdinalIgnoreCase)))
                {
                    continue;
                }

                try
                {
                    _ = AssemblyLoadContext.Default.LoadFromAssemblyPath(dll);
                }
                catch (BadImageFormatException)
                {
                }
            }
        }

        private static List<MetadataReference> BuildMetadataReferences()
        {
            var references = new List<MetadataReference>();
            var seen = new HashSet<string>(StringComparer.Ordinal);
            if (AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") is string platformAssemblies)
            {
                foreach (var path in platformAssemblies.Split(Path.PathSeparator))
                {
                    AddReference(path);
                }
            }

            AddReference(typeof(Strategos.Abstractions.IWorkflowState).Assembly.Location);
            AddReference(typeof(Strategos.Ontology.DomainOntology).Assembly.Location);
            return references;

            void AddReference(string path)
            {
                if (!string.IsNullOrEmpty(path) && File.Exists(path) && seen.Add(path))
                {
                    references.Add(MetadataReference.CreateFromFile(path));
                }
            }
        }

        private static void EnsureZeroErrors(ImmutableArray<Diagnostic> diagnostics, string label)
        {
            var errors = diagnostics
                .Where(static diagnostic => diagnostic.Severity == DiagnosticSeverity.Error)
                .ToArray();
            if (errors.Length > 0)
            {
                throw new InvalidOperationException(
                    $"{label} failed to compile cleanly: "
                    + string.Join(" | ", errors.Select(static error => $"{error.Id}: {error.GetMessage()}")));
            }
        }

        private static SyntaxTree BuildAppServiceSyntaxTree(int fileIndex)
        {
            var builder = new StringBuilder(4096);
            builder.AppendLine("using System;");
            builder.AppendLine("using System.Collections.Generic;");
            builder.AppendLine("using System.Linq;");
            builder.AppendLine();
            builder.AppendLine("namespace ConsumerApp.Services;");
            builder.AppendLine();
            builder.Append("public sealed class OrderAnalyticsService").Append(fileIndex).AppendLine();
            builder.AppendLine("{");
            for (var methodIndex = 0; methodIndex < 15; methodIndex++)
            {
                builder.Append("    public int ComputeBatchMetric").Append(methodIndex).AppendLine("(IReadOnlyList<int> values, string prefix)");
                builder.AppendLine("    {");
                builder.AppendLine("        var normalized = (prefix ?? string.Empty).Trim().ToLowerInvariant();");
                builder.Append("        var filtered = values.Where(v => v >= ").Append(methodIndex).AppendLine(").Select(v => v * 2 + 1).OrderByDescending(v => v).Take(8).ToList();");
                builder.AppendLine("        var total = filtered.Sum(v => Math.Max(v, normalized.Length));");
                builder.AppendLine("        return string.Equals(normalized, \"skip\", StringComparison.Ordinal) ? 0 : total;");
                builder.AppendLine("    }");
            }

            builder.AppendLine("}");
            return CSharpSyntaxTree.ParseText(builder.ToString(), path: $"OrderAnalyticsService{fileIndex}.cs");
        }

        private static string BuildOntologyAndStepPlanSource() => """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Strategos.Abstractions;
            using Strategos.Attributes;
            using Strategos.Definitions;
            using Strategos.Ontology;
            using Strategos.Ontology.Builder;
            using Strategos.Ontology.Descriptors;
            using Strategos.Steps;
            using Strategos.Steps.Declarations;

            namespace ConsumerApp.Domain;

            public enum OrderLifecycleState
            {
                Draft,
                Submitted,
                Completed,
            }

            public sealed record OrderSubmittedEvent(Guid OrderId);

            public sealed class Order
            {
                public Guid Id { get; set; }
                public int Stage { get; set; }
                public OrderLifecycleState Status { get; set; }
            }

            public sealed class OrdersOntology : DomainOntology
            {
                public override string DomainName => "orders";

                protected override void Define(IOntologyBuilder builder)
                {
                    builder.AuthorityAxis("access", "viewer", "operator");
                    builder.Authority("operator").At("access", "operator");

                    builder.Object<Order>("Order", obj =>
                    {
                        obj.Key(x => x.Id);
                        obj.Property(x => x.Stage);
                        obj.Property(x => x.Status);

                        obj.Lifecycle<OrderLifecycleState>(x => x.Status, lifecycle =>
                        {
                            lifecycle.State(OrderLifecycleState.Draft).Initial();
                            lifecycle.State(OrderLifecycleState.Submitted);
                            lifecycle.State(OrderLifecycleState.Completed).Terminal();
                            lifecycle.Transition(OrderLifecycleState.Draft, OrderLifecycleState.Submitted).TriggeredByAction("receive");
                            lifecycle.Transition(OrderLifecycleState.Submitted, OrderLifecycleState.Completed).TriggeredByAction("complete");
                        });

                        obj.Event<OrderSubmittedEvent>(evt => evt.Description("Emitted when an order is submitted."));

                        obj.Action("receive")
                            .Description("Receives an incoming draft order.")
                            .Requires(x => x.Stage == 0)
                            .Ensures(x => x.Stage == 1)
                            .Modifies(x => x.Stage)
                            .RequiresAuthority("operator")
                            .CompensatedBy("unreceive");

                        obj.Action("unreceive")
                            .Description("Reverts a received order back to draft.")
                            .Requires(x => x.Stage == 1)
                            .Ensures(x => x.Stage == 0)
                            .Modifies(x => x.Stage)
                            .RequiresAuthority("operator");

                        obj.Action("complete")
                            .Description("Completes a received order.")
                            .Requires(x => x.Stage == 1)
                            .Ensures(x => x.Stage == 2)
                            .Modifies(x => x.Stage)
                            .RequiresAuthority("operator");

                        obj.Action("fulfill")
                            .Description("Fulfills an order end-to-end.")
                            .Requires(x => x.Stage == 0)
                            .Ensures(x => x.Stage == 2)
                            .Modifies(x => x.Stage)
                            .RequiresAuthority("operator")
                            .BoundToWorkflow("fulfill-order");
                    });
                }
            }

            public static class ComposedOrderContracts
            {
                public static CompositeActionContract BuildPipeline()
                {
                    var subject = new ActionSubject("orders", "Order");
                    var lattice = new AuthorityLattice([], []);
                    var stage = new PredicatePropertyReference("Stage", PredicateScalarKind.Integer);
                    var first = new ActionDescriptor(subject, "stage-one", "Stage one")
                    {
                        Preconditions = [new ActionPrecondition(ActionPredicate.Property(stage, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(0)), "Stage == 0")],
                        Ensures = [new ActionGuarantee(ActionPredicate.Property(stage, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(1)))],
                        TouchedResources = [ActionResource.Property("Stage")],
                    };
                    var second = new ActionDescriptor(subject, "stage-two", "Stage two")
                    {
                        Preconditions = [new ActionPrecondition(ActionPredicate.Property(stage, PredicateComparisonOperator.GreaterThanOrEqual, PredicateLiteral.Integer(1)), "Stage >= 1")],
                        Ensures = [new ActionGuarantee(ActionPredicate.Property(stage, PredicateComparisonOperator.Equal, PredicateLiteral.Integer(2)))],
                        TouchedResources = [ActionResource.Property("Stage")],
                    };
                    return ActionCalculus.Sequential(lattice, first, second);
                }
            }

            [WorkflowState]
            public sealed record OrderFlowState : IWorkflowState
            {
                public Guid WorkflowId { get; init; }
            }

            public abstract class OrderStepBase : IWorkflowStep<OrderFlowState>
            {
                public Task<StepResult<OrderFlowState>> ExecuteAsync(
                    OrderFlowState state,
                    StepContext context,
                    CancellationToken cancellationToken) =>
                    Task.FromResult(StepResult<OrderFlowState>.FromState(state));
            }

            public sealed class ReceiveStep : OrderStepBase { }

            public sealed class CompleteStep : OrderStepBase { }

            [Workflow("fulfill-order")]
            public static partial class FulfillOrderWorkflow
            {
                public static StepPlan<OrderFlowState> Plan => new()
                {
                    Steps =
                    [
                        new RunStep<OrderFlowState, ReceiveStep>
                        {
                            Options = new() { Action = new WorkflowActionReference("orders", "Order", "receive") },
                        },
                        new RunStep<OrderFlowState, CompleteStep>
                        {
                            Options = new() { Action = new WorkflowActionReference("orders", "Order", "complete") },
                        },
                    ],
                };
            }
            """;
    }
}
