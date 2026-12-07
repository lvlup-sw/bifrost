// =============================================================================
// <copyright file="IncrementalGeneratorCachingBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Reflection;
using System.Reflection.PortableExecutable;
using System.Runtime.Loader;
using System.Text;

using BenchmarkDotNet.Attributes;

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Text;

using Strategos.Abstractions;
using Strategos.Ontology;
using Strategos.Services;

namespace Strategos.Benchmarks.Subsystems.Compilation;

/// <summary>
/// Measures Roslyn <see cref="CSharpGeneratorDriver"/> incremental step caching latency and allocations
/// across unrelated method-body edits in full-stack Strategos compilations combining <c>[Workflow]</c>,
/// <c>[WorkflowState]</c>, <c>.workflow.json</c> imports, <c>[Service]</c> declarations, and
/// <c>DomainOntology</c> action-refinement proofs.
/// </summary>
[MemoryDiagnoser]
public class IncrementalGeneratorCachingBenchmarks
{
    private const string WorkflowGeneratorTypeName = "Strategos.Generators.WorkflowIncrementalGenerator";
    private const string StateReducerGeneratorTypeName = "Strategos.Generators.StateReducerIncrementalGenerator";

    private const string CoreDeclarationsSource = """
        using System;
        using System.Collections.Generic;
        using System.Collections.Immutable;
        using System.Globalization;
        using System.Threading;
        using System.Threading.Tasks;
        using Strategos.Abstractions;
        using Strategos.Attributes;
        using Strategos.Builders;
        using Strategos.Definitions;
        using Strategos.Ontology;
        using Strategos.Ontology.Builder;
        using Strategos.Ontology.Descriptors;
        using Strategos.Services;
        using Strategos.Services.Routes;
        using Strategos.Steps;

        namespace BenchmarkIncrementalSuite;

        public sealed class OrderAggregate
        {
            public int Stage { get; set; }
            public int Verified { get; set; }
        }

        [WorkflowState]
        public sealed partial record OrderWorkflowState : IWorkflowState
        {
            public Guid WorkflowId { get; init; }
            public int StepCount { get; init; }
            [Append]
            public IReadOnlyList<string> AuditTrail { get; init; } = [];
            [Merge]
            public IReadOnlyDictionary<string, int> Metrics { get; init; } = ImmutableDictionary<string, int>.Empty;
        }

        public sealed class ReceiveOrderStep : IWorkflowStep<OrderWorkflowState>
        {
            public Task<StepResult<OrderWorkflowState>> ExecuteAsync(
                OrderWorkflowState state,
                StepContext context,
                CancellationToken cancellationToken) =>
                Task.FromResult(StepResult<OrderWorkflowState>.FromState(state with { StepCount = state.StepCount + 1 }));
        }

        public sealed class SettleOrderStep : IWorkflowStep<OrderWorkflowState>
        {
            public Task<StepResult<OrderWorkflowState>> ExecuteAsync(
                OrderWorkflowState state,
                StepContext context,
                CancellationToken cancellationToken) =>
                Task.FromResult(StepResult<OrderWorkflowState>.FromState(state with { StepCount = state.StepCount + 1 }));
        }

        public sealed class ImportedPrepareStep : IWorkflowStep<OrderWorkflowState>
        {
            public Task<StepResult<OrderWorkflowState>> ExecuteAsync(
                OrderWorkflowState state,
                StepContext context,
                CancellationToken cancellationToken) =>
                Task.FromResult(StepResult<OrderWorkflowState>.FromState(state with { StepCount = state.StepCount + 1 }));
        }

        public sealed class ImportedGateStep : IWorkflowStep<OrderWorkflowState>
        {
            public Task<StepResult<OrderWorkflowState>> ExecuteAsync(
                OrderWorkflowState state,
                StepContext context,
                CancellationToken cancellationToken) =>
                Task.FromResult(StepResult<OrderWorkflowState>.FromState(state with { StepCount = state.StepCount + 1 }));
        }

        public sealed class ImportedCompleteStep : IWorkflowStep<OrderWorkflowState>
        {
            public Task<StepResult<OrderWorkflowState>> ExecuteAsync(
                OrderWorkflowState state,
                StepContext context,
                CancellationToken cancellationToken) =>
                Task.FromResult(StepResult<OrderWorkflowState>.FromState(state with { StepCount = state.StepCount + 1 }));
        }

        internal static class BenchmarkServiceBindings
        {
            [Binding("bench.tenant")]
            public static string Tenant(int value) => value.ToString(CultureInfo.InvariantCulture);

            [Binding("bench.group")]
            public static string Group(string value) => value;

            [Binding("bench.input")]
            public static int Input(ScheduleOccurrence occurrence) => occurrence.OccursAt.Day;
        }

        [Service("benchmark-order-service")]
        internal static partial class BenchmarkOrderServiceCatalog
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
                Tenant = new PoolKeySelector<int>("bench.request", BenchmarkServiceBindings.Tenant),
                FairnessKey = new PoolKeySelector<string>("bench.scope", BenchmarkServiceBindings.Group),
            };

            public static Job<int, string> DispatchOrder { get; } = new("dispatch-order", 1, "bench.request", "bench.result")
            {
                Pool = Work,
                HandlerKey = "bench.dispatch",
                Recovery = JobRecovery.Idempotent,
                ReceiptRetention = TimeSpan.FromDays(1),
                StandaloneRetry = new(3, TimeSpan.FromSeconds(2)),
            };

            public static Schedule<int> Sweep { get; } = new("sweep", 1)
            {
                Job = DispatchOrder,
                Cadence = CadenceDefinition.Every(TimeSpan.FromMinutes(5)),
                Missed = MissedOccurrencePolicy.Coalesce,
                Input = BenchmarkServiceBindings.Input,
            };
        }
        """;

    private const string PlainWorkflowSource = """
        using Strategos.Attributes;
        using Strategos.Steps.Declarations;

        namespace BenchmarkIncrementalSuite;

        [Workflow("bench-plain-order")]
        public static partial class BenchPlainOrderWorkflow
        {
            public static StepPlan<OrderWorkflowState> Plan { get; } = new()
            {
                Steps =
                [
                    new RunStep<OrderWorkflowState, ReceiveOrderStep>(),
                    new RunStep<OrderWorkflowState, SettleOrderStep>(),
                ],
            };
        }
        """;

    private const string OntologyBoundWorkflowSource = """
        using Strategos.Attributes;
        using Strategos.Definitions;
        using Strategos.Ontology;
        using Strategos.Ontology.Builder;
        using Strategos.Ontology.Descriptors;
        using Strategos.Steps.Declarations;

        namespace BenchmarkIncrementalSuite;

        public sealed class BenchmarkOrdersOntology : DomainOntology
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
                        .BoundToWorkflow("bench-bound-order");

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

        [Workflow("bench-bound-order")]
        public static partial class BenchBoundOrderWorkflow
        {
            public static StepPlan<OrderWorkflowState> Plan { get; } = new()
            {
                Steps =
                [
                    new RunStep<OrderWorkflowState, ReceiveOrderStep>
                    {
                        Options = new() { Action = new WorkflowActionReference("orders", "Order", "receive") },
                    },
                    new RunStep<OrderWorkflowState, SettleOrderStep>
                    {
                        Options = new() { Action = new WorkflowActionReference("orders", "Order", "settle") },
                    },
                ],
            };
        }
        """;

    private const string ImportedWorkflowJson = """
        {
          "schemaVersion": "1.0",
          "name": "bench-imported-gate",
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

    private const int EditRingSize = 256;

    private SyntaxTree[] _editTreeRing = null!;

    private GeneratorDriver _serviceJsonDriver = null!;
    private CSharpCompilation _serviceJsonRollingCompilation = null!;
    private SyntaxTree _serviceJsonCurrentEditTree = null!;
    private int _serviceJsonRingIndex;

    private GeneratorDriver _fullStackOntologyDriver = null!;
    private CSharpCompilation _fullStackRollingCompilation = null!;
    private SyntaxTree _fullStackCurrentEditTree = null!;
    private int _fullStackRingIndex;

    /// <summary>
    /// Initializes warm <see cref="GeneratorDriver"/> pipelines and a pre-parsed ring of unrelated
    /// method-body <see cref="SyntaxTree"/> edits so each benchmark iteration produces a fresh
    /// <see cref="CSharpCompilation"/> via <see cref="Compilation.ReplaceSyntaxTree"/>.
    /// </summary>
    [GlobalSetup]
    public void Setup()
    {
        var parseOptions = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var references = LoadManagedReferences();
        var generators = LoadGenerators();
        var additionalTexts = ImmutableArray.Create<AdditionalText>(
            new InMemoryAdditionalText("Workflows/bench-imported-gate.workflow.json", ImportedWorkflowJson));

        var backgroundTrees = BuildBackgroundTrees(parseOptions, 24);
        _editTreeRing = BuildEditTreeRing(parseOptions, EditRingSize);
        var initialEditTree = _editTreeRing[0];

        var coreTree = CSharpSyntaxTree.ParseText(CoreDeclarationsSource, parseOptions, path: "CoreDeclarations.cs");
        var plainWorkflowTree = CSharpSyntaxTree.ParseText(PlainWorkflowSource, parseOptions, path: "PlainWorkflow.cs");
        var ontologyWorkflowTree = CSharpSyntaxTree.ParseText(OntologyBoundWorkflowSource, parseOptions, path: "OntologyWorkflow.cs");

        _serviceJsonRollingCompilation = CSharpCompilation.Create(
            assemblyName: "BenchmarkServiceJsonSuite",
            syntaxTrees: [coreTree, plainWorkflowTree, .. backgroundTrees, initialEditTree],
            references: references,
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));
        _serviceJsonCurrentEditTree = initialEditTree;
        _serviceJsonRingIndex = 0;

        _serviceJsonDriver = CSharpGeneratorDriver.Create(
            generators: generators,
            additionalTexts: additionalTexts,
            parseOptions: parseOptions);
        _serviceJsonDriver = _serviceJsonDriver.RunGenerators(_serviceJsonRollingCompilation);
        VerifyInitialRun(_serviceJsonDriver.GetRunResult(), "ServiceJson");

        _fullStackRollingCompilation = CSharpCompilation.Create(
            assemblyName: "BenchmarkFullStackOntologySuite",
            syntaxTrees: [coreTree, ontologyWorkflowTree, .. backgroundTrees, initialEditTree],
            references: references,
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));
        _fullStackCurrentEditTree = initialEditTree;
        _fullStackRingIndex = 0;

        _fullStackOntologyDriver = CSharpGeneratorDriver.Create(
            generators: generators,
            additionalTexts: additionalTexts,
            parseOptions: parseOptions);
        _fullStackOntologyDriver = _fullStackOntologyDriver.RunGenerators(_fullStackRollingCompilation);
        VerifyInitialRun(_fullStackOntologyDriver.GetRunResult(), "FullStackOntology");
    }

    /// <summary>
    /// Runs an incremental compilation pass on a fresh <see cref="CSharpCompilation"/> produced by
    /// <see cref="Compilation.ReplaceSyntaxTree"/> following an unrelated C# method-body edit in a
    /// project containing <c>[Workflow]</c>, <c>[WorkflowState]</c>, <c>.workflow.json</c>, and <c>[Service]</c>.
    /// </summary>
    /// <returns>The generated syntax tree count from the incremental pass.</returns>
    [Benchmark]
    public int IncrementalEdit_WorkflowStateJsonAndService()
    {
        _serviceJsonRingIndex = (_serviceJsonRingIndex + 1) & (EditRingSize - 1);
        var nextTree = _editTreeRing[_serviceJsonRingIndex];
        _serviceJsonRollingCompilation = _serviceJsonRollingCompilation.ReplaceSyntaxTree(
            _serviceJsonCurrentEditTree,
            nextTree);
        _serviceJsonCurrentEditTree = nextTree;
        _serviceJsonDriver = _serviceJsonDriver.RunGenerators(_serviceJsonRollingCompilation);
        return _serviceJsonDriver.GetRunResult().GeneratedTrees.Length;
    }

    /// <summary>
    /// Runs an incremental compilation pass on a fresh <see cref="CSharpCompilation"/> produced by
    /// <see cref="Compilation.ReplaceSyntaxTree"/> following an unrelated C# method-body edit in a
    /// full-stack project containing <c>[Workflow]</c>, <c>[WorkflowState]</c>, <c>.workflow.json</c>,
    /// <c>[Service]</c>, and <c>DomainOntology</c> action-refinement proofs.
    /// </summary>
    /// <returns>The generated syntax tree count from the incremental pass.</returns>
    [Benchmark]
    public int IncrementalEdit_FullStackWithOntologyProof()
    {
        _fullStackRingIndex = (_fullStackRingIndex + 1) & (EditRingSize - 1);
        var nextTree = _editTreeRing[_fullStackRingIndex];
        _fullStackRollingCompilation = _fullStackRollingCompilation.ReplaceSyntaxTree(
            _fullStackCurrentEditTree,
            nextTree);
        _fullStackCurrentEditTree = nextTree;
        _fullStackOntologyDriver = _fullStackOntologyDriver.RunGenerators(_fullStackRollingCompilation);
        return _fullStackOntologyDriver.GetRunResult().GeneratedTrees.Length;
    }

    private static SyntaxTree[] BuildEditTreeRing(CSharpParseOptions parseOptions, int ringSize)
    {
        var ring = new SyntaxTree[ringSize];
        for (var i = 0; i < ringSize; i++)
        {
            var factor = (17 + (i * 2)).ToString(CultureInfo.InvariantCulture);
            var bias = (i + 3).ToString(CultureInfo.InvariantCulture);
            var source =
                "namespace BenchmarkIncrementalSuite;\n"
                + "public static class UnrelatedPricingCalculator\n"
                + "{\n"
                + "    public static int Calculate(int units) => (units * " + factor + ") + " + bias + ";\n"
                + "}\n";
            ring[i] = CSharpSyntaxTree.ParseText(source, parseOptions, path: "Services/UnrelatedPricingCalculator.cs");
        }

        return ring;
    }

    private static void VerifyInitialRun(GeneratorDriverRunResult result, string label)
    {
        var errors = result.Diagnostics
            .Where(static d => d.Severity == DiagnosticSeverity.Error || d.Id == "CS8785")
            .ToArray();
        if (errors.Length > 0)
        {
            throw new InvalidOperationException(
                $"Generator benchmark fixture '{label}' produced errors: "
                + string.Join("; ", errors.Select(static d => d.ToString())));
        }

        if (result.GeneratedTrees.Length < 10)
        {
            var allDiags = string.Join("; ", result.Diagnostics.Select(static d => d.ToString()));
            throw new InvalidOperationException(
                $"Generator benchmark fixture '{label}' emitted too few trees ({result.GeneratedTrees.Length}). Diagnostics: {allDiags}");
        }
    }

    private static SyntaxTree[] BuildBackgroundTrees(CSharpParseOptions parseOptions, int count)
    {
        var trees = new SyntaxTree[count];
        for (var i = 0; i < count; i++)
        {
            var idx = i.ToString(CultureInfo.InvariantCulture);
            var text = $$"""
                using System;
                using System.Collections.Generic;

                namespace BenchmarkIncrementalSuite.Domain{{idx}};

                public sealed record ProjectionDto{{idx}}(Guid Id, string Label, decimal Amount);

                public sealed class DomainService{{idx}}
                {
                    public ProjectionDto{{idx}} Transform(ProjectionDto{{idx}} input, int multiplier) =>
                        input with { Amount = input.Amount * multiplier };

                    public IReadOnlyList<string> Describe(ProjectionDto{{idx}} input) =>
                        [input.Id.ToString("N"), input.Label];
                }
                """;
            trees[i] = CSharpSyntaxTree.ParseText(text, parseOptions, path: $"Domain/DomainService{idx}.cs");
        }

        return trees;
    }

    private static ImmutableArray<ISourceGenerator> LoadGenerators()
    {
        var generatorPath = ResolveGeneratorAssemblyPath();
        var generatorDir = Path.GetDirectoryName(generatorPath)!;
        var loadContext = new IsolatedGeneratorLoadContext(generatorDir);
        var assembly = loadContext.LoadFromAssemblyPath(generatorPath);

        var wfType = assembly.GetType(WorkflowGeneratorTypeName, throwOnError: true)!;
        var srType = assembly.GetType(StateReducerGeneratorTypeName, throwOnError: true)!;

        var wfGen = ((IIncrementalGenerator)Activator.CreateInstance(wfType)!).AsSourceGenerator();
        var srGen = ((IIncrementalGenerator)Activator.CreateInstance(srType)!).AsSourceGenerator();
        return [wfGen, srGen];
    }

    private static List<MetadataReference> LoadManagedReferences()
    {
        var references = new List<MetadataReference>();
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        if (AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") is string tpa)
        {
            foreach (var path in tpa.Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries))
            {
                TryAddReference(path, seen, references);
            }
        }

        TryAddReference(typeof(IWorkflowState).Assembly.Location, seen, references);
        TryAddReference(typeof(DomainOntology).Assembly.Location, seen, references);
        TryAddReference(typeof(ServiceDefinition).Assembly.Location, seen, references);

        foreach (var path in Directory.EnumerateFiles(AppContext.BaseDirectory, "*.dll"))
        {
            TryAddReference(path, seen, references);
        }

        return references;
    }

    private static void TryAddReference(string? path, HashSet<string> seen, List<MetadataReference> references)
    {
        if (string.IsNullOrEmpty(path) || !File.Exists(path) || !seen.Add(path))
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

    private static string ResolveGeneratorAssemblyPath()
    {
        foreach (var root in new[] { AppContext.BaseDirectory, Environment.CurrentDirectory })
        {
            var directory = new DirectoryInfo(root);
            while (directory is not null)
            {
                var releaseCandidate = Path.Combine(
                    directory.FullName,
                    "src",
                    "Bifrost.Generators",
                    "bin",
                    "Release",
                    "netstandard2.0",
                    "Strategos.Generators.dll");
                if (File.Exists(releaseCandidate))
                {
                    return releaseCandidate;
                }

                var debugCandidate = Path.Combine(
                    directory.FullName,
                    "src",
                    "Bifrost.Generators",
                    "bin",
                    "Debug",
                    "netstandard2.0",
                    "Strategos.Generators.dll");
                if (File.Exists(debugCandidate))
                {
                    return debugCandidate;
                }

                directory = directory.Parent;
            }
        }

        throw new FileNotFoundException(
            "Could not locate Strategos.Generators.dll under src/Bifrost.Generators/bin/{Release,Debug}/netstandard2.0.");
    }

    private sealed class InMemoryAdditionalText(string path, string content) : AdditionalText
    {
        private readonly SourceText _sourceText = SourceText.From(content, Encoding.UTF8);

        public override string Path { get; } = path;

        public override SourceText GetText(CancellationToken cancellationToken = default) => _sourceText;
    }

    private sealed class IsolatedGeneratorLoadContext(string baseDirectory)
        : AssemblyLoadContext(nameof(IsolatedGeneratorLoadContext), isCollectible: false)
    {
        protected override Assembly? Load(AssemblyName assemblyName)
        {
            if (assemblyName.Name is null)
            {
                return null;
            }

            foreach (var loaded in Default.Assemblies)
            {
                if (string.Equals(loaded.GetName().Name, assemblyName.Name, StringComparison.OrdinalIgnoreCase))
                {
                    return loaded;
                }
            }

            try
            {
                return Default.LoadFromAssemblyName(assemblyName);
            }
            catch (FileNotFoundException)
            {
                var candidatePath = Path.Combine(baseDirectory, assemblyName.Name + ".dll");
                return File.Exists(candidatePath) ? LoadFromAssemblyPath(candidatePath) : null;
            }
        }
    }
}
