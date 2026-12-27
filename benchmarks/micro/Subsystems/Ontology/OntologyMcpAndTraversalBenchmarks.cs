// =============================================================================
// <copyright file="OntologyMcpAndTraversalBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.Loader;

using BenchmarkDotNet.Attributes;

using Microsoft.Extensions.Logging.Abstractions;

using Bifrost.Ontology;
using Bifrost.Ontology.Actions;
using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Events;
using Bifrost.Ontology.ObjectSets;
using Bifrost.Ontology.Query;
using Bifrost.Ontology.Retrieval;

namespace Bifrost.Benchmarks.Subsystems.ActionProofs;

/// <summary>
/// Measures Plane 4 ontology graph construction, in-memory association traversal,
/// hybrid retrieval coordination, and MCP 2026-07-28 tool discovery and execution hot paths.
/// </summary>
[MemoryDiagnoser]
public class OntologyMcpAndTraversalBenchmarks
{
    private const int SeededNodeCount = 64;
    private const int EdgesPerAnchor = 64;

    private OntologyGraph graph = null!;
    private InMemoryObjectSetProvider provider = null!;
    private ObjectSetExpression chainedTraversal = null!;
    private DesignIntent validationIntent = null!;
    private Func<object> discoverTools = null!;
    private Func<string, string?, object> exploreSchema = null!;
    private Func<Task<object>> traverseWithEdgeFilter = null!;
    private Func<Task<object>> queryHybridRrf = null!;
    private Func<DesignIntent, object> validateIntent = null!;
    private BenchmarkOntologySource deltaSource = null!;

    /// <summary>Builds the benchmark ontology graph, seeded provider, and compiled MCP tool delegates.</summary>
    [GlobalSetup]
    public async Task SetupAsync()
    {
        deltaSource = new BenchmarkOntologySource(24);
        graph = await BuildGraphAsync(deltaSource);
        provider = new InMemoryObjectSetProvider(graph, new FixedEmbeddingProvider());

        for (var i = 0; i <= SeededNodeCount; i++)
        {
            var id = $"node-{i:D4}";
            provider.Seed(new BenchNode(id, $"Document {i} alpha beta", [0.6f, 0.8f, 0.0f, 0.0f]), $"Document {i} alpha beta", nameof(BenchNode));
        }

        IObjectSetWriter writer = provider;
        for (var i = 1; i <= EdgesPerAnchor; i++)
        {
            var targetId = $"node-{i:D4}";
            var status = (i & 1) == 0 ? "active" : "archived";
            var weight = (i % 8) + 1;
            await writer.RelateAsync(
                new RelateRequest { SourceDescriptor = nameof(BenchNode), SourceId = "node-0000", LinkName = "related", TargetDescriptor = nameof(BenchNode), TargetId = targetId },
                "BenchEdge",
                new BenchEdge($"edge-{i:D4}", status, "tier-a", weight));
        }

        var root = new RootExpression(typeof(BenchNode), nameof(BenchNode));
        var anchored = new FilterExpression(root, (BenchNode n) => n.Id == "node-0000");
        var edgeHop = new TraverseLinkExpression(anchored, "related", typeof(BenchEdge), "BenchEdge");
        var edgeFiltered = new FilterExpression(edgeHop, (BenchEdge e) => e.Status == "active");
        chainedTraversal = new TraverseLinkExpression(edgeFiltered, "To", typeof(BenchNode), nameof(BenchNode));

        var targetNodeRef = new OntologyNodeRef { Domain = "bench", ObjectTypeName = nameof(BenchNode), Key = "node-0000" };
        validationIntent = new DesignIntent(
            AffectedNodes: [targetNodeRef],
            Actions:
            [
                new ProposedAction(
                    "approve",
                    targetNodeRef,
                    new Dictionary<string, object?>(StringComparer.Ordinal) { ["Score"] = 10 }),
            ],
            KnownProperties: null);

        BindMcpToolDelegates();
    }

    /// <summary>Builds and validates a multi-domain ontology graph including ingested source deltas.</summary>
    [Benchmark]
    public Task<OntologyGraph> BuildOntologyGraphAsync() => BuildGraphAsync(deltaSource);

    /// <summary>Executes an instance-anchored reified association traversal on InMemoryObjectSetProvider.</summary>
    [Benchmark]
    public Task<ObjectSetResult<BenchNode>> InMemoryTraverseAssociation() =>
        provider.ExecuteAsync<BenchNode>(chainedTraversal);

    /// <summary>Discovers MCP 2026-07-28 tool descriptors, JSON output schemas, and action semantic summaries.</summary>
    [Benchmark]
    public object McpToolDiscovery() => discoverTools();

    /// <summary>Explores ontology object types and reified association schemas via OntologyExploreTool.</summary>
    [Benchmark]
    public object McpExploreObjectTypes() => exploreSchema("objectTypes", null);

    /// <summary>Traverses 64 reified association edges with edge-attribute filtering and projection via OntologyTraverseTool.</summary>
    [Benchmark]
    public Task<object> McpTraverseWithEdgeFilter() => traverseWithEdgeFilter();

    /// <summary>Executes a hybrid dense + sparse RRF semantic query via OntologyQueryTool.</summary>
    [Benchmark]
    public Task<object> McpQueryHybridRrf() => queryHybridRrf();

    /// <summary>Validates a design intent against action constraints, blast radius, and pattern detectors.</summary>
    [Benchmark]
    public object McpValidateIntent() => validateIntent(validationIntent);

    private static Task<OntologyGraph> BuildGraphAsync(IOntologySource source)
    {
        var builder = new OntologyGraphBuilder();
        builder.AddDomain<BenchDomainOntology>();
        builder.AddSources([source]);
        return builder.BuildAsync();
    }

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

    private void BindMcpToolDelegates()
    {
        var repoRoot = LocateRepositoryRoot();
        var mcpDllPath = Path.Combine(repoRoot, "src", "Bifrost.Ontology.MCP", "bin", "Release", "net10.0", "Bifrost.Ontology.MCP.dll");
        if (!File.Exists(mcpDllPath))
        {
            throw new FileNotFoundException(
                $"Release assembly 'Bifrost.Ontology.MCP.dll' was not found at '{mcpDllPath}'. Build 'src/Bifrost.Ontology.MCP' with -c Release first.",
                mcpDllPath);
        }

        var mcpAssembly = AssemblyLoadContext.Default.LoadFromAssemblyPath(mcpDllPath);
        var debuggable = mcpAssembly.GetCustomAttribute<DebuggableAttribute>();
        if (debuggable is { IsJITOptimizerDisabled: true })
        {
            throw new InvalidOperationException($"Assembly '{mcpDllPath}' must be built in Release mode.");
        }

        var discoveryType = mcpAssembly.GetType("Bifrost.Ontology.MCP.OntologyToolDiscovery", throwOnError: true)!;
        var discoveryCtor = discoveryType.GetConstructor([typeof(OntologyGraph)])!;
        var discoverMethod = discoveryType.GetMethod("Discover", BindingFlags.Public | BindingFlags.Instance)!;
        var graphParam = Expression.Parameter(typeof(OntologyGraph), "g");
        var discoverCall = Expression.Convert(Expression.Call(Expression.New(discoveryCtor, graphParam), discoverMethod), typeof(object));
        var compiledDiscover = Expression.Lambda<Func<OntologyGraph, object>>(discoverCall, graphParam).Compile();
        var graphRef = graph;
        discoverTools = () => compiledDiscover(graphRef);

        var exploreType = mcpAssembly.GetType("Bifrost.Ontology.MCP.OntologyExploreTool", throwOnError: true)!;
        var exploreInstance = Activator.CreateInstance(exploreType, graph)!;
        var exploreMethod = exploreType.GetMethod("Explore", BindingFlags.Public | BindingFlags.Instance)!;
        var scopeParam = Expression.Parameter(typeof(string), "scope");
        var domainParam = Expression.Parameter(typeof(string), "domain");
        var exploreCall = Expression.Convert(
            Expression.Call(
                Expression.Constant(exploreInstance, exploreType),
                exploreMethod,
                scopeParam,
                domainParam,
                Expression.Constant(null, typeof(string)),
                Expression.Constant(null, typeof(string)),
                Expression.Constant(2)),
            typeof(object));
        exploreSchema = Expression.Lambda<Func<string, string?, object>>(exploreCall, scopeParam, domainParam).Compile();

        var traverseType = mcpAssembly.GetType("Bifrost.Ontology.MCP.OntologyTraverseTool", throwOnError: true)!;
        var traverseInstance = Activator.CreateInstance(traverseType, graph, provider)!;
        var directionType = mcpAssembly.GetType("Bifrost.Ontology.MCP.TraversalDirection", throwOnError: true)!;
        var toDestination = Enum.Parse(directionType, "ToDestination");
        var requestType = mcpAssembly.GetType("Bifrost.Ontology.MCP.TraversalRequest", throwOnError: true)!;
        var edgeFilter = (IReadOnlyDictionary<string, string>)new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["Status"] = "active",
            ["Tier"] = "tier-a",
        };
        var traversalRequest = Activator.CreateInstance(
            requestType,
            nameof(BenchNode),
            "node-0000",
            "related",
            toDestination,
            1,
            "bench",
            edgeFilter,
            null)!;
        var traverseMethod = traverseType.GetMethod("TraverseAsync", BindingFlags.Public | BindingFlags.Instance, [requestType, typeof(CancellationToken)])!;
        var traverseResultProp = traverseMethod.ReturnType.GetProperty("Result")!;
        var traverseCall = Expression.Call(
            Expression.Constant(traverseInstance, traverseType),
            traverseMethod,
            Expression.Constant(traversalRequest, requestType),
            Expression.Constant(CancellationToken.None));
        var compiledTraverse = Expression.Lambda<Func<Task>>(traverseCall).Compile();
        var taskParam = Expression.Parameter(typeof(Task), "t");
        var compiledTraverseResult = Expression.Lambda<Func<Task, object>>(
            Expression.Convert(Expression.Property(Expression.Convert(taskParam, traverseMethod.ReturnType), traverseResultProp), typeof(object)),
            taskParam).Compile();
        traverseWithEdgeFilter = async () =>
        {
            var task = compiledTraverse();
            await task;
            return compiledTraverseResult(task);
        };

        var queryToolType = mcpAssembly.GetType("Bifrost.Ontology.MCP.OntologyQueryTool", throwOnError: true)!;
        var loggerType = typeof(NullLogger<>).MakeGenericType(queryToolType);
        var nullLogger = loggerType.GetField("Instance", BindingFlags.Public | BindingFlags.Static)!.GetValue(null)!;
        var queryInstance = Activator.CreateInstance(
            queryToolType,
            graph,
            provider,
            EmptyEventStreamProvider.Instance,
            nullLogger,
            new FixedKeywordSearchProvider())!;
        var queryMethod = queryToolType
            .GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Single(m => m.Name == "QueryAsync" && m.GetParameters().Length == 12);
        var queryResultProp = queryMethod.ReturnType.GetProperty("Result")!;
        var hybridOptions = new HybridQueryOptions { FusionMethod = FusionMethod.Reciprocal, DenseTopK = 32, SparseTopK = 32 };
        var queryCall = Expression.Call(
            Expression.Constant(queryInstance, queryToolType),
            queryMethod,
            Expression.Constant(nameof(BenchNode)),
            Expression.Constant("bench", typeof(string)),
            Expression.Constant(null, typeof(string)),
            Expression.Constant(null, typeof(string)),
            Expression.Constant(null, typeof(string)),
            Expression.Constant(null, typeof(string)),
            Expression.Constant("alpha beta", typeof(string)),
            Expression.Constant(10),
            Expression.Constant(0.1),
            Expression.Constant(null, typeof(string)),
            Expression.Constant(hybridOptions, typeof(HybridQueryOptions)),
            Expression.Constant(CancellationToken.None));
        var compiledQuery = Expression.Lambda<Func<Task>>(queryCall).Compile();
        var qTaskParam = Expression.Parameter(typeof(Task), "qt");
        var compiledQueryResult = Expression.Lambda<Func<Task, object>>(
            Expression.Convert(Expression.Property(Expression.Convert(qTaskParam, queryMethod.ReturnType), queryResultProp), typeof(object)),
            qTaskParam).Compile();
        queryHybridRrf = async () =>
        {
            var task = compiledQuery();
            await task;
            return compiledQueryResult(task);
        };

        var queryService = CreateOntologyQueryService(graph);
        var validateType = mcpAssembly.GetType("Bifrost.Ontology.MCP.OntologyValidateTool", throwOnError: true)!;
        var validateInstance = Activator.CreateInstance(validateType, queryService, null)!;
        var validateMethod = validateType.GetMethod("Validate", BindingFlags.Public | BindingFlags.Instance)!;
        var intentParam = Expression.Parameter(typeof(DesignIntent), "intent");
        var validateCall = Expression.Convert(
            Expression.Call(Expression.Constant(validateInstance, validateType), validateMethod, intentParam),
            typeof(object));
        validateIntent = Expression.Lambda<Func<DesignIntent, object>>(validateCall, intentParam).Compile();
    }

    private static IOntologyQuery CreateOntologyQueryService(OntologyGraph ontologyGraph)
    {
        var queryServiceType = typeof(OntologyGraph).Assembly.GetType("Bifrost.Ontology.Query.OntologyQueryService", throwOnError: true)!;
        return (IOntologyQuery)Activator.CreateInstance(queryServiceType, ontologyGraph)!;
    }

    /// <summary>Benchmark domain entity with vector search support.</summary>
    public sealed class BenchNode : ISearchable
    {
        /// <summary>Initializes a new instance of the <see cref="BenchNode"/> class.</summary>
        public BenchNode(string id, string title, float[] embedding)
        {
            Id = id;
            Title = title;
            Embedding = embedding;
        }

        /// <summary>Gets the node identifier.</summary>
        public string Id { get; }

        /// <summary>Gets the node title.</summary>
        public string Title { get; }

        /// <summary>Gets the node score.</summary>
        public int Score { get; init; } = 10;

        /// <summary>Gets the node embedding vector.</summary>
        public float[] Embedding { get; }
    }

    /// <summary>Benchmark reified association edge carrying multiple edge attributes.</summary>
    public sealed class BenchEdge
    {
        /// <summary>Initializes a new instance of the <see cref="BenchEdge"/> class.</summary>
        public BenchEdge(string id, string status, string tier, int weight)
        {
            Id = id;
            Status = status;
            Tier = tier;
            Weight = weight;
        }

        /// <summary>Gets the edge identifier.</summary>
        public string Id { get; }

        /// <summary>Gets or sets the origin endpoint.</summary>
        public BenchNode From { get; set; } = null!;

        /// <summary>Gets or sets the destination endpoint.</summary>
        public BenchNode To { get; set; } = null!;

        /// <summary>Gets the edge status attribute.</summary>
        public string Status { get; }

        /// <summary>Gets the edge tier attribute.</summary>
        public string Tier { get; }

        /// <summary>Gets the edge weight attribute.</summary>
        public int Weight { get; }
    }

    private sealed class BenchDomainOntology : DomainOntology
    {
        public override string DomainName => "bench";

        protected override void Define(IOntologyBuilder builder)
        {
            builder.AuthorityAxis("access", "viewer", "operator");
            builder.Authority("operator").At("access", "operator");

            builder.Object<BenchNode>(nameof(BenchNode), obj =>
            {
                obj.Key(x => x.Id);
                obj.Property(x => x.Title).Required();
                obj.Property(x => x.Score);
                obj.Property(x => x.Embedding).Vector(4);
                obj.HasMany<BenchNode>("related");

                for (var a = 0; a < 8; a++)
                {
                    var actionName = a == 0 ? "approve" : $"action-{a}";
                    obj.Action(actionName)
                        .Description($"Executes {actionName} on benchmark node.")
                        .Requires(x => x.Score >= 0)
                        .Ensures(x => x.Score >= 1)
                        .Modifies(x => x.Score)
                        .RequiresAuthority("operator");
                }
            });

            builder.Association<BenchEdge>("BenchEdge", assoc =>
            {
                assoc.Key(e => e.Id);
                assoc.Between(e => e.From).And(e => e.To);
                assoc.Property(e => e.Status).Required();
                assoc.Property(e => e.Tier).Required();
                assoc.Property(e => e.Weight);
            });
        }
    }

    private sealed class BenchmarkOntologySource(int ingestedCount) : IOntologySource
    {
        public string SourceId => "bench-scip";

        public async IAsyncEnumerable<OntologyDelta> LoadAsync(
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.CompletedTask;
            var now = DateTimeOffset.UnixEpoch;
            for (var i = 0; i < ingestedCount; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var typeName = $"IngestedType{i:D2}";
                var descriptor = new ObjectTypeDescriptor
                {
                    Name = typeName,
                    DomainName = "ingested",
                    SymbolKey = $"scip-ts npm bench 1.0.0 `{typeName}`#",
                    LanguageId = "typescript",
                    Source = DescriptorSource.Ingested,
                    SourceId = SourceId,
                    Properties =
                    [
                        new PropertyDescriptor("id", typeof(string), IsRequired: true) { Source = DescriptorSource.Ingested },
                        new PropertyDescriptor("label", typeof(string), IsRequired: false) { Source = DescriptorSource.Ingested },
                    ],
                };
                yield return new OntologyDelta.AddObjectType(descriptor) { SourceId = SourceId, Timestamp = now };
                yield return new OntologyDelta.AddProperty(
                    "ingested",
                    typeName,
                    new PropertyDescriptor("version", typeof(int), IsRequired: false) { Source = DescriptorSource.Ingested })
                {
                    SourceId = SourceId,
                    Timestamp = now,
                };
            }
        }

        public async IAsyncEnumerable<OntologyDelta> SubscribeAsync(
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.CompletedTask;
            yield break;
        }
    }

    private sealed class FixedEmbeddingProvider : Bifrost.Ontology.Embeddings.IEmbeddingProvider
    {
        public int Dimensions => 4;

        public Task<float[]> EmbedAsync(string text, CancellationToken cancellationToken = default) =>
            Task.FromResult<float[]>([0.6f, 0.8f, 0.0f, 0.0f]);

        public Task<IReadOnlyList<float[]>> EmbedBatchAsync(IReadOnlyList<string> texts, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<float[]>>(texts.Select(_ => new[] { 0.6f, 0.8f, 0.0f, 0.0f }).ToArray());
    }

    private sealed class FixedKeywordSearchProvider : IKeywordSearchProvider
    {
        private static readonly IReadOnlyList<KeywordSearchResult> CachedResults = Enumerable.Range(0, 32)
            .Select(i => new KeywordSearchResult($"node-{i * 2:D4}", 10.0 - (i * 0.2), i + 1))
            .ToArray();

        public Task<IReadOnlyList<KeywordSearchResult>> SearchAsync(KeywordSearchRequest request, CancellationToken cancellationToken = default) =>
            Task.FromResult(CachedResults);
    }

    private sealed class EmptyEventStreamProvider : IEventStreamProvider
    {
        internal static readonly EmptyEventStreamProvider Instance = new();

        public async IAsyncEnumerable<OntologyEvent> QueryEventsAsync(
            EventQuery query,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
        {
            await Task.CompletedTask;
            yield break;
        }
    }
}
