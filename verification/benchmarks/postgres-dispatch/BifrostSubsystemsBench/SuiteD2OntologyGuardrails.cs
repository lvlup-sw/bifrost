// =============================================================================
// <copyright file="SuiteD2OntologyGuardrails.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using System.Globalization;

using Bifrost.Abstractions;
using Bifrost.Infrastructure.Ledgers;
using Bifrost.Infrastructure.Selection;
using Bifrost.Ontology;
using Bifrost.Ontology.Builder;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Embeddings;
using Bifrost.Ontology.Events;
using Bifrost.Ontology.MCP;
using Bifrost.Ontology.Npgsql;
using Bifrost.Ontology.ObjectSets;
using Bifrost.Ontology.Retrieval;
using Bifrost.Orchestration.Ledgers;
using Bifrost.Selection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;
using PostgresDispatchBench;

namespace BifrostSubsystemsBench;

internal static class SuiteD2OntologyGuardrails
{
    private const int VectorDimensions = 16;
    private const int SeededDocuments = 512;
    private const int ClusterCount = 8;
    private const int TopK = 5;
    private static readonly int[] GuardrailScales = [100, 1000, 10000];

    // The probe checks filtered hybrid retrieval and limits two-hop traversal to two SQL statements
    // regardless of fan-out. It also checks agent selection and both ledger counts.
    internal static async Task<bool> RunBarrierProbeAsync(
        string host,
        string monitorConn,
        Dictionary<string, object> arms)
    {
        bool allOk = true;
        {
            string db = Program.NextDatabaseName("bench_d2_probe");
            await Program.CreateDatabaseAsync(monitorConn, db);
            try
            {
                string workloadConn = Program.BuildWorkloadConnection(host, db);
                string harnessConn = Program.BuildHarnessConnection(host, db);
                var (graph, provider, dataSource, keywordProvider, clusterVectors) =
                    await SetupPgVectorOntologyAsync(workloadConn, docCount: 160);
                await using (dataSource)
                {
                    long vectorExt = await Program.ScalarLongAsync(
                        harnessConn,
                        Program.CommentPrefix + "SELECT count(*) FROM pg_extension WHERE extname = 'vector'");
                    long hnswIndexes = await Program.ScalarLongAsync(
                        harnessConn,
                        Program.CommentPrefix + "SELECT count(*) FROM pg_indexes WHERE indexdef ILIKE '%USING hnsw%'");

                    var (hybridDocs, recall) = await ExecuteFilteredHybridSearchAsync(
                        provider,
                        keywordProvider,
                        cluster: 0,
                        topK: TopK);
                    int hybridHits = hybridDocs.Count;

                    await Program.ResetPgStatStatementsAsync(monitorConn);
                    PgCounters beforeTrav = await Program.SnapshotPgAsync(monitorConn, db);
                    ObjectSetResult<D2Doc> trav = await ExecuteTwoHopPagedTraversalAsync(provider, "doc-0000", pageSize: 16);
                    PgCounters afterTrav = await Program.SnapshotPgAsync(monitorConn, db);

                    long travStatements = Math.Max(0, afterTrav.Statements - beforeTrav.Statements);
                    bool ok = vectorExt == 1 &&
                        hnswIndexes >= 1 &&
                        hybridHits == TopK &&
                        recall >= 0.8 &&
                        trav.Items.Count >= 4 &&
                        travStatements <= 2;

                    allOk &= ok;
                    arms["bifrost-d2-ontology-hybrid-ontology-guardrails"] = new
                    {
                        step_barrier_verified = ok,
                        detail = $"pgvector_ext={vectorExt}, hnsw_idx={hnswIndexes}, hybrid_hits={hybridHits}, recall@{TopK}={recall:F2}, traverse_2hop_items={trav.Items.Count}, traverse_sql_stmts={travStatements}",
                    };
                }
            }
            finally
            {
                await Program.DropDatabaseAsync(monitorConn, db);
            }
        }

        {
            var (ok, detail) = await ProbeGuardrailsAndLedgersAsync();
            allOk &= ok;
            arms["bifrost-d2-guardrails-ledgers-ontology-guardrails"] = new
            {
                step_barrier_verified = ok,
                detail,
            };
        }

        return allOk;
    }

    internal static async Task<IReadOnlyList<string>> RunRowsAsync(string host, string monitorConn, int depth)
    {
        var rows = new List<string>();

        rows.Add(await RunPgVectorHybridAndTraversalAsync(host, monitorConn, Math.Max(64, depth * 2)));

        foreach (int scale in GuardrailScales)
        {
            rows.Add(await RunGuardrailsAndLedgersScaleAsync(monitorConn, scale, Math.Max(32, depth)));
        }

        return rows;
    }

    private static async Task<string> RunPgVectorHybridAndTraversalAsync(string host, string monitorConn, int queries)
    {
        string db = Program.NextDatabaseName("bench_d2_pgvec");
        await Program.CreateDatabaseAsync(monitorConn, db);
        try
        {
            string workloadConn = Program.BuildWorkloadConnection(host, db);
            var (_, provider, dataSource, keywordProvider, _) =
                await SetupPgVectorOntologyAsync(workloadConn, docCount: SeededDocuments);
            await using (dataSource)
            {
                for (int w = 0; w < 16; w++)
                {
                    int cluster = w % ClusterCount;
                    _ = await ExecuteFilteredHybridSearchAsync(provider, keywordProvider, cluster, TopK);
                    _ = await ExecuteTwoHopPagedTraversalAsync(provider, $"doc-{cluster:D4}", pageSize: 16);
                }

                await Program.ResetPgStatStatementsAsync(monitorConn);
                PgCounters pgBefore = await Program.SnapshotPgAsync(monitorConn, db);
                CpuSnapshot cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);

                var latencies = new double[queries];
                double totalRecall = 0.0;
                long startTs = Stopwatch.GetTimestamp();

                for (int i = 0; i < queries; i++)
                {
                    int cluster = i % ClusterCount;
                    long qStart = Stopwatch.GetTimestamp();
                    var (hybridDocs, recall) = await ExecuteFilteredHybridSearchAsync(provider, keywordProvider, cluster, TopK);
                    if (hybridDocs.Count != TopK)
                    {
                        throw new InvalidOperationException($"D2a hybrid returned {hybridDocs.Count}/{TopK} items on cluster {cluster}.");
                    }

                    totalRecall += recall;

                    ObjectSetResult<D2Doc> trav = await ExecuteTwoHopPagedTraversalAsync(provider, $"doc-{cluster:D4}", pageSize: 16);
                    if (trav.Items.Count < 4)
                    {
                        throw new InvalidOperationException($"D2a traversal returned only {trav.Items.Count} 2-hop targets on cluster {cluster}.");
                    }

                    latencies[i] = Stopwatch.GetElapsedTime(qStart).TotalMilliseconds;
                }

                double elapsedS = Stopwatch.GetElapsedTime(startTs).TotalSeconds;
                PgCounters pgAfter = await Program.SnapshotPgAsync(monitorConn, db);
                CpuSnapshot cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);

                double avgRecall = totalRecall / queries;
                double queriesPerOp = (double)(pgAfter.Statements - pgBefore.Statements) / queries;
                if (avgRecall < 0.8)
                {
                    throw new InvalidOperationException($"D2a recall@{TopK} dropped below 0.80: {avgRecall:F3}");
                }

                var (p50, p95, p99) = Program.Percentiles(latencies);
                await Console.Error.WriteLineAsync(string.Create(
                    CultureInfo.InvariantCulture,
                    $"[suite-d2] pgvector-hybrid+2hop queries={queries} docs={SeededDocuments} recall@{TopK}={avgRecall:F3} stmts_per_op={queriesPerOp:F2} p95_ms={p95:F3}"));

                return Program.FormatRow(
                    mode: "bifrost-d2-ontology-hybrid-ontology-guardrails",
                    engine: "Bifrost-ontology-pgvector",
                    units: queries,
                    elapsedS: elapsedS,
                    beforePg: pgBefore,
                    afterPg: pgAfter,
                    beforeCpu: cpuBefore,
                    afterCpu: cpuAfter,
                    payloadBytes: SeededDocuments,
                    handlerDelayMs: TopK,
                    p50Ms: p50,
                    p95Ms: p95,
                    p99Ms: p99);
            }
        }
        finally
        {
            await Program.DropDatabaseAsync(monitorConn, db);
        }
    }

    private static async Task<string> RunGuardrailsAndLedgersScaleAsync(string monitorConn, int scale, int iterations)
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var agentIds = new string[scale];
        for (int i = 0; i < scale; i++)
        {
            string id = $"agent-{i:D5}";
            agentIds[i] = id;
            await beliefStore.SaveBeliefAsync(new AgentBelief
            {
                AgentId = id,
                TaskCategory = "code_generation",
                Alpha = 2.0 + (i % 7),
                Beta = 1.5 + (i % 5),
            });
        }

        var selector = new ContextualAgentSelector(
            beliefStore,
            new KeywordTaskFeatureExtractor(NullLogger<KeywordTaskFeatureExtractor>.Instance),
            new DefaultBeliefPriorFactory(),
            randomSeed: 42);

        var selectionContext = new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "d2-select",
            TaskDescription = "Implement a database query optimizer with unit tests",
            AvailableAgents = agentIds,
        };

        var seedTasks = new List<TaskEntry>(scale);
        for (int i = 0; i < scale; i++)
        {
            seedTasks.Add(TaskEntry.Create($"Task item {i}", priority: (i % 5) + 1));
        }

        TaskLedger baseTaskLedger = TaskLedger.Create("Suite D2 guardrail & ledger scale benchmark", seedTasks);
        ProgressLedger baseProgress = ProgressLedger.Create(baseTaskLedger.LedgerId);
        var seedEntries = new List<ProgressEntry>(scale);
        for (int i = 0; i < scale; i++)
        {
            seedEntries.Add(CreateProgressEntry($"task-{i % 16}", $"agent-{i % 8}", i));
        }

        baseProgress = (ProgressLedger)baseProgress.WithEntries(seedEntries);
        TaskEntry appendTask = TaskEntry.Create("Appended verification task", priority: 1);
        ProgressEntry appendProgress = CreateProgressEntry("task-0", "agent-0", scale);

        for (int w = 0; w < 4; w++)
        {
            _ = await selector.SelectAgentAsync(selectionContext);
            _ = baseTaskLedger.WithTask(appendTask);
            _ = baseProgress.WithEntry(appendProgress);
        }

        CpuSnapshot cpuBefore = await BenchCpu.SnapshotAsync(monitorConn);
        var latencies = new double[iterations];
        long startTs = Stopwatch.GetTimestamp();

        for (int i = 0; i < iterations; i++)
        {
            long iterStart = Stopwatch.GetTimestamp();
            var picked = await selector.SelectAgentAsync(selectionContext);
            if (!picked.IsSuccess || string.IsNullOrEmpty(picked.Value.SelectedAgentId))
            {
                throw new InvalidOperationException("ContextualAgentSelector returned failure.");
            }

            ITaskLedger updatedTasks = baseTaskLedger.WithTask(appendTask);
            if (updatedTasks.Tasks.Count != scale + 1 || string.IsNullOrEmpty(updatedTasks.ContentHash))
            {
                throw new InvalidOperationException("TaskLedger append integrity check failed.");
            }

            IProgressLedger updatedProgress = baseProgress.WithEntry(appendProgress);
            IReadOnlyList<ProgressEntry> recent = updatedProgress.GetRecentEntries(5);
            if (updatedProgress.Entries.Count != scale + 1 || recent.Count != 5)
            {
                throw new InvalidOperationException("ProgressLedger append/slice check failed.");
            }

            latencies[i] = Stopwatch.GetElapsedTime(iterStart).TotalMilliseconds;
        }

        double elapsedS = Stopwatch.GetElapsedTime(startTs).TotalSeconds;
        CpuSnapshot cpuAfter = await BenchCpu.SnapshotAsync(monitorConn);
        var (p50, p95, p99) = Program.Percentiles(latencies);

        return Program.FormatRow(
            mode: "bifrost-d2-guardrails-ledgers-ontology-guardrails",
            engine: "Bifrost-guardrails",
            units: iterations,
            elapsedS: elapsedS,
            beforePg: null,
            afterPg: null,
            beforeCpu: cpuBefore,
            afterCpu: cpuAfter,
            payloadBytes: scale,
            handlerDelayMs: 0,
            p50Ms: p50,
            p95Ms: p95,
            p99Ms: p99);
    }

    private static async Task<(bool Ok, string Detail)> ProbeGuardrailsAndLedgersAsync()
    {
        var beliefStore = new InMemoryBeliefStore(NullLogger<InMemoryBeliefStore>.Instance);
        var ids = Enumerable.Range(0, 100).Select(i => $"agent-{i:D3}").ToArray();
        foreach (string id in ids)
        {
            await beliefStore.SaveBeliefAsync(new AgentBelief { AgentId = id, TaskCategory = "code_generation", Alpha = 3.0, Beta = 1.0 });
        }

        var selector = new ContextualAgentSelector(
            beliefStore,
            new KeywordTaskFeatureExtractor(NullLogger<KeywordTaskFeatureExtractor>.Instance),
            new DefaultBeliefPriorFactory(),
            randomSeed: 42);
        var sel = await selector.SelectAgentAsync(new AgentSelectionContext
        {
            WorkflowId = Guid.NewGuid(),
            StepName = "probe",
            TaskDescription = "Implement feature and write unit tests",
            AvailableAgents = ids,
        });
        await selector.RecordOutcomeAsync(sel.Value.SelectedAgentId, "code_generation", AgentOutcome.Succeeded());

        TaskLedger tl = TaskLedger.Create("probe", [TaskEntry.Create("step-1", 1)]);
        ITaskLedger tl2 = tl.WithTask(TaskEntry.Create("step-2", 2));
        ProgressLedger pl = ProgressLedger.Create(tl.LedgerId);
        IProgressLedger pl2 = pl.WithEntry(CreateProgressEntry("step-1", sel.Value.SelectedAgentId, 0));

        bool ok = sel.IsSuccess &&
            tl2.Tasks.Count == 2 &&
            !string.Equals(tl.ContentHash, tl2.ContentHash, StringComparison.Ordinal) &&
            pl2.Entries.Count == 1 &&
            pl2.GetRecentEntries(5).Count == 1;
        return (ok, $"selected={sel.Value.SelectedAgentId}, task_count={tl2.Tasks.Count}, hash_changed={tl.ContentHash != tl2.ContentHash}, progress_count={pl2.Entries.Count}");
    }

    // Install pgvector before the pool caches type identifiers. Each cluster anchor links to four
    // intermediate documents with two leaves each. Refresh planner statistics before measuring index use.
    private static async Task<(
        OntologyGraph Graph,
        PgVectorObjectSetProvider Provider,
        NpgsqlDataSource DataSource,
        IKeywordSearchProvider KeywordProvider,
        float[][] ClusterVectors)>
        SetupPgVectorOntologyAsync(string workloadConn, int docCount)
    {
        var graphBuilder = new OntologyGraphBuilder();
        graphBuilder.AddDomain<D2OntologyDomain>();
        OntologyGraph graph = graphBuilder.Build();

        float[][] clusterVectors = BuildClusterVectors(ClusterCount, VectorDimensions);
        var embeddingProvider = new DeterministicClusterEmbeddingProvider(clusterVectors);
        var keywordProvider = new ClusterKeywordSearchProvider(docCount, ClusterCount);

        await using (var bootstrap = new NpgsqlConnection(workloadConn))
        {
            await bootstrap.OpenAsync();
            await using var ext = new NpgsqlCommand("CREATE EXTENSION IF NOT EXISTS vector", bootstrap);
            await ext.ExecuteNonQueryAsync();
        }

        var dsBuilder = new NpgsqlDataSourceBuilder(workloadConn);
        dsBuilder.UseVector();
        NpgsqlDataSource dataSource = dsBuilder.Build();

        var options = Options.Create(new PgVectorOptions
        {
            ConnectionString = workloadConn,
            Schema = "public",
            AutoCreateSchema = false,
            IndexType = PgVectorIndexType.Hnsw,
            IterativeScan = new IterativeScanOptions
            {
                Mode = IterativeScanMode.StrictOrder,
                EfSearch = 64,
                MaxScanTuples = 4096,
            },
        });

        var provider = new PgVectorObjectSetProvider(
            dataSource,
            embeddingProvider,
            options,
            NullLogger<PgVectorObjectSetProvider>.Instance,
            graph);
        await provider.EnsureAllSchemasAsync();

        var docs = new List<D2Doc>(docCount);
        for (int i = 0; i < docCount; i++)
        {
            int cluster = i % ClusterCount;
            float[] vec = PerturbVector(clusterVectors[cluster], i);
            docs.Add(new D2Doc($"doc-{i:D4}", $"cluster-{cluster}", $"Document {i} in cluster-{cluster}", vec));
        }

        await provider.StoreBatchAsync<D2Doc>(nameof(D2Doc), docs);

        var relations = new List<RelateRequest>(ClusterCount * 12);
        for (int c = 0; c < ClusterCount; c++)
        {
            string anchor = $"doc-{c:D4}";
            for (int m = 0; m < 4; m++)
            {
                int midIdx = ClusterCount + (c * 4) + m;
                string mid = $"doc-{midIdx:D4}";
                relations.Add(new RelateRequest
                {
                    SourceDescriptor = nameof(D2Doc),
                    SourceId = anchor,
                    LinkName = "references",
                    TargetDescriptor = nameof(D2Doc),
                    TargetId = mid,
                });

                for (int l = 0; l < 2; l++)
                {
                    int leafIdx = (ClusterCount * 5) + (c * 8) + (m * 2) + l;
                    string leaf = $"doc-{leafIdx:D4}";
                    relations.Add(new RelateRequest
                    {
                        SourceDescriptor = nameof(D2Doc),
                        SourceId = mid,
                        LinkName = "references",
                        TargetDescriptor = nameof(D2Doc),
                        TargetId = leaf,
                    });
                }
            }
        }

        foreach (RelateRequest rel in relations)
        {
            await provider.RelateAsync(rel);
        }

        await using (var conn = await dataSource.OpenConnectionAsync())
        {
            await using var analyze = new NpgsqlCommand("ANALYZE", conn);
            await analyze.ExecuteNonQueryAsync();
        }

        return (graph, provider, dataSource, keywordProvider, clusterVectors);
    }

    private static async Task<(IReadOnlyList<D2Doc> Docs, double Recall)> ExecuteFilteredHybridSearchAsync(
        PgVectorObjectSetProvider provider,
        IKeywordSearchProvider keywordProvider,
        int cluster,
        int topK)
    {
        string clusterTag = $"cluster-{cluster}";
        var root = new RootExpression(typeof(D2Doc), nameof(D2Doc));
        var similarity = new SimilarityExpression(
            source: root,
            queryText: clusterTag,
            topK: Math.Max(topK * 4, 20),
            minRelevance: 0.1,
            metric: DistanceMetric.Cosine,
            filters: new Dictionary<string, object>(StringComparer.Ordinal) { ["Category"] = clusterTag });

        Task<ScoredObjectSetResult<D2Doc>> denseTask = provider.ExecuteSimilarityAsync<D2Doc>(similarity);
        Task<IReadOnlyList<KeywordSearchResult>> sparseTask = keywordProvider.SearchAsync(
            new KeywordSearchRequest(clusterTag, nameof(D2Doc), Math.Max(topK * 4, 20)));
        await Task.WhenAll(denseTask, sparseTask);

        ScoredObjectSetResult<D2Doc> dense = await denseTask;
        IReadOnlyList<KeywordSearchResult> sparse = await sparseTask;

        var denseById = new Dictionary<string, D2Doc>(dense.Items.Count, StringComparer.Ordinal);
        var denseRanked = new List<RankedCandidate>(dense.Items.Count);
        for (int i = 0; i < dense.Items.Count; i++)
        {
            D2Doc doc = dense.Items[i];
            if (denseById.TryAdd(doc.Id, doc))
            {
                denseRanked.Add(new RankedCandidate(doc.Id, i + 1));
            }
        }

        var sparseRanked = new RankedCandidate[sparse.Count];
        for (int i = 0; i < sparse.Count; i++)
        {
            sparseRanked[i] = new RankedCandidate(sparse[i].DocumentId, sparse[i].Rank);
        }

        IReadOnlyList<FusedResult> fused = RankFusion.Reciprocal([denseRanked, sparseRanked], topK: topK);
        var projected = new List<D2Doc>(fused.Count);
        int matched = 0;
        for (int i = 0; i < fused.Count; i++)
        {
            if (denseById.TryGetValue(fused[i].DocumentId, out D2Doc? doc))
            {
                projected.Add(doc);
                if (string.Equals(doc.Category, clusterTag, StringComparison.Ordinal))
                {
                    matched++;
                }
            }
        }

        return (projected, topK > 0 ? (double)matched / topK : 0.0);
    }

    private static Task<ObjectSetResult<D2Doc>> ExecuteTwoHopPagedTraversalAsync(
        PgVectorObjectSetProvider provider,
        string anchorId,
        int pageSize)
    {
        var root = new RootExpression(typeof(D2Doc), nameof(D2Doc));
        System.Linq.Expressions.Expression<Func<D2Doc, bool>> anchorPred = d => d.Id == anchorId;
        var anchored = new FilterExpression(root, anchorPred);
        var hop1 = new TraverseLinkExpression(anchored, "references", typeof(D2Doc), nameof(D2Doc));
        var hop2 = new TraverseLinkExpression(hop1, "references", typeof(D2Doc), nameof(D2Doc));
        var paged = new PageExpression(hop2, offset: 0, limit: pageSize);
        return provider.ExecuteAsync<D2Doc>(paged);
    }

    private static float[][] BuildClusterVectors(int clusters, int dims)
    {
        var result = new float[clusters][];
        for (int c = 0; c < clusters; c++)
        {
            var vec = new float[dims];
            vec[(c * 2) % dims] = 0.8f;
            vec[((c * 2) + 1) % dims] = 0.6f;
            result[c] = vec;
        }

        return result;
    }

    private static float[] PerturbVector(float[] centroid, int index)
    {
        var vec = (float[])centroid.Clone();
        int slot = index % vec.Length;
        vec[slot] += 0.002f * ((index % 11) - 5);
        float norm = 0f;
        for (int i = 0; i < vec.Length; i++)
        {
            norm += vec[i] * vec[i];
        }

        float inv = 1f / MathF.Sqrt(norm);
        for (int i = 0; i < vec.Length; i++)
        {
            vec[i] *= inv;
        }

        return vec;
    }

    private static ProgressEntry CreateProgressEntry(string taskId, string executorId, int index) =>
        new()
        {
            EntryId = $"progress-{index:D6}",
            TaskId = taskId,
            ExecutorId = executorId,
            Action = $"Execute action {index}",
            ProgressMade = true,
            Output = $"Result {index}",
            TokensConsumed = 64 + (index % 128),
            Duration = TimeSpan.FromMilliseconds(10 + (index % 20)),
        };

    public sealed class D2Doc : ISearchable
    {
        public D2Doc(string id, string category, string title, float[] embedding)
        {
            Id = id;
            Category = category;
            Title = title;
            Embedding = embedding;
        }

        public string Id { get; }

        public string Category { get; }

        public string Title { get; }

        public float[] Embedding { get; }
    }

    public sealed class D2Link
    {
        public D2Link(string id, string status, int weight)
        {
            Id = id;
            Status = status;
            Weight = weight;
        }

        public string Id { get; }

        public D2Doc From { get; set; } = null!;

        public D2Doc To { get; set; } = null!;

        public string Status { get; }

        public int Weight { get; }
    }

    private sealed class D2OntologyDomain : DomainOntology
    {
        public override string DomainName => "benchd2";

        protected override void Define(IOntologyBuilder builder)
        {
            builder.Object<D2Doc>(nameof(D2Doc), obj =>
            {
                obj.Key(x => x.Id);
                obj.Property(x => x.Category).Required();
                obj.Property(x => x.Title).Required();
                obj.Property(x => x.Embedding).Vector(VectorDimensions);
                obj.HasMany<D2Doc>("references");
            });

            builder.Association<D2Link>(nameof(D2Link), assoc =>
            {
                assoc.Key(e => e.Id);
                assoc.Between(e => e.From).And(e => e.To);
                assoc.Property(e => e.Status).Required();
                assoc.Property(e => e.Weight);
            });
        }
    }

    private sealed class DeterministicClusterEmbeddingProvider(float[][] centroids) : IEmbeddingProvider
    {
        public int Dimensions => VectorDimensions;

        public Task<float[]> EmbedAsync(string text, CancellationToken cancellationToken = default)
        {
            int cluster = 0;
            if (text.StartsWith("cluster-", StringComparison.Ordinal) &&
                int.TryParse(text.AsSpan(8), CultureInfo.InvariantCulture, out int parsed))
            {
                cluster = Math.Abs(parsed) % centroids.Length;
            }

            return Task.FromResult((float[])centroids[cluster].Clone());
        }

        public Task<IReadOnlyList<float[]>> EmbedBatchAsync(IReadOnlyList<string> texts, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<float[]>>(texts.Select(t => EmbedAsync(t, cancellationToken).Result).ToArray());
    }

    private sealed class ClusterKeywordSearchProvider(int docCount, int clusters) : IKeywordSearchProvider
    {
        public Task<IReadOnlyList<KeywordSearchResult>> SearchAsync(KeywordSearchRequest request, CancellationToken cancellationToken = default)
        {
            int cluster = 0;
            if (request.Query.StartsWith("cluster-", StringComparison.Ordinal) &&
                int.TryParse(request.Query.AsSpan(8), CultureInfo.InvariantCulture, out int parsed))
            {
                cluster = Math.Abs(parsed) % clusters;
            }

            var results = new List<KeywordSearchResult>(request.TopK);
            int rank = 1;
            for (int i = cluster; i < docCount && results.Count < request.TopK; i += clusters)
            {
                results.Add(new KeywordSearchResult($"doc-{i:D4}", 10.0 - (rank * 0.1), rank));
                rank++;
            }

            return Task.FromResult<IReadOnlyList<KeywordSearchResult>>(results);
        }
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
