using System.Linq.Expressions;
using System.Text.Json;

using Bifrost.Ontology.Configuration;
using Bifrost.Ontology.Embeddings;
using Bifrost.Ontology.Npgsql;
using Bifrost.Ontology.ObjectSets;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

using Npgsql;

using Pgvector;

using PostgresDispatchBench;

namespace BifrostSubsystemsBench;

/// <summary>The index settings of one cell, with the statements that apply them. Nothing comes from a server default.</summary>
internal sealed record SearchSettings(int TopK, string IterativeScan, int MaxScanTuples, int EfSearch)
{
    public SearchSettings(SuiteCell cell)
        : this(cell.Int("top_k"), cell.Text("iterative_scan"), cell.Int("max_scan_tuples"), cell.Int("ef_search"))
    {
    }

    public IterativeScanOptions Options => new()
    {
        Mode = IterativeScan switch
        {
            "strict_order" => IterativeScanMode.StrictOrder,
            "relaxed_order" => IterativeScanMode.RelaxedOrder,
            _ => throw new InvalidDataException($"Unknown iterative scan mode '{IterativeScan}'."),
        },
        MaxScanTuples = MaxScanTuples,
        EfSearch = EfSearch,
    };

    /// <summary>The statements of one search in both clients. The census compares them with what the server recorded.</summary>
    public string[] Statements(bool filtered) =>
    [
        $"SET LOCAL hnsw.iterative_scan = '{IterativeScan}'",
        $"SET LOCAL hnsw.max_scan_tuples = {MaxScanTuples}",
        $"SET LOCAL hnsw.ef_search = {EfSearch}",
        "WITH ann AS (SELECT id, data, (embedding <=> @query) AS distance FROM \"public\".\"document\""
            + (filtered ? " WHERE data->>'Category' = @p0" : string.Empty)
            + " ORDER BY distance LIMIT @topK) SELECT id, data, distance FROM ann ORDER BY +distance",
    ];
}

/// <summary>
/// A new database with the documents and their HNSW index. Both clients use the data source that the product registers.
/// Its sessions avoid sequential scans, because the planner prefers an exact scan for a filtered search of a small table.
/// </summary>
internal sealed class VectorStore : IAsyncDisposable
{
    public const string Index = "idx_document_embedding";
    private const int LoadBatch = 10_000;

    private readonly ServiceProvider _services;

    private VectorStore(SuiteDatabase database, SearchSettings settings, bool filtered)
    {
        Database = database;
        Settings = settings;
        Filtered = filtered;
        string connection = new NpgsqlConnectionStringBuilder(database.Worker("bifrost-worker")) { Options = "-c enable_seqscan=off" }.ConnectionString;
        var services = new ServiceCollection();
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IEmbeddingProvider, NoEmbeddings>();
        services.AddOntology(options => options.AddDomain<DocumentOntology>().UsePgVector(connection));
        services.Configure<PgVectorOptions>(options =>
        {
            options.IndexType = PgVectorIndexType.Hnsw;
            options.IterativeScan = settings.Options;
        });
        _services = services.BuildServiceProvider();
    }

    public SuiteDatabase Database { get; }

    public SearchSettings Settings { get; }

    public bool Filtered { get; }

    public NpgsqlDataSource DataSource => _services.GetRequiredService<NpgsqlDataSource>();

    public PgVectorObjectSetProvider Provider => _services.GetRequiredService<PgVectorObjectSetProvider>();

    /// <summary>
    /// Stores the documents through the product writer. The index is built after the load with the definition of the product,
    /// in one process, because a parallel build needs more shared memory than a container has by default.
    /// </summary>
    public static async Task<VectorStore> CreateAsync(SuiteContext context, bool filtered, VectorData data, int documents)
    {
        if (context.Cell.Int("dims") != DocumentOntology.Dimensions)
        {
            throw new InvalidDataException($"The driver supports {DocumentOntology.Dimensions} dimensions only.");
        }

        SuiteDatabase database = await SuiteDatabase.CreateAsync(context.Profile, context.Store.Text("postgres.npgsql"), "vector_search");
        var store = new VectorStore(database, new SearchSettings(context.Cell), filtered);
        try
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database.Harness);
            var connection = connectionScope.Connection;
            await ExecuteAsync(connection, "CREATE EXTENSION vector");
            await store.Provider.EnsureAllSchemasAsync();
            await using var definition = new NpgsqlCommand($"SELECT indexdef FROM pg_indexes WHERE indexname = '{Index}'", connection);
            string build = (string)(await definition.ExecuteScalarAsync())!;
            await ExecuteAsync(connection, $"DROP INDEX {Index}");
            foreach (int[] batch in Enumerable.Range(0, documents).Chunk(LoadBatch))
            {
                await store.Provider.StoreBatchAsync(nameof(Document), batch.AsParallel().AsOrdered().Select(data.Document).ToArray());
            }

            await ExecuteAsync(connection, $"SET maintenance_work_mem = '1GB'; SET max_parallel_maintenance_workers = 0; {build}");
            await ExecuteAsync(connection, "VACUUM ANALYZE document");
            return store;
        }
        catch
        {
            await store.DisposeAsync();
            throw;
        }
    }

    /// <summary>Closes the worker pool.</summary>
    public async Task StopAsync() => await _services.DisposeAsync();

    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        await Database.DisposeAsync();
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 0 };
        await command.ExecuteNonQueryAsync();
    }

    private sealed class NoEmbeddings : IEmbeddingProvider
    {
        public int Dimensions => DocumentOntology.Dimensions;

        public Task<float[]> EmbedAsync(string text, CancellationToken cancellationToken = default) => throw new NotSupportedException("Each query has its vector.");

        public Task<IReadOnlyList<float[]>> EmbedBatchAsync(IReadOnlyList<string> texts, CancellationToken cancellationToken = default) => throw new NotSupportedException("Each query has its vector.");
    }
}

/// <summary>The rows of one search: the documents, nearest first, and their cosine similarity.</summary>
internal sealed record SearchResult(IReadOnlyList<Document> Documents, IReadOnlyList<double> Similarities);

/// <summary>One way to run a search. A null category means no filter.</summary>
internal delegate Task<SearchResult> SearchClient(float[] query, string? category);

internal static class SearchClients
{
    /// <summary>The product provider.</summary>
    public static SearchClient Provider(VectorStore store)
    {
        PgVectorObjectSetProvider provider = store.Provider;
        return async (query, category) =>
        {
            ObjectSetExpression source = new RootExpression(typeof(Document), nameof(Document));
            if (category is not null)
            {
                Expression<Func<Document, bool>> filter = document => document.Category == category;
                source = new FilterExpression(source, filter);
            }

            ScoredObjectSetResult<Document> result = await provider.ExecuteSimilarityAsync<Document>(
                new SimilarityExpression(source, "query", store.Settings.TopK, 0, DistanceMetric.Cosine, queryVector: query));
            return new SearchResult(result.Items, result.Scores);
        };
    }

    /// <summary>The control: the same statements in one round trip and one transaction, the same pool and the same JSON work, without the product.</summary>
    public static SearchClient Npgsql(VectorStore store)
    {
        NpgsqlDataSource source = store.DataSource;
        string sql = string.Join("; ", store.Settings.Statements(store.Filtered));
        return async (query, category) =>
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
            var connection = connectionScope.Connection;
            await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync();
            await using var command = new NpgsqlCommand(sql, connection, transaction);
            var p = Bifrost.Postgres.PgParamBuilder.For(command.Parameters);
            p.Custom("query", new Vector(query))
                .Int("topK", store.Settings.TopK);
            if (category is not null)
            {
                p.Text("p0", category);
            }

            List<Document> documents = [];
            List<double> similarities = [];
            await using (NpgsqlDataReader reader = await command.ExecuteReaderAsync())
            {
                while (await reader.ReadAsync())
                {
                    documents.Add(JsonSerializer.Deserialize<Document>(reader.GetString(1))!);
                    similarities.Add(1 - reader.GetDouble(2));
                }
            }

            await FencedCommit.CommitOnceAsync(transaction);
            return new SearchResult(documents, similarities);
        };
    }
}
