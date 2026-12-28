using System.Diagnostics;
using System.Numerics.Tensors;
using System.Text.RegularExpressions;

using Bifrost.Numerics;
using Bifrost.Postgres;
using Npgsql;

using PostgresDispatchBench;

namespace BifrostSubsystemsBench;

/// <summary>
/// The four vector-search arms: one search at a time on one connection pool, so the operation time holds no queue. The index
/// must have served each search, and recall compares the results with a full scan of the stored rows.
/// </summary>
internal sealed partial class VectorSearch(bool filtered, Func<VectorStore, SearchClient> client)
{
    /// <summary>A search writes nothing, so the probe needs only enough documents to make the planner use the index.</summary>
    private const int ProbeDocuments = 2_000;

    /// <summary>pgvector and the driver sum the products of 4-byte numbers in a different order.</summary>
    private const double SimilarityTolerance = 1e-5;

    private const string IndexScans = $"SELECT idx_scan FROM pg_stat_user_indexes WHERE indexrelname = '{VectorStore.Index}'";

    public async Task<SuiteRow> RunAsync(SuiteContext context) =>
        (await SearchAsync(context, context.Cell.Depth, context.Cell.Int("queries"))).CensusPassed();

    /// <summary>
    /// A search has no steps. The verdict says that the documents and the index were committed before the first search, that
    /// the index served each search, and that the server got the settings of the cell.
    /// </summary>
    public async Task<SuiteVerdict> ProbeAsync(SuiteContext context)
    {
        int queries = context.Load.WarmUpRuns;
        try
        {
            await SearchAsync(context, ProbeDocuments, queries);
            return new SuiteVerdict(true, $"Another session read {ProbeDocuments} committed documents. The server recorded {queries} scans of {VectorStore.Index} "
                + $"and {queries} times each of: {string.Join("; ", new SearchSettings(context.Cell).Statements(filtered))}.");
        }
        catch (InvalidOperationException fault)
        {
            return new SuiteVerdict(false, fault.Message);
        }
    }

    private async Task<SuiteRow> SearchAsync(SuiteContext context, int documents, int queries)
    {
        var data = new VectorData(context.Profile.Int("contract.seed"), context.Cell.Int("categories"));
        await using VectorStore store = await VectorStore.CreateAsync(context, filtered, data, documents);
        await using var counters = new SuiteCounters(context.Profile, [store.Database], BenchCpu.ProcessCpuNs);
        SearchClient search = client(store);
        for (int i = 0; i < context.Load.WarmUpRuns; i++)
        {
            (float[] vector, string category) = data.Query(i, warmUp: true);
            await search(vector, filtered ? category : null);
        }

        string[] warmUpSettings = [.. (await StatementsAsync(store.Database)).Select(statement => statement.Sql).Where(IsSet)];
        (float[] Vector, string? Category)[] inputs = [.. Enumerable.Range(0, queries).Select(i => data.Query(i, warmUp: false)).Select(query => (query.Vector, filtered ? query.Category : null))];
        var results = new SearchResult[queries];
        double[] latencyMs = new double[queries];
        await counters.BeforeAsync(store.DataSource);
        long scans = await counters.PollAsync(IndexScans);
        long start = Stopwatch.GetTimestamp();
        for (int i = 0; i < queries; i++)
        {
            long began = Stopwatch.GetTimestamp();
            results[i] = await search(inputs[i].Vector, inputs[i].Category);
            latencyMs[i] = Stopwatch.GetElapsedTime(began).TotalMilliseconds;
        }

        double windowS = Stopwatch.GetElapsedTime(start).TotalSeconds;
        SuiteCost cost = await counters.AfterAsync(queries, store.StopAsync);
        double recall = await CensusAsync(store, data, documents, inputs, results, scans, warmUpSettings);
        return context.Row("bifrost", "postgres+pgvector").Set(LoadResult.Fixed(windowS, latencyMs, context.Cell.Int("min_samples"))).Set(cost).Set("recall", recall);
    }

    private static async Task<double> CensusAsync(
        VectorStore store, VectorData data, int documents, (float[] Vector, string? Category)[] inputs, SearchResult[] results, long scansBefore, string[] warmUpSettings)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(store.Database.Harness);
        var connection = connectionScope.Connection;
        await using (var scans = new NpgsqlCommand(IndexScans, connection))
        {
            SuiteCensus.Equal($"scans of {VectorStore.Index}", inputs.Length, (long)(await scans.ExecuteScalarAsync())! - scansBefore);
        }

        SuiteCensus.Same("statements",
            store.Settings.Statements(store.Filtered).Select(Numbered).Concat(["BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED", "COMMIT"]).Select(sql => (sql, Calls(sql, inputs.Length))),
            (await StatementsAsync(store.Database)).Concat(warmUpSettings.Select(sql => (Sql: sql, Calls: 0L))).Select(statement => (statement.Sql, Calls(statement.Sql, statement.Calls))).Distinct());

        Document[] stored = await StoredAsync(connection);
        SuiteCensus.Same("stored documents", Enumerable.Range(0, documents).AsParallel().Select(i => Key(data.Document(i))), stored.Select(Key));

        int topK = store.Settings.TopK;
        SuiteCensus.Same("rows of each search", Enumerable.Range(0, inputs.Length).Select(i => (i, topK)),
            results.Select((result, i) => (i, result.Documents.Select(document => document.Id).Distinct().Count())));
        Dictionary<string, Document> byId = stored.ToDictionary(document => document.Id);
        SuiteCensus.Same("wrong documents, categories, similarities or positions", Array.Empty<(int, int)>(),
            results.SelectMany((result, i) => Enumerable.Range(0, topK).Where(position => IsWrong(result, position, inputs[i], byId)).Select(position => (i, position))));
        return results.AsParallel()
            .Select((result, i) => VectorData.Nearest(stored, inputs[i].Vector, inputs[i].Category, topK).Intersect(result.Documents.Select(document => document.Id)).Count())
            .Sum() / ((double)topK * inputs.Length);
    }

    private static bool IsWrong(SearchResult result, int position, (float[] Vector, string? Category) input, Dictionary<string, Document> stored)
    {
        Document document = result.Documents[position];
        double similarity = result.Similarities[position];
        return document.Text != stored[document.Id].Text
            || (input.Category is not null && document.Category != input.Category)
            || Math.Abs(similarity - (float)VectorMath.CosineSimilarity(input.Vector, stored[document.Id].Embedding)) > SimilarityTolerance
            || (position > 0 && similarity > result.Similarities[position - 1]);
    }

    private static (string Text, float First, float Sum) Key(Document document) => ($"{document.Text}", document.Embedding[0], TensorPrimitives.Sum(document.Embedding));

    /// <summary>Each statement of the workers since the first counter read, with its number of calls. PostgreSQL can
    /// replace the one constant of the search by a number.</summary>
    private static async Task<List<(string Sql, long Calls)>> StatementsAsync(SuiteDatabase database)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(database.Monitor);
        var connection = connectionScope.Connection;
        await using var command = new NpgsqlCommand(
            "SELECT s.query, s.calls FROM pg_stat_statements s JOIN pg_database d ON d.oid = s.dbid WHERE d.datname = $1", connection);
        Bifrost.Postgres.PgParamBuilder.For(command.Parameters).Text(database.Name);
        await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
        List<(string, long)> statements = [];
        while (await reader.ReadAsync())
        {
            statements.Add((reader.GetString(0).Replace("data->>$4", "data->>'Category'", StringComparison.Ordinal), reader.GetInt64(1)));
        }

        return statements;
    }

    private static bool IsSet(string sql) => sql.StartsWith("SET ", StringComparison.Ordinal);

    /// <summary>
    /// PostgreSQL 16 counts a prepared utility statement only at its first run, which can be in the warm-up. So the census
    /// takes the text of each SET from the warm-up and the window, and ignores its number of calls.
    /// </summary>
    private static long Calls(string sql, long calls) => IsSet(sql) ? 0 : calls;

    /// <summary>The text of a statement when Npgsql has numbered the parameters in their order in the text.</summary>
    private static string Numbered(string sql)
    {
        string[] names = [.. Parameter().Matches(sql).Select(match => match.Value).Distinct()];
        return Parameter().Replace(sql, match => $"${Array.IndexOf(names, match.Value) + 1}");
    }

    [GeneratedRegex("@[a-zA-Z0-9]+")]
    private static partial Regex Parameter();

    /// <summary>The full scan: all rows of the table through another session.</summary>
    private static async Task<Document[]> StoredAsync(NpgsqlConnection connection)
    {
        await using var command = new NpgsqlCommand("SELECT data->>'Id', data->>'Category', data->>'Body', embedding::real[] FROM document", connection) { CommandTimeout = 0 };
        await using NpgsqlDataReader reader = await command.ExecuteReaderAsync();
        List<Document> documents = [];
        while (await reader.ReadAsync())
        {
            documents.Add(new Document { Id = reader.GetString(0), Category = reader.GetString(1), Body = reader.GetString(2), Embedding = await reader.GetFieldValueAsync<float[]>(3) });
        }

        return [.. documents];
    }
}
