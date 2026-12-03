// =============================================================================
// <copyright file="SearchBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Benchmarks.Fixtures;

using BenchmarkDotNet.Attributes;

namespace Strategos.Benchmarks.Subsystems.VectorSearch;

/// <summary>
/// Benchmarks for seeded keyword similarity with varying document counts and top-K limits.
/// </summary>
/// <remarks>
/// <para>
/// These benchmarks exercise the in-memory Ontology provider's seeded keyword similarity path.
/// </para>
/// <para>
/// Performance characteristics:
/// <list type="bullet">
/// <item>TopK=5 versus TopK=20 compares result collection at two limits</item>
/// <item>Minimum relevance filters candidates before ranking</item>
/// </list>
/// </para>
/// </remarks>
[MemoryDiagnoser]
public class SearchBenchmarks
{
    private SeededDocumentSearch search = null!;
    private string query = null!;

    /// <summary>
    /// Gets or sets the number of documents in the search corpus.
    /// </summary>
    [Params(100, 1000, 10000)]
    public int DocumentCount { get; set; }

    /// <summary>
    /// Sets up the benchmark by populating the vector store with test documents.
    /// </summary>
    [GlobalSetup]
    public void GlobalSetup()
    {
        this.search = new SeededDocumentSearch(this.DocumentCount);

        // Use a consistent query for all benchmarks
        var queries = TestDocuments.CreateQueries(1);
        this.query = queries[0];
    }

    /// <summary>
    /// Benchmarks search with TopK=5 (retrieve top 5 results).
    /// </summary>
    /// <returns>A task representing the asynchronous benchmark operation.</returns>
    [Benchmark(Baseline = true)]
    public async Task<int> SearchAsync_TopK5()
    {
        var results = await this.search.SearchAsync(this.query, topK: 5, minRelevance: 0.0);
        return results.Items.Count;
    }

    /// <summary>
    /// Benchmarks search with TopK=20 (retrieve top 20 results).
    /// </summary>
    /// <returns>A task representing the asynchronous benchmark operation.</returns>
    /// <remarks>
    /// <para>
    /// Comparing TopK=5 with TopK=20 shows how result collection changes with the limit.
    /// </para>
    /// </remarks>
    [Benchmark]
    public async Task<int> SearchAsync_TopK20()
    {
        var results = await this.search.SearchAsync(this.query, topK: 20, minRelevance: 0.0);
        return results.Items.Count;
    }

    /// <summary>
    /// Benchmarks search with minimum relevance filtering enabled.
    /// </summary>
    /// <returns>A task representing the asynchronous benchmark operation.</returns>
    /// <remarks>
    /// <para>
    /// This benchmark measures search with a threshold applied before sorting.
    /// </para>
    /// </remarks>
    [Benchmark]
    public async Task<int> SearchAsync_WithMinRelevance()
    {
        var results = await this.search.SearchAsync(this.query, topK: 10, minRelevance: 0.5);
        return results.Items.Count;
    }
}
