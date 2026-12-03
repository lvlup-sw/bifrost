// =============================================================================
// <copyright file="SeededDocumentSearch.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Ontology.ObjectSets;

namespace Strategos.Benchmarks.Fixtures;

internal sealed class SeededDocumentSearch
{
    private static readonly RootExpression Root = new(typeof(TestDocument), nameof(TestDocument));

    private readonly InMemoryObjectSetProvider provider = new();

    public SeededDocumentSearch(int documentCount)
    {
        // The original fixture added documents on one thread and enumerated its bag newest first.
        foreach (var document in TestDocuments.CreateDocuments(documentCount).Reverse())
        {
            this.provider.Seed(document, document.Content);
        }
    }

    public Task<ScoredObjectSetResult<TestDocument>> SearchAsync(string query, int topK, double minRelevance) =>
        this.provider.ExecuteSimilarityAsync<TestDocument>(new SimilarityExpression(Root, query, topK, minRelevance));
}
