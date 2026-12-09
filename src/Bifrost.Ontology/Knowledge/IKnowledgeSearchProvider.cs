using System.Linq.Expressions;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Ontology.Knowledge;

/// <summary>Executes scoped queries after applying the full expression, including filters on each traversal hop.</summary>
public interface IKnowledgeSearchProvider
{
    /// <summary>Reads one bounded page from a fully scoped expression.</summary>
    Task<ObjectSetResult<T>> ReadScopedAsync<T>(PageExpression expression, CancellationToken cancellationToken)
        where T : class;

    /// <summary>Ranks visible objects by their lexical match to the query.</summary>
    Task<ScoredObjectSetResult<T>> SearchLexicalAsync<T>(
        ObjectSetExpression source, Expression<Func<T, string>> field, string query, int topK, CancellationToken cancellationToken)
        where T : class;

    /// <summary>Ranks visible objects using embeddings. This operation requires vector search.</summary>
    Task<ScoredObjectSetResult<T>> SearchVectorAsync<T>(SimilarityExpression expression, CancellationToken cancellationToken)
        where T : class;
}
