using System.Collections.Immutable;
using System.Linq.Expressions;
using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.ObjectSets;
using Bifrost.Ontology.Retrieval;

namespace Bifrost.Ontology.Knowledge;

/// <summary>An immutable query whose root and each link traversal retain the caller's visibility restrictions.</summary>
/// <typeparam name="T">Object type in the selected descriptor.</typeparam>
public sealed class KnowledgeObjectSet<T> where T : class
{
    private readonly KnowledgeQuery _query;
    private readonly KnowledgeScope _scope;
    private readonly ObjectSet<T> _source;
    private readonly IKnowledgeSearchProvider _provider;

    internal KnowledgeObjectSet(
        KnowledgeQuery query, KnowledgeScope scope, ObjectSet<T> source, IKnowledgeSearchProvider provider)
    {
        _query = query;
        _scope = scope;
        _source = source;
        _provider = provider;
    }

    /// <summary>Adds a predicate while retaining the visibility restrictions.</summary>
    public KnowledgeObjectSet<T> Where(Expression<Func<T, bool>> predicate)
    {
        ArgumentNullException.ThrowIfNull(predicate);
        return new(_query, _scope, _source.Where(predicate), _provider);
    }

    /// <summary>Traverses a registered link and authorizes access to the target descriptor.</summary>
    public KnowledgeObjectSet<TLinked> TraverseLink<TLinked>(string name) where TLinked : class
        => _query.Scope(_scope, _source.TraverseLink<TLinked>(name));

    internal KnowledgeObjectSet<TLinked> TraverseLink<TLinked>(string linkName, string target, bool requireDirectJunction = false)
        where TLinked : class =>
        _query.Scope(_scope, _source.TraverseLink<TLinked>(linkName, target, requireDirectJunction));

    internal ObjectTypeDescriptor ResolveTraversalTarget(string linkName) =>
        _source.ResolveTraversalTarget<object>(linkName, explicitDescriptorName: null)
        ?? throw new NotSupportedException("The traversal target has no registered descriptor.");

    /// <summary>Materializes a bounded page of visible objects.</summary>
    public Task<ObjectSetResult<T>> ReadAsync(int limit, int offset = 0, CancellationToken cancellationToken = default)
        => _provider.ReadScopedAsync<T>(new PageExpression(_source.Expression, offset, limit), cancellationToken);

    /// <summary>Searches the visible set and records the host's retrieval profile with the result.</summary>
    /// <remarks>Lexical scores count occurrences of any complete query term, ignoring case and punctuation.</remarks>
    public async Task<KnowledgeSearchResult<T>> SearchAsync(
        KnowledgeRetrievalProfile profile,
        KnowledgeSearchMode mode,
        string query,
        int topK,
        Expression<Func<T, string>>? lexicalField = null,
        double minimumVectorRelevance = 0.7,
        CancellationToken cancellationToken = default) =>
        (await SearchWithLegsAsync(profile, mode, query, topK, lexicalField, minimumVectorRelevance, cancellationToken)).Result;

    internal Task<KnowledgeSearchExecution<T>> SearchWithLegsAsync(
        KnowledgeRetrievalProfile profile,
        KnowledgeSearchMode mode,
        string query,
        int topK,
        Expression<Func<T, string>>? lexicalField,
        double minimumVectorRelevance,
        CancellationToken cancellationToken) =>
        SearchCoreAsync(profile, mode, query, topK, lexicalField, minimumVectorRelevance, queryVector: null, cancellationToken);

    /// <summary>Ranks visible objects using a supplied embedding for the selected model.</summary>
    /// <remarks>Supply both a lexical query and field to fuse the lexical and vector ranks.</remarks>
    public async Task<KnowledgeSearchResult<T>> SearchByEmbeddingAsync(
        KnowledgeRetrievalProfile profile,
        string embeddingModel,
        ReadOnlyMemory<float> queryVector,
        int topK,
        string? lexicalQuery = null,
        Expression<Func<T, string>>? lexicalField = null,
        double minimumVectorRelevance = 0.7,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(profile);
        ArgumentException.ThrowIfNullOrWhiteSpace(embeddingModel);
        if (!string.Equals(embeddingModel, profile.EmbeddingModel, StringComparison.Ordinal))
        {
            throw new ArgumentException("The query embedding must match the retrieval profile's model.", nameof(embeddingModel));
        }

        if ((lexicalQuery is null) != (lexicalField is null))
        {
            throw new ArgumentException("Supply both a lexical query and field for hybrid search.");
        }

        var vector = queryVector.ToArray();
        if (!vector.All(float.IsFinite) || !vector.Any(value => value != 0))
        {
            throw new ArgumentException("The query embedding must be finite and nonzero.", nameof(queryVector));
        }

        var mode = lexicalQuery is null ? KnowledgeSearchMode.Vector : KnowledgeSearchMode.Hybrid;
        return (await SearchCoreAsync(profile, mode, lexicalQuery ?? string.Empty, topK, lexicalField,
            minimumVectorRelevance, vector, cancellationToken)).Result;
    }

    private async Task<KnowledgeSearchExecution<T>> SearchCoreAsync(
        KnowledgeRetrievalProfile profile,
        KnowledgeSearchMode mode,
        string query,
        int topK,
        Expression<Func<T, string>>? lexicalField,
        double minimumVectorRelevance,
        float[]? queryVector,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(profile);
        if (queryVector is null || mode != KnowledgeSearchMode.Vector)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(query);
        }

        ArgumentOutOfRangeException.ThrowIfLessThan(topK, 1);
        if (!Enum.IsDefined(mode))
        {
            throw new ArgumentOutOfRangeException(nameof(mode));
        }

        if (mode != KnowledgeSearchMode.Lexical)
        {
            if (profile.EmbeddingModel is null)
            {
                throw new ArgumentException("Vector retrieval requires an embedding model identity.", nameof(profile));
            }

            if (!double.IsFinite(minimumVectorRelevance) || minimumVectorRelevance is < 0 or > 1)
            {
                throw new ArgumentOutOfRangeException(nameof(minimumVectorRelevance));
            }
        }

        if (mode != KnowledgeSearchMode.Vector)
        {
            ArgumentNullException.ThrowIfNull(lexicalField);
        }

        ImmutableArray<KnowledgeHit<T>> lexical = [];
        ImmutableArray<KnowledgeHit<T>> vector = [];
        if (mode != KnowledgeSearchMode.Vector)
        {
            lexical = ToHits(await _provider.SearchLexicalAsync<T>(_source.Expression, lexicalField!, query, topK, cancellationToken));
        }

        if (mode != KnowledgeSearchMode.Lexical)
        {
            var expression = new SimilarityExpression(_source.Expression, query, topK, minimumVectorRelevance,
                queryVector: queryVector);
            vector = ToHits(await _provider.SearchVectorAsync<T>(expression, cancellationToken));
        }

        var hits = mode switch
        {
            KnowledgeSearchMode.Hybrid => Fuse(lexical, vector, topK),
            KnowledgeSearchMode.Lexical => lexical,
            _ => vector,
        };

        return new(new(_source.Subject, profile, mode, hits), lexical, vector);
    }

    private ImmutableArray<KnowledgeHit<T>> ToHits(ScoredObjectSetResult<T> results) =>
        [.. results.Items.Zip(results.Scores, (item, score) => new KnowledgeHit<T>(_source.ProjectObjectId(item), item, score))];

    private static ImmutableArray<KnowledgeHit<T>> Fuse(
        ImmutableArray<KnowledgeHit<T>> lexical, ImmutableArray<KnowledgeHit<T>> vector, int topK)
    {
        var objects = lexical.Concat(vector)
            .GroupBy(hit => hit.ObjectId, StringComparer.Ordinal)
            .ToDictionary(group => group.Key, group => group.First().Item, StringComparer.Ordinal);
        var fused = RankFusion.Reciprocal([Ranks(lexical), Ranks(vector)], topK: topK);
        return [.. fused.Select(result => new KnowledgeHit<T>(result.DocumentId, objects[result.DocumentId], result.FusedScore))];

        static RankedCandidate[] Ranks(ImmutableArray<KnowledgeHit<T>> hits) =>
            [.. hits.Select((hit, index) => new RankedCandidate(hit.ObjectId, index + 1))];
    }
}

internal readonly record struct KnowledgeSearchExecution<T>(
    KnowledgeSearchResult<T> Result,
    ImmutableArray<KnowledgeHit<T>> Lexical,
    ImmutableArray<KnowledgeHit<T>> Vector);
