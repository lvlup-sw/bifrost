using System.Linq.Expressions;

using Microsoft.Extensions.DependencyInjection;

using ModelContextProtocol;
using ModelContextProtocol.Protocol;

using Strategos.Ontology.Descriptors;
using Strategos.Ontology.Knowledge;

namespace Strategos.Ontology.MCP.Hosting;

/// <summary>Registers the retrieval profiles an authenticated MCP endpoint can execute.</summary>
public static class ScopedOntologySearchRegistration
{
    /// <summary>Enables bounded semantic queries for one domain-qualified object type.</summary>
    /// <remarks>The host must configure the storage and embedding provider for the pinned profile.</remarks>
    public static IServiceCollection AddScopedOntologySearch<T>(
        this IServiceCollection services,
        ActionSubject subject,
        KnowledgeRetrievalProfile profile,
        KnowledgeSearchMode mode,
        Expression<Func<T, string>>? lexicalField = null,
        int topK = 5,
        double minimumVectorRelevance = 0.7) where T : class
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(subject);
        ArgumentNullException.ThrowIfNull(profile);
        ArgumentOutOfRangeException.ThrowIfLessThan(topK, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(topK, OntologyQueryTool.MaxPageSize);
        if (!Enum.IsDefined(mode) || !double.IsFinite(minimumVectorRelevance) || minimumVectorRelevance is < 0 or > 1)
        {
            throw new ArgumentException("Use a supported retrieval mode and a finite relevance between zero and one.");
        }

        if ((mode != KnowledgeSearchMode.Lexical && profile.EmbeddingModel is null) ||
            (mode != KnowledgeSearchMode.Vector && lexicalField is null))
        {
            throw new ArgumentException("The retrieval profile requires an embedding model or lexical field for each enabled search leg.");
        }

        if (services.Any(entry => entry.ServiceType == typeof(ScopedOntologySearch) && Equals(entry.ServiceKey, subject)))
        {
            throw new InvalidOperationException("A scoped retrieval profile already exists for this object type.");
        }

        return services.AddKeyedSingleton(subject, new ScopedOntologySearch(typeof(T), async (graph, knowledge, scope, input, ct) =>
        {
            var source = input.LinkedSelection is null
                ? knowledge.For<T>(scope, subject)
                : input.LinkedSelection as KnowledgeObjectSet<T>
                    ?? throw new NotSupportedException("The retrieval profile does not match the scoped link target.");
            int limit = input.TopK ?? topK;
            if (limit < 1 || limit > topK)
            {
                throw new McpProtocolException("The requested topK is outside the host's semantic search limit.", McpErrorCode.InvalidParams);
            }

            var request = new SemanticQueryRequest(
                input.ObjectType, input.Query, limit, minimumVectorRelevance, null,
                input.Filter, input.TraverseLink, input.InterfaceName, input.Include);
            if (!knowledge.MatchesInterface(subject, input.InterfaceName))
            {
                return SemanticQueryResult.FromRequest(request, [], [], null, ResponseMeta.ForGraph(graph));
            }

            if (input.Predicate is not null)
            {
                source = source.Where(input.Predicate as Expression<Func<T, bool>>
                    ?? throw new NotSupportedException("The filter does not match the scoped descriptor."));
            }

            var search = await source.SearchWithLegsAsync(
                profile, mode, input.Query, limit, lexicalField, minimumVectorRelevance, ct);
            var hits = search.Result.Hits;
            HybridMeta? hybridMeta = null;
            if (mode == KnowledgeSearchMode.Hybrid)
            {
                if (search.Lexical.IsEmpty)
                {
                    hits = search.Vector;
                    hybridMeta = new(Hybrid: false, Degraded: "sparse-empty");
                }
                else
                {
                    hybridMeta = new(Hybrid: true, FusionMethod: "reciprocal",
                        DenseTopScore: search.Vector.FirstOrDefault()?.Score, SparseTopScore: search.Lexical[0].Score);
                }
            }

            return SemanticQueryResult.FromRequest(
                request, [.. hits.Select(hit => hit.Item)], [.. hits.Select(hit => hit.Score)],
                hybridMeta, ResponseMeta.ForGraph(graph));
        }));
    }
}

internal sealed record ScopedOntologySearch(
    Type ObjectType,
    Func<OntologyGraph, KnowledgeQuery, KnowledgeScope, ScopedOntologySearchInput, CancellationToken, Task<SemanticQueryResult>> SearchAsync);

internal sealed record ScopedOntologySearchInput(
    string ObjectType, string Query, string? Filter, string? TraverseLink, string? InterfaceName, string? Include,
    int? TopK, LambdaExpression? Predicate, object? LinkedSelection);
