using System.Collections.Immutable;
using Strategos.Ontology.Descriptors;

namespace Strategos.Ontology.Knowledge;

/// <summary>Retrieval strategies offered by the query-only capability.</summary>
public enum KnowledgeSearchMode
{
    /// <summary>Rank text matches.</summary>
    Lexical,
    /// <summary>Rank embedding similarity.</summary>
    Vector,
    /// <summary>Fuse lexical and vector ranks.</summary>
    Hybrid,
}

/// <summary>Identity of the host's registered source, model, and retrieval configuration.</summary>
public sealed record KnowledgeRetrievalProfile
{
    /// <summary>Names a retrieval profile and an immutable index version.</summary>
    public KnowledgeRetrievalProfile(string profileId, string indexVersion, string? embeddingModel = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(profileId);
        ArgumentException.ThrowIfNullOrWhiteSpace(indexVersion);
        if (embeddingModel is not null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(embeddingModel);
        }

        ProfileId = profileId;
        IndexVersion = indexVersion;
        EmbeddingModel = embeddingModel;
    }

    /// <summary>Registered retrieval profile.</summary>
    public string ProfileId { get; }

    /// <summary>Immutable index version.</summary>
    public string IndexVersion { get; }

    /// <summary>Embedding model and version, when present.</summary>
    public string? EmbeddingModel { get; }
}

/// <summary>Scored result with the stable identity of its source object.</summary>
public sealed record KnowledgeHit<T>(string ObjectId, T Item, double Score);

/// <summary>Ranked evidence with its descriptor and retrieval provenance.</summary>
public sealed record KnowledgeSearchResult<T>(
    ActionSubject Subject, KnowledgeRetrievalProfile Profile, KnowledgeSearchMode Mode, ImmutableArray<KnowledgeHit<T>> Hits)
{
    /// <summary>Whether the query found no eligible evidence.</summary>
    public bool Abstained => Hits.IsEmpty;
}
