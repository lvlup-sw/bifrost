namespace Bifrost.Ontology.Embeddings;

/// <summary>
/// Configuration options for <see cref="CachingEmbeddingProvider"/>.
/// </summary>
public sealed class CachingEmbeddingOptions
{
    /// <summary>
    /// Gets or sets the maximum number of embeddings held in the L1 in-memory cache.
    /// Defaults to 10,000 entries. Must be at least 3.
    /// </summary>
    public int Capacity { get; set; } = 10_000;

    /// <summary>
    /// Gets or sets the embedding model identifier included in cache keys so vectors
    /// from distinct models never collide.
    /// </summary>
    public string Model { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the optional expiration applied when writing to an L2 <see cref="Microsoft.Extensions.Caching.Hybrid.HybridCache"/>.
    /// </summary>
    public TimeSpan? L2Expiration { get; set; }
}
