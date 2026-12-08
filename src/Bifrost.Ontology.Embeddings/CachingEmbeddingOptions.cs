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
    /// Gets or sets the expiration applied when writing to an L2 <see cref="Microsoft.Extensions.Caching.Hybrid.HybridCache"/>.
    /// Defaults to 7 days: keys are content-addressed (model, provider and normalized text), so a
    /// cached vector never goes stale. Set to <c>null</c> to use the cache's default duration.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The HybridCache's own L1 copy is kept for at most one minute whatever this value is, because
    /// the provider already keeps hot vectors in its own bounded L1.
    /// </para>
    /// </remarks>
    public TimeSpan? L2Expiration { get; set; } = TimeSpan.FromDays(7);
}
