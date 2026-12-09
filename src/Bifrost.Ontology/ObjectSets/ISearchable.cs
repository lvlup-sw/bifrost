using System.Diagnostics.CodeAnalysis;

namespace Bifrost.Ontology.ObjectSets;

/// <summary>
/// Marker interface for vector-searchable domain objects.
/// </summary>
public interface ISearchable
{
    /// <summary>
    /// Gets the embedding vector for this object.
    /// </summary>
    [SuppressMessage("Performance", "CA1819:Properties should not return arrays", Justification = "An embedding vector is float[] end to end: IEmbeddingProvider returns it and pgvector consumes it.")]
    float[] Embedding { get; }
}
