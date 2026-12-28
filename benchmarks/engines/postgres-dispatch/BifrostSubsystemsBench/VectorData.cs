using System.Numerics.Tensors;
using System.Text.Json.Serialization;

using Bifrost.Numerics;
using Bifrost.Ontology;
using Bifrost.Ontology.Builder;
using Bifrost.Ontology.ObjectSets;

namespace BifrostSubsystemsBench;

internal sealed class Document : ISearchable
{
    public string Id { get; set; } = string.Empty;

    public string Category { get; set; } = string.Empty;

    public string Body { get; set; } = string.Empty;

    [JsonIgnore]
    public float[] Embedding { get; set; } = [];

    /// <summary>The stored text of the document. The census compares it.</summary>
    [JsonIgnore]
    public (string Id, string Category, string Body) Text => (Id, Category, Body);
}

internal sealed class DocumentOntology : DomainOntology
{
    /// <summary>The descriptor needs a constant, so the driver fails if the profile asks for another size.</summary>
    public const int Dimensions = 384;

    public override string DomainName => "bench";

    protected override void Define(IOntologyBuilder builder) => builder.Object<Document>(nameof(Document), document =>
    {
        document.Key(item => item.Id);
        document.Property(item => item.Category).Required();
        document.Property(item => item.Body).Required();
        document.Property(item => item.Embedding).Vector(Dimensions);
    });
}

/// <summary>
/// Seeded unit vectors. Each one is a point of a mixture of <see cref="Clusters"/> Gaussians in <see cref="Latent"/> dimensions,
/// projected to the full size, plus noise. Independent coordinates would have no near neighbours, so recall would mean nothing.
/// </summary>
internal sealed class VectorData
{
    private const int Latent = 32;
    private const int Clusters = 64;
    private const float ClusterSpread = 0.8f;
    private const float Noise = 0.5f;

    private readonly ulong _seed;
    private readonly int _categories;
    private readonly float[] _projection;
    private readonly float[] _centroids;

    public VectorData(int seed, int categories)
    {
        _seed = (ulong)seed;
        _categories = categories;
        _projection = [.. Enumerable.Range(0, DocumentOntology.Dimensions * Latent).Select(i => Normal(Stream.Projection, 0, i))];
        _centroids = [.. Enumerable.Range(0, Clusters * Latent).Select(i => Normal(Stream.Centroid, 0, i))];
    }

    private enum Stream : ulong
    {
        Projection = 1,
        Centroid,
        Document,
        Query,
        WarmUpQuery,
        Category,
        DocumentCluster,
        QueryCluster,
        WarmUpQueryCluster,
    }

    public Document Document(int index) => new()
    {
        Id = $"d{index}",
        Category = $"c{(int)(Uniform(Stream.Category, 0, index) * _categories)}",
        Body = $"term{index % 1000} document {index}",
        Embedding = Vector(Stream.Document, Stream.DocumentCluster, index),
    };

    /// <summary>Query <paramref name="index"/> and the category of its filter.</summary>
    public (float[] Vector, string Category) Query(int index, bool warmUp) =>
        (warmUp ? Vector(Stream.WarmUpQuery, Stream.WarmUpQueryCluster, index) : Vector(Stream.Query, Stream.QueryCluster, index), $"c{index % _categories}");

    /// <summary>The exact nearest documents by a full scan, nearest first. A null category takes all documents.</summary>
    public static string[] Nearest(IReadOnlyList<Document> documents, float[] query, string? category, int topK)
    {
        var nearest = new PriorityQueue<string, float>();
        foreach (Document document in documents)
        {
            if (category is not null && document.Category != category)
            {
                continue;
            }

            float similarity = (float)VectorMath.CosineSimilarity(query, document.Embedding);
            if (nearest.Count < topK)
            {
                nearest.Enqueue(document.Id, similarity);
            }
            else
            {
                nearest.EnqueueDequeue(document.Id, similarity);
            }
        }

        return [.. nearest.UnorderedItems.OrderByDescending(item => item.Priority).Select(item => item.Element)];
    }

    private static ulong Mix(ulong value)
    {
        value += 0x9E3779B97F4A7C15;
        value = (value ^ (value >> 30)) * 0xBF58476D1CE4E5B9;
        value = (value ^ (value >> 27)) * 0x94D049BB133111EB;
        return value ^ (value >> 31);
    }

    private float[] Vector(Stream stream, Stream clusters, int index)
    {
        int cluster = (int)(Uniform(clusters, 0, index) * Clusters);
        float[] vector = new float[DocumentOntology.Dimensions];
        for (int i = 0; i < Latent; i++)
        {
            float latent = (ClusterSpread * _centroids[(cluster * Latent) + i]) + Normal(stream, index, i);
            TensorPrimitives.MultiplyAdd(_projection.AsSpan(i * vector.Length, vector.Length), latent, vector, vector);
        }

        for (int i = 0; i < vector.Length; i++)
        {
            vector[i] += Noise * Normal(stream, index, Latent + i);
        }

        TensorPrimitives.Divide(vector, TensorPrimitives.Norm(vector), vector);
        return vector;
    }

    /// <summary>A number in [0, 1) that depends only on the seed and the three coordinates.</summary>
    private double Uniform(Stream stream, int row, int column) =>
        (Mix(Mix(Mix(Mix(_seed) + (ulong)stream) + (ulong)row) + (ulong)column) >> 11) * (1.0 / (1UL << 53));

    private float Normal(Stream stream, int row, int column) =>
        (float)(Math.Sqrt(-2 * Math.Log(1 - Uniform(stream, row, 2 * column))) * Math.Cos(2 * Math.PI * Uniform(stream, row, (2 * column) + 1)));
}
