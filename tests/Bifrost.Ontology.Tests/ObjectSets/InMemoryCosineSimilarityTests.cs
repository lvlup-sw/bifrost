using Bifrost.Ontology.Descriptors;
using Bifrost.Ontology.Embeddings;
using Bifrost.Ontology.Knowledge;
using Bifrost.Ontology.ObjectSets;

namespace Bifrost.Ontology.Tests.ObjectSets;

public class InMemoryCosineSimilarityTests
{
    [Test]
    [Arguments(1)]
    [Arguments(3)]
    [Arguments(7)]
    [Arguments(8)]
    [Arguments(15)]
    [Arguments(16)]
    [Arguments(64)]
    [Arguments(384)]
    [Arguments(768)]
    [Arguments(1536)]
    public async Task CosineSimilarity_MatchesScalarReferenceAcrossVectorLengths(int dimensions)
    {
        var rng = new Random(1234 + dimensions);
        var left = new float[dimensions];
        var right = new float[dimensions];
        for (var i = 0; i < dimensions; i++)
        {
            left[i] = (float)(rng.NextDouble() * 2.0 - 1.0);
            right[i] = (float)(rng.NextDouble() * 2.0 - 1.0);
        }

        var expected = ScalarCosineSimilarity(left, right);
        var actual = InMemoryObjectSetProvider.CosineSimilarity(left, right);

        await Assert.That(Math.Abs(actual - expected)).IsLessThan(1e-5);
    }

    [Test]
    public async Task CosineSimilarity_EdgeCases_ReturnsZeroAndRespectsBounds()
    {
        await Assert.That(InMemoryObjectSetProvider.CosineSimilarity([], [])).IsEqualTo(0.0);
        await Assert.That(InMemoryObjectSetProvider.CosineSimilarity([1f, 2f], [1f, 2f, 3f])).IsEqualTo(0.0);
        await Assert.That(InMemoryObjectSetProvider.CosineSimilarity([0f, 0f, 0f], [1f, 2f, 3f])).IsEqualTo(0.0);
        await Assert.That(InMemoryObjectSetProvider.CosineSimilarity([0f, 0f, 0f], [0f, 0f, 0f])).IsEqualTo(0.0);
        await Assert.That(InMemoryObjectSetProvider.CosineSimilarity([float.NaN, 1f], [1f, 1f])).IsEqualTo(0.0);

        var identical = InMemoryObjectSetProvider.CosineSimilarity([0.6f, 0.8f], [0.6f, 0.8f]);
        var opposite = InMemoryObjectSetProvider.CosineSimilarity([0.6f, 0.8f], [-0.6f, -0.8f]);
        var orthogonal = InMemoryObjectSetProvider.CosineSimilarity([1f, 0f], [0f, 1f]);

        await Assert.That(identical).IsEqualTo(1.0).Within(1e-6);
        await Assert.That(opposite).IsEqualTo(-1.0).Within(1e-6);
        await Assert.That(orthogonal).IsEqualTo(0.0).Within(1e-6);
    }

    [Test]
    public async Task CosineSimilarity_ExtremeMagnitudes_DoesNotDependOnScale()
    {
        var huge = InMemoryObjectSetProvider.CosineSimilarity([1e19f, 1e19f, 1e19f, 1e19f], [1e19f, 1e19f, 1e19f, 1e19f]);
        var tiny = InMemoryObjectSetProvider.CosineSimilarity([1e-30f, 2e-30f], [1e-30f, 2e-30f]);
        var tinyOpposite = InMemoryObjectSetProvider.CosineSimilarity([1e-30f, 2e-30f], [-1e-30f, -2e-30f]);

        await Assert.That(huge).IsEqualTo(1.0).Within(1e-6);
        await Assert.That(tiny).IsEqualTo(1.0).Within(1e-6);
        await Assert.That(tinyOpposite).IsEqualTo(-1.0).Within(1e-6);
    }

    [Test]
    [Arguments(16, 1e-30f)]
    [Arguments(64, 1e-30f)]
    [Arguments(67, 1e-20f)]
    [Arguments(64, 1e-42f)]
    public async Task CosineSimilarity_TinyVectorsOfSimdLength_DoesNotDependOnScale(int dimensions, float scale)
    {
        var vector = Enumerable.Range(0, dimensions).Select(index => scale * (1 + (index % 3))).ToArray();
        var negated = vector.Select(value => -value).ToArray();
        var unit = Enumerable.Repeat(1f, dimensions).ToArray();

        await Assert.That(InMemoryObjectSetProvider.CosineSimilarity(vector, vector)).IsEqualTo(1.0).Within(1e-6);
        await Assert.That(InMemoryObjectSetProvider.CosineSimilarity(vector, negated)).IsEqualTo(-1.0).Within(1e-6);
        await Assert.That(InMemoryObjectSetProvider.CosineSimilarity(new float[dimensions], unit)).IsEqualTo(0.0);
    }

    [Test]
    public async Task SearchVectorAsync_SymbolKeyOnlyDescriptor_RanksWithSimdCosineWithoutClrType()
    {
        var descriptor = new ObjectTypeDescriptor
        {
            Name = "ts_document",
            DomainName = "polyglot",
            ClrType = null,
            SymbolKey = "scip-typescript npm pkg 1.0.0 TsDocument#",
            IdAccessor = item => ((PolyglotSearchableDoc)item).Id,
            KeyProperty = new PropertyDescriptor("Id", typeof(string)),
        };

        var graph = new OntologyGraph(
            domains: [new DomainDescriptor("polyglot") { ObjectTypes = [descriptor] }],
            objectTypes: [descriptor],
            interfaces: [],
            crossDomainLinks: [],
            workflowChains: []);

        var embeddingProvider = Substitute.For<IEmbeddingProvider>();
        embeddingProvider.Dimensions.Returns(3);
        embeddingProvider.EmbedAsync("target query", Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult(new[] { 1.0f, 0.0f, 0.0f }));

        var provider = new InMemoryObjectSetProvider(graph, embeddingProvider);
        provider.Seed(new PolyglotSearchableDoc("doc-low", [0.0f, 1.0f, 0.0f]), "low", descriptorName: "ts_document");
        provider.Seed(new PolyglotSearchableDoc("doc-high", [0.9f, 0.1f, 0.0f]), "high", descriptorName: "ts_document");
        provider.Seed(new PolyglotSearchableDoc("doc-tie-b", [1.0f, 0.0f, 0.0f]), "tie-b", descriptorName: "ts_document");
        provider.Seed(new PolyglotSearchableDoc("doc-tie-a", [1.0f, 0.0f, 0.0f]), "tie-a", descriptorName: "ts_document");

        var root = new RootExpression(typeof(PolyglotSearchableDoc), "ts_document");
        var similarity = new SimilarityExpression(root, "target query", topK: 10, minRelevance: 0.5);

        IKnowledgeSearchProvider searchProvider = provider;
        var result = await searchProvider.SearchVectorAsync<PolyglotSearchableDoc>(similarity, CancellationToken.None);

        await Assert.That(result.Items).HasCount().EqualTo(3);
        await Assert.That(result.Items[0].Id).IsEqualTo("doc-tie-a");
        await Assert.That(result.Items[1].Id).IsEqualTo("doc-tie-b");
        await Assert.That(result.Items[2].Id).IsEqualTo("doc-high");
        await Assert.That(result.Scores[0]).IsEqualTo(1.0).Within(1e-6);
    }

    private static double ScalarCosineSimilarity(float[] a, float[] b)
    {
        double dot = 0;
        double magA = 0;
        double magB = 0;
        for (var i = 0; i < a.Length; i++)
        {
            dot += a[i] * b[i];
            magA += a[i] * a[i];
            magB += b[i] * b[i];
        }

        var denom = Math.Sqrt(magA) * Math.Sqrt(magB);
        return denom == 0 ? 0.0 : dot / denom;
    }

    private sealed record PolyglotSearchableDoc(string Id, float[] Embedding) : ISearchable;
}
