using System.Text.Json;
using Strategos.Ontology;
using Strategos.Ontology.Builder;

namespace Strategos.Ontology.MCP.Tests;

public class ResponseMetaTests
{
    // Arrange & Act
    //
    // Assert — value flows through unchanged via the positional record.
    [Test]
    public async Task ResponseMeta_Construction_StoresOntologyVersion()
    {
        var meta = new ResponseMeta("sha256:abc");

        await Assert.That(meta.OntologyVersion).IsEqualTo("sha256:abc");
    }

    // The inner `OntologyVersion` field is pinned via [JsonPropertyName]
    // so the wire form is "ontologyVersion" regardless of naming policy —
    // the MCP SDK applies JsonSerializerDefaults.Web (camelCase) but other
    // hosts may not, so we lock the contract here.
    //
    // Act — bare serializer (no naming policy); the attribute still wins.
    //
    // Assert
    [Test]
    public async Task ResponseMeta_JsonSerialization_EmitsOntologyVersionPropertyName()
    {
        var wrap = new Wrap(new ResponseMeta("sha256:abc"));

        var json = JsonSerializer.Serialize(wrap);

        await Assert.That(json).Contains("\"ontologyVersion\"");
        await Assert.That(json).DoesNotContain("\"OntologyVersion\"");
        await Assert.That(json).Contains("sha256:abc");
    }

    // Arrange — bare hex on the graph; the wire form gains the prefix.
    //
    // Act
    //
    // Assert
    [Test]
    public async Task ForGraph_StampsSha256PrefixOnGraphVersion()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();

        var meta = ResponseMeta.ForGraph(graph);

        await Assert.That(meta.OntologyVersion).IsEqualTo("sha256:" + graph.Version);
        await Assert.That(graph.Version.StartsWith("sha256:")).IsFalse();
    }

    // The internal helper must not double-prefix already-prefixed values.
    [Test]
    public async Task WireFormat_IsIdempotent_DoesNotDoublePrefix()
    {
        var bare = "abcdef0123";
        var once = ResponseMeta.WireFormat(bare);
        var twice = ResponseMeta.WireFormat(once);

        await Assert.That(once).IsEqualTo("sha256:" + bare);
        await Assert.That(twice).IsEqualTo(once);
    }

    private sealed record Wrap(ResponseMeta Meta);
}
