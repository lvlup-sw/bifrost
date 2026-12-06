namespace Strategos.Ontology.MCP.Tests;

public class OntologyServerCapabilitiesProviderTests
{
    // Arrange
    //
    // Act
    //
    // Assert — wire-format prefixed version, same envelope as ResponseMeta
    [Test]
    public async Task GetServerCapabilities_ReturnsCurrentGraphVersion()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var provider = new OntologyServerCapabilitiesProvider(graph);

        var capabilities = provider.GetServerCapabilities();

        await Assert.That(capabilities.OntologyVersion).IsEqualTo("sha256:" + graph.Version);
    }

    // The constructor must reject a null graph eagerly so callers see the
    // bug at composition time rather than later at GetServerCapabilities().
    [Test]
    public async Task OntologyServerCapabilitiesProvider_NullGraph_Throws()
    {
        await Assert.That(() => new OntologyServerCapabilitiesProvider(null!))
            .Throws<ArgumentNullException>();
    }
}
