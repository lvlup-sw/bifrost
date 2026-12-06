using System.Text.Json;

namespace Strategos.Ontology.MCP.Tests;

public class OntologyExploreToolMetaTests
{
    // Arrange
    //
    // Act
    //
    // Assert — wire-format prefixed version
    [Test]
    public async Task Explore_ResultCarriesMetaWithGraphVersion()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var tool = new OntologyExploreTool(graph);

        var result = tool.Explore("domains");

        await Assert.That(result.Meta).IsNotNull();
        await Assert.That(result.Meta.OntologyVersion).IsEqualTo("sha256:" + graph.Version);
    }

    // unknown-scope fallback
    //
    // Traversal branch (traverseFrom + domain set)
    [Test]
    public async Task Explore_AllScopes_CarryMeta()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var tool = new OntologyExploreTool(graph);
        var expected = "sha256:" + graph.Version;

        string[] scopes = [
            "domains",
            "objectTypes",
            "actions",
            "links",
            "events",
            "interfaces",
            "workflowChains",
            "vectorProperties",
            "this-scope-does-not-exist",
        ];

        foreach (var scope in scopes)
        {
            var result = tool.Explore(scope, domain: "trading", objectType: "TestPosition");
            await Assert.That(result.Meta).IsNotNull();
            await Assert.That(result.Meta.OntologyVersion).IsEqualTo(expected);
        }

        var traversal = tool.Explore("links", domain: "trading", traverseFrom: "TestPosition", maxDepth: 1);
        await Assert.That(traversal.Meta.OntologyVersion).IsEqualTo(expected);
    }

    // Wire-format proof: the JSON property name is "_meta", not "Meta".
    // MCP clients dispatch on _meta, so this is load-bearing.
    [Test]
    public async Task ExploreResult_Json_KeysMetaAsUnderscoreMeta()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var tool = new OntologyExploreTool(graph);
        var result = tool.Explore("domains");

        var json = JsonSerializer.Serialize(result);

        await Assert.That(json).Contains("\"_meta\"");
        await Assert.That(json).Contains("\"ontologyVersion\"");
    }
}
