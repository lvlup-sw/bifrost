using System.Text.Json;
using Strategos.Ontology.Actions;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.MCP.Tests;

public class OntologyActionToolMetaTests
{
    private static readonly ActionPrincipal Principal = new("User", "user-1");

    // Arrange
    //
    // Act — single-object dispatch
    //
    // Assert
    [Test]
    public async Task Action_ResultCarriesMetaWithGraphVersion()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var dispatcher = Substitute.For<IActionDispatcher>();
        dispatcher
            .DispatchAsync(Arg.Any<ActionContext>(), Arg.Any<object>(), Arg.Any<CancellationToken>())
            .Returns(new ActionResult(true));

        var provider = Substitute.For<IObjectSetProvider>();
        var tool = new OntologyActionTool(graph, dispatcher, provider);

        var result = await tool.ExecuteAsync(
            principal: Principal,
            objectType: "TestPosition",
            action: "execute_trade",
            request: new { },
            domain: "trading",
            objectId: "p1");

        await Assert.That(result.Meta).IsNotNull();
        await Assert.That(result.Meta.OntologyVersion).IsEqualTo("sha256:" + graph.Version);
    }

    [Test]
    public async Task Action_BatchResult_CarriesMeta()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var dispatcher = Substitute.For<IActionDispatcher>();
        dispatcher
            .DispatchAsync(Arg.Any<ActionContext>(), Arg.Any<object>(), Arg.Any<CancellationToken>())
            .Returns(new ActionResult(true));

        var provider = Substitute.For<IObjectSetProvider>();
        provider
            .ExecuteAsync<object>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>())
            .Returns(new ObjectSetResult<object>([], 0, ObjectSetInclusion.Properties));

        var tool = new OntologyActionTool(graph, dispatcher, provider);

        var result = await tool.ExecuteAsync(
            principal: Principal,
            objectType: "TestPosition",
            action: "execute_trade",
            request: new { },
            domain: "trading");

        await Assert.That(result.Meta).IsNotNull();
        await Assert.That(result.Meta.OntologyVersion).IsEqualTo("sha256:" + graph.Version);
    }

    // Both error paths (unknown object type, unknown action) must still
    // stamp Meta — caches downstream key on it regardless of success.
    //
    // Unknown object type
    //
    // Unknown action on a real type
    [Test]
    public async Task Action_ErrorPaths_CarryMeta()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var dispatcher = Substitute.For<IActionDispatcher>();
        var provider = Substitute.For<IObjectSetProvider>();
        var tool = new OntologyActionTool(graph, dispatcher, provider);
        var expected = "sha256:" + graph.Version;

        var r1 = await tool.ExecuteAsync(
            principal: Principal,
            objectType: "DoesNotExist",
            action: "noop",
            request: new { },
            domain: "trading");
        await Assert.That(r1.Meta).IsNotNull();
        await Assert.That(r1.Meta.OntologyVersion).IsEqualTo(expected);

        var r2 = await tool.ExecuteAsync(
            principal: Principal,
            objectType: "TestPosition",
            action: "no_such_action",
            request: new { },
            domain: "trading");
        await Assert.That(r2.Meta).IsNotNull();
        await Assert.That(r2.Meta.OntologyVersion).IsEqualTo(expected);
    }

    // Wire-format proof.
    [Test]
    public async Task ActionToolResult_Json_KeysMetaAsUnderscoreMeta()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var dispatcher = Substitute.For<IActionDispatcher>();
        dispatcher
            .DispatchAsync(Arg.Any<ActionContext>(), Arg.Any<object>(), Arg.Any<CancellationToken>())
            .Returns(new ActionResult(true));

        var provider = Substitute.For<IObjectSetProvider>();
        var tool = new OntologyActionTool(graph, dispatcher, provider);

        var result = await tool.ExecuteAsync(
            principal: Principal,
            objectType: "TestPosition",
            action: "execute_trade",
            request: new { },
            domain: "trading",
            objectId: "p1");

        var json = JsonSerializer.Serialize(result);
        await Assert.That(json).Contains("\"_meta\"");
    }
}
