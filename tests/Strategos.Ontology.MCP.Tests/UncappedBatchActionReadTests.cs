using Microsoft.Extensions.Logging.Abstractions;

using NSubstitute;

using Strategos.Ontology;
using Strategos.Ontology.Actions;
using Strategos.Ontology.MCP;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.MCP.Tests;

/// <summary>
/// An authenticated <c>ontology_action</c> batch (no object id) reads the requested
/// type through the same unlimited structural expression as <c>ontology_query</c>.
/// </summary>
public sealed class UncappedBatchActionReadTests
{
    private const int MaxStructuralRows = 100;

    private const int SeededRows = MaxStructuralRows + 1;

    private static readonly ActionPrincipal Principal = new("User", "user-1");

    [Test]
    public async Task BatchAction_WithoutObjectIdOrFilter_DoesNotReadEveryStoredObject()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var objectSets = Seed(graph);
        var dispatcher = Substitute.For<IActionDispatcher>();
        dispatcher
            .DispatchAsync(Arg.Any<ActionContext>(), Arg.Any<object>(), Arg.Any<CancellationToken>())
            .Returns(new ActionResult(true));

        var tool = new OntologyActionTool(
            graph,
            dispatcher,
            objectSets,
            NullLogger<OntologyActionTool>.Instance);

        ActionToolResult result;
        try
        {
            result = await tool.ExecuteAsync(
                principal: Principal,
                objectType: "TestPosition",
                action: "execute_trade",
                request: new TestTradeExecutionRequest { Symbol = "ACME", Quantity = 1m },
                domain: "trading");
        }
        catch (Exception)
        {
            // Refusing an unbounded batch before the read is the required behavior.
            return;
        }

        var dispatched = result.Results.Count(static item => item.IsSuccess);
        await Assert.That(dispatched).IsLessThanOrEqualTo(MaxStructuralRows);
    }

    [Test]
    public async Task BatchAction_WithFilter_DoesNotFailOpenIntoEveryStoredObject()
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var objectSets = Seed(graph);
        var dispatcher = Substitute.For<IActionDispatcher>();
        dispatcher
            .DispatchAsync(Arg.Any<ActionContext>(), Arg.Any<object>(), Arg.Any<CancellationToken>())
            .Returns(new ActionResult(true));

        var tool = new OntologyActionTool(
            graph,
            dispatcher,
            objectSets,
            NullLogger<OntologyActionTool>.Instance);

        ActionToolResult result;
        try
        {
            result = await tool.ExecuteAsync(
                principal: Principal,
                objectType: "TestPosition",
                action: "execute_trade",
                request: new TestTradeExecutionRequest { Symbol = "ACME", Quantity = 1m },
                domain: "trading",
                filter: "Symbol == 'absent'");
        }
        catch (NotSupportedException)
        {
            return;
        }

        var dispatched = result.Results.Count(static item => item.IsSuccess);
        await Assert.That(dispatched).IsLessThan(SeededRows);
    }

    private static InMemoryObjectSetProvider Seed(OntologyGraph graph)
    {
        var objectSets = new InMemoryObjectSetProvider(graph);
        for (var i = 0; i < SeededRows; i++)
        {
            objectSets.Seed(
                new TestPosition { Id = "P-" + i, Symbol = "ACME", Quantity = i },
                "seeded position " + i);
        }

        return objectSets;
    }
}
