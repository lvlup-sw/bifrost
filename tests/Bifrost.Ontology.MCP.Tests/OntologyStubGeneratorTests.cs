using Strategos.Ontology;

namespace Strategos.Ontology.MCP.Tests;

public class OntologyStubGeneratorTests
{
    private OntologyGraph _graph = null!;
    private OntologyStubGenerator _generator = null!;

    [Before(Test)]
    public void Setup()
    {
        _graph = TestOntologyGraphFactory.CreateTradingGraph();
        _generator = new OntologyStubGenerator(_graph);
    }

    // Act
    //
    // Assert — should produce stubs for each object type
    //
    // TestPosition, TestOrder
    [Test]
    public async Task OntologyStubGenerator_Generate_ProducesValidPython()
    {
        var stubs = _generator.Generate();

        await Assert.That(stubs).HasCount().EqualTo(2);
        await Assert.That(stubs[0]).Contains("class ");
        await Assert.That(stubs[0]).Contains("\"\"\"");
    }

    // Act
    //
    // Assert — properties should be listed
    [Test]
    public async Task OntologyStubGenerator_Generate_IncludesProperties()
    {
        var stubs = _generator.Generate();
        var positionStub = stubs.First(s => s.Contains("TestPosition"));

        await Assert.That(positionStub).Contains("Properties:");
        await Assert.That(positionStub).Contains("Symbol");
        await Assert.That(positionStub).Contains("required");
    }

    // Act
    //
    // Assert — actions should be listed
    [Test]
    public async Task OntologyStubGenerator_Generate_IncludesActions()
    {
        var stubs = _generator.Generate();
        var positionStub = stubs.First(s => s.Contains("TestPosition"));

        await Assert.That(positionStub).Contains("Actions:");
        await Assert.That(positionStub).Contains("execute_trade");
        await Assert.That(positionStub).Contains("TestTradeExecutionRequest");
        await Assert.That(positionStub).Contains("TestTradeExecutionResult");
    }

    // Act
    //
    // Assert — links should be listed
    [Test]
    public async Task OntologyStubGenerator_Generate_IncludesLinks()
    {
        var stubs = _generator.Generate();
        var positionStub = stubs.First(s => s.Contains("TestPosition"));

        await Assert.That(positionStub).Contains("Links:");
        await Assert.That(positionStub).Contains("Orders");
        await Assert.That(positionStub).Contains("TestOrder");
    }

    // Act
    //
    // Assert — events should be listed
    [Test]
    public async Task OntologyStubGenerator_Generate_IncludesEvents()
    {
        var stubs = _generator.Generate();
        var positionStub = stubs.First(s => s.Contains("TestPosition"));

        await Assert.That(positionStub).Contains("Events:");
        await Assert.That(positionStub).Contains("TestTradeExecutedEvent");
    }

    // Act
    //
    // Assert — interfaces should be listed
    [Test]
    public async Task OntologyStubGenerator_Generate_IncludesInterfaces()
    {
        var stubs = _generator.Generate();
        var positionStub = stubs.First(s => s.Contains("TestPosition"));

        await Assert.That(positionStub).Contains("Interfaces:");
        await Assert.That(positionStub).Contains("Searchable");
    }
}
