using Microsoft.Extensions.Logging.Abstractions;

using Strategos.Ontology;
using Strategos.Ontology.Builder;
using Strategos.Ontology.Events;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.MCP.Tests;

public class OntologyQueryToolTests
{
    private OntologyGraph _graph = null!;
    private IObjectSetProvider _objectSetProvider = null!;
    private IEventStreamProvider _eventStreamProvider = null!;
    private OntologyQueryTool _tool = null!;

    [Before(Test)]
    public void Setup()
    {
        _graph = TestOntologyGraphFactory.CreateTradingGraph();
        _objectSetProvider = Substitute.For<IObjectSetProvider>();
        _eventStreamProvider = Substitute.For<IEventStreamProvider>();
        _tool = new OntologyQueryTool(_graph, _objectSetProvider, _eventStreamProvider, NullLogger<OntologyQueryTool>.Instance);
    }

    // Arrange
    //
    // Act — QueryAsync returns the polymorphic union type; cast to the concrete
    // QueryResult branch for property assertions (the non-semantic path always
    // produces a QueryResult, never a SemanticQueryResult).
    //
    // Assert
    [Test]
    public async Task OntologyQuery_ByObjectType_ReturnsInstances()
    {
        var testItems = new List<object> { new { Id = "p1", Symbol = "AAPL" } };
        _objectSetProvider
            .ExecuteAsync<object>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>())
            .Returns(new ObjectSetResult<object>(testItems, testItems.Count, ObjectSetInclusion.Properties));

        var result = (QueryResult)await _tool.QueryAsync(objectType: "TestPosition", domain: "trading");

        await Assert.That(result.ObjectType).IsEqualTo("TestPosition");
        await Assert.That(result.Items).HasCount().EqualTo(1);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task OntologyQuery_WithFilter_FiltersResults()
    {
        var testItems = new List<object> { new { Id = "p1", Symbol = "AAPL" } };
        _objectSetProvider
            .ExecuteAsync<object>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>())
            .Returns(new ObjectSetResult<object>(testItems, testItems.Count, ObjectSetInclusion.Properties));

        var result = (QueryResult)await _tool.QueryAsync(
            objectType: "TestPosition",
            domain: "trading",
            filter: "Symbol == 'AAPL'");

        await Assert.That(result.ObjectType).IsEqualTo("TestPosition");
        await Assert.That(result.Filter).IsEqualTo("Symbol == 'AAPL'");
        await Assert.That(result.Items).HasCount().EqualTo(1);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task OntologyQuery_TraverseLink_ReturnsLinkedObjects()
    {
        var testItems = new List<object> { new { OrderId = "o1" } };
        _objectSetProvider
            .ExecuteAsync<object>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>())
            .Returns(new ObjectSetResult<object>(testItems, testItems.Count, ObjectSetInclusion.Properties));

        var result = (QueryResult)await _tool.QueryAsync(
            objectType: "TestPosition",
            domain: "trading",
            traverseLink: "Orders");

        await Assert.That(result.TraverseLink).IsEqualTo("Orders");
        await Assert.That(result.Items).HasCount().EqualTo(1);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task OntologyQuery_WithInterface_NarrowsToImplementors()
    {
        var testItems = new List<object> { new { Id = "p1" } };
        _objectSetProvider
            .ExecuteAsync<object>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>())
            .Returns(new ObjectSetResult<object>(testItems, testItems.Count, ObjectSetInclusion.Properties));

        var result = (QueryResult)await _tool.QueryAsync(
            objectType: "TestPosition",
            domain: "trading",
            interfaceName: "Searchable");

        await Assert.That(result.InterfaceName).IsEqualTo("Searchable");
        await Assert.That(result.Items).HasCount().EqualTo(1);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task OntologyQuery_Include_ControlsReturnedData()
    {
        var testItems = new List<object> { new { Id = "p1" } };
        _objectSetProvider
            .ExecuteAsync<object>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>())
            .Returns(new ObjectSetResult<object>(testItems, testItems.Count, ObjectSetInclusion.Full));

        var result = (QueryResult)await _tool.QueryAsync(
            objectType: "TestPosition",
            domain: "trading",
            include: "Full");

        await Assert.That(result.Include).IsEqualTo("Full");
        await Assert.That(result.Items).HasCount().EqualTo(1);
    }

    // Arrange
    //
    // Act
    //
    // Assert — RootExpression should use TestPosition CLR type, not typeof(object)
    [Test]
    public async Task QueryAsync_WithDomain_UsesResolvedClrType()
    {
        ObjectSetExpression? capturedExpression = null;
        var testItems = new List<object> { new { Id = "p1" } };
        _objectSetProvider
            .ExecuteAsync<object>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                capturedExpression = ((PageExpression)callInfo.Arg<ObjectSetExpression>()).Source;
                return new ObjectSetResult<object>(testItems, testItems.Count, ObjectSetInclusion.Properties);
            });

        await _tool.QueryAsync(objectType: "TestPosition", domain: "trading");

        await Assert.That(capturedExpression).IsNotNull();
        var root = capturedExpression as RootExpression;
        await Assert.That(root).IsNotNull();
        await Assert.That(root!.ObjectType).IsEqualTo(typeof(TestPosition));
    }

    // An unregistered name must never reach the provider, which may map it onto
    // storage outside the ontology (e.g. a table in the pgvector schema).
    [Test]
    public async Task QueryAsync_UnknownObjectType_IsRefusedWithoutQueryingProvider()
    {
        var ex = await Assert.That(async () =>
                await _tool.QueryAsync(objectType: "NonExistentType", domain: "trading"))
            .Throws<InvalidOperationException>();

        await Assert.That(ex!.Message).Contains("NonExistentType");
        await Assert.That(ex.Message).Contains("not registered");
        await _objectSetProvider.DidNotReceiveWithAnyArgs()
            .ExecuteAsync<object>(default!, default);
    }

    [Test]
    public async Task QueryAsync_UnknownObjectTypeWithoutDomain_IsRefusedWithoutQueryingProvider()
    {
        var ex = await Assert.That(async () =>
                await _tool.QueryAsync(objectType: "NonExistentType", semanticQuery: "anything"))
            .Throws<InvalidOperationException>();

        await Assert.That(ex!.Message).Contains("not registered");
        await _objectSetProvider.DidNotReceiveWithAnyArgs()
            .ExecuteSimilarityAsync<object>(default!, default);
    }

    // Arrange
    //
    // Act
    //
    // Assert — TraverseLinkExpression should use resolved CLR type, not typeof(object)
    [Test]
    public async Task QueryAsync_TraverseLink_UsesResolvedClrType()
    {
        ObjectSetExpression? capturedExpression = null;
        var testItems = new List<object> { new { OrderId = "o1" } };
        _objectSetProvider
            .ExecuteAsync<object>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                capturedExpression = ((PageExpression)callInfo.Arg<ObjectSetExpression>()).Source;
                return new ObjectSetResult<object>(testItems, testItems.Count, ObjectSetInclusion.Properties);
            });

        await _tool.QueryAsync(objectType: "TestPosition", domain: "trading", traverseLink: "Orders");

        await Assert.That(capturedExpression).IsNotNull();
        var traverse = capturedExpression as TraverseLinkExpression;
        await Assert.That(traverse).IsNotNull();
        await Assert.That(traverse!.ObjectType).IsEqualTo(typeof(TestPosition));
    }

    // Arrange
    //
    // Act
    //
    // Assert — InterfaceNarrowExpression should use resolved CLR type, not typeof(object)
    [Test]
    public async Task QueryAsync_WithInterface_UsesResolvedClrType()
    {
        ObjectSetExpression? capturedExpression = null;
        var testItems = new List<object> { new { Id = "p1" } };
        _objectSetProvider
            .ExecuteAsync<object>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                capturedExpression = ((PageExpression)callInfo.Arg<ObjectSetExpression>()).Source;
                return new ObjectSetResult<object>(testItems, testItems.Count, ObjectSetInclusion.Properties);
            });

        await _tool.QueryAsync(objectType: "TestPosition", domain: "trading", interfaceName: "Searchable");

        await Assert.That(capturedExpression).IsNotNull();
        var narrow = capturedExpression as InterfaceNarrowExpression;
        await Assert.That(narrow).IsNotNull();
        await Assert.That(narrow!.ObjectType).IsEqualTo(typeof(TestPosition));
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task OntologyQuery_Events_ReturnTemporalEvents()
    {
        var events = new List<OntologyEvent>
        {
            new("trading", "TestPosition", "p1", "TradeExecuted", DateTimeOffset.UtcNow, null),
        };
        _eventStreamProvider
            .QueryEventsAsync(Arg.Any<EventQuery>(), Arg.Any<CancellationToken>())
            .Returns(events.ToAsyncEnumerable());

        var result = await _tool.QueryEventsAsync(
            objectType: "TestPosition",
            domain: "trading");

        await Assert.That(result).HasCount().EqualTo(1);
        await Assert.That(result[0].EventType).IsEqualTo("TradeExecuted");
    }

    // Arrange
    //
    // Act
    //
    // Assert — ExecuteSimilarityAsync should have been called
    [Test]
    public async Task QueryAsync_WithSemanticQuery_BuildsSimilarityExpression()
    {
        SimilarityExpression? capturedExpression = null;
        var testItems = new List<object> { new { Id = "p1", Symbol = "AAPL" } };
        var testScores = new List<double> { 0.92 };
        _objectSetProvider
            .ExecuteSimilarityAsync<object>(Arg.Any<SimilarityExpression>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                capturedExpression = callInfo.Arg<SimilarityExpression>();
                return new ScoredObjectSetResult<object>(testItems, testItems.Count, ObjectSetInclusion.Properties, testScores);
            });

        await _tool.QueryAsync(
            objectType: "TestPosition",
            domain: "trading",
            semanticQuery: "high-value tech stocks");

        await Assert.That(capturedExpression).IsNotNull();
        await Assert.That(capturedExpression!.QueryText).IsEqualTo("high-value tech stocks");
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task QueryAsync_WithSemanticQuery_ReturnsSemanticQueryResult()
    {
        var testItems = new List<object> { new { Id = "p1", Symbol = "AAPL" } };
        var testScores = new List<double> { 0.92 };
        _objectSetProvider
            .ExecuteSimilarityAsync<object>(Arg.Any<SimilarityExpression>(), Arg.Any<CancellationToken>())
            .Returns(new ScoredObjectSetResult<object>(testItems, testItems.Count, ObjectSetInclusion.Properties, testScores));

        var result = await _tool.QueryAsync(
            objectType: "TestPosition",
            domain: "trading",
            semanticQuery: "high-value tech stocks");

        await Assert.That(result).IsTypeOf<SemanticQueryResult>();
        var semanticResult = (SemanticQueryResult)result;
        await Assert.That(semanticResult.Scores).HasCount().EqualTo(1);
        await Assert.That(semanticResult.Scores[0]).IsEqualTo(0.92);
        await Assert.That(semanticResult.SemanticQuery).IsEqualTo("high-value tech stocks");
    }

    // Arrange
    //
    // Act
    //
    // Assert — defaults should be TopK=5, MinRelevance=0.7
    [Test]
    public async Task QueryAsync_WithSemanticQuery_SetsDefaultTopKAndMinRelevance()
    {
        SimilarityExpression? capturedExpression = null;
        var testItems = new List<object>();
        var testScores = new List<double>();
        _objectSetProvider
            .ExecuteSimilarityAsync<object>(Arg.Any<SimilarityExpression>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                capturedExpression = callInfo.Arg<SimilarityExpression>();
                return new ScoredObjectSetResult<object>(testItems, 0, ObjectSetInclusion.Properties, testScores);
            });

        await _tool.QueryAsync(
            objectType: "TestPosition",
            domain: "trading",
            semanticQuery: "any query");

        await Assert.That(capturedExpression).IsNotNull();
        await Assert.That(capturedExpression!.TopK).IsEqualTo(5);
        await Assert.That(capturedExpression.MinRelevance).IsEqualTo(0.7);
    }

    // Arrange
    //
    // Act
    //
    // Assert — without semanticQuery, should return plain QueryResult, not SemanticQueryResult
    [Test]
    public async Task QueryAsync_WithoutSemanticQuery_ReturnsRegularQueryResult()
    {
        var testItems = new List<object> { new { Id = "p1", Symbol = "AAPL" } };
        _objectSetProvider
            .ExecuteAsync<object>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>())
            .Returns(new ObjectSetResult<object>(testItems, testItems.Count, ObjectSetInclusion.Properties));

        var result = await _tool.QueryAsync(
            objectType: "TestPosition",
            domain: "trading");

        await Assert.That(result).IsTypeOf<QueryResult>();
        var queryResult = (QueryResult)result;
        await Assert.That(queryResult.ObjectType).IsEqualTo("TestPosition");
        await Assert.That(queryResult.Items).HasCount().EqualTo(1);
    }

    // Arrange — register TestPosition under an explicit descriptor name that
    // differs from typeof(TestPosition).Name. The MCP tool receives the descriptor
    // name as its "objectType" parameter and must carry it through into the root
    // expression so providers dispatch against the correct partition.
    //
    // Act
    //
    // Assert — the RootExpression must carry the explicit descriptor name
    // ("trading_documents"), NOT the CLR type name ("TestPosition").
    //
    // Ensure the CLR type was still correctly resolved from the graph.
    [Test]
    public async Task QueryAsync_WithExplicitDescriptorName_ThreadsNameIntoRootExpression()
    {
        var graph = BuildExplicitNameGraph();
        var provider = Substitute.For<IObjectSetProvider>();
        var eventStream = Substitute.For<IEventStreamProvider>();
        var tool = new OntologyQueryTool(graph, provider, eventStream, NullLogger<OntologyQueryTool>.Instance);

        ObjectSetExpression? capturedExpression = null;
        provider
            .ExecuteAsync<object>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                capturedExpression = ((PageExpression)callInfo.Arg<ObjectSetExpression>()).Source;
                return new ObjectSetResult<object>([], 0, ObjectSetInclusion.Properties);
            });

        await tool.QueryAsync(objectType: "trading_documents", domain: "explicit-name-test");

        await Assert.That(capturedExpression).IsNotNull();
        await Assert.That(capturedExpression!.RootObjectTypeName).IsEqualTo("trading_documents");

        var root = capturedExpression as RootExpression;
        await Assert.That(root).IsNotNull();
        await Assert.That(root!.ObjectTypeName).IsEqualTo("trading_documents");
        await Assert.That(root.ObjectType).IsEqualTo(typeof(TestPosition));
    }

    [Test]
    public async Task QueryAsync_Structural_RequestsOneRowPastPageSize()
    {
        ObjectSetExpression? submitted = null;
        _objectSetProvider
            .ExecuteAsync<object>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                submitted = callInfo.Arg<ObjectSetExpression>();
                return new ObjectSetResult<object>([], 0, ObjectSetInclusion.Properties);
            });

        await _tool.QueryAsync(objectType: "TestPosition", domain: "trading", include: "Properties");

        await Assert.That(submitted).IsTypeOf<PageExpression>();
        var page = (PageExpression)submitted!;
        await Assert.That(page.Limit).IsEqualTo(OntologyQueryTool.MaxPageSize + 1);
        await Assert.That(page.Source).IsTypeOf<IncludeExpression>();
    }

    [Test]
    public async Task QueryAsync_ProviderReturningExtraRows_ReturnsOnePageAndCursor()
    {
        var oversized = Enumerable.Range(0, OntologyQueryTool.MaxPageSize + 5)
            .Select(i => (object)new TestPosition { Id = "p" + i })
            .ToList();
        _objectSetProvider
            .ExecuteAsync<object>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>())
            .Returns(new ObjectSetResult<object>(oversized, oversized.Count, ObjectSetInclusion.Properties));

        var result = (QueryResult)await _tool.QueryAsync(objectType: "TestPosition", domain: "trading");

        await Assert.That(result.Items).HasCount().EqualTo(OntologyQueryTool.MaxPageSize);
        await Assert.That(result.Truncated).IsTrue();
        await Assert.That(result.NextCursor).IsNotNull();

        await _tool.QueryAsync(
            "TestPosition", "trading", null, null, null, null, null, result.NextCursor);

        await _objectSetProvider.Received(1).ExecuteAsync<object>(
            Arg.Is<PageExpression>(page => page.Offset == OntologyQueryTool.MaxPageSize),
            Arg.Any<CancellationToken>());
    }

    private static OntologyGraph BuildExplicitNameGraph()
    {
        var builder = new OntologyGraphBuilder();
        builder.AddDomain<ExplicitNameTestDomain>();
        return builder.Build();
    }
}

internal sealed class ExplicitNameTestDomain : DomainOntology
{
    public override string DomainName => "explicit-name-test";

    protected override void Define(IOntologyBuilder builder)
    {
        builder.Object<TestPosition>("trading_documents", obj =>
        {
            obj.Key(p => p.Id);
            obj.Property(p => p.Symbol).Required();
        });
    }
}
