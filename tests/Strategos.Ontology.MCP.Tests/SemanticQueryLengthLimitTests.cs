using Microsoft.Extensions.Logging.Abstractions;

using Strategos.Ontology.Events;
using Strategos.Ontology.ObjectSets;
using Strategos.Ontology.Retrieval;

namespace Strategos.Ontology.MCP.Tests;

/// <summary>
/// Spec for uncapped <c>semanticQuery</c> on <see cref="OntologyQueryTool"/>.
/// A query whose length is greater than <see cref="MaxCharacters"/> must throw
/// <see cref="ArgumentException"/> before <see cref="IObjectSetProvider.ExecuteSimilarityAsync{T}"/>
/// (and before any keyword search). A query of exactly <see cref="MaxCharacters"/>
/// still runs the semantic path. The limit is <see cref="string.Length"/>.
/// The same constant is enforced by the embedding provider tests.
/// </summary>
public sealed class SemanticQueryLengthLimitTests
{
    /// <summary>Maximum accepted semantic query length. Must match the embedding input limit.</summary>
    public const int MaxCharacters = 4096;

    [Test]
    public async Task QueryAsync_SemanticQueryAtLimit_ExecutesSimilarity()
    {
        var (tool, calls) = Tool();
        var query = new string('a', MaxCharacters);

        var result = await tool.QueryAsync(
            objectType: "TestPosition",
            domain: "trading",
            semanticQuery: query);

        await Assert.That(calls.Similarity).IsEqualTo(1);
        await Assert.That(result).IsTypeOf<SemanticQueryResult>();
    }

    [Test]
    public async Task QueryAsync_SemanticQueryAboveLimit_DoesNotExecuteSimilarity()
    {
        var (tool, calls) = Tool();
        var query = new string('a', MaxCharacters + 1);

        var thrown = await InvokeAsync(() => tool.QueryAsync(
            objectType: "TestPosition",
            domain: "trading",
            semanticQuery: query));

        await Assert.That(calls.Similarity).IsEqualTo(0);
        await Assert.That(calls.Keyword).IsEqualTo(0);
        await Assert.That(thrown).IsNotNull();
        await Assert.That(thrown!).IsAssignableTo<ArgumentException>();
    }

    [Test]
    public async Task QueryAsync_CursorOverload_AboveLimit_DoesNotExecuteSimilarity()
    {
        var (tool, calls) = Tool();
        var query = new string('b', MaxCharacters + 1);

        var thrown = await InvokeAsync(() => tool.QueryAsync(
            objectType: "TestPosition",
            domain: "trading",
            filter: null,
            traverseLink: null,
            interfaceName: null,
            include: null,
            semanticQuery: query,
            cursor: null));

        await Assert.That(calls.Similarity).IsEqualTo(0);
        await Assert.That(thrown).IsNotNull();
        await Assert.That(thrown!).IsAssignableTo<ArgumentException>();
    }

    [Test]
    public async Task QueryAsync_HybridOptions_AboveLimit_DoesNotFanOut()
    {
        var (tool, calls) = Tool(withKeyword: true);
        var query = new string('c', MaxCharacters + 1);

        var thrown = await InvokeAsync(() => tool.QueryAsync(
            objectType: "TestPosition",
            domain: "trading",
            semanticQuery: query,
            hybridOptions: new HybridQueryOptions()));

        await Assert.That(calls.Similarity).IsEqualTo(0);
        await Assert.That(calls.Keyword).IsEqualTo(0);
        await Assert.That(thrown).IsNotNull();
        await Assert.That(thrown!).IsAssignableTo<ArgumentException>();
    }

    [Test]
    public async Task QueryAsync_HybridOptions_AtLimit_ExecutesSimilarity()
    {
        var (tool, calls) = Tool(withKeyword: true);
        var query = new string('d', MaxCharacters);

        var result = await tool.QueryAsync(
            objectType: "TestPosition",
            domain: "trading",
            semanticQuery: query,
            hybridOptions: new HybridQueryOptions());

        await Assert.That(calls.Similarity).IsGreaterThan(0);
        await Assert.That(result).IsTypeOf<SemanticQueryResult>();
    }

    private static (OntologyQueryTool Tool, CallCounts Calls) Tool(bool withKeyword = false)
    {
        var graph = TestOntologyGraphFactory.CreateTradingGraph();
        var objects = Substitute.For<IObjectSetProvider>();
        var events = Substitute.For<IEventStreamProvider>();
        var calls = new CallCounts();
        objects
            .ExecuteSimilarityAsync<object>(Arg.Any<SimilarityExpression>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                calls.Similarity++;
                return new ScoredObjectSetResult<object>([], 0, ObjectSetInclusion.Properties, []);
            });

        IKeywordSearchProvider? keyword = null;
        if (withKeyword)
        {
            keyword = Substitute.For<IKeywordSearchProvider>();
            keyword
                .SearchAsync(Arg.Any<KeywordSearchRequest>(), Arg.Any<CancellationToken>())
                .Returns(_ =>
                {
                    calls.Keyword++;
                    return (IReadOnlyList<KeywordSearchResult>)[];
                });
        }

        var tool = new OntologyQueryTool(
            graph,
            objects,
            events,
            NullLogger<OntologyQueryTool>.Instance,
            keyword);
        return (tool, calls);
    }

    private static async Task<Exception?> InvokeAsync(Func<Task> call)
    {
        try
        {
            await call();
            return null;
        }
        catch (Exception ex)
        {
            return ex;
        }
    }

    private sealed class CallCounts
    {
        public int Similarity;
        public int Keyword;
    }
}
