using System.Linq.Expressions;
using Strategos.Ontology.Actions;
using Strategos.Ontology.Descriptors;
using Strategos.Ontology.Events;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.Tests.ObjectSets;

public class ObjectSetTests
{
    private IObjectSetProvider _provider = null!;
    private IActionDispatcher _dispatcher = null!;
    private IEventStreamProvider _eventProvider = null!;

    [Before(Test)]
    public Task Setup()
    {
        _provider = Substitute.For<IObjectSetProvider>();
        _dispatcher = Substitute.For<IActionDispatcher>();
        _eventProvider = Substitute.For<IEventStreamProvider>();
        return Task.CompletedTask;
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task ObjectSet_Create_HasRootExpression()
    {
        var set = new ObjectSet<string>(new ActionSubject("tests", typeof(string).Name), _provider, _dispatcher, _eventProvider);

        await Assert.That(set.Expression).IsTypeOf<RootExpression>();
        await Assert.That(set.Expression.ObjectType).IsEqualTo(typeof(string));
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task ObjectSet_Where_ReturnsNewObjectSetWithFilterExpression()
    {
        var set = new ObjectSet<string>(new ActionSubject("tests", typeof(string).Name), _provider, _dispatcher, _eventProvider);

        var filtered = set.Where(s => s.Length > 5);

        await Assert.That(filtered.Expression).IsTypeOf<FilterExpression>();
        var filterExpr = (FilterExpression)filtered.Expression;
        await Assert.That(filterExpr.Source).IsTypeOf<RootExpression>();
    }

    // Arrange
    //
    // Act
    //
    // Assert — original is unchanged
    [Test]
    public async Task ObjectSet_Where_PreservesOriginalObjectSet()
    {
        var set = new ObjectSet<string>(new ActionSubject("tests", typeof(string).Name), _provider, _dispatcher, _eventProvider);

        var filtered = set.Where(s => s.Length > 5);

        await Assert.That(set.Expression).IsTypeOf<RootExpression>();
        await Assert.That(filtered).IsNotEqualTo(set);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task ObjectSet_MultipleWheres_ChainsExpressions()
    {
        var set = new ObjectSet<string>(new ActionSubject("tests", typeof(string).Name), _provider, _dispatcher, _eventProvider);

        var filtered = set
            .Where(s => s.Length > 5)
            .Where(s => s.StartsWith("A"));

        await Assert.That(filtered.Expression).IsTypeOf<FilterExpression>();
        var outerFilter = (FilterExpression)filtered.Expression;
        await Assert.That(outerFilter.Source).IsTypeOf<FilterExpression>();
        var innerFilter = (FilterExpression)outerFilter.Source;
        await Assert.That(innerFilter.Source).IsTypeOf<RootExpression>();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task ObjectSet_SimilarTo_ReturnsSimilarObjectSet()
    {
        var set = new ObjectSet<string>(new ActionSubject("tests", typeof(string).Name), _provider, _dispatcher, _eventProvider);

        var similar = set.SimilarTo("search query");

        await Assert.That(similar).IsNotNull();
        await Assert.That(similar.Expression).IsTypeOf<SimilarityExpression>();
    }

    // Arrange
    //
    // Act — fluent chain replaces the legacy positional/optional-arg API
    //
    // Assert
    [Test]
    public async Task ObjectSet_SimilarTo_FluentChain_ProducesCorrectExpression()
    {
        var set = new ObjectSet<string>(new ActionSubject("tests", typeof(string).Name), _provider, _dispatcher, _eventProvider);

        var similar = set
            .SimilarTo("find related items")
            .Take(10)
            .WithMinRelevance(0.8)
            .WithMetric(DistanceMetric.L2);

        var expr = similar.Expression;
        await Assert.That(expr.QueryText).IsEqualTo("find related items");
        await Assert.That(expr.TopK).IsEqualTo(10);
        await Assert.That(expr.MinRelevance).IsEqualTo(0.8);
        await Assert.That(expr.Metric).IsEqualTo(DistanceMetric.L2);
        await Assert.That(expr.Source).IsTypeOf<RootExpression>();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task ObjectSet_SimilarTo_AfterWhere_ChainsExpressions()
    {
        var set = new ObjectSet<string>(new ActionSubject("tests", typeof(string).Name), _provider, _dispatcher, _eventProvider);

        var similar = set.Where(s => s.Length > 5).SimilarTo("query");

        var expr = similar.Expression;
        await Assert.That(expr.Source).IsTypeOf<FilterExpression>();
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task SimilarTo_WithOnlyQueryText_ReturnsSimilarObjectSetWithDefaults()
    {
        var set = new ObjectSet<string>(new ActionSubject("tests", typeof(string).Name), _provider, _dispatcher, _eventProvider);

        var similar = set.SimilarTo("query text");

        await Assert.That(similar.Expression.QueryText).IsEqualTo("query text");
        await Assert.That(similar.Expression.TopK).IsEqualTo(5);
        await Assert.That(similar.Expression.MinRelevance).IsEqualTo(0.7);
        await Assert.That(similar.Expression.Metric).IsEqualTo(DistanceMetric.Cosine);
        await Assert.That(similar.Expression.EmbeddingPropertyName).IsNull();
        await Assert.That(similar.Expression.QueryVector).IsNull();
    }

    [Test]
    public async Task SimilarTo_HasOnlyOneParameter()
    {
        var method = typeof(ObjectSet<string>).GetMethod("SimilarTo");
        await Assert.That(method).IsNotNull();
        var parameters = method!.GetParameters();
        await Assert.That(parameters.Length).IsEqualTo(1);
        await Assert.That(parameters[0].ParameterType).IsEqualTo(typeof(string));
    }

    // Arrange & Act — ontology identity is domain-qualified.
    //
    // Assert — the root expression must carry the explicit descriptor name,
    // not the CLR type name (which would be "Foo").
    [Test]
    public async Task ObjectSet_Constructor_ThreadsDescriptorNameIntoRootExpression()
    {
        var set = new ObjectSet<Foo>(
            new ActionSubject("trading", "trading_documents"),
            _provider,
            _dispatcher,
            _eventProvider);

        await Assert.That(set.Expression).IsTypeOf<RootExpression>();
        var root = (RootExpression)set.Expression;
        await Assert.That(root.ObjectTypeName).IsEqualTo("trading_documents");
        await Assert.That(root.ObjectType).IsEqualTo(typeof(Foo));
    }

    private sealed class Foo
    {
    }
}
