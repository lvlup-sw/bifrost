using Strategos.Ontology.Actions;
using Strategos.Ontology.Descriptors;
using Strategos.Ontology.Events;
using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.Tests.ObjectSets;

public class ObjectSetMaterializationTests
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

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task ObjectSet_ExecuteAsync_DelegatesToProvider()
    {
        var expected = new ObjectSetResult<string>(["a", "b"], 2, ObjectSetInclusion.Properties);
        _provider.ExecuteAsync<string>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(expected));
        var set = new ObjectSet<string>(new ActionSubject("tests", typeof(string).Name), _provider, _dispatcher, _eventProvider);

        var result = await set.ExecuteAsync();

        await Assert.That(result.Items).HasCount().EqualTo(2);
        await _provider.Received(1).ExecuteAsync<string>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>());
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task ObjectSet_StreamAsync_DelegatesToProvider()
    {
        static async IAsyncEnumerable<string> CreateStream()
        {
            yield return "x";
            yield return "y";
            await Task.CompletedTask;
        }

        _provider.StreamAsync<string>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>())
            .Returns(CreateStream());
        var set = new ObjectSet<string>(new ActionSubject("tests", typeof(string).Name), _provider, _dispatcher, _eventProvider);

        var items = new List<string>();
        await foreach (var item in set.StreamAsync())
        {
            items.Add(item);
        }

        await Assert.That(items).HasCount().EqualTo(2);
        _provider.Received(1).StreamAsync<string>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>());
    }

    // Arrange
    //
    // Act
    //
    // Assert — verify the expression passed is a FilterExpression
    [Test]
    public async Task ObjectSet_ExecuteAsync_PassesExpressionTree()
    {
        var expected = new ObjectSetResult<string>(["a"], 1, ObjectSetInclusion.Properties);
        _provider.ExecuteAsync<string>(Arg.Any<ObjectSetExpression>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(expected));
        var set = new ObjectSet<string>(new ActionSubject("tests", typeof(string).Name), _provider, _dispatcher, _eventProvider)
            .Where(s => s.Length > 0);

        await set.ExecuteAsync();

        await _provider.Received(1).ExecuteAsync<string>(
            Arg.Is<ObjectSetExpression>(e => e is FilterExpression),
            Arg.Any<CancellationToken>());
    }
}
