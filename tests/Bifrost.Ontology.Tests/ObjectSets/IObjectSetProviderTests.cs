using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.Tests.ObjectSets;

public class IObjectSetProviderTests
{
    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task IObjectSetProvider_ExecuteAsync_MethodSignatureExists()
    {
        var provider = Substitute.For<IObjectSetProvider>();
        var expression = new RootExpression(typeof(string), typeof(string).Name);
        var expected = new ObjectSetResult<string>(["hello"], 1, ObjectSetInclusion.Properties);
        provider.ExecuteAsync<string>(expression, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(expected));

        var result = await provider.ExecuteAsync<string>(expression, CancellationToken.None);

        await Assert.That(result.Items).HasCount().EqualTo(1);
        await Assert.That(result.TotalCount).IsEqualTo(1);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task IObjectSetProvider_StreamAsync_MethodSignatureExists()
    {
        var provider = Substitute.For<IObjectSetProvider>();
        var expression = new RootExpression(typeof(string), typeof(string).Name);

        static async IAsyncEnumerable<string> CreateStream()
        {
            yield return "a";
            yield return "b";
            await Task.CompletedTask;
        }

        provider.StreamAsync<string>(expression, Arg.Any<CancellationToken>())
            .Returns(CreateStream());

        var items = new List<string>();
        await foreach (var item in provider.StreamAsync<string>(expression, CancellationToken.None))
        {
            items.Add(item);
        }

        await Assert.That(items).HasCount().EqualTo(2);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task IObjectSetProvider_ExecuteSimilarityAsync_MethodSignatureExists()
    {
        var provider = Substitute.For<IObjectSetProvider>();
        var root = new RootExpression(typeof(string), typeof(string).Name);
        var similarity = new SimilarityExpression(root, "search query", 5, 0.7);
        var expected = new ScoredObjectSetResult<string>(
            ["match1", "match2"], 2, ObjectSetInclusion.Properties, [0.95, 0.80]);

        provider.ExecuteSimilarityAsync<string>(similarity, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(expected));

        var result = await provider.ExecuteSimilarityAsync<string>(similarity, CancellationToken.None);

        await Assert.That(result.Items).HasCount().EqualTo(2);
        await Assert.That(result.Scores).HasCount().EqualTo(2);
        await Assert.That(result.TotalCount).IsEqualTo(2);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task IObjectSetProvider_ExecuteSimilarityAsync_EmptyResult()
    {
        var provider = Substitute.For<IObjectSetProvider>();
        var root = new RootExpression(typeof(string), typeof(string).Name);
        var similarity = new SimilarityExpression(root, "no matches", 5, 0.9);
        var expected = new ScoredObjectSetResult<string>(
            [], 0, ObjectSetInclusion.Properties, []);

        provider.ExecuteSimilarityAsync<string>(similarity, Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(expected));

        var result = await provider.ExecuteSimilarityAsync<string>(similarity, CancellationToken.None);

        await Assert.That(result.Items).HasCount().EqualTo(0);
        await Assert.That(result.Scores).HasCount().EqualTo(0);
    }
}
