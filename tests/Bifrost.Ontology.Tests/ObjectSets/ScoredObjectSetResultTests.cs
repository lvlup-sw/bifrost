using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.Tests.ObjectSets;

public class ScoredObjectSetResultTests
{
    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task ScoredObjectSetResult_Create_HasItemsAndScores()
    {
        var result = new ScoredObjectSetResult<string>(
            ["a", "b"], 2, ObjectSetInclusion.Properties, [0.9, 0.8]);

        await Assert.That(result.Items).HasCount().EqualTo(2);
        await Assert.That(result.Scores).HasCount().EqualTo(2);
        await Assert.That(result.TotalCount).IsEqualTo(2);
        await Assert.That(result.Inclusion).IsEqualTo(ObjectSetInclusion.Properties);
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task ScoredObjectSetResult_ScoresIndexedToItems_CorrectOrder()
    {
        var result = new ScoredObjectSetResult<string>(
            ["first", "second"], 2, ObjectSetInclusion.Properties, [0.95, 0.75]);

        await Assert.That(result.Items[0]).IsEqualTo("first");
        await Assert.That(result.Scores[0]).IsEqualTo(0.95);
        await Assert.That(result.Items[1]).IsEqualTo("second");
        await Assert.That(result.Scores[1]).IsEqualTo(0.75);
    }

    // Arrange & Act & Assert
    [Test]
    public async Task ScoredObjectSetResult_MismatchedCounts_ThrowsArgumentException()
    {
        await Assert.That(() => new ScoredObjectSetResult<string>(
            ["a", "b"], 2, ObjectSetInclusion.Properties, [0.9]))
            .ThrowsException()
            .WithExceptionType(typeof(ArgumentException));
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task ScoredObjectSetResult_EmptyResult_IsValid()
    {
        var result = new ScoredObjectSetResult<string>(
            [], 0, ObjectSetInclusion.Properties, []);

        await Assert.That(result.Items).HasCount().EqualTo(0);
        await Assert.That(result.Scores).HasCount().EqualTo(0);
    }
}
