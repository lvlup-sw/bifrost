using Strategos.Ontology.ObjectSets;

namespace Strategos.Ontology.Tests.ObjectSets;

public class ObjectSetTypesTests
{
    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task ObjectSetInclusion_Flags_CanBeCombined()
    {
        var schema = ObjectSetInclusion.Schema;

        await Assert.That(schema).IsEqualTo(
            ObjectSetInclusion.Properties |
            ObjectSetInclusion.Actions |
            ObjectSetInclusion.Links |
            ObjectSetInclusion.Interfaces);
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task ObjectSetInclusion_Full_IncludesAll()
    {
        var full = ObjectSetInclusion.Full;

        await Assert.That(full).IsEqualTo(
            ObjectSetInclusion.Schema |
            ObjectSetInclusion.Events |
            ObjectSetInclusion.LinkedObjects);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task ObjectSetResult_Create_HasItemsAndTotalCount()
    {
        var items = new List<string> { "a", "b", "c" };

        var result = new ObjectSetResult<string>(items, 3, ObjectSetInclusion.Properties);

        await Assert.That(result.Items).HasCount().EqualTo(3);
        await Assert.That(result.TotalCount).IsEqualTo(3);
        await Assert.That(result.Inclusion).IsEqualTo(ObjectSetInclusion.Properties);
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task ObjectSetResult_Empty_HasZeroItems()
    {
        var result = new ObjectSetResult<string>([], 0, ObjectSetInclusion.Properties);

        await Assert.That(result.Items).HasCount().EqualTo(0);
        await Assert.That(result.TotalCount).IsEqualTo(0);
    }
}
