using NSubstitute;
using Strategos.Ontology.Builder;

namespace Strategos.Ontology.Tests.Builder;

public class IPropertyBuilderTests
{
    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task IPropertyBuilder_Required_ReturnsSelf()
    {
        var substitute = Substitute.For<IPropertyBuilder>();
        substitute.Required().Returns(substitute);

        var result = substitute.Required();

        await Assert.That(result).IsEqualTo(substitute);
    }

    // Arrange
    //
    // Act
    //
    // Assert
    [Test]
    public async Task IPropertyBuilder_Computed_ReturnsSelf()
    {
        var substitute = Substitute.For<IPropertyBuilder>();
        substitute.Computed().Returns(substitute);

        var result = substitute.Computed();

        await Assert.That(result).IsEqualTo(substitute);
    }
}
