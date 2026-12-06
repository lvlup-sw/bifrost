using Strategos.Ontology.Descriptors;

namespace Strategos.Ontology.Tests.Descriptors;

public class PropertyDescriptorTests
{
    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task PropertyDescriptor_Create_HasNameAndType()
    {
        var descriptor = new PropertyDescriptor("Symbol", typeof(string));

        await Assert.That(descriptor.Name).IsEqualTo("Symbol");
        await Assert.That(descriptor.PropertyType).IsEqualTo(typeof(string));
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task PropertyDescriptor_Required_DefaultsFalse()
    {
        var descriptor = new PropertyDescriptor("Symbol", typeof(string));

        await Assert.That(descriptor.IsRequired).IsEqualTo(false);
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task PropertyDescriptor_Computed_DefaultsFalse()
    {
        var descriptor = new PropertyDescriptor("Symbol", typeof(string));

        await Assert.That(descriptor.IsComputed).IsEqualTo(false);
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task PropertyDescriptor_VectorDimensions_DefaultsNull()
    {
        var descriptor = new PropertyDescriptor("Embedding", typeof(float[]));

        await Assert.That(descriptor.VectorDimensions).IsNull();
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task PropertyDescriptor_VectorDimensions_CanBeSet()
    {
        var descriptor = new PropertyDescriptor("Embedding", typeof(float[]))
        {
            VectorDimensions = 1536,
            Kind = PropertyKind.Vector,
        };

        await Assert.That(descriptor.VectorDimensions).IsEqualTo(1536);
        await Assert.That(descriptor.Kind).IsEqualTo(PropertyKind.Vector);
    }
}
