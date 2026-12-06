using Strategos.Ontology.Descriptors;

namespace Strategos.Ontology.Tests.Descriptors;

public class DescriptorSourceTests
{
    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task DescriptorSource_DefaultValue_IsHandAuthored()
    {
        var value = default(DescriptorSource);

        await Assert.That(value).IsEqualTo(DescriptorSource.HandAuthored);
    }

    [Test]
    public async Task DescriptorSource_HandAuthored_HasValueZero()
    {
        await Assert.That((int)DescriptorSource.HandAuthored).IsEqualTo(0);
    }

    [Test]
    public async Task DescriptorSource_Ingested_HasValueOne()
    {
        await Assert.That((int)DescriptorSource.Ingested).IsEqualTo(1);
    }

    [Test]
    public async Task DescriptorSource_HandAuthoredContract_HasValueTwo()
    {
        await Assert.That((int)DescriptorSource.HandAuthoredContract).IsEqualTo(2);
    }
}
