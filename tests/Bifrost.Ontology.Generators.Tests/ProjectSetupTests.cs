namespace Bifrost.Ontology.Generators.Tests;

public class ProjectSetupTests
{
    // Arrange - reference a type to ensure assembly is loaded
    //
    // Act
    //
    // Assert - Bifrost.Ontology.Generators assembly is loadable
    [Test]
    public async Task Build_BifrostOntologyGeneratorsProject_Compiles()
    {
        var markerType = typeof(Bifrost.Ontology.Generators.AssemblyMarker);
        var assembly = markerType.Assembly;

        var assemblyName = assembly.GetName().Name;

        await Assert.That(assemblyName).IsEqualTo("Bifrost.Ontology.Generators");
    }
}
