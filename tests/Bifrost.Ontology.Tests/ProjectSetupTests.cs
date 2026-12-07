namespace Bifrost.Ontology.Tests;

public class ProjectSetupTests
{
    // Arrange - reference a type to ensure assembly is loaded
    //
    // Act
    //
    // Assert - Bifrost.Ontology assembly is loadable
    [Test]
    public async Task Build_BifrostOntologyProject_Compiles()
    {
        var markerType = typeof(Bifrost.Ontology.AssemblyMarker);
        var assembly = markerType.Assembly;

        var assemblyName = assembly.GetName().Name;

        await Assert.That(assemblyName).IsEqualTo("Bifrost.Ontology");
    }
}
