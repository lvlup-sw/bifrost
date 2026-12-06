namespace Strategos.Ontology.Tests;

public class ProjectSetupTests
{
    // Arrange - reference a type to ensure assembly is loaded
    //
    // Act
    //
    // Assert - Strategos.Ontology assembly is loadable
    [Test]
    public async Task Build_StrategosOntologyProject_Compiles()
    {
        var markerType = typeof(Strategos.Ontology.AssemblyMarker);
        var assembly = markerType.Assembly;

        var assemblyName = assembly.GetName().Name;

        await Assert.That(assemblyName).IsEqualTo("Strategos.Ontology");
    }
}
