namespace Strategos.Ontology.Generators.Tests;

public class ProjectSetupTests
{
    // Arrange - reference a type to ensure assembly is loaded
    //
    // Act
    //
    // Assert - Strategos.Ontology.Generators assembly is loadable
    [Test]
    public async Task Build_StrategosOntologyGeneratorsProject_Compiles()
    {
        var markerType = typeof(Strategos.Ontology.Generators.AssemblyMarker);
        var assembly = markerType.Assembly;

        var assemblyName = assembly.GetName().Name;

        await Assert.That(assemblyName).IsEqualTo("Strategos.Ontology.Generators");
    }
}
