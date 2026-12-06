namespace Strategos.Ontology.MCP.Tests;

public class ProjectSetupTests
{
    // Arrange - reference a type to ensure assembly is loaded
    //
    // Act
    //
    // Assert - Strategos.Ontology.MCP assembly is loadable
    [Test]
    public async Task Build_StrategosOntologyMcpProject_Compiles()
    {
        var markerType = typeof(Strategos.Ontology.MCP.AssemblyMarker);
        var assembly = markerType.Assembly;

        var assemblyName = assembly.GetName().Name;

        await Assert.That(assemblyName).IsEqualTo("Strategos.Ontology.MCP");
    }
}
