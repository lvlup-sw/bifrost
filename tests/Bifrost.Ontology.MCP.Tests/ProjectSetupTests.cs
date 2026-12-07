namespace Bifrost.Ontology.MCP.Tests;

public class ProjectSetupTests
{
    // Arrange - reference a type to ensure assembly is loaded
    //
    // Act
    //
    // Assert - Bifrost.Ontology.MCP assembly is loadable
    [Test]
    public async Task Build_BifrostOntologyMcpProject_Compiles()
    {
        var markerType = typeof(Bifrost.Ontology.MCP.AssemblyMarker);
        var assembly = markerType.Assembly;

        var assemblyName = assembly.GetName().Name;

        await Assert.That(assemblyName).IsEqualTo("Bifrost.Ontology.MCP");
    }
}
