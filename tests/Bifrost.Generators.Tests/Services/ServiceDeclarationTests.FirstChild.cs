using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task FirstChildSelectionMatchesPortableInput(string role)
    {
        foreach (var service in await VerifyServiceInputs(role, "FirstChild", "first-child"))
        {
            await Assert.That(service.Coordinator.Header.RequiredCapabilities).Contains(SubworkflowDefinition.Capability);
            await Assert.That(service.Worker.Header.RequiredCapabilities).DoesNotContain(SubworkflowDefinition.Capability);
            var table = service.Transitions.Single(t => t.Key.Name == "parent");
            await Assert.That((table.Nodes["wait"].Subworkflow ?? throw new InvalidOperationException("Expected non-null value.")).MaxOutstanding).IsEqualTo(2);
        }
    }

    [Test]
    [Arguments("0")]
    [Arguments("129")]
    public async Task FirstChildRequiresABound(string bound)
    {
        var source = Fixture("FirstChildRoutes.cs.txt").Replace("MaxOutstanding = 2", "MaxOutstanding = " + bound, StringComparison.Ordinal);
        await Assert.That(Run(source).Diagnostics.Any(d => d.Id == "BF122")).IsTrue();
    }

    [Test]
    public async Task FirstChildRejectsUnwrappedOutcome()
    {
        var json = Fixture("first-child.service.json").Replace("child-completion.v1.input.v1", "input.v1", StringComparison.Ordinal);
        await Assert.That(ServiceCompiler.CompileJson(json).Service).IsNull();
    }
}
