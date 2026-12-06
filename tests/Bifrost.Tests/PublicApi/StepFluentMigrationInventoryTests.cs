using Bifrost.Steps.Declarations;

namespace Bifrost.Tests.PublicApi;

/// <summary>Prevents the retired typed factories, continuation interfaces and extensions from leaking back into the package.</summary>
public sealed class StepFluentMigrationInventoryTests
{
    [Test]
    public async Task PackageExportsOnlyThePropertyBasedTypedAuthoringSurface()
    {
        var exported = typeof(StepPlan<>).Assembly.GetExportedTypes();
        var retired = exported.Where(type => type.Namespace == "Bifrost.Builders" ||
            type.FullName == "Bifrost.Definitions.BranchCase`2");
        await Assert.That(retired).IsEmpty();
        await Assert.That(exported).Contains(typeof(StepPlan<>));
    }
}
