using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Tests.PublicApi;

/// <summary>Guards the 4.0 portable authoring boundary.</summary>
public sealed class PortableFluentMigrationInventoryTests
{
    [Test]
    public async Task PackageExportsPortableCompositionAndHidesFluentBuilders()
    {
        var exports = typeof(ServiceDefinition).Assembly.GetExportedTypes();
        await Assert.That(exports.Where(t => t.Namespace == "Strategos.Services" &&
            t.Name.Split('`')[0].EndsWith("Builder", StringComparison.Ordinal))).IsEmpty();
        await Assert.That(exports.Any(t => t.FullName == "Strategos.Builders.Service")).IsFalse();

        var definition = new ServiceDefinition("runtime", 1, [], [], [], [], [], [], []);
        var compiled = ServiceCompiler.Compile(definition);
        await Assert.That(compiled.IsSuccess).IsTrue();
        await Assert.That(ServiceCompiler.CompileJson(compiled.Service!.PortableJson).Service!.Digest)
            .IsEqualTo(compiled.Service.Digest);
    }
}
