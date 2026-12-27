using Bifrost.Builders;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    [Test]
    public async Task CompiledCatalogCanResolveTransitiveImportsAtRuntime()
    {
        var leaf = ServiceCompiler.Compile(Service.Create("leaf").Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var branch = Service.Create("branch").Import("leaf", 1, leaf.Digest).Build();
        var modules = new Dictionary<VersionedKey, ServiceDefinition> { [new("leaf", 1)] = leaf.Graph };
        var middle = ServiceCompiler.Compile(branch, modules).Service ?? throw new InvalidOperationException("Expected non-null value.");
        modules.Add(new("branch", 2), middle.Graph);
        var expected = ServiceCompiler.Compile(Service.Create("host").Import("branch", 2, middle.Digest).Build(), modules).Service ?? throw new InvalidOperationException("Expected non-null value.");

        var member = $$"""
                public static ServiceOptions Options { get; } = new()
                {
                    Imports = [new(new("branch", 2), "{{middle.Digest}}")],
                };
                """;
        var source = $$"""
            using Bifrost.Services;
            using Bifrost.Services.Routes;
            [Service("host")]
            internal static partial class Catalog
            {
                {{member}}
            }
            """;
        var result = GenerateWithOutput(new RoleOptions("Worker"), [("Host.cs", source)], out var compilation,
            new ModuleFile("branch.module.json", middle.PortableJson, 2),
            new ModuleFile("leaf.module.json", leaf.PortableJson, 1));
        await Assert.That(result.Diagnostics).IsEmpty();
        using var binary = new MemoryStream();
        var emitted = compilation.Emit(binary);
        await Assert.That(emitted.Success).IsTrue().Because(string.Join("\n", emitted.Diagnostics));
        var catalog = System.Reflection.Assembly.Load(binary.ToArray()).GetType("Catalog", throwOnError: true) ?? throw new InvalidOperationException("Expected non-null value.");
        var actual = (CompiledService)((catalog.GetProperty("CompiledService") ?? throw new InvalidOperationException("Expected non-null value.")).GetValue(null) ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That(actual.Digest).IsEqualTo(expected.Digest);
        await Assert.That(actual.Modules.Select(m => (m.Key, m.Digest)).SequenceEqual(expected.Modules.Select(m => (m.Key, m.Digest)))).IsTrue();
        await Assert.That(actual.Modules.Length).IsEqualTo(2);
    }
}
