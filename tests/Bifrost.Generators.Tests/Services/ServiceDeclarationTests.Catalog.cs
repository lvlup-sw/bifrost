using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task CatalogDeclarationsMatchFluentAndJson(string role)
    {
        var moduleJson = Fixture("catalog-module.service.json");
        var module = new ModuleFile("shared.service.json", moduleJson, 7);
        var modules = new Dictionary<VersionedKey, ServiceDefinition>
        {
            [new("catalog-shared", 7)] = ServiceCompiler.CompileJson(moduleJson).Service!.Graph,
        };
        var bindings = Fixture("CatalogBindings.cs.txt");
        var routes = RunForRole(role, Fixture("CatalogRoutes.cs.txt") + "\n" + bindings, module);
        var fluent = RunForRole(role, Fixture("CatalogFluent.cs.txt") + "\n" + bindings, module);
        var golden = Fixture("catalog.service.json");
        var imported = RunForRole(role, string.Empty, module, new TestFile("catalog.service.json", golden));
        var canonical = ServiceCompiler.CompileJson(golden, modules).Service!;
        await Assert.That(routes.Diagnostics).IsEmpty();
        await Assert.That(fluent.Diagnostics).IsEmpty();
        await Assert.That(imported.Diagnostics).IsEmpty();
        await Assert.That(PortableJson(routes)).IsEqualTo(canonical.PortableJson);
        await Assert.That(PortableJson(fluent)).IsEqualTo(canonical.PortableJson);
        await Assert.That(RoleArtifact(routes)).IsEqualTo(RoleArtifact(imported));
        await Assert.That(RoleArtifact(fluent)).IsEqualTo(RoleArtifact(imported));
    }

    [Test]
    public async Task EmptyPropertyCatalogMatchesAnEmptyPortableService()
    {
        const string source = """
            [Strategos.Services.Service("catalog-shared")]
            internal static partial class EmptyCatalog;
            """;
        var routes = Run(source);
        await Assert.That(routes.Diagnostics).IsEmpty();
        var golden = Fixture("catalog-module.service.json");
        await Assert.That(PortableJson(routes)).IsEqualTo(ServiceCompiler.CompileJson(golden).Service!.PortableJson);
    }

    [Test]
    public async Task ExplicitlyAbsentCatalogOptionsMatchOmittedOptions()
    {
        const string source = """
            using Strategos.Services;
            using Strategos.Services.Routes;
            [Service("absent")]
            internal static partial class Catalog
            {
                public static ServiceOptions Options { get; } = new() { /* options */ };
                public static Pool Pool { get; } = new("queue") { /* pool */ };
                public static Job<int, int> Run { get; } = new("job", 1, "number", "number")
                    { Pool = Pool, HandlerKey = "handler", /* job */ };
                public static Schedule<int> Every { get; } = new("every", 1)
                    { Job = Run, Cadence = CadenceDefinition.Every(System.TimeSpan.FromMinutes(1)), Input = Input, /* schedule */ };
                [Binding("input")] public static int Input(ScheduleOccurrence occurrence) => 1;
            }
            """;
        var explicitNulls = source
            .Replace("/* options */", "NormalizationVersion = null", StringComparison.Ordinal)
            .Replace("/* pool */", "PerTenantConcurrency = default(int?), Tenant = null, FairnessKey = null, PendingCapacity = null", StringComparison.Ordinal)
            .Replace("/* job */", "StandaloneRetry = null, ReceiptRetention = null, Dependency = null", StringComparison.Ordinal)
            .Replace("/* schedule */", "ReplayLimit = null, TimeZone = null", StringComparison.Ordinal);
        var omitted = Run(source);
        var specified = Run(explicitNulls);
        await Assert.That(omitted.Diagnostics).IsEmpty();
        await Assert.That(specified.Diagnostics).IsEmpty();
        await Assert.That(Artifacts(omitted)).IsEqualTo(Artifacts(specified));
    }

    [Test]
    [Arguments("new(4, TimeSpan.FromSeconds(3))", "new(0, TimeSpan.Zero)", "BF103")]
    [Arguments("ReplayLimit = 12", "ReplayLimit = 0", "BF103")]
    [Arguments("CatalogBindings.Group", "v => v", "BF002")]
    [Arguments("Input = CatalogBindings.Input", "Input = x => x.OccursAt.Day", "BF002")]
    [Arguments("Job = Send", "Job = new Job<int, string>(\"extra\", 1, \"request\", \"result\") { Pool = Work, HandlerKey = \"handler\" }", "BF002")]
    [Arguments("class Catalog\n{", "class Catalog\n{\n    public static void Define(ServiceBuilder service) { }", "BF002")]
    [Arguments("4e58197c", "ae58197c", "BF110")]
    public async Task InvalidCatalogDeclarationsProduceDiagnostics(string before, string after, string expected)
    {
        var source = Fixture("CatalogRoutes.cs.txt") + "\n" + Fixture("CatalogBindings.cs.txt");
        await Assert.That(source).Contains(before);
        var result = Run(source.Replace(before, after, StringComparison.Ordinal),
            new ModuleFile("shared.service.json", Fixture("catalog-module.service.json"), 7));
        await Assert.That(result.Diagnostics.Any(d => d.Id == expected)).IsTrue();
        await Assert.That(result.GeneratedTrees).IsEmpty();
    }
}
