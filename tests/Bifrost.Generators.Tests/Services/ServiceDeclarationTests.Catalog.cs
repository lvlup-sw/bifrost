using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task CatalogDeclarationsMatchJson(string role)
    {
        var moduleJson = Fixture("catalog-module.service.json");
        var module = new ModuleFile("shared.service.json", moduleJson, 7);
        var modules = new Dictionary<VersionedKey, ServiceDefinition>
        {
            [new("catalog-shared", 7)] = (ServiceCompiler.CompileJson(moduleJson).Service ?? throw new InvalidOperationException("Expected non-null value.")).Graph,
        };
        var bindings = Fixture("CatalogBindings.cs.txt");
        var routes = RunForRole(role, Fixture("CatalogRoutes.cs.txt") + "\n" + bindings, module);
        var golden = Fixture("catalog.service.json");
        var imported = RunForRole(role, string.Empty, module, new TestFile("catalog.service.json", golden));
        var canonical = ServiceCompiler.CompileJson(golden, modules).Service ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(routes.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(imported.Diagnostics).IsEmpty();
        await Assert.That(PortableJson(routes)).IsEqualTo(canonical.PortableJson);
        await Assert.That(RoleArtifact(routes)).IsEqualTo(RoleArtifact(imported));
    }

    [Test]
    public async Task EmptyPropertyCatalogMatchesAnEmptyPortableService()
    {
        const string source = """
            [Bifrost.Services.Service("catalog-shared")]
            internal static partial class EmptyCatalog;
            """;
        var routes = Run(source);
        await Assert.That(routes.Diagnostics.ExceptReviewReducers()).IsEmpty();
        var golden = Fixture("catalog-module.service.json");
        await Assert.That(PortableJson(routes)).IsEqualTo((ServiceCompiler.CompileJson(golden).Service ?? throw new InvalidOperationException("Expected non-null value.")).PortableJson);
    }

    [Test]
    public async Task PoolCapacityCannotBeInferredThroughAUserDefinedConversion()
    {
        const string source = """
            using Bifrost.Services;
            using Bifrost.Services.Routes;

            internal sealed class CapacityAlias
            {
                public int Default { get; init; }
                public int Minimum { get; init; }
                public int Maximum { get; init; }

                public static implicit operator PendingCapacity(CapacityAlias value) =>
                    new() { Default = 20, Minimum = 5, Maximum = 50 };
            }

            [Service("custom-capacity")]
            internal static partial class Catalog
            {
                public static Pool Work { get; } = new("queue")
                {
                    PendingCapacity = new CapacityAlias { Default = 12, Minimum = 2, Maximum = 32 },
                };
            }
            """;
        var result = Run(source);
        await Assert.That(result.Diagnostics.Any(d => d.Id == "BF002")).IsTrue();
        await Assert.That(result.GeneratedTrees).IsEmpty();
    }

    [Test]
    public async Task ExplicitlyAbsentCatalogOptionsMatchOmittedOptions()
    {
        const string source = """
            using Bifrost.Services;
            using Bifrost.Services.Routes;
            [Service("absent")]
            internal static partial class Catalog
            {
                public static ServiceOptions Options { get; } = new() { /* options */ };
                public static Pool Pool { get; } = new("queue") { /* pool */ };
                public static Job<int, int> Run { get; } = new("job", 1)
                    { InputSchema = "number", ResultSchema = "number", Pool = Pool, HandlerKey = "handler", /* job */ };
                public static Schedule<int> Every { get; } = new("every", 1)
                    { Target = Run, Cadence = CadenceDefinition.Every(System.TimeSpan.FromMinutes(1)), Input = Input, /* schedule */ };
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
        await Assert.That(omitted.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(specified.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(Artifacts(omitted)).IsEqualTo(Artifacts(specified));
    }

    [Test]
    [Arguments("new(4, TimeSpan.FromSeconds(3))", "new(0, TimeSpan.Zero)", "BF103")]
    [Arguments("ReplayLimit = 12", "ReplayLimit = 0", "BF103")]
    [Arguments("CatalogBindings.Group", "v => v", "BF002")]
    [Arguments("Input = CatalogBindings.Input", "Input = x => x.OccursAt.Day", "BF002")]
    [Arguments("Target = Send", "Target = new Job<int, string>(\"extra\", 1) { InputSchema = \"request\", ResultSchema = \"result\", Pool = Work, HandlerKey = \"handler\" }", "BF002")]
    [Arguments("class Catalog\n{", "class Catalog\n{\n    public static void Define() { }", "BF002")]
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

    [Test]
    public async Task BatchJobsRequireBoundedMembershipAndAVersionedKey()
    {
        const string source = """
            using System;
            using Bifrost.Services;
            using Bifrost.Services.Routes;
            [Service("bulk")]
            internal static partial class Bulk
            {
                public static Pool Work { get; } = new("work");
                public static Job<string, string> Import { get; } = new("import", 1)
                    { Pool = Work, Batch = new() { KeySelector = "account.v1", MaxItems = 3, MaxAge = TimeSpan.FromSeconds(5), MaxBytes = 1024, MaxAttempts = 2 } };
            }
            """;
        var generated = Run(source);
        await Assert.That(generated.Diagnostics).IsEmpty();
        var service = ServiceCompiler.CompileJson(PortableJson(generated)).Service ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(service.Dispatcher.Jobs.Single().Batch).IsEqualTo(new BatchPolicy() { KeySelector = "account.v1", MaxItems = 3, MaxAge = TimeSpan.FromSeconds(5), MaxBytes = 1024, MaxAttempts = 2 });
        await Assert.That(service.Worker.Jobs.Single().Batch).IsEqualTo(service.Dispatcher.Jobs.Single().Batch);
        await Assert.That(service.Dispatcher.Header.RequiredCapabilities).Contains(BatchPolicy.Capability);
        await Assert.That(service.Worker.Header.RequiredCapabilities).Contains(BatchPolicy.Capability);
        foreach (var (field, bad) in new[] { ("account.v1", "bad key"), ("MaxItems = 3", "MaxItems = 0"), ("(5)", "(0)"), ("1024", "0"), ("MaxAttempts = 2", "MaxAttempts = 0") })
        {
            var invalid = Run(source.Replace(field, bad, StringComparison.Ordinal));
            await Assert.That(invalid.Diagnostics.Any(diagnostic => diagnostic.Id == "BF121")).IsTrue();
            await Assert.That(invalid.GeneratedTrees).IsEmpty();
        }
    }

    [Test]
    public async Task OperationDependenciesCompileInCanonicalOrderAndRejectRecursiveOrDuplicateNames()
    {
        const string source = """
            using Bifrost.Services;
            using Bifrost.Services.Routes;
            [Service("metered")]
            internal static partial class Metered
            {
                public static Pool Work { get; } = new("work");
                public static Job<string, string> Run { get; } = new("sync", 1)
                    { Pool = Work, Dependency = "launch", OperationDependencies = ["supplier", "backup"] };
            }
            """;
        var generated = Run(source);
        await Assert.That(generated.Diagnostics).IsEmpty();
        var service = ServiceCompiler.CompileJson(PortableJson(generated)).Service ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(service.Dispatcher.Jobs.Single().OperationDependencies[0]).IsEqualTo("backup");
        await Assert.That(service.Worker.Jobs.Single().OperationDependencies[1]).IsEqualTo("supplier");
        await Assert.That(service.Dispatcher.Header.RequiredCapabilities).Contains("operation-quota.v1");
        await Assert.That(service.Worker.Header.RequiredCapabilities).Contains("operation-quota.v1");
        foreach (var name in new[] { "supplier", "launch", "bad name" })
        {
            var invalid = Run(source.Replace("backup", name, StringComparison.Ordinal));
            await Assert.That(invalid.Diagnostics.Any(diagnostic => diagnostic.Id == "BF127")).IsTrue();
            await Assert.That(invalid.GeneratedTrees).IsEmpty();
        }
    }
}
