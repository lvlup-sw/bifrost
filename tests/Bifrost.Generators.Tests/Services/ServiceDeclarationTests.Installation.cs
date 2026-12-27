using Bifrost.Services.Compilation;

namespace Bifrost.Generators.Tests.Services;

public sealed partial class ServiceDeclarationTests
{
    private const string InstalledCatalog = """
        using System;
        using Bifrost.Services;
        using Bifrost.Services.Routes;
        [Service("installed")]
        public static partial class Catalog
        {
            public static Pool Reports { get; } = new("reports");
            public static Job<int, int> Report { get; } = new("report", 1)
                { InputSchema = "number", ResultSchema = "number", Pool = Reports, HandlerKey = "report" };
            public static Schedule<int> Fixed { get; } = new("fixed", 1)
                { Target = Report, Cadence = CadenceDefinition.Once(DateTimeOffset.UnixEpoch), Input = Project };
            public static InstallRelativeSchedule<int> Hour { get; } = new("hour", 1)
                { Target = Report, OnceAfterInstall = TimeSpan.FromHours(1), Input = Project };
            public static InstallRelativeSchedule<int> Minute { get; } = new("minute", 2)
                { Target = Report, OnceAfterInstall = TimeSpan.FromMinutes(1), Input = Project };
            [Binding("project")] public static int Project(ScheduleOccurrence occurrence) => 1;
        }
        """;

    [Test]
    [Arguments("Coordinator")]
    [Arguments("Dispatcher")]
    [Arguments("Worker")]
    public async Task InstallRelativeCatalogOnlyEmitsArtifactsAfterBindingAnAnchor(string role)
    {
        var run = GenerateWithOutput(new RoleOptions(role), [("Catalog.cs", InstalledCatalog)], out var output);
        await Assert.That(run.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(run.GeneratedTrees.Any(tree => Path.GetFileName(tree.FilePath).StartsWith("BifrostService", StringComparison.Ordinal))).IsFalse();
        using var stream = new MemoryStream();
        var emitted = output.Emit(stream);
        await Assert.That(emitted.Success).IsTrue().Because(string.Join("\n", emitted.Diagnostics));
        var type = System.Reflection.Assembly.Load(stream.ToArray()).GetType("Catalog") ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(type.GetProperty("CompiledService")).IsNull();
        var compile = type.GetMethod("Compile") ?? throw new InvalidOperationException("Expected non-null value.");
        var anchor = DateTimeOffset.UnixEpoch.AddDays(2);
        var first = (CompiledService)(compile.Invoke(null, [anchor]) ?? throw new InvalidOperationException("Expected non-null value."));
        var next = (CompiledService)(compile.Invoke(null, [anchor.AddDays(1)]) ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That(first.Digest).IsNotEqualTo(next.Digest);
        foreach (var (graph, installation) in new[] { (first, anchor), (next, anchor.AddDays(1)) })
        {
            var schedules = graph.Dispatcher.Schedules.ToDictionary(schedule => schedule.Key);
            await Assert.That(schedules["fixed"].Cadence.At).IsEqualTo(DateTimeOffset.UnixEpoch);
            await Assert.That(schedules["hour"].Cadence.At).IsEqualTo(installation.AddHours(1));
            await Assert.That(schedules["minute"].Cadence.At).IsEqualTo(installation.AddMinutes(1));
        }
    }

    [Test]
    [Arguments("OnceAfterInstall = TimeSpan.FromMinutes(1), ", "", "OnceAfterInstall")]
    [Arguments("TimeSpan.FromMinutes(1)", "TimeSpan.Zero", "delay from installation must be positive")]
    [Arguments("InstallRelativeSchedule<int> Minute { get; } = new", "CatalogSchedule<int> Minute { get; } = new InstallRelativeSchedule<int>", "declared property type")]
    public async Task InvalidInstallRelativeDeclarationGivesASourceDiagnostic(string original, string replacement, string reason)
    {
        var result = Run(InstalledCatalog.Replace(original, replacement, StringComparison.Ordinal));
        var diagnostic = result.Diagnostics.ExceptReviewReducers().Single();
        await Assert.That(diagnostic.Location.IsInSource).IsTrue();
        await Assert.That(diagnostic.GetMessage()).Contains(reason);
    }
}
