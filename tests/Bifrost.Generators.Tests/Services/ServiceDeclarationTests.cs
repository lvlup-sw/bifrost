// =============================================================================
// <copyright file="ServiceDeclarationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text;

using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Text;

using Bifrost.Builders;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Generators.Tests.Services;

/// <summary>Tests service input convergence through the normal workflow generator.</summary>
public sealed partial class ServiceDeclarationTests
{
    private const string Declaration = """
        using Bifrost.Services;
        using Bifrost.Services.Routes;
        using R = Bifrost.Services.Routes;

        [Service("exports"), IncludesWorkflow(typeof(Export))]
        internal static partial class ExportDeclaration
        {
            public static Pool Local { get; } = new("local");
            public static Job<int, int> Write { get; } = new("write", 1)
                { InputSchema = "exports.request.v1", ResultSchema = "exports.result.v1", Pool = Local, HandlerKey = "exports.write" };
            public static Job<int, int> Copy { get; } = new("copy", 1)
                { InputSchema = "exports.request.v1", ResultSchema = "exports.result.v1", Pool = Local, HandlerKey = "exports.copy" };
            public static Schedule<int> Daily { get; } = new("daily", 1)
            {
                Target = Write, Input = ScheduledRequest,
                Cadence = CadenceDefinition.Every(System.TimeSpan.FromSeconds(30), 0.2, System.TimeSpan.FromSeconds(15)),
            };
            public static Schedule<int> Registered { get; } = new("registered", 1)
            {
                Target = Write, Input = ScheduledRequest,
                Cadence = CadenceDefinition.Custom("agenda", 2, "{\"minute\":20}", System.TimeSpan.FromSeconds(10)),
            };
            public static Schedule<int> Nightly { get; } = new("nightly", 1)
            {
                Target = new WorkflowTarget<Export, int>(), Input = ScheduledState,
                Cadence = CadenceDefinition.CronExpression("0 2 * * *"),
            };
            [Binding("exports.schedule.input")]
            private static int ScheduledRequest(ScheduleOccurrence occurrence) => 1;
            [Binding("exports.schedule.state")]
            private static int ScheduledState(ScheduleOccurrence occurrence) => occurrence.OccursAt.Day;
        }

        [Workflow("export", 1, "exports.state.v1")]
        internal sealed class Export : R.WorkflowDefinition<int>
        {
            public override void Define(WorkflowRoute<int> route) => route.StartWith(Send).Complete();
            [Node("dispatch")]
            public Dispatch<int, int, int> Send { get; } = new()
            {
                Job = ExportDeclaration.Write, Request = Request, AdmissionDeadline = Deadline, OnSuccess = Apply,
            };

            [Binding("exports.project")] private static int Request(int state) => state;
            [Binding("exports.deadline")] private static System.DateTimeOffset Deadline(int state) => System.DateTimeOffset.UnixEpoch;
            [Binding("exports.apply")] private static int Apply(int state, int result) => state + result;
        }
        """;

    /// <summary>Checks byte parity of generated worker artifacts across C# and JSON.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task SameServiceEmitsSameWorkerContract()
    {
        var service = Service.Create("exports");
        var state = new Schema<int>("exports.state.v1");
        var input = new Schema<int>("exports.request.v1");
        var result = new Schema<int>("exports.result.v1");
        var pool = service.Pool("local");
        var write = service.Job("write", 1, input, result).In(pool).Handler("exports.write");
        service.Job("copy", 1, input, result).In(pool).Handler("exports.copy");
        service.Schedule("daily", 1, write, CadenceDefinition.Every(TimeSpan.FromSeconds(30), 0.2, TimeSpan.FromSeconds(15)))
            .Input("exports.schedule.input", ScheduledRequest);
        service.Schedule("registered", 1, write,
            CadenceDefinition.Custom("agenda", 2, "{\"minute\":20}", TimeSpan.FromSeconds(10)))
            .Input("exports.schedule.input", ScheduledRequest);
        var export = service.Workflow("export", 1, state);
        export.Dispatch("dispatch", write, dispatch => dispatch
            .Request("exports.project", Request)
            .Deadline("exports.deadline", Deadline)
            .OnSuccess("exports.apply", Apply));
        service.Schedule("nightly", 1, export, CadenceDefinition.CronExpression("0 2 * * *"))
            .Input("exports.schedule.state", ScheduledRequest);
        var compilation = ServiceCompiler.Compile(service.Build());
        await Assert.That(compilation.Diagnostics).IsEmpty();
        var compiled = compilation.Service!;
        var authored = Run(Declaration);
        var imported = Run(string.Empty, new TestFile("exports.service.json", compiled.PortableJson));

        await Assert.That(authored.Diagnostics.ExceptReviewReducers()).IsEmpty();
        await Assert.That(imported.Diagnostics).IsEmpty();
        var emitted = RoleArtifact(authored);
        await Assert.That(emitted).IsEqualTo(RoleArtifact(imported));
        await Assert.That(emitted).Contains(compiled.Digest);
        await Assert.That(emitted).Contains("exports.copy");
        await Assert.That(emitted).Contains("exports.write");
        await Assert.That(emitted).DoesNotContain("exports.project");
        await Assert.That(emitted).DoesNotContain("exports.apply");
    }

    [Test]
    public async Task FormerServiceFactoriesAndMarkedMethodsAreUnavailableToPackageConsumers()
    {
        const string legacy = """
            using Bifrost.Services;

            [Service("legacy")]
            internal static partial class Legacy
            {
                internal static void Define(ServiceBuilder service) { }
                internal static object Create() => Bifrost.Builders.Service.Create("legacy");
                [Service("method")] internal static void Marked() { }
            }
            """;
        var result = GenerateWithOutput(new RoleOptions("Worker"), [("Legacy.cs", legacy)], out var consumer);
        await Assert.That(result.Diagnostics.ExceptReviewReducers().Single().Id).IsEqualTo("BF002");
        await Assert.That(result.GeneratedTrees).IsEmpty();
        var errors = consumer.GetDiagnostics().Where(diagnostic => diagnostic.Severity == DiagnosticSeverity.Error).ToArray();
        await Assert.That(errors.Any(d => d.Id == "CS0122" && d.GetMessage().Contains("ServiceBuilder", StringComparison.Ordinal))).IsTrue();
        await Assert.That(errors.Any(d => d.Id == "CS0122" && d.GetMessage().Contains("'Service'", StringComparison.Ordinal))).IsTrue();
        await Assert.That(errors.Any(d => d.Id == "CS0592")).IsTrue();
    }

    /// <summary>Checks source locations for service files with malformed JSON.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task MalformedServiceReportsItsFile()
    {
        var output = Run(string.Empty, new TestFile("bad.service.json", "{"));
        var diagnostic = output.Diagnostics.ExceptReviewReducers().Single();
        await Assert.That(diagnostic.Id).IsEqualTo("BF001");
        await Assert.That(diagnostic.Location.GetLineSpan().Path).IsEqualTo("bad.service.json");
        await Assert.That(output.GeneratedTrees).IsEmpty();
    }

    /// <summary>Checks that a closure is rejected before the generator emits a contract.</summary>
    /// <returns>A task that completes after the assertions.</returns>
    [Test]
    public async Task CapturedReducerIsRejected()
    {
        var source = Declaration.Replace("OnSuccess = Apply", "OnSuccess = (state, result) => Apply(state, result)", StringComparison.Ordinal);
        var output = Run(source);
        await Assert.That(output.Diagnostics.ExceptReviewReducers().Single().Id).IsEqualTo("BF002");
        await Assert.That(output.GeneratedTrees).IsEmpty();
    }

    private static int Request(int state) => state;

    private static int ScheduledRequest(ScheduleOccurrence occurrence) => 1;

    private static DateTimeOffset Deadline(int state) => DateTimeOffset.UnixEpoch;

    private static int Apply(int state, int result) => state + result;

    private static string Artifacts(GeneratorDriverRunResult result) => string.Join("\n",
        result.GeneratedTrees.Where(tree => !Path.GetFileName(tree.FilePath).StartsWith("BifrostBindings_", StringComparison.Ordinal))
            .OrderBy(tree => tree.FilePath, StringComparer.Ordinal).Select(tree => tree.ToString()));

    private static GeneratorDriverRunResult Run(string source, params AdditionalText[] additionalFiles)
        => RunForRole("Worker", source, additionalFiles);

    private static GeneratorDriverRunResult RunForRole(string role, string source, params AdditionalText[] additionalFiles)
    {
        return RunWithSources(role, [("AuthoredService.cs", source)], additionalFiles);
    }

    private static GeneratorDriverRunResult RunWithSources(string role, (string Path, string Source)[] sources, params AdditionalText[] additionalFiles)
    {
        return RunWithOptions(new RoleOptions(role), sources, additionalFiles);
    }

    private static GeneratorDriverRunResult RunWithOptions(RoleOptions options, (string Path, string Source)[] sources, params AdditionalText[] additionalFiles)
        => GenerateWithOutput(options, sources, out _, additionalFiles);

    private static GeneratorDriverRunResult GenerateWithOutput(RoleOptions options, (string Path, string Source)[] sources,
        out Compilation output, params AdditionalText[] additionalFiles)
    {
        var parse = CSharpParseOptions.Default.WithLanguageVersion(LanguageVersion.Preview);
        var files = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!).Split(Path.PathSeparator)
            .Append(typeof(ServiceDefinition).Assembly.Location)
            .Append(typeof(Bifrost.Ontology.DomainOntology).Assembly.Location)
            .Distinct(StringComparer.Ordinal);
        var compilation = CSharpCompilation.Create(
            "Bifrost.ServiceFixture",
            sources.Select(file => CSharpSyntaxTree.ParseText(file.Source, parse, file.Path)),
            files.Select(path => MetadataReference.CreateFromFile(path)),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));
        var driver = CSharpGeneratorDriver.Create(
            [new WorkflowIncrementalGenerator().AsSourceGenerator()],
            additionalFiles,
            parse,
            options);
        var result = driver.RunGeneratorsAndUpdateCompilation(compilation, out output, out var diagnostics)
            .GetRunResult();
        if (diagnostics.IsEmpty)
        {
            var errors = output.GetDiagnostics().Where(diagnostic => diagnostic.Severity == DiagnosticSeverity.Error);
            if (errors.Any())
            {
                throw new InvalidOperationException(string.Join("\n", errors));
            }
        }

        return result;
    }

    private class TestFile(string path, string content) : AdditionalText
    {
        public override string Path => path;

        public override SourceText GetText(CancellationToken cancellationToken = default) => SourceText.From(content, Encoding.UTF8);
    }

    private sealed class ModuleFile(string path, string content, int version) : TestFile(path, content)
    {
        public int Version { get; } = version;
    }

    private sealed class RoleOptions(string role, string? schema = null) : AnalyzerConfigOptionsProvider
    {
        public override AnalyzerConfigOptions GlobalOptions { get; } = new Options(role, schema);

        public override AnalyzerConfigOptions GetOptions(SyntaxTree tree) => new Options(null);

        public override AnalyzerConfigOptions GetOptions(AdditionalText textFile) =>
            new Options(null, moduleVersion: (textFile as ModuleFile)?.Version);

        private sealed class Options(string? selectedRole, string? schema = null, int? moduleVersion = null) : AnalyzerConfigOptions
        {
            public override bool TryGetValue(string key, out string value)
            {
                if (key == "build_metadata.AdditionalFiles.BifrostServiceModuleVersion" && moduleVersion is { } version)
                {
                    value = version.ToString(System.Globalization.CultureInfo.InvariantCulture);
                    return true;
                }

                if (key == "build_property.BifrostServiceSchemaVersion" && schema is not null)
                {
                    value = schema;
                    return true;
                }

                var match = selectedRole is not null && key == "build_property.BifrostServiceRole";
                value = match ? selectedRole! : string.Empty;
                return match;
            }
        }
    }
}
