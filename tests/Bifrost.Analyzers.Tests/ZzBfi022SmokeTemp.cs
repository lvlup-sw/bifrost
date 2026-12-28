// =============================================================================
// <copyright file="ZzBfi022SmokeTemp.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Globalization;
using System.Text;
using System.Text.Json.Nodes;
using Bifrost.Analyzers.Tests.Fixtures;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Text;

namespace Bifrost.Analyzers.Tests;

/// <summary>Temporary smoke run over the real tree. Not committed.</summary>
public sealed class ZzBfi022SmokeTemp
{
    private const string GlobalUsings = "global using System; global using System.Collections.Generic; global using System.IO; global using System.Linq; global using System.Net.Http; global using System.Threading; global using System.Threading.Tasks;";

    /// <summary>Runs the rule over real sources.</summary>
    /// <returns>A task.</returns>
    [Test]
    public async Task Smoke()
    {
        var output = new StringBuilder();
        var rule = (JsonObject)(JsonNode.Parse(RepositoryScope.Text)?["rules"]?[BfiCatalog.Bfi022]?.DeepClone() ?? throw new InvalidOperationException());
        rule["projects"] = new JsonArray(AnalyzerHarness.Project);
        var active = new JsonObject { ["rules"] = new JsonObject { [BfiCatalog.Bfi022] = rule } }.ToJsonString();
        var baseline = AnalyzerHarness.Scope(BfiCatalog.Bfi001, """ "restrictions": [ { "symbols": ["System.Console.WriteLine", "System.Console.Title", "System.Text.StringBuilder"], "owners": [], "entryPoint": "x" } ] """);
        var references = ((string)(AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") ?? string.Empty))
            .Split(Path.PathSeparator)
            .Select(path => (MetadataReference)MetadataReference.CreateFromFile(path))
            .ToImmutableArray();
        foreach (var directory in Directory.EnumerateDirectories(Path.Combine(RepoRoot.Path, "src")).Order(StringComparer.Ordinal))
        {
            var trees = Directory.EnumerateFiles(directory, "*.cs", SearchOption.AllDirectories)
                .Where(path => !path.Contains("/obj/", StringComparison.Ordinal) && !path.Contains("/bin/", StringComparison.Ordinal))
                .Select(path => CSharpSyntaxTree.ParseText(File.ReadAllText(path), path: "/repo/" + Path.GetRelativePath(RepoRoot.Path, path)))
                .Append(CSharpSyntaxTree.ParseText(GlobalUsings, path: "/repo/src/GlobalUsings.g.cs"))
                .ToList();
            var (baseTime, _) = await RunAsync(trees, references, baseline);
            var (time, diagnostics) = await RunAsync(trees, references, active);
            (baseTime, _) = Min(baseTime, await RunAsync(trees, references, baseline));
            (time, diagnostics) = Min(time, await RunAsync(trees, references, active), diagnostics);
            output.AppendLine(CultureInfo.InvariantCulture, $"## {Path.GetFileName(directory)} files={trees.Count} bfi001={baseTime.TotalMilliseconds:F0}ms bfi022={time.TotalMilliseconds:F0}ms diagnostics={diagnostics.Length} crashes={diagnostics.Count(d => d.Id == "AD0001")}");
            foreach (var diagnostic in diagnostics)
            {
                var span = diagnostic.Location.GetLineSpan();
                output.AppendLine(CultureInfo.InvariantCulture, $"{diagnostic.Id} {span.Path}({span.StartLinePosition.Line + 1}): {diagnostic.GetMessage(CultureInfo.InvariantCulture)}");
            }
        }

        await File.WriteAllTextAsync("/tmp/claude-0/s/249023665523/scratchpad/bfi022-smoke.txt", output.ToString());
    }

    private static (TimeSpan Time, ImmutableArray<Diagnostic> Diagnostics) Min(TimeSpan time, (TimeSpan Time, ImmutableArray<Diagnostic> Diagnostics) next, ImmutableArray<Diagnostic> diagnostics = default) =>
        (time < next.Time ? time : next.Time, diagnostics.IsDefault ? next.Diagnostics : diagnostics);

    private static async Task<(TimeSpan Time, ImmutableArray<Diagnostic> Diagnostics)> RunAsync(List<SyntaxTree> trees, ImmutableArray<MetadataReference> references, string scope)
    {
        var compilation = CSharpCompilation.Create(
            AnalyzerHarness.Project,
            trees,
            references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable, allowUnsafe: true));
        var additional = ImmutableArray.Create<AdditionalText>(
            new Text("/repo/eng/Bifrost.Analyzers/scopes.json", scope),
            new Text("/repo/eng/conventions/exceptions.json", AnalyzerHarness.NoExceptions));
        var analyzer = new ConventionAnalyzer();
        var run = compilation.WithAnalyzers(
            ImmutableArray.Create<DiagnosticAnalyzer>(analyzer),
            new CompilationWithAnalyzersOptions(new AnalyzerOptions(additional), onAnalyzerException: null, concurrentAnalysis: true, logAnalyzerExecutionTime: true));
        var diagnostics = await run.GetAnalyzerDiagnosticsAsync();
        var telemetry = await run.GetAnalyzerTelemetryInfoAsync(analyzer, CancellationToken.None);
        return (telemetry.ExecutionTime, diagnostics);
    }

    private sealed class Text(string path, string text) : AdditionalText
    {
        public override string Path { get; } = path;

        public override SourceText GetText(CancellationToken cancellationToken = default) => SourceText.From(text);
    }
}
