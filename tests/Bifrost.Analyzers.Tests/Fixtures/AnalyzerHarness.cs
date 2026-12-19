// =============================================================================
// <copyright file="AnalyzerHarness.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Text;

namespace Bifrost.Analyzers.Tests.Fixtures;

/// <summary>The outcome of one fixture compilation.</summary>
/// <param name="CompilerErrors">The compiler's own errors; a fixture must have none, or it proves nothing.</param>
/// <param name="Diagnostics">The diagnostics that the BFI analyzer reported.</param>
internal sealed record FixtureResult(ImmutableArray<Diagnostic> CompilerErrors, ImmutableArray<Diagnostic> Diagnostics)
{
    /// <summary>Gets the ids of the analyzer diagnostics, in order.</summary>
    public IReadOnlyList<string> Ids => this.Diagnostics.Select(diagnostic => diagnostic.Id).ToList();
}

/// <summary>The effective build settings of a fixture compilation, as the compiler gets them from the project and its configuration files.</summary>
internal sealed record BuildSettings
{
    /// <summary>Gets the per-id options that <c>NoWarn</c>, <c>WarningsAsErrors</c>, <c>WarningsNotAsErrors</c> and a rule set produce.</summary>
    public ImmutableDictionary<string, ReportDiagnostic> SpecificDiagnosticOptions { get; init; } = ImmutableDictionary<string, ReportDiagnostic>.Empty;

    /// <summary>Gets the per-id severities that a <c>.globalconfig</c> sets with <c>dotnet_diagnostic.ID.severity</c>.</summary>
    public IReadOnlyDictionary<string, ReportDiagnostic> GlobalSeverities { get; init; } = new Dictionary<string, ReportDiagnostic>();

    /// <summary>Gets the per-id severities that an <c>.editorconfig</c> sets for the fixture source.</summary>
    public IReadOnlyDictionary<string, ReportDiagnostic> TreeSeverities { get; init; } = new Dictionary<string, ReportDiagnostic>();

    /// <summary>Gets the analyzer configuration keys, such as <c>dotnet_analyzer_diagnostic.category-X.severity</c>.</summary>
    public IReadOnlyDictionary<string, string> GlobalOptions { get; init; } = new Dictionary<string, string>();
}

/// <summary>
/// Compiles a fixture in memory the way a product project builds: the analyzer gets the
/// scope file and the exception list as additional files under a repository root, and the
/// fixture source sits at a repo-relative path so recorded exceptions can match it.
/// </summary>
internal static class AnalyzerHarness
{
    /// <summary>The project (assembly) name of every fixture.</summary>
    public const string Project = "Fixture.Product";

    /// <summary>The fake repository root of every fixture.</summary>
    public const string Root = "/repo";

    /// <summary>The default repo-relative path of the fixture source.</summary>
    public const string SourcePath = "src/Fixture.Product/Fixture.cs";

    /// <summary>An exception list without entries.</summary>
    public const string NoExceptions = """{ "exceptions": [] }""";

    private static readonly Lazy<ImmutableArray<MetadataReference>> References = new(LoadReferences);

    private static readonly Lazy<ImmutableArray<MetadataReference>> HostReferences = new(LoadHostReferences);

    /// <summary>Gets the marker attributes that later product projects link in, read from the analyzer directory.</summary>
    public static string Markers { get; } = File.ReadAllText(RepoRoot.File("eng/Bifrost.Analyzers/Markers/ConventionMarkers.cs"));

    /// <summary>Builds a scope file that activates one rule for the fixture project.</summary>
    /// <param name="ruleId">The rule id.</param>
    /// <param name="properties">The JSON properties of the rule besides <c>projects</c>.</param>
    /// <returns>The scope file text.</returns>
    public static string Scope(string ruleId, string properties) =>
        $$"""{ "rules": { "{{ruleId}}": { "projects": ["{{Project}}"]{{(properties.Length == 0 ? string.Empty : ", " + properties)}} } } }""";

    /// <summary>Compiles a fixture and runs the analyzer.</summary>
    /// <param name="source">The fixture source.</param>
    /// <param name="scope">The scope file text, or <see langword="null"/> to pass none.</param>
    /// <param name="exceptions">The exception list text, or <see langword="null"/> to pass none.</param>
    /// <param name="sourcePath">The repo-relative path of the fixture source.</param>
    /// <param name="markers">Whether to compile the marker attributes beside the fixture.</param>
    /// <param name="settings">The effective build settings, such as <c>NoWarn</c> or analyzer configuration; none by default.</param>
    /// <param name="others">More sources of the same fixture project, each with its repo-relative path; none by default.</param>
    /// <param name="assemblyName">The assembly name of the fixture; <see cref="Project"/> by default.</param>
    /// <param name="productReferences">
    /// Whether the fixture references every assembly of the test host, so it compiles against the real product
    /// assemblies, such as <c>Bifrost.Durable</c> and <c>Npgsql</c>, and not only against the runtime.
    /// </param>
    /// <returns>The compiler errors and the analyzer diagnostics.</returns>
    public static async Task<FixtureResult> RunAsync(
        string source,
        string? scope,
        string? exceptions = NoExceptions,
        string sourcePath = SourcePath,
        bool markers = false,
        BuildSettings? settings = null,
        IReadOnlyList<(string Path, string Text)>? others = null,
        string assemblyName = Project,
        bool productReferences = false)
    {
        var trees = new List<SyntaxTree> { CSharpSyntaxTree.ParseText(source, path: Root + "/" + sourcePath) };
        foreach (var (path, text) in others ?? [])
        {
            trees.Add(CSharpSyntaxTree.ParseText(text, path: Root + "/" + path));
        }

        if (markers)
        {
            trees.Add(CSharpSyntaxTree.ParseText(Markers, path: Root + "/src/Fixture.Product/ConventionMarkers.cs"));
        }

        settings ??= new BuildSettings();
        var options = new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable)
            .WithSpecificDiagnosticOptions(settings.SpecificDiagnosticOptions);
        if (settings.GlobalSeverities.Count > 0 || settings.TreeSeverities.Count > 0)
        {
            options = options.WithSyntaxTreeOptionsProvider(new FixedTreeOptions(settings.GlobalSeverities, settings.TreeSeverities));
        }

        var compilation = CSharpCompilation.Create(
            assemblyName,
            trees,
            productReferences ? HostReferences.Value : References.Value,
            options);

        var additional = ImmutableArray.CreateBuilder<AdditionalText>();
        if (scope is not null)
        {
            additional.Add(new InMemoryText(Root + "/eng/Bifrost.Analyzers/scopes.json", scope));
        }

        if (exceptions is not null)
        {
            additional.Add(new InMemoryText(Root + "/eng/conventions/exceptions.json", exceptions));
        }

        var diagnostics = await compilation
            .WithAnalyzers(
                ImmutableArray.Create<DiagnosticAnalyzer>(new ConventionAnalyzer()),
                new AnalyzerOptions(additional.ToImmutable(), new FixedConfigOptions(settings.GlobalOptions)))
            .GetAllDiagnosticsAsync();

        var analyzerIds = new HashSet<string>(BfiCatalog.All.Select(rule => rule.Id), StringComparer.Ordinal);
        return new FixtureResult(
            diagnostics.Where(d => d.Severity == DiagnosticSeverity.Error && !analyzerIds.Contains(d.Id)).ToImmutableArray(),
            diagnostics.Where(d => analyzerIds.Contains(d.Id) || d.Id == "AD0001").ToImmutableArray());
    }

    private static ImmutableArray<MetadataReference> LoadReferences() =>
        (AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") as string
            ?? throw new InvalidOperationException("AppContext data 'TRUSTED_PLATFORM_ASSEMBLIES' is not available."))
            .Split(Path.PathSeparator)
            .Where(path => Path.GetFileName(path).StartsWith("System", StringComparison.Ordinal)
                || Path.GetFileName(path) is "mscorlib.dll" or "netstandard.dll")
            .Select(path => (MetadataReference)MetadataReference.CreateFromFile(path))
            .ToImmutableArray();

    private static ImmutableArray<MetadataReference> LoadHostReferences() =>
        ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator)
            .Select(path => (MetadataReference)MetadataReference.CreateFromFile(path))
            .ToImmutableArray();

    private sealed class FixedTreeOptions(
        IReadOnlyDictionary<string, ReportDiagnostic> global,
        IReadOnlyDictionary<string, ReportDiagnostic> perTree) : SyntaxTreeOptionsProvider
    {
        public override GeneratedKind IsGenerated(SyntaxTree tree, CancellationToken cancellationToken) => GeneratedKind.Unknown;

        public override bool TryGetDiagnosticValue(SyntaxTree tree, string diagnosticId, CancellationToken cancellationToken, out ReportDiagnostic severity) =>
            perTree.TryGetValue(diagnosticId, out severity);

        public override bool TryGetGlobalDiagnosticValue(string diagnosticId, CancellationToken cancellationToken, out ReportDiagnostic severity) =>
            global.TryGetValue(diagnosticId, out severity);
    }

    private sealed class FixedConfigOptions(IReadOnlyDictionary<string, string> global) : AnalyzerConfigOptionsProvider
    {
        private readonly DictionaryOptions options = new(global);

        public override AnalyzerConfigOptions GlobalOptions => this.options;

        public override AnalyzerConfigOptions GetOptions(SyntaxTree tree) => this.options;

        public override AnalyzerConfigOptions GetOptions(AdditionalText textFile) => this.options;
    }

    private sealed class DictionaryOptions(IReadOnlyDictionary<string, string> values) : AnalyzerConfigOptions
    {
        public override bool TryGetValue(string key, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out string? value) =>
            values.TryGetValue(key, out value);
    }

    private sealed class InMemoryText(string path, string text) : AdditionalText
    {
        public override string Path { get; } = path;

        public override SourceText GetText(CancellationToken cancellationToken = default) => SourceText.From(text);
    }
}
