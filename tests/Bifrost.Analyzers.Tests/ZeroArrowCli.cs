// =============================================================================
// <copyright file="ZeroArrowCli.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Globalization;
using System.Text.RegularExpressions;
using Bifrost.Analyzers.Configuration;
using Bifrost.Analyzers.Rules;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Text;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// The zero-arrow measuring tool of the analyzer test host: it measures files against the zero-arrow rule without
/// an MSBuild build. It parses the given files, builds one compilation for each project (the nearest project file
/// above a source) with the assemblies of this host as references, calls the method that the analyzer registers
/// for the zero-arrow rule on each callable root, and prints one line for each finding, one count for each file
/// and a total. The checks are the analyzer's own; the tool holds none. It binds only what a check asks for, so
/// a project takes a few seconds.
/// </summary>
/// <remarks>
/// <para>
/// The test platform owns the entry point and the command line of a test host, so the tool starts from the
/// environment variable <c>ZERO_ARROW</c>, before test discovery, and ends the process with its exit code. Usage,
/// from the repository root, after one build of this test project:
/// <c>ZERO_ARROW="PATH... [--context PATH]... [--hot-path] [--summary]" dotnet
/// tests/Bifrost.Analyzers.Tests/bin/Debug/net10.0/Bifrost.Analyzers.Tests.dll --no-banner</c>. The value is split
/// at spaces. A relative path starts from the directory in the variable <c>PWD</c>, which the shell sets, because
/// the test platform changes the current directory of the process. A path is a <c>.cs</c> file or a directory, which is read with its subdirectories except
/// <c>bin</c>, <c>obj</c> and <c>node_modules</c>. <c>--context</c> names sources that take part in the
/// compilation and are not reported, such as <c>src/Shared</c>. <c>--summary</c> leaves out the finding lines.
/// The hot-path closure check runs for a project that the <c>hotPathProjects</c> list of the repository scope
/// file names, and for every project with <c>--hot-path</c>. The exit code is 0 for no finding, 1 for one or
/// more, and 2 for a wrong command line.
/// </para>
/// <para>
/// The compilation has no project references and no generated sources, so a name from another project may not
/// bind. The checks need binding only for a LINQ call that takes a lambda (an unbound call counts by its name) and
/// for a <c>[DoesNotReturn]</c> throw helper (an unbound helper is not a guard clause), so the tool can report a
/// little more than a build and never less.
/// </para>
/// </remarks>
internal static partial class ZeroArrowCli
{
    /// <summary>The environment variable that holds the arguments and starts the tool in place of the test run.</summary>
    public const string EnvironmentVariable = "ZERO_ARROW";

    private const string ContextOption = "--context";
    private const string HotPathOption = "--hot-path";
    private const string SummaryOption = "--summary";
    private const string AdhocProject = "ZeroArrow.Adhoc";
    private const string Usage = "usage: " + EnvironmentVariable + "=\"PATH... [--context PATH]... [--hot-path] [--summary]\"";

    private const string ImplicitUsings = """
        global using System;
        global using System.Collections.Generic;
        global using System.IO;
        global using System.Linq;
        global using System.Net.Http;
        global using System.Threading;
        global using System.Threading.Tasks;
        """;

    private static readonly string[] Checks = ["at control-flow depth", "else after", "staircase if", "tail-wrapping if", "that captures"];

    private static readonly string[] CheckNames = ["depth", "else", "staircase", "tail", "closure"];

    private static readonly string[] SkippedDirectories = ["bin", "obj", "node_modules"];

    private static readonly CSharpParseOptions ParseOptions = new CSharpParseOptions(LanguageVersion.Preview, DocumentationMode.None)
        .WithPreprocessorSymbols(
            "NET", "NETCOREAPP", "NET5_0_OR_GREATER", "NET6_0_OR_GREATER", "NET7_0_OR_GREATER", "NET8_0_OR_GREATER", "NET9_0_OR_GREATER", "NET10_0", "NET10_0_OR_GREATER");

    private static readonly Lazy<ImmutableArray<MetadataReference>> References = new(LoadReferences);

    /// <summary>
    /// Runs the tool in place of the tests when <see cref="EnvironmentVariable"/> is set, and ends the process with
    /// the exit code of the tool. It writes to the standard output stream of the process, which the test platform
    /// does not capture.
    /// </summary>
    /// <returns>A task that completes at once when the variable is not set.</returns>
    [Before(TestDiscovery)]
    public static async Task RunFromEnvironmentAsync()
    {
        var arguments = Environment.GetEnvironmentVariable(EnvironmentVariable);
        if (string.IsNullOrWhiteSpace(arguments))
        {
            return;
        }

        var code = 2;
        await using (var output = new StreamWriter(Console.OpenStandardOutput()))
        {
            var home = Environment.GetEnvironmentVariable("PWD") ?? Environment.CurrentDirectory;
            code = await RunAsync(arguments.Split(' ', StringSplitOptions.RemoveEmptyEntries), home, output, CancellationToken.None);
        }

        Environment.Exit(code);
    }

    /// <summary>Runs the tool.</summary>
    /// <param name="arguments">The arguments.</param>
    /// <param name="home">The directory that a relative path starts from, and that a printed path is relative to.</param>
    /// <param name="output">Receives the findings, the counts and the total.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>0 for no finding, 1 for one or more, 2 for a wrong command line.</returns>
    public static async Task<int> RunAsync(IReadOnlyList<string> arguments, string home, TextWriter output, CancellationToken cancellationToken)
    {
        var request = Request.Parse(arguments);
        if (request.Problem is not null || request.Paths.Count == 0)
        {
            await output.WriteLineAsync(request.Problem ?? Usage);
            return 2;
        }

        var sources = Expand(request.Paths, home);
        var context = Expand(request.Context, home).Except(sources, StringComparer.Ordinal).ToList();
        if (sources.Concat(context).FirstOrDefault(path => !File.Exists(path)) is { } missing)
        {
            await output.WriteLineAsync("no such file or directory: " + missing);
            return 2;
        }

        var hotProjects = HotProjects(sources);
        var found = new ConcurrentQueue<Diagnostic>();
        var projects = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var project in sources.GroupBy(source => ProjectOf(source, projects), StringComparer.Ordinal).OrderBy(group => group.Key, StringComparer.Ordinal))
        {
            var hot = request.HotPath || hotProjects.Contains(project.Key);
            await MeasureAsync(project.Key, [.. project], context, hot, found, cancellationToken);
        }

        var findings = found.Select(Finding.From).ToList();
        await WriteAsync(output, findings, sources.Count, request.Summary, home);
        return Math.Min(findings.Count, 1);
    }

    [GeneratedRegex("<AssemblyName>([^<$]+)</AssemblyName>", RegexOptions.CultureInvariant)]
    private static partial Regex AssemblyNameProperty();

    private static ImmutableArray<MetadataReference> LoadReferences() =>
        (AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") as string
            ?? throw new InvalidOperationException("AppContext data 'TRUSTED_PLATFORM_ASSEMBLIES' is not available."))
            .Split(Path.PathSeparator)
            .Select(path => (MetadataReference)MetadataReference.CreateFromFile(path))
            .ToImmutableArray();

    private static List<string> Expand(IReadOnlyList<string> paths, string home) =>
        paths.SelectMany(path => SourcesUnder(path, home)).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList();

    private static IEnumerable<string> SourcesUnder(string path, string home)
    {
        var full = Path.GetFullPath(path, home);
        if (!Directory.Exists(full))
        {
            return [full];
        }

        return Directory.EnumerateFiles(full, "*.cs", SearchOption.AllDirectories)
            .Where(file => !Path.GetRelativePath(full, file).Split(Path.DirectorySeparatorChar).Any(SkippedDirectories.Contains));
    }

    /// <summary>Names the project of a source: the assembly name of the nearest project file above it.</summary>
    private static string ProjectOf(string source, Dictionary<string, string> known)
    {
        var home = Path.GetDirectoryName(source) ?? string.Empty;
        if (!known.TryGetValue(home, out var name))
        {
            name = ProjectAbove(home);
            known.Add(home, name);
        }

        return name;
    }

    private static string ProjectAbove(string home)
    {
        for (var directory = home; !string.IsNullOrEmpty(directory); directory = Path.GetDirectoryName(directory))
        {
            var project = Directory.EnumerateFiles(directory, "*.csproj").Order(StringComparer.Ordinal).FirstOrDefault();
            if (project is null)
            {
                continue;
            }

            var declared = AssemblyNameProperty().Match(File.ReadAllText(project));
            return declared.Success ? declared.Groups[1].Value.Trim() : Path.GetFileNameWithoutExtension(project);
        }

        return AdhocProject;
    }

    /// <summary>Reads the hot-path projects from the scope file of the repository that holds the first source.</summary>
    private static ImmutableArray<string> HotProjects(List<string> sources)
    {
        for (var directory = Path.GetDirectoryName(sources.FirstOrDefault()); directory is not null; directory = Path.GetDirectoryName(directory))
        {
            var file = Path.Combine(directory, ScopeFile.RelativePath);
            if (!File.Exists(file))
            {
                continue;
            }

            ScopeFile.TryParse(File.ReadAllText(file), knownProjects: null, out var scope);
            return scope?.Rules[BfiCatalog.Bfi019].List(ZeroArrowControlFlowRule.HotPathProjects) ?? [];
        }

        return [];
    }

    /// <summary>
    /// Measures the sources of one project. It calls <see cref="ZeroArrowControlFlowRule.Analyze"/>, the method
    /// that the analyzer registers, for each declaration of the kinds that the analyzer registers it for. It does
    /// not use the analyzer driver, which binds every method of the compilation before it calls a rule.
    /// </summary>
    private static async Task MeasureAsync(
        string project,
        List<string> sources,
        List<string> context,
        bool hot,
        ConcurrentQueue<Diagnostic> found,
        CancellationToken cancellationToken)
    {
        var trees = sources.Concat(context)
            .AsParallel()
            .AsOrdered()
            .Select(path => CSharpSyntaxTree.ParseText(SourceText.From(File.ReadAllText(path)), ParseOptions, path, cancellationToken))
            .ToList();
        var measured = trees.Take(sources.Count).ToList();
        trees.Add(CSharpSyntaxTree.ParseText(ImplicitUsings, ParseOptions, "ZeroArrow.ImplicitUsings.g.cs", cancellationToken: cancellationToken));
        var compilation = CSharpCompilation.Create(
            project,
            trees,
            References.Value,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, allowUnsafe: true, nullableContextOptions: NullableContextOptions.Enable));
        var options = new AnalyzerOptions([new Text(ScopeFile.RelativePath, ScopeOf(project, hot)), new Text(ExceptionFile.RelativePath, """{ "exceptions": [] }""")]);
        var reporter = new RuleReporter(ConventionConfiguration.Load(options, cancellationToken));
        await Parallel.ForEachAsync(measured, cancellationToken, (tree, token) =>
        {
            var model = compilation.GetSemanticModel(tree);
            foreach (var root in RootsOf(tree.GetRoot(token)))
            {
                ZeroArrowControlFlowRule.Analyze(new SyntaxNodeAnalysisContext(root, model, options, found.Enqueue, static _ => true, token), reporter, hot);
            }

            return ValueTask.CompletedTask;
        });
    }

    /// <summary>Finds the declarations that start a callable root, without a walk into any body.</summary>
    private static IEnumerable<SyntaxNode> RootsOf(SyntaxNode root) =>
        root.DescendantNodesAndSelf(static node => node is CompilationUnitSyntax
                or BaseNamespaceDeclarationSyntax
                or TypeDeclarationSyntax
                or BasePropertyDeclarationSyntax
                or AccessorListSyntax
                or BaseListSyntax)
            .Where(static node => ZeroArrowControlFlowRule.Roots.Contains(node.Kind()));

    private static string ScopeOf(string project, bool hot) =>
        $$"""
        { "rules": { "{{BfiCatalog.Bfi019}}": {
          "projects": ["{{project}}"],
          "lists": { "{{ZeroArrowControlFlowRule.HotPathProjects}}": [{{(hot ? "\"" + project + "\"" : string.Empty)}}] }
        } } }
        """;

    private static async Task WriteAsync(TextWriter output, List<Finding> findings, int files, bool summary, string home)
    {
        var ordered = findings
            .OrderBy(finding => finding.Path, StringComparer.Ordinal)
            .ThenBy(finding => finding.Line)
            .ThenBy(finding => finding.Column)
            .ToList();
        foreach (var finding in ordered.Take(summary ? 0 : ordered.Count))
        {
            await output.WriteLineAsync(string.Create(
                CultureInfo.InvariantCulture,
                $"{Display(finding.Path, home)}({finding.Line},{finding.Column}): {BfiCatalog.Bfi019} {finding.Message}"));
        }

        var byFile = ordered.GroupBy(finding => finding.Path, StringComparer.Ordinal).ToList();
        foreach (var file in byFile)
        {
            await output.WriteLineAsync(string.Create(CultureInfo.InvariantCulture, $"{Display(file.Key, home)}: {file.Count()}"));
        }

        var tally = string.Join(", ", CheckNames.Select((name, index) => name + " " + CountOf(ordered, Checks[index])));
        await output.WriteLineAsync(string.Create(
            CultureInfo.InvariantCulture,
            $"{BfiCatalog.Bfi019} total: {ordered.Count} in {byFile.Count} of {files} files ({tally})"));
    }

    private static string CountOf(List<Finding> findings, string check) =>
        findings.Count(finding => finding.Message.Contains(check, StringComparison.Ordinal)).ToString(CultureInfo.InvariantCulture);

    private static string Display(string path, string home)
    {
        var relative = Path.GetRelativePath(home, path);
        return relative.StartsWith("..", StringComparison.Ordinal) ? path : relative.Replace('\\', '/');
    }

    /// <summary>One finding of the rule.</summary>
    /// <param name="Path">The full path of the source.</param>
    /// <param name="Line">The line, from 1.</param>
    /// <param name="Column">The column, from 1.</param>
    /// <param name="Message">The message of the diagnostic.</param>
    private sealed record Finding(string Path, int Line, int Column, string Message)
    {
        public static Finding From(Diagnostic diagnostic)
        {
            var span = diagnostic.Location.GetLineSpan();
            return new Finding(
                span.Path,
                span.StartLinePosition.Line + 1,
                span.StartLinePosition.Character + 1,
                diagnostic.GetMessage(CultureInfo.InvariantCulture));
        }
    }

    /// <summary>The parsed command line.</summary>
    /// <param name="Paths">The sources to measure.</param>
    /// <param name="Context">The sources that only take part in the compilation.</param>
    /// <param name="HotPath">Whether the closure check runs for every project.</param>
    /// <param name="Summary">Whether to leave out the finding lines.</param>
    /// <param name="Problem">The reason the command line is wrong, or <see langword="null"/>.</param>
    private sealed record Request(List<string> Paths, List<string> Context, bool HotPath, bool Summary, string? Problem)
    {
        public static Request Parse(IReadOnlyList<string> arguments)
        {
            var paths = new List<string>();
            var context = new List<string>();
            string? problem = null;
            for (var index = 0; index < arguments.Count; index++)
            {
                var argument = arguments[index];
                if (argument == ContextOption && ++index < arguments.Count)
                {
                    context.Add(arguments[index]);
                    continue;
                }

                if (argument.StartsWith("--", StringComparison.Ordinal))
                {
                    problem = argument is HotPathOption or SummaryOption ? problem : "unknown or incomplete option '" + argument + "'; " + Usage;
                    continue;
                }

                paths.Add(argument);
            }

            return new Request(paths, context, arguments.Contains(HotPathOption), arguments.Contains(SummaryOption), problem);
        }
    }

    private sealed class Text(string relativePath, string text) : AdditionalText
    {
        public override string Path { get; } = "/zero-arrow/" + relativePath;

        public override SourceText GetText(CancellationToken cancellationToken = default) => SourceText.From(text);
    }
}
