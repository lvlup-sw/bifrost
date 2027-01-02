// =============================================================================
// <copyright file="VerificationCostArchitectureTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Diagnostics;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Xml.Linq;
using Bifrost.Concurrency;
using Bifrost.Tests.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Diagnostics.Telemetry;
using NSubstitute;
using RoslynSourceText = Microsoft.CodeAnalysis.Text.SourceText;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// U-24 conformance gates (Checks 24.1 through 24.4):
/// analyzer &amp; MSBuild target roster, <see cref="AnalyzerTelemetryInfo"/> and initialization checks,
/// <c>eng/release/pack.slnf</c> closed-world equality, and Ring 2 test-project LOC ratchet.
/// </summary>
public sealed class VerificationCostArchitectureTests
{
    private const int MaxRing2ProjectLines = 95_000;

    private static readonly AsyncMutex EvaluationGate = new();
    private static IReadOnlyDictionary<string, ProjectEvaluation>? cachedEvaluations;

    /// <summary>
    /// Check 24.1 (U-24): global IDE threading suppression, Ring-1-only LvlupConfigureAwait,
    /// non-packable MinVerSkip, and zero file-glob <c>dotnet_diagnostic.*.severity = none</c> in <c>.editorconfig</c>.
    /// </summary>
    [Test]
    public async Task Check24_1_AnalyzerAndMsBuildTargetRosterMatchesBoundedVerificationContract()
    {
        var evaluations = await GetRepresentativeEvaluationsAsync();
        var ring1 = evaluations["src/Bifrost.Durable/Bifrost.Durable.csproj"];
        var ring2 = evaluations["tests/Bifrost.Server.Tests/Bifrost.Server.Tests.csproj"];
        var ring3 = evaluations["eng/Bifrost.Coverage/Bifrost.Coverage.csproj"];

        foreach (var project in new[] { ring1, ring2, ring3 })
        {
            _ = RequireThreadingPolicy(project);
        }

        await Assert.That(ring1.BifrostConventionRing).IsEqualTo("Product");
        await Assert.That(ring1.LvlupConfigureAwait).IsNotEqualTo("false");
        await Assert.That(ring2.BifrostConventionRing).IsEqualTo("Test");
        await Assert.That(ring2.LvlupConfigureAwait).IsEqualTo("false");
        await Assert.That(ring2.IsPackable).IsEqualTo("false");
        await Assert.That(ring2.MinVerSkip).IsEqualTo("true");
        await Assert.That(ring3.BifrostConventionRing).IsEqualTo("Tool");
        await Assert.That(ring3.LvlupConfigureAwait).IsEqualTo("false");
        await Assert.That(ring3.IsPackable).IsEqualTo("false");
        await Assert.That(ring3.MinVerSkip).IsEqualTo("true");

        var editorConfigViolations = FindFileGlobNoneSeveritiesInEditorConfig(
            File.ReadAllLines(RepoTree.RequireFile(".editorconfig")));
        await Assert.That(editorConfigViolations).IsEmpty()
            .Because("Check 24.1: .editorconfig must not carry file-glob dotnet_diagnostic.*.severity = none entries:\n"
                + string.Join("\n", editorConfigViolations));
    }

    /// <summary>
    /// Check 24.2 (U-24): verify global suppression, zero actions and no initialization.
    /// Roslyn can time descriptor discovery even when it skips every analyzer callback.
    /// </summary>
    [Test]
    public async Task Check24_2_AnalyzerTelemetryConfirmsZeroVsthrd010ActionsWithDiagnosticControl()
    {
        var evaluations = await GetRepresentativeEvaluationsAsync();
        var project = evaluations["tests/Bifrost.Server.Tests/Bifrost.Server.Tests.csproj"];
        var policy = RequireThreadingPolicy(project);
        var analyzerType = LoadThreadingAnalyzer(project);
        var compilation = BuildRepresentativeCompilation(project);
        await Assert.That(compilation.GetDiagnostics().Where(static d => d.Severity == DiagnosticSeverity.Error)).IsEmpty();
        foreach (bool enabled in new[] { true, false })
        {
            var provider = new ThreadingPolicy(policy, enabled);
            var configured = compilation.WithOptions(compilation.Options.WithSyntaxTreeOptionsProvider(provider));
            await CheckTelemetryAsync(configured, CreateAnalyzer(analyzerType), enabled);
            var probe = new InitializationProbe(CreateAnalyzer(analyzerType));
            await CheckTelemetryAsync(configured, probe.Forwarder, enabled);
            await Assert.That(probe.DescriptorReads).IsGreaterThan(0);
            await Assert.That(probe.Initializations).IsEqualTo(enabled ? 1 : 0);
            Console.WriteLine($"VSTHRD010 enabled={enabled} descriptorReads={probe.DescriptorReads} initialized={probe.Initializations}");
        }
    }

    /// <summary>
    /// Check 24.3 (U-24): <c>eng/release/pack.slnf</c> matches the exact set of packable projects in
    /// <c>bifrost.slnx</c>, covers <c>eng/release/roster.json</c>, excludes tests/samples/benchmarks,
    /// and zero scripts in <c>scripts/</c> or <c>eng/</c> invoke <c>dotnet pack bifrost.slnx</c>.
    /// </summary>
    [Test]
    public async Task Check24_3_PackSolutionFilterMatchesExactPackableSetAndNoScriptPacksFullSolution()
    {
        var slnfProjects = ReadPackSolutionFilterProjects(RepoTree.RequireFile("eng/release/pack.slnf"));
        var solutionProjects = ReadSolutionProjects(RepoTree.RequireFile("bifrost.slnx"));
        var expectedPackable = solutionProjects.Where(IsProjectPackable).Order(StringComparer.Ordinal).ToList();

        await Assert.That(slnfProjects).IsEquivalentTo(expectedPackable)
            .Because("Check 24.3: eng/release/pack.slnf must equal the exact set of packable projects in bifrost.slnx");

        var forbiddenEntries = slnfProjects
            .Where(path => path.StartsWith("tests/", StringComparison.Ordinal)
                || path.StartsWith("samples/", StringComparison.Ordinal)
                || path.StartsWith("benchmarks/", StringComparison.Ordinal))
            .ToList();
        await Assert.That(forbiddenEntries).IsEmpty()
            .Because("Check 24.3: pack.slnf must not contain tests/, samples/, or benchmarks/ projects");

        var slnfPackageIds = slnfProjects.Select(ReadPackageId).ToHashSet(StringComparer.Ordinal);
        var rosterPackageIds = ReadRosterNuGetPackageIds(RepoTree.RequireFile("eng/release/roster.json"));
        var missingFromFilter = rosterPackageIds.Where(id => !slnfPackageIds.Contains(id)).ToList();
        await Assert.That(missingFromFilter).IsEmpty()
            .Because("Check 24.3: every NuGet package in eng/release/roster.json must be built by eng/release/pack.slnf:\n"
                + string.Join("\n", missingFromFilter));

        var fullSolutionPacks = FindFullSolutionPackReferences();
        await Assert.That(fullSolutionPacks).IsEmpty()
            .Because("Check 24.3: no script under scripts/ or eng/ may invoke 'dotnet pack bifrost.slnx':\n"
                + string.Join("\n", fullSolutionPacks));
    }

    /// <summary>
    /// Check 24.4 (U-24): no single Ring 2 test project exceeds the pinned source-line ratchet ceiling.
    /// </summary>
    [Test]
    public async Task Check24_4_NoRing2TestProjectExceedsPinnedSourceLineRatchet()
    {
        var ring2Projects = RepoTree.TrackedFiles
            .Where(path => path.StartsWith("tests/", StringComparison.Ordinal)
                && path.EndsWith(".csproj", StringComparison.Ordinal)
                && path.Count(static ch => ch == '/') == 2)
            .Order(StringComparer.Ordinal)
            .ToList();

        await Assert.That(ring2Projects).IsNotEmpty();
        var oversized = new List<string>();
        foreach (string projectPath in ring2Projects)
        {
            string projectDir = projectPath[..projectPath.LastIndexOf('/')];
            int lines = CountTrackedCSharpLines(projectDir);
            if (lines > MaxRing2ProjectLines)
            {
                oversized.Add($"{projectPath}: {lines:N0} lines (ceiling {MaxRing2ProjectLines:N0})");
            }
        }

        await Assert.That(oversized).IsEmpty()
            .Because("Check 24.4: Ring 2 test projects must stay under the LOC ratchet ceiling:\n"
                + string.Join("\n", oversized));
    }

    private static int CountTrackedCSharpLines(string projectDir)
    {
        string prefix = projectDir + "/";
        int total = 0;
        foreach (string file in RepoTree.TrackedFiles)
        {
            if (file.StartsWith(prefix, StringComparison.Ordinal)
                && file.EndsWith(".cs", StringComparison.Ordinal))
            {
                total += File.ReadLines(RepoTree.RequireFile(file)).Count();
            }
        }

        return total;
    }

    private static List<string> FindFileGlobNoneSeveritiesInEditorConfig(string[] lines)
    {
        var violations = new List<string>();
        string currentSection = string.Empty;
        for (int i = 0; i < lines.Length; i++)
        {
            string trimmed = lines[i].Trim();
            if (trimmed.StartsWith('[') && trimmed.EndsWith(']'))
            {
                currentSection = trimmed;
                continue;
            }

            if (currentSection.Length > 0
                && !string.Equals(currentSection, "[*]", StringComparison.Ordinal)
                && Regex.IsMatch(trimmed, @"^dotnet_diagnostic\.[A-Za-z0-9_]+\.severity\s*=\s*none\b", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase))
            {
                violations.Add($".editorconfig:{i + 1} under {currentSection}: {trimmed}");
            }
        }

        return violations;
    }

    private static AnalyzerConfigSet RequireThreadingPolicy(ProjectEvaluation project)
    {
        string owner = RepoTree.RequireFile("eng/analyzers/vs-ide-threading.globalconfig");
        if (project.EditorConfigFiles.Count(path => string.Equals(path, owner, StringComparison.Ordinal)) != 1)
        {
            throw new InvalidOperationException($"Missing or duplicate threading policy for {project.RelativePath}.");
        }

        var policy = ParsePolicy([owner]);
        RequireSuppressions(policy.GlobalConfigOptions.TreeOptions, owner);
        var effective = ParsePolicy(project.EditorConfigFiles);
        RequireSuppressions(effective.GlobalConfigOptions.TreeOptions, project.RelativePath);
        var local = effective.GetOptionsForSourcePath(ProbePath(project));
        if (!local.Diagnostics.IsEmpty)
        {
            throw new InvalidOperationException($"Invalid analyzer settings for {project.RelativePath}.");
        }

        RequireSuppressions(effective.GlobalConfigOptions.TreeOptions.SetItems(local.TreeOptions), project.RelativePath);
        return effective;
    }

    private static AnalyzerConfigSet ParsePolicy(IEnumerable<string> paths)
    {
        var configs = paths.Select(static path => AnalyzerConfig.Parse(File.ReadAllText(path), path)).ToArray();
        var set = AnalyzerConfigSet.Create(configs, out var diagnostics);
        if (!diagnostics.IsEmpty || !set.GlobalConfigOptions.Diagnostics.IsEmpty)
        {
            throw new InvalidOperationException("Conflicting global analyzer policy.");
        }

        return set;
    }

    private static void RequireSuppressions(ImmutableDictionary<string, ReportDiagnostic> rules, string origin)
    {
        foreach (string id in (string[])["VSTHRD010", "VSTHRD012", "VSTHRD108", "VSTHRD109"])
        {
            if (!rules.TryGetValue(id, out var action) || action != ReportDiagnostic.Suppress)
            {
                throw new InvalidOperationException($"{origin} must suppress {id} globally.");
            }
        }
    }

    private static Type LoadThreadingAnalyzer(ProjectEvaluation project)
    {
        const string prefix = "Microsoft.VisualStudio.Threading.Analyzers";
        var common = project.AnalyzerPaths.Single(path => Path.GetFileName(path) == prefix + ".dll");
        var csharp = project.AnalyzerPaths.Single(path => Path.GetFileName(path) == prefix + ".CSharp.dll");
        _ = System.Reflection.Assembly.LoadFrom(common);
        return System.Reflection.Assembly.LoadFrom(csharp).GetType(prefix + ".VSTHRD010MainThreadUsageAnalyzer", throwOnError: true)!;
    }

    private static DiagnosticAnalyzer CreateAnalyzer(Type type) => (DiagnosticAnalyzer)Activator.CreateInstance(type)!;

    private static string ProbePath(ProjectEvaluation project) =>
        Path.Combine(Path.GetDirectoryName(RepoTree.RequireFile(project.RelativePath))!, "SampleWorkflowService.cs");

    private static CSharpCompilation BuildRepresentativeCompilation(ProjectEvaluation project)
    {
        const string source = """
            namespace Probe;
            public interface IView { void Refresh(); }
            public sealed class SampleWorkflowService
            {
                public void Execute(IView view) => view.Refresh();
            }
            """;
        var tree = CSharpSyntaxTree.ParseText(source, path: ProbePath(project));
        return InMemoryCompilationHost.CreateFromCore("ThreadingProbe", [tree]);
    }

    private static async Task CheckTelemetryAsync(CSharpCompilation compilation, DiagnosticAnalyzer analyzer, bool enabled)
    {
        var options = new CompilationWithAnalyzersOptions(
            new AnalyzerOptions([new MainThreadMembers()]), onAnalyzerException: null, concurrentAnalysis: false,
            logAnalyzerExecutionTime: true, reportSuppressedDiagnostics: false);
        var driver = new CompilationWithAnalyzers(compilation, [analyzer], options);
        var result = await driver.GetAnalysisResultAsync(CancellationToken.None);
        var diagnostics = result.GetAllDiagnostics(analyzer);
        await Assert.That(diagnostics.Where(static d => d.Id != "VSTHRD010")).IsEmpty();
        var info = result.AnalyzerTelemetryInfo[analyzer];
        int actions = CountActions(info);
        Console.WriteLine($"{analyzer.GetType().Name} enabled={enabled} ticks={info.ExecutionTime.Ticks} actions={actions} hits={diagnostics.Length}");
        await Assert.That(actions > 0).IsEqualTo(enabled);
        await Assert.That(diagnostics.Length).IsEqualTo(enabled ? 1 : 0);
    }

    private static int CountActions(AnalyzerTelemetryInfo info)
    {
        var counters = typeof(AnalyzerTelemetryInfo).GetProperties()
            .Where(static p => p.Name.EndsWith("ActionsCount", StringComparison.Ordinal)).ToArray();
        if (counters.Length == 0)
        {
            throw new InvalidOperationException("Roslyn did not expose analyzer action counters.");
        }

        int actions = 0;
        foreach (var counter in counters)
        {
            if (counter.GetValue(info) is not int count || count < 0)
            {
                throw new InvalidOperationException($"Invalid Roslyn counter {counter.Name}.");
            }

            actions = checked(actions + count);
        }

        return actions;
    }

    private static List<string> ReadPackSolutionFilterProjects(string slnfPath)
    {
        using var document = JsonDocument.Parse(File.ReadAllText(slnfPath));
        return document.RootElement
            .GetProperty("solution")
            .GetProperty("projects")
            .EnumerateArray()
            .Select(static element => element.GetString()!.Replace('\\', '/'))
            .Order(StringComparer.Ordinal)
            .ToList();
    }

    private static List<string> ReadSolutionProjects(string slnxPath)
    {
        var doc = XDocument.Load(slnxPath);
        return doc.Descendants("Project")
            .Select(static element => (string?)element.Attribute("Path"))
            .Where(static path => !string.IsNullOrWhiteSpace(path))
            .Select(static path => path!.Replace('\\', '/'))
            .Order(StringComparer.Ordinal)
            .ToList();
    }

    private static bool IsProjectPackable(string relativePath)
    {
        var doc = XDocument.Load(RepoTree.RequireFile(relativePath));
        string? explicitPackable = doc.Descendants("IsPackable").LastOrDefault()?.Value.Trim();
        if (explicitPackable is not null)
        {
            return !string.Equals(explicitPackable, "false", StringComparison.OrdinalIgnoreCase);
        }

        string? packAsTool = doc.Descendants("PackAsTool").LastOrDefault()?.Value.Trim();
        string? packageType = doc.Descendants("PackageType").LastOrDefault()?.Value.Trim();
        return string.Equals(packAsTool, "true", StringComparison.OrdinalIgnoreCase)
            || string.Equals(packageType, "Template", StringComparison.OrdinalIgnoreCase)
            || relativePath.StartsWith("src/", StringComparison.Ordinal);
    }

    private static string ReadPackageId(string relativePath)
    {
        var doc = XDocument.Load(RepoTree.RequireFile(relativePath));
        return doc.Descendants("PackageId").LastOrDefault()?.Value.Trim()
            ?? Path.GetFileNameWithoutExtension(relativePath);
    }

    private static List<string> ReadRosterNuGetPackageIds(string rosterPath)
    {
        using var document = JsonDocument.Parse(File.ReadAllText(rosterPath));
        var results = new List<string>();
        foreach (var group in document.RootElement.EnumerateObject())
        {
            CollectNuGetIdsFromRosterGroup(group.Value, results);
        }

        return results;
    }

    private static void CollectNuGetIdsFromRosterGroup(JsonElement entries, List<string> results)
    {
        foreach (var entry in entries.EnumerateArray())
        {
            if (entry.TryGetProperty("kind", out var kind)
                && string.Equals(kind.GetString(), "nuget", StringComparison.Ordinal)
                && entry.TryGetProperty("id", out var id)
                && id.GetString() is { Length: > 0 } packageId)
            {
                results.Add(packageId);
            }
        }
    }

    private static List<string> FindFullSolutionPackReferences()
    {
        var hits = new List<string>();
        foreach (string rel in RepoTree.TrackedFiles)
        {
            if (!rel.StartsWith("scripts/", StringComparison.Ordinal) && !rel.StartsWith("eng/", StringComparison.Ordinal))
            {
                continue;
            }

            if (rel.EndsWith(".png", StringComparison.OrdinalIgnoreCase) || rel.EndsWith(".ico", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            string text = File.ReadAllText(RepoTree.RequireFile(rel));
            if (text.Contains("dotnet pack bifrost.slnx", StringComparison.Ordinal))
            {
                hits.Add(rel);
            }
        }

        return hits;
    }

    private static async Task<IReadOnlyDictionary<string, ProjectEvaluation>> GetRepresentativeEvaluationsAsync()
    {
        if (Volatile.Read(ref cachedEvaluations) is { } existing)
        {
            return existing;
        }

        using var lease = await EvaluationGate.AcquireAsync(CancellationToken.None);
        if (Volatile.Read(ref cachedEvaluations) is { } cached)
        {
            return cached;
        }

        var evaluated = await EvaluateRepresentativeProjectsAsync();
        Volatile.Write(ref cachedEvaluations, evaluated);
        return evaluated;
    }

    private static async Task<IReadOnlyDictionary<string, ProjectEvaluation>> EvaluateRepresentativeProjectsAsync()
    {
        string[] relativePaths =
        [
            "src/Bifrost.Durable/Bifrost.Durable.csproj",
            "tests/Bifrost.Server.Tests/Bifrost.Server.Tests.csproj",
            "eng/Bifrost.Coverage/Bifrost.Coverage.csproj",
        ];

        string tempDir = Path.Combine(Path.GetTempPath(), "bifrost-u24-eval-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(tempDir);
        try
        {
            string batchProj = Path.Combine(tempDir, "BatchEval.proj");
            string hookTargets = Path.Combine(tempDir, "VerificationCostHook.targets");
            WriteEvaluationProject(batchProj, hookTargets, relativePaths);

            var psi = new ProcessStartInfo("dotnet", $"msbuild \"{batchProj}\" -m -nologo -v:m")
            {
                WorkingDirectory = RepoTree.Root,
            };
            var result = await AsyncResourceStack.RunProcessAsync(psi, TimeSpan.FromSeconds(60));
            if (result.ExitCode != 0)
            {
                throw new InvalidOperationException($"Batched MSBuild evaluation failed ({result.ExitCode}):\n{result.StandardOutput}\n{result.StandardError}");
            }

            return ParseBatchEvaluationOutput(result.StandardOutput, relativePaths);
        }
        finally
        {
            Directory.Delete(tempDir, recursive: true);
        }
    }

    private static void WriteEvaluationProject(string batchProj, string hookTargets, string[] relativePaths)
    {
        File.WriteAllText(
            hookTargets,
            """
            <Project>
              <Target Name="_BifrostEmitVerificationCostSnapshot" DependsOnTargets="ResolvePackageAssets;ResolveLockFileAnalyzers">
                <Message Importance="High" Text="BIFROST_U24_SNAP|$(MSBuildProjectFullPath)|RING=$(BifrostConventionRing)|CA=$(LvlupConfigureAwait)|PACK=$(IsPackable)|MINVER=$(MinVerSkip)|CFG=@(EditorConfigFiles->'%(FullPath)',';')|AN=@(Analyzer->'%(FullPath)',';')" />
              </Target>
            </Project>
            """);

        var items = string.Join(
            Environment.NewLine,
            relativePaths.Select(rel => $"    <TargetProject Include=\"{Path.Combine(RepoTree.Root, rel)}\" />"));
        string xml = $"""
            <Project>
              <ItemGroup>
            {items}
              </ItemGroup>
              <Target Name="EvaluateAll">
                <MSBuild Projects="@(TargetProject)"
                         Targets="_BifrostEmitVerificationCostSnapshot"
                         Properties="CustomAfterMicrosoftCommonTargets={hookTargets};TargetFramework=net10.0"
                         BuildInParallel="true" />
              </Target>
            </Project>
            """;
        File.WriteAllText(batchProj, xml);
    }

    private static Dictionary<string, ProjectEvaluation> ParseBatchEvaluationOutput(string output, string[] relativePaths)
    {
        var results = new Dictionary<string, ProjectEvaluation>(StringComparer.Ordinal);
        foreach (string line in output.Split('\n'))
        {
            int marker = line.IndexOf("BIFROST_U24_SNAP|", StringComparison.Ordinal);
            if (marker < 0)
            {
                continue;
            }

            var parsed = ParseSnapshotLine(line[(marker + "BIFROST_U24_SNAP|".Length)..].Trim(), relativePaths);
            if (parsed is not null)
            {
                results[parsed.RelativePath] = parsed;
            }
        }

        return results;
    }

    private static ProjectEvaluation? ParseSnapshotLine(string payload, string[] relativePaths)
    {
        string[] parts = payload.Split('|');
        if (parts.Length < 7)
        {
            return null;
        }

        string normalizedFull = parts[0].Replace('\\', '/');
        string? rel = relativePaths.FirstOrDefault(
            candidate => normalizedFull.EndsWith("/" + candidate, StringComparison.OrdinalIgnoreCase));
        if (rel is null)
        {
            return null;
        }

        var fields = new Dictionary<string, string>(StringComparer.Ordinal);
        for (int i = 1; i < parts.Length; i++)
        {
            int eq = parts[i].IndexOf('=');
            if (eq > 0)
            {
                fields[parts[i][..eq]] = parts[i][(eq + 1)..];
            }
        }

        return new ProjectEvaluation(
            rel,
            fields.GetValueOrDefault("RING", string.Empty),
            fields.GetValueOrDefault("CA", string.Empty),
            fields.GetValueOrDefault("PACK", string.Empty),
            fields.GetValueOrDefault("MINVER", string.Empty),
            SplitNonEmpty(fields.GetValueOrDefault("CFG", string.Empty)),
            SplitNonEmpty(fields.GetValueOrDefault("AN", string.Empty)));
    }

    private static ImmutableArray<string> SplitNonEmpty(string value) =>
        string.IsNullOrWhiteSpace(value)
            ? ImmutableArray<string>.Empty
            : value.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).ToImmutableArray();

    private sealed record ProjectEvaluation(
        string RelativePath,
        string BifrostConventionRing,
        string LvlupConfigureAwait,
        string IsPackable,
        string MinVerSkip,
        ImmutableArray<string> EditorConfigFiles,
        ImmutableArray<string> AnalyzerPaths);

    private sealed class MainThreadMembers : AdditionalText
    {
        public override string Path => "vs-threading.MembersRequiringMainThread.txt";

        public override RoslynSourceText GetText(CancellationToken cancellationToken = default) => RoslynSourceText.From("[Probe.IView]");
    }

    private sealed class InitializationProbe
    {
        internal int DescriptorReads;
        internal int Initializations;

        internal InitializationProbe(DiagnosticAnalyzer analyzer)
        {
            this.Forwarder.SupportedDiagnostics.Returns(_ =>
            {
                Interlocked.Increment(ref this.DescriptorReads);
                return analyzer.SupportedDiagnostics;
            });
            this.Forwarder.When(static proxy => proxy.Initialize(Arg.Any<AnalysisContext>())).Do(call =>
            {
                Interlocked.Increment(ref this.Initializations);
                analyzer.Initialize(call.Arg<AnalysisContext>());
            });
        }

        internal DiagnosticAnalyzer Forwarder { get; } = Substitute.For<DiagnosticAnalyzer>();
    }

    private sealed class ThreadingPolicy(AnalyzerConfigSet configs, bool enabled) : SyntaxTreeOptionsProvider
    {
        public override GeneratedKind IsGenerated(SyntaxTree tree, CancellationToken cancellationToken) => GeneratedKind.NotGenerated;

        public override bool TryGetGlobalDiagnosticValue(string id, CancellationToken cancellationToken, out ReportDiagnostic severity) =>
            this.Resolve(configs.GlobalConfigOptions.TreeOptions, id, out severity);

        public override bool TryGetDiagnosticValue(SyntaxTree tree, string id, CancellationToken cancellationToken, out ReportDiagnostic severity) =>
            this.Resolve(configs.GetOptionsForSourcePath(tree.FilePath).TreeOptions, id, out severity);

        private bool Resolve(ImmutableDictionary<string, ReportDiagnostic> rules, string id, out ReportDiagnostic severity)
        {
            if (enabled && id == "VSTHRD010")
            {
                severity = ReportDiagnostic.Warn;
                return true;
            }

            return rules.TryGetValue(id, out severity);
        }
    }
}
