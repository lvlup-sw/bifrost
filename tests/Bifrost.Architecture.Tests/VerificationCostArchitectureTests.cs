// =============================================================================
// <copyright file="VerificationCostArchitectureTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Diagnostics;
using System.Reflection;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Xml.Linq;
using Bifrost.Concurrency;
using Bifrost.Tests.Shared;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// U-24 conformance gates (Checks 24.1 through 24.4):
/// analyzer &amp; MSBuild target roster, <see cref="AnalyzerTelemetryInfo"/> budget,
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

        string globalConfigText = File.ReadAllText(RepoTree.RequireFile("eng/analyzers/vs-ide-threading.globalconfig"));
        await Assert.That(globalConfigText.Contains("is_global = true", StringComparison.Ordinal)).IsTrue();
        foreach (string id in (string[])["VSTHRD010", "VSTHRD012", "VSTHRD108", "VSTHRD109"])
        {
            await Assert.That(globalConfigText.Contains($"dotnet_diagnostic.{id}.severity = none", StringComparison.Ordinal)).IsTrue()
                .Because($"Check 24.1: {id} must be suppressed globally in eng/analyzers/vs-ide-threading.globalconfig");
        }

        foreach (var eval in new[] { ring1, ring2, ring3 })
        {
            bool hasGlobalConfig = eval.GlobalAnalyzerConfigFiles.Any(
                path => path.EndsWith("vs-ide-threading.globalconfig", StringComparison.OrdinalIgnoreCase));
            await Assert.That(hasGlobalConfig).IsTrue()
                .Because($"Check 24.1: {eval.RelativePath} must include eng/analyzers/vs-ide-threading.globalconfig");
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
    /// Check 24.2 (U-24): <see cref="AnalyzerTelemetryInfo"/> proves <c>VSTHRD010MainThreadUsageAnalyzer</c>
    /// executes zero actions and takes zero time when <c>vs-ide-threading.globalconfig</c> is active,
    /// with a broken control proving it does register work without the globalconfig.
    /// </summary>
    [Test]
    public async Task Check24_2_AnalyzerTelemetryConfirmsZeroVsthrd010ExecutionWithBrokenControl()
    {
        var evaluations = await GetRepresentativeEvaluationsAsync();
        var ring2 = evaluations["tests/Bifrost.Server.Tests/Bifrost.Server.Tests.csproj"];
        var threadingDlls = ring2.AnalyzerPaths
            .Where(path => Path.GetFileName(path).StartsWith("Microsoft.VisualStudio.Threading.Analyzers", StringComparison.OrdinalIgnoreCase)
                && path.EndsWith(".dll", StringComparison.OrdinalIgnoreCase))
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .ToArray();
        await Assert.That(threadingDlls).IsNotEmpty()
            .Because("Check 24.2: Microsoft.VisualStudio.Threading.Analyzers assemblies must be present in the MSBuild analyzer set");

        var analyzers = LoadThreadingAnalyzers(threadingDlls);
        var vsthrd010 = analyzers.SingleOrDefault(
            a => a.GetType().Name.Contains("VSTHRD010", StringComparison.Ordinal));
        await Assert.That(vsthrd010).IsNotNull()
            .Because("Check 24.2: VSTHRD010MainThreadUsageAnalyzer must exist in Microsoft.VisualStudio.Threading.Analyzers");

        var compilation = BuildRepresentativeAsyncCompilation();
        var globalOptions = ParseGlobalConfigOptions(RepoTree.RequireFile("eng/analyzers/vs-ide-threading.globalconfig"));
        var suppressedResult = await RunAnalyzersWithTelemetryAsync(compilation, analyzers, globalOptions);
        var suppressedInfo = suppressedResult.AnalyzerTelemetryInfo[vsthrd010!];

        await Assert.That(suppressedInfo.SyntaxNodeActionsCount).IsEqualTo(0);
        await Assert.That(suppressedInfo.OperationActionsCount).IsEqualTo(0);
        await Assert.That(suppressedInfo.SymbolActionsCount).IsEqualTo(0);
        await Assert.That(suppressedInfo.ExecutionTime).IsLessThan(TimeSpan.FromMilliseconds(10));

        var unsuppressedResult = await RunAnalyzersWithTelemetryAsync(
            compilation,
            ImmutableArray.Create(vsthrd010!),
            ImmutableDictionary<string, string>.Empty);
        var unsuppressedInfo = unsuppressedResult.AnalyzerTelemetryInfo[vsthrd010!];
        bool executedWithoutConfig = unsuppressedInfo.CompilationStartActionsCount > 0
            || unsuppressedInfo.OperationActionsCount > 0
            || unsuppressedInfo.SyntaxNodeActionsCount > 0
            || unsuppressedInfo.SymbolActionsCount > 0;
        await Assert.That(executedWithoutConfig).IsTrue()
            .Because("Check 24.2 broken control: removing vs-ide-threading.globalconfig must re-activate VSTHRD010");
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

    private static ImmutableArray<DiagnosticAnalyzer> LoadThreadingAnalyzers(string[] assemblyPaths)
    {
        var builder = ImmutableArray.CreateBuilder<DiagnosticAnalyzer>();
        foreach (string assemblyPath in assemblyPaths)
        {
            CollectAnalyzersFromAssembly(assemblyPath, builder);
        }

        return builder.ToImmutable();
    }

    private static void CollectAnalyzersFromAssembly(
        string assemblyPath,
        ImmutableArray<DiagnosticAnalyzer>.Builder builder)
    {
        var assembly = System.Reflection.Assembly.LoadFrom(assemblyPath);
        foreach (var type in assembly.GetTypes())
        {
            if (type.IsAbstract
                || !typeof(DiagnosticAnalyzer).IsAssignableFrom(type)
                || type.GetConstructor(Type.EmptyTypes) is null)
            {
                continue;
            }

            builder.Add((DiagnosticAnalyzer)Activator.CreateInstance(type)!);
        }
    }

    private static CSharpCompilation BuildRepresentativeAsyncCompilation()
    {
        const string source = """
            using System;
            using System.Collections.Generic;
            using System.Threading;
            using System.Threading.Tasks;

            namespace TelemetryProbe;

            public sealed class SampleWorkflowService
            {
                public async Task<int> ExecuteAsync(IReadOnlyList<int> items, CancellationToken cancellationToken)
                {
                    int sum = 0;
                    foreach (int item in items)
                    {
                        await Task.Yield();
                        cancellationToken.ThrowIfCancellationRequested();
                        sum += item;
                    }

                    return sum;
                }
            }
            """;
        var tree = CSharpSyntaxTree.ParseText(source, path: "SampleWorkflowService.cs");
        return InMemoryCompilationHost.CreateFromCore("TelemetryBudgetProbe", [tree]);
    }

    private static ImmutableDictionary<string, string> ParseGlobalConfigOptions(string path)
    {
        var builder = ImmutableDictionary.CreateBuilder<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (string rawLine in File.ReadLines(path))
        {
            string line = rawLine.Trim();
            if (line.Length == 0 || line.StartsWith('#') || line.StartsWith('['))
            {
                continue;
            }

            int eq = line.IndexOf('=');
            if (eq > 0)
            {
                builder[line[..eq].Trim()] = line[(eq + 1)..].Trim();
            }
        }

        return builder.ToImmutable();
    }

    private static Task<AnalysisResult> RunAnalyzersWithTelemetryAsync(
        CSharpCompilation compilation,
        ImmutableArray<DiagnosticAnalyzer> analyzers,
        ImmutableDictionary<string, string> globalOptions)
    {
        var specific = BuildSpecificDiagnosticOptions(globalOptions);
        var configuredCompilation = compilation.WithOptions(
            compilation.Options.WithSpecificDiagnosticOptions(specific));
        var analyzerOptions = new AnalyzerOptions(
            ImmutableArray<AdditionalText>.Empty,
            new DictionaryConfigOptionsProvider(globalOptions));
        var options = new CompilationWithAnalyzersOptions(
            analyzerOptions,
            onAnalyzerException: null,
            concurrentAnalysis: true,
            logAnalyzerExecutionTime: true,
            reportSuppressedDiagnostics: false);
        var driver = new CompilationWithAnalyzers(configuredCompilation, analyzers, options);
        return driver.GetAnalysisResultAsync(CancellationToken.None);
    }

    private static ImmutableDictionary<string, ReportDiagnostic> BuildSpecificDiagnosticOptions(
        ImmutableDictionary<string, string> globalOptions)
    {
        var builder = ImmutableDictionary.CreateBuilder<string, ReportDiagnostic>(StringComparer.Ordinal);
        foreach (var pair in globalOptions)
        {
            if (!pair.Key.StartsWith("dotnet_diagnostic.", StringComparison.OrdinalIgnoreCase)
                || !pair.Key.EndsWith(".severity", StringComparison.OrdinalIgnoreCase)
                || !string.Equals(pair.Value, "none", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            string id = pair.Key["dotnet_diagnostic.".Length..^".severity".Length];
            builder[id] = ReportDiagnostic.Suppress;
        }

        return builder.ToImmutable();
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
                <Message Importance="High" Text="BIFROST_U24_SNAP|$(MSBuildProjectFullPath)|RING=$(BifrostConventionRing)|CA=$(LvlupConfigureAwait)|PACK=$(IsPackable)|MINVER=$(MinVerSkip)|GCFG=@(GlobalAnalyzerConfigFiles,';')|AN=@(Analyzer,';')" />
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
            SplitNonEmpty(fields.GetValueOrDefault("GCFG", string.Empty)),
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
        ImmutableArray<string> GlobalAnalyzerConfigFiles,
        ImmutableArray<string> AnalyzerPaths);

    private sealed class DictionaryConfigOptionsProvider(ImmutableDictionary<string, string> globalOptions)
        : AnalyzerConfigOptionsProvider
    {
        private readonly DictionaryConfigOptions global = new(globalOptions);

        public override AnalyzerConfigOptions GlobalOptions => this.global;

        public override AnalyzerConfigOptions GetOptions(SyntaxTree tree) => this.global;

        public override AnalyzerConfigOptions GetOptions(AdditionalText textFile) => this.global;
    }

    private sealed class DictionaryConfigOptions(ImmutableDictionary<string, string> values)
        : AnalyzerConfigOptions
    {
        public override bool TryGetValue(string key, out string value) => values.TryGetValue(key, out value!);
    }
}
