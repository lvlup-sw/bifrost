// =============================================================================
// <copyright file="AnalyzerWiringTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.IO.Compression;
using System.Text.RegularExpressions;
using System.Xml.Linq;
using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// DR-18: every product project loads the analyzer as a build-time reference, no package
/// carries it, and a failed load fails the build.
/// </summary>
[NotInParallel("dotnet-build")]
public sealed class AnalyzerWiringTests
{
    private const string TargetsPath = "eng/Bifrost.Analyzers/Bifrost.Analyzers.targets";

    private const string AnalyzerAssembly = "Bifrost.Analyzers.dll";

    // Rebuilding a negative control must not delete the analyzer another compiler is loading.
    private const string ProbeBuild = "build Probe.csproj -nologo --artifacts-path .artifacts";

    private const string EvaluateArguments = "-nologo -getItem:ProjectReference -getItem:AdditionalFiles -getProperty:RunAnalyzers -getProperty:RunAnalyzersDuringBuild";

    private static readonly Regex AnalyzersOff = new(@"""RunAnalyzers(DuringBuild)?""\s*:\s*""false""", RegexOptions.CultureInvariant | RegexOptions.IgnoreCase);

    [Test]
    public async Task AnalyzerProjectIsNotPackableAndTheTargetsReferenceItAsBuildOnly()
    {
        var project = XDocument.Load(RepoRoot.File("eng/Bifrost.Analyzers/Bifrost.Analyzers.csproj"));
        var targets = XDocument.Load(RepoRoot.File(TargetsPath));
        var reference = targets.Descendants("ProjectReference").Single();

        await Assert.That(project.Descendants("IsPackable").Single().Value).IsEqualTo("false");
        await Assert.That((string?)reference.Attribute("OutputItemType")).IsEqualTo("Analyzer");
        await Assert.That((string?)reference.Attribute("ReferenceOutputAssembly")).IsEqualTo("false");
        await Assert.That((string?)reference.Attribute("PrivateAssets")).IsEqualTo("all");
        await Assert.That(targets.Descendants("WarningsAsErrors").Single().Value.Split(';'))
            .Contains("AD0001").And.Contains("CS8032").And.Contains("CS8034");

        var import = XDocument.Load(RepoRoot.File("Directory.Build.targets")).Root!.Elements("Import")
            .Single(element => ((string?)element.Attribute("Project"))!.EndsWith("Bifrost.Analyzers.targets", StringComparison.Ordinal));
        await Assert.That((string?)import.Attribute("Condition")).IsEqualTo("'$(_BifrostIsRing4Exclusion)' != 'true'");
    }

    /// <summary>
    /// No product project references a test project (DR-18, BFI007): the production compilation checks its own
    /// declarations, and the test compilations check the scenario bindings. The control is a project text with such a
    /// reference, which the same check must find.
    /// </summary>
    [Test]
    public async Task NoProductProjectReferencesATestProject()
    {
        var offending = Directory.EnumerateFiles(Path.Combine(RepoRoot.Path, "src"), "*.csproj", SearchOption.AllDirectories)
            .Where(path => TestReferences(path, File.ReadAllText(path)).Count != 0)
            .Select(path => Path.GetRelativePath(RepoRoot.Path, path))
            .ToList();

        await Assert.That(offending).IsEmpty().Because("a product project may not reference a test project");
        string control = Path.Combine(RepoRoot.Path, "src", "Bifrost.Durable", "Bifrost.Durable.csproj");
        await Assert.That(TestReferences(control, "<Project><ItemGroup><ProjectReference Include=\"..\\..\\tests\\Bifrost.Durable.Tests\\Bifrost.Durable.Tests.csproj\" /></ItemGroup></Project>"))
            .IsEquivalentTo(["Bifrost.Durable.Tests.csproj"]);
    }

    private static List<string> TestReferences(string projectPath, string text) =>
        XDocument.Parse(text).Descendants("ProjectReference")
            .Select(reference => (string?)reference.Attribute("Include") ?? string.Empty)
            .Select(include => Path.GetFullPath(Path.Combine(Path.GetDirectoryName(projectPath)!, include.Replace('\\', Path.DirectorySeparatorChar))))
            .Where(full => full.StartsWith(Path.Combine(RepoRoot.Path, "tests") + Path.DirectorySeparatorChar, StringComparison.Ordinal)
                || Path.GetFileName(full).EndsWith(".Tests.csproj", StringComparison.Ordinal))
            .Select(full => Path.GetFileName(full))
            .ToList();

    [Test]
    public async Task NoProductProjectOptsOutOfTheAnalyzer()
    {
        var optOuts = Directory.EnumerateFiles(Path.Combine(RepoRoot.Path, "src"), "*.csproj", SearchOption.AllDirectories)
            .Concat(Directory.EnumerateFiles(Path.Combine(RepoRoot.Path, "src"), "Directory.Build.*", SearchOption.AllDirectories))
            .Where(path => File.ReadAllText(path) is var text
                && (text.Contains("Bifrost.Analyzers", StringComparison.Ordinal)
                    || text.Contains("BifrostInternalAnalyzerProject", StringComparison.Ordinal)
                    || text.Contains("AD0001", StringComparison.Ordinal)
                    || text.Contains("CS8032", StringComparison.Ordinal)
                    || text.Contains("BifrostConventionMarkerProjects", StringComparison.Ordinal)))
            .Select(path => Path.GetRelativePath(RepoRoot.Path, path))
            .ToList();

        await Assert.That(optOuts).IsEmpty().Because("a product project may not replace, remove or silence the internal analyzer");
    }

    [Test]
    public async Task EveryProductProjectEvaluatesTheAnalyzerReferenceAndTheConfiguration()
    {
        var projects = Directory.EnumerateFiles(Path.Combine(RepoRoot.Path, "src"), "*.csproj", SearchOption.AllDirectories)
            .Order(StringComparer.Ordinal)
            .ToList();
        await Assert.That(projects).IsNotEmpty();

        var inspected = await EvaluateBatchAsync(projects);
        var missing = projects
            .Where(project => !inspected.TryGetValue(Path.GetFullPath(project), out var record)
                || !record.HasAnalyzer
                || !record.HasScopes
                || !record.HasExceptions
                || record.AnalyzersDisabled)
            .Select(project => Path.GetRelativePath(RepoRoot.Path, project))
            .ToList();
        await Assert.That(missing).IsEmpty().Because("every product project loads the analyzer with its scope file and exception list, and runs analyzers in the build");
    }

    [Test]
    public async Task Ring2AndRing3ProjectsEvaluateAnalyzerReferenceAndRingProperty()
    {
        var samples = new (string Path, string ExpectedRing)[]
        {
            ("tests/Bifrost.Tests/Bifrost.Tests.csproj", "Test"),
            ("samples/AgenticCoder.Tests/AgenticCoder.Tests.csproj", "Test"),
            ("benchmarks/micro/Bifrost.Benchmarks.csproj", "Tool"),
            ("eng/Bifrost.Recovery/Bifrost.Recovery.csproj", "Tool"),
            ("src/Bifrost.Contracts/Bifrost.Contracts.csproj", "Product"),
            ("benchmarks/engines/postgres-dispatch/BifrostBench/BifrostBench.csproj", "Tool"),
        };

        var paths = samples.Select(static s => RepoRoot.File(s.Path)).ToList();
        var inspected = await EvaluateBatchAsync(paths);
        foreach (var (rel, expectedRing) in samples)
        {
            var full = Path.GetFullPath(RepoRoot.File(rel));
            await Assert.That(inspected.ContainsKey(full)).IsTrue().Because(rel);
            var record = inspected[full];
            await Assert.That(record.HasAnalyzer).IsTrue().Because(rel);
            await Assert.That(record.HasScopes).IsTrue().Because(rel);
            await Assert.That(record.HasExceptions).IsTrue().Because(rel);
            await Assert.That(record.Ring).IsEqualTo(expectedRing).Because(rel);
        }
    }

    private sealed record ProjectWiringRecord(
        string Ring,
        bool HasAnalyzer,
        bool HasScopes,
        bool HasExceptions,
        bool AnalyzersDisabled);

    private static async Task<Dictionary<string, ProjectWiringRecord>> EvaluateBatchAsync(IReadOnlyList<string> projectPaths)
    {
        var tempDir = Directory.CreateTempSubdirectory("bifrost-wiring-batch-").FullName;
        try
        {
            var targetsFile = Path.Combine(tempDir, "Inspect.targets");
            var batchProj = Path.Combine(tempDir, "InspectBatch.proj");
            await File.WriteAllTextAsync(targetsFile, """
                <Project>
                  <Target Name="_BifrostInspectWiring">
                    <Message Importance="High" Text="BIFROST_WIRING|$(MSBuildProjectFullPath)|$(BifrostConventionRing)|$(RunAnalyzers)|$(RunAnalyzersDuringBuild)|@(ProjectReference->'%(FullPath)')|@(AdditionalFiles->'%(FullPath)')" />
                  </Target>
                </Project>
                """);

            var items = string.Join(
                Environment.NewLine,
                projectPaths.Select(static p =>
                {
                    var full = Path.GetFullPath(p);
                    var escaped = System.Security.SecurityElement.Escape(full);
                    var isNetStandard = File.ReadAllText(full).Contains("<TargetFramework>netstandard2.0</TargetFramework>", StringComparison.Ordinal);
                    return isNetStandard
                        ? $"    <TargetProject Include=\"{escaped}\" />"
                        : $"    <TargetProject Include=\"{escaped}\" AdditionalProperties=\"TargetFramework=net10.0\" />";
                }));
            await File.WriteAllTextAsync(batchProj, $$"""
                <Project>
                  <ItemGroup>
                {{items}}
                  </ItemGroup>
                  <Target Name="InspectAll">
                    <MSBuild Projects="@(TargetProject)"
                             Targets="_BifrostInspectWiring"
                             BuildInParallel="true"
                             Properties="CustomAfterMicrosoftCommonTargets={{System.Security.SecurityElement.Escape(targetsFile)}}" />
                  </Target>
                </Project>
                """);

            var run = await Cli.RunAsync("dotnet", $"msbuild \"{batchProj}\" -m -nologo -v:m");
            await Assert.That(run.ExitCode).IsEqualTo(0).Because(run.Output);

            var records = new Dictionary<string, ProjectWiringRecord>(StringComparer.Ordinal);
            foreach (var rawLine in run.Output.Split('\n'))
            {
                var markerIndex = rawLine.IndexOf("BIFROST_WIRING|", StringComparison.Ordinal);
                if (markerIndex < 0)
                {
                    continue;
                }

                var fields = rawLine[(markerIndex + "BIFROST_WIRING|".Length)..].Trim().Split('|');
                if (fields.Length < 6)
                {
                    continue;
                }

                var projectFullPath = Path.GetFullPath(fields[0]);
                var ring = fields[1];
                var runAnalyzers = fields[2];
                var runDuringBuild = fields[3];
                var projectRefs = fields[4];
                var additionalFiles = fields[5];
                var disabled = string.Equals(runAnalyzers, "false", StringComparison.OrdinalIgnoreCase)
                    || string.Equals(runDuringBuild, "false", StringComparison.OrdinalIgnoreCase);
                records[projectFullPath] = new ProjectWiringRecord(
                    ring,
                    projectRefs.Contains("Bifrost.Analyzers.csproj", StringComparison.Ordinal),
                    additionalFiles.Contains("scopes.json", StringComparison.Ordinal),
                    additionalFiles.Contains("exceptions.json", StringComparison.Ordinal),
                    disabled);
            }

            return records;
        }
        finally
        {
            Directory.Delete(tempDir, recursive: true);
        }
    }

    /// <summary>
    /// MSBuild evaluates the body of a project before <c>Directory.Build.targets</c>. A value set there may not exclude
    /// the project or select its ring. The control is a path under a Ring 4 root, which does not load the analyzer.
    /// </summary>
    [Test]
    [Arguments("tests/Probe/", true)]
    [Arguments("templates/Probe/", false)]
    public async Task OnlyThePathOfAProjectSelectsItsRing(string projectPath, bool enrolled)
    {
        var directory = Directory.CreateTempSubdirectory("bifrost-analyzer-ring-").FullName;
        try
        {
            await File.WriteAllTextAsync(Path.Combine(directory, "Probe.csproj"), $$"""
                <Project Sdk="Microsoft.NET.Sdk">
                  <PropertyGroup>
                    <TargetFramework>net10.0</TargetFramework>
                    <_BifrostProjectPath>{{projectPath}}</_BifrostProjectPath>
                    <_BifrostIsRing4Exclusion>true</_BifrostIsRing4Exclusion>
                    <BifrostConventionRing>Product</BifrostConventionRing>
                  </PropertyGroup>
                  <Import Project="{{RepoRoot.File("Directory.Build.targets")}}" />
                </Project>
                """);

            var run = await Cli.RunAsync("dotnet", $"msbuild Probe.csproj {EvaluateArguments} -getProperty:BifrostConventionRing", directory);

            await Assert.That(run.ExitCode).IsEqualTo(0).Because(run.Output);
            await Assert.That(run.Output.Contains("Bifrost.Analyzers.csproj", StringComparison.Ordinal)).IsEqualTo(enrolled).Because(run.Output);
            await Assert.That(run.Output).Contains($"\"BifrostConventionRing\": \"{(enrolled ? "Test" : string.Empty)}\"").Because(run.Output);
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    /// <summary>
    /// A build setting may not turn a rule off. <c>RunAnalyzers=false</c> stops every analyzer, and the evaluation
    /// check must see it. <c>NoWarn</c> and a <c>.globalconfig</c> severity reach the compiler, and the analyzer must
    /// fail the build with BFI000. The intact probe evaluates clean and builds.
    /// </summary>
    [Test]
    public async Task ABuildSettingThatTurnsARuleOffFailsAndTheIntactBuildIsTheControl()
    {
        var directory = Directory.CreateTempSubdirectory("bifrost-analyzer-settings-").FullName;
        try
        {
            await File.WriteAllTextAsync(Path.Combine(directory, "Probe.cs"), "namespace Probe;\n\npublic static class Marker\n{\n    public const int Value = 1;\n}\n");
            await File.WriteAllTextAsync(Path.Combine(directory, "Probe.csproj"), $$"""
                <Project Sdk="Microsoft.NET.Sdk">
                  <PropertyGroup>
                    <TargetFramework>net10.0</TargetFramework>
                    <TreatWarningsAsErrors>false</TreatWarningsAsErrors>
                    <EnableNETAnalyzers>false</EnableNETAnalyzers>
                  </PropertyGroup>
                  <Import Project="{{RepoRoot.File(TargetsPath)}}" />
                  <ItemGroup Condition="'$(SilenceByConfig)' == 'true'">
                    <GlobalAnalyzerConfigFiles Include="silence.globalconfig" />
                  </ItemGroup>
                </Project>
                """);
            await File.WriteAllTextAsync(Path.Combine(directory, "silence.globalconfig"), "is_global = true\ndotnet_diagnostic.BFI001.severity = none\n");

            var intactEvalTask = Cli.RunAsync("dotnet", $"msbuild Probe.csproj {EvaluateArguments}", directory);
            var offEvalTask = Cli.RunAsync("dotnet", $"msbuild Probe.csproj {EvaluateArguments} -p:RunAnalyzers=false", directory);
            var evalResults = await Task.WhenAll(intactEvalTask, offEvalTask);
            var intactEvaluation = evalResults[0];
            var offEvaluation = evalResults[1];
            var intact = await Cli.RunAsync("dotnet", ProbeBuild, directory);
            var noWarn = await Cli.RunAsync("dotnet", $"{ProbeBuild} --no-restore --no-incremental -p:BuildProjectReferences=false -p:NoWarn=BFI005", directory);
            var config = await Cli.RunAsync("dotnet", $"{ProbeBuild} --no-restore --no-incremental -p:BuildProjectReferences=false -p:SilenceByConfig=true", directory);

            await Assert.That(intactEvaluation.ExitCode).IsEqualTo(0).Because(intactEvaluation.Output);
            await Assert.That(AnalyzersOff.IsMatch(intactEvaluation.Output)).IsFalse().Because(intactEvaluation.Output);
            await Assert.That(AnalyzersOff.IsMatch(offEvaluation.Output)).IsTrue().Because("RunAnalyzers=false must be seen by the evaluation check: " + offEvaluation.Output);
            await Assert.That(intact.ExitCode).IsEqualTo(0).Because(intact.Output);
            await Assert.That(noWarn.ExitCode).IsNotEqualTo(0).Because("NoWarn of a BFI id must fail the build");
            await Assert.That(noWarn.Output).Contains("error BFI000");
            await Assert.That(config.ExitCode).IsNotEqualTo(0).Because("a .globalconfig severity of a BFI id must fail the build");
            await Assert.That(config.Output).Contains("error BFI000");
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    [Test]
    public async Task APackedProductProjectDoesNotCarryTheAnalyzer()
    {
        var output = Directory.CreateTempSubdirectory("bifrost-analyzer-pack-").FullName;
        try
        {
            var project = RepoRoot.File("src/Bifrost.Ontology/Bifrost.Ontology.csproj");
            var prebuilt = File.Exists(RepoRoot.File("src/Bifrost.Ontology/bin/Release/net10.0/Bifrost.Ontology.dll"));
            var fastFlags = prebuilt ? "--no-restore" : string.Empty;
            var pack = await Cli.RunAsync("dotnet", $"pack \"{project}\" -c Release {fastFlags} -o \"{output}\" -p:BifrostAllowNet10OnlyPack=true");
            await Assert.That(pack.ExitCode).IsEqualTo(0).Because(pack.Output);

            var packages = Directory.GetFiles(output, "*.nupkg");
            await Assert.That(packages).IsNotEmpty();
            foreach (var package in packages)
            {
                await AssertPackageDoesNotShipAnalyzerAsync(package);
            }
        }
        finally
        {
            Directory.Delete(output, recursive: true);
        }
    }

    private static async Task AssertPackageDoesNotShipAnalyzerAsync(string package)
    {
        using var archive = ZipFile.OpenRead(package);
        var entries = archive.Entries.Select(entry => entry.FullName).ToList();
        await Assert.That(entries).DoesNotContain(entry => entry.EndsWith(AnalyzerAssembly, StringComparison.OrdinalIgnoreCase));
        var nuspec = archive.Entries.Single(entry => entry.FullName.EndsWith(".nuspec", StringComparison.Ordinal));
        using var reader = new StreamReader(nuspec.Open());
        await Assert.That(await reader.ReadToEndAsync()).DoesNotContain("Bifrost.Analyzers");
    }

    [Test]
    public async Task ABrokenAnalyzerLoadFailsTheBuildAndTheIntactLoadIsTheControl()
    {
        var directory = Directory.CreateTempSubdirectory("bifrost-analyzer-load-").FullName;
        try
        {
            var targets = RepoRoot.File(TargetsPath);
            await File.WriteAllTextAsync(Path.Combine(directory, "Probe.cs"), "namespace Probe;\n\npublic static class Marker\n{\n    public const int Value = 1;\n}\n");
            await File.WriteAllBytesAsync(Path.Combine(directory, "Broken.Analyzer.dll"), "this is not an assembly"u8.ToArray());
            await File.WriteAllTextAsync(Path.Combine(directory, "Probe.csproj"), $$"""
                <Project Sdk="Microsoft.NET.Sdk">
                  <PropertyGroup>
                    <TargetFramework>net10.0</TargetFramework>
                    <TreatWarningsAsErrors>false</TreatWarningsAsErrors>
                    <EnableNETAnalyzers>false</EnableNETAnalyzers>
                  </PropertyGroup>
                  <Import Project="{{targets}}" />
                  <ItemGroup Condition="'$(BreakAnalyzer)' == 'true'">
                    <Analyzer Include="Broken.Analyzer.dll" />
                  </ItemGroup>
                </Project>
                """);

            var intact = await Cli.RunAsync("dotnet", $"{ProbeBuild} -p:BreakAnalyzer=false", directory);
            var broken = await Cli.RunAsync("dotnet", $"{ProbeBuild} --no-restore -p:BuildProjectReferences=false -p:BreakAnalyzer=true --no-incremental", directory);

            await Assert.That(intact.ExitCode).IsEqualTo(0).Because(intact.Output);
            await Assert.That(broken.ExitCode).IsNotEqualTo(0).Because("a failed analyzer load must fail the build");
            await Assert.That(broken.Output).Contains("error CS8034");
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }
}
