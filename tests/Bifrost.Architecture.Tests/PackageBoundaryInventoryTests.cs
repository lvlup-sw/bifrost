// =============================================================================
// <copyright file="PackageBoundaryInventoryTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Xml.Linq;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Pins the exact set of projects that reference each high-performance package (U-21, Check 21.6). The shared
/// owners of <c>src/Shared/</c> wrap these packages, so a new reference is a new boundary: it changes this list in
/// the same review. A package that a project only receives through a project reference is not listed here; the
/// analyzer rule of its owner covers that use.
/// </summary>
public sealed class PackageBoundaryInventoryTests
{
    private static readonly string[] MsBuildExtensions = [".csproj", ".props", ".targets"];

    /// <summary>The caches behind <c>BoundedCache</c>; <c>BFI021</c> keeps their construction in that owner.</summary>
    private static readonly string[] BitFasterProjects =
    [
        "benchmarks/micro/Bifrost.Benchmarks.csproj",
        "benchmarks/probes/CachePolicy/CachePolicyBenchmarks.csproj",
        "src/Bifrost.Agents/Bifrost.Agents.csproj",
        "src/Bifrost.Infrastructure/Bifrost.Infrastructure.csproj",
        "src/Bifrost.Ontology.Embeddings/Bifrost.Ontology.Embeddings.csproj",
        "src/Bifrost/Bifrost.csproj",
    ];

    /// <summary>
    /// The binary format of the in-memory ledgers. <c>Bifrost.Agents</c> bundles <c>Bifrost.Infrastructure</c> and
    /// so repeats its references. Core <c>Bifrost</c> is not here: its types carry no serializer attribute.
    /// </summary>
    private static readonly string[] MemoryPackProjects =
    [
        "benchmarks/micro/Bifrost.Benchmarks.csproj",
        "src/Bifrost.Agents/Bifrost.Agents.csproj",
        "src/Bifrost.Caching.Fusion/Bifrost.Caching.Fusion.csproj",
        "src/Bifrost.Infrastructure/Bifrost.Infrastructure.csproj",
        "tests/Bifrost.Infrastructure.Tests/Bifrost.Infrastructure.Tests.csproj",
    ];

    /// <summary>Only the comparative benchmark measures the toolkit; product code uses the shared buffer owners.</summary>
    private static readonly string[] HighPerformanceToolkitProjects =
    [
        "benchmarks/micro/Bifrost.Benchmarks.csproj",
    ];

    [Test]
    public async Task OnlyTheDeclaredProjectsReferenceBitFasterCaching()
    {
        var actual = Referencing("BitFaster.Caching");

        await Assert.That(actual).IsEquivalentTo(BitFasterProjects).Because(string.Join("\n", actual));
    }

    [Test]
    public async Task OnlyTheDeclaredProjectsReferenceMemoryPack()
    {
        var actual = Referencing("MemoryPack");

        await Assert.That(actual).IsEquivalentTo(MemoryPackProjects).Because(string.Join("\n", actual));
    }

    [Test]
    public async Task OnlyTheComparativeBenchmarkReferencesTheHighPerformanceToolkit()
    {
        var actual = Referencing("CommunityToolkit.HighPerformance");

        await Assert.That(actual).IsEquivalentTo(HighPerformanceToolkitProjects).Because(string.Join("\n", actual));
    }

    /// <summary>The scan reads the tracked MSBuild files, or it has gone blind.</summary>
    [Test]
    public async Task TheScanSeesTheProductProjects()
    {
        var files = MsBuildFiles();

        await Assert.That(files).Contains("src/Bifrost/Bifrost.csproj");
        await Assert.That(files).Contains("Directory.Build.props");
        await Assert.That(files.Count).IsGreaterThan(50);
    }

    /// <summary>Broken controls: each spelling of a reference is found.</summary>
    [Test]
    [Arguments("<Project><ItemGroup><PackageReference Include=\"MemoryPack\" /></ItemGroup></Project>")]
    [Arguments("<Project><ItemGroup><PackageReference Include=\"memorypack\" Version=\"1.0.0\" /></ItemGroup></Project>")]
    [Arguments("<Project><ItemGroup Condition=\"'$(X)' == 'y'\"><PackageReference Update=\"MemoryPack\" /></ItemGroup></Project>")]
    [Arguments("<Project><ItemGroup><PackageReference Include=\"Other;MemoryPack\" /></ItemGroup></Project>")]
    [Arguments("<Project xmlns=\"http://schemas.microsoft.com/developer/msbuild/2003\"><ItemGroup><PackageReference Include=\" MemoryPack \" /></ItemGroup></Project>")]
    public async Task BrokenControls_AReferenceIsFound(string project)
    {
        await Assert.That(References(project, "MemoryPack")).IsTrue();
    }

    /// <summary>A comment, another package of the same family and a central version are not a reference.</summary>
    [Test]
    [Arguments("<Project><ItemGroup><!-- <PackageReference Include=\"MemoryPack\" /> --></ItemGroup></Project>")]
    [Arguments("<Project><ItemGroup><PackageReference Include=\"MemoryPack.Generator\" /></ItemGroup></Project>")]
    [Arguments("<Project><ItemGroup><PackageVersion Include=\"MemoryPack\" Version=\"1.0.0\" /></ItemGroup></Project>")]
    [Arguments("<Project><ItemGroup><PackageReference Remove=\"MemoryPack\" /></ItemGroup></Project>")]
    public async Task TextThatIsNotAReferenceIsNotFound(string project)
    {
        await Assert.That(References(project, "MemoryPack")).IsFalse();
    }

    private static List<string> Referencing(string package) =>
        MsBuildFiles()
            .Where(path => References(File.ReadAllText(RepoTree.Absolute(path)), package))
            .Order(StringComparer.Ordinal)
            .ToList();

    private static List<string> MsBuildFiles() =>
        RepoTree.TrackedFiles
            .Where(static path => MsBuildExtensions.Any(extension => path.EndsWith(extension, StringComparison.Ordinal)))
            .ToList();

    private static bool References(string project, string package) =>
        XDocument.Parse(project)
            .Descendants()
            .Where(static element => element.Name.LocalName == "PackageReference")
            .SelectMany(static element => Identities(element))
            .Contains(package, StringComparer.OrdinalIgnoreCase);

    private static IEnumerable<string> Identities(XElement reference) =>
        ((string?)reference.Attribute("Include") + ";" + (string?)reference.Attribute("Update"))
            .Split(';', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
}
