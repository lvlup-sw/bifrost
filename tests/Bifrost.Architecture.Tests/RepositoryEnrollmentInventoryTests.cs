// =============================================================================
// <copyright file="RepositoryEnrollmentInventoryTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using System.Xml.Linq;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// DR-20: closed-world enrollment of every <c>.csproj</c> in the repository into four disjoint rings
/// with bidirectional exact set equality (<c>missing == 0 &amp;&amp; stale == 0</c>) and broken controls.
/// Project templates and C# sources without a project are in Ring 4 and have their own exact lists.
/// </summary>
public sealed class RepositoryEnrollmentInventoryTests
{
    private static readonly HashSet<string> ExactRing4Exclusions = new(StringComparer.Ordinal)
    {
        "eng/Bifrost.Analyzers/Bifrost.Analyzers.csproj",
        "tests/basileus-smoke/Basileus.Smoke.Tests/Basileus.Smoke.Tests.csproj",
        "tests/bifrost-primitive-roles/Consumer.csproj",
        "tests/bifrost-queue-smoke/QueueConsumer.csproj",
        "tests/package-consumers/portable-migration/Consumer.csproj",
        "templates/Bifrost.Templates/Bifrost.Templates.csproj",
        "templates/Bifrost.Templates/content/bifrost-aspire-server/BifrostServerStarter.AppHost/BifrostServerStarter.AppHost.csproj",
        "templates/Bifrost.Templates/content/bifrost-aspire-server/BifrostServerStarter.Catalog/BifrostServerStarter.Catalog.csproj",
        "templates/Bifrost.Templates/content/bifrost-aspire-server/BifrostServerStarter.Handler/BifrostServerStarter.Handler.csproj",
        "templates/Bifrost.Templates/content/bifrost-aspire-server/BifrostServerStarter.Server/BifrostServerStarter.Server.csproj",
        "templates/Bifrost.Templates/content/bifrost-aspire/BifrostStarter.Api/BifrostStarter.Api.csproj",
        "templates/Bifrost.Templates/content/bifrost-aspire/BifrostStarter.AppHost/BifrostStarter.AppHost.csproj",
        "templates/Bifrost.Templates/content/bifrost-aspire/BifrostStarter.Catalog/BifrostStarter.Catalog.csproj",
        "templates/Bifrost.Templates/content/bifrost-aspire/BifrostStarter.Worker/BifrostStarter.Worker.csproj",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.AppHost/PrDelivery.AppHost.csproj",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Catalog/PrDelivery.Catalog.csproj",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Coordinator/PrDelivery.Coordinator.csproj",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Runner/PrDelivery.Runner.csproj",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Tests/PrDelivery.Tests.csproj",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/PrDelivery.Worker/PrDelivery.Worker.csproj",
        "benchmarks/engines/postgres-dispatch/ExternalSchedulersBench/ExternalSchedulersBench.csproj",
    };

    /// <summary>Ring 4 project templates. A script copies each one and builds it against packages outside the repository.</summary>
    private static readonly HashSet<string> ExactProjectTemplates = new(StringComparer.Ordinal)
    {
        "tests/bifrost-one-job-smoke/Consumer.csproj.in",
        "tests/bifrost-one-job-smoke/HttpClient/Client.csproj.in",
        "tests/bifrost-one-job-smoke/HttpHost/Host.csproj.in",
        "tests/bifrost-one-job-smoke/Shared.csproj.in",
        "tests/installed-durable-worker/CalendarOperator.csproj.in",
        "tests/installed-durable-worker/Consumer.csproj.in",
        "tests/installed-schema/Archive.csproj.in",
    };

    /// <summary>
    /// Ring 4 directories of C# sources with no enclosing project. A script copies the sources into a project that it
    /// writes, so the analyzer does not see them.
    /// </summary>
    private static readonly HashSet<string> ExactProjectlessDirectories = new(StringComparer.Ordinal)
    {
        "benchmarks/engines/postgres-grant-next",
        "benchmarks/probes/WorkloadControls",
        "samples/operations-capacity",
        "tests/bifrost-client-smoke",
        "tests/bifrost-durable-admission-smoke",
        "tests/bifrost-native-smoke",
        "tests/bifrost-one-job-smoke",
        "tests/bifrost-one-job-smoke/HttpClient",
        "tests/bifrost-one-job-smoke/HttpHost",
        "tests/bifrost-one-job-smoke/Routes",
        "tests/installed-durable-worker",
        "tests/legacy-approval-drain",
    };

    /// <summary>Source-shared roots. The enrolled projects compile these files, so the analyzer checks them there.</summary>
    private static readonly string[] LinkedSourceRoots =
    [
        "src/Shared/",
        "tests/Shared/",
        "benchmarks/engines/postgres-dispatch/Shared/",
    ];

    /// <summary>
    /// The directory build files MSBuild imports on its own. A nested file hides the root one, which loads the
    /// analyzer, so each nested file stands above Ring 4 projects only.
    /// </summary>
    private static readonly HashSet<string> ExactDirectoryBuildFiles = new(StringComparer.Ordinal)
    {
        "Directory.Build.props",
        "Directory.Build.targets",
        "benchmarks/engines/postgres-dispatch/ExternalSchedulersBench/Directory.Build.props",
        "benchmarks/engines/postgres-dispatch/ExternalSchedulersBench/Directory.Build.targets",
        "templates/Bifrost.Templates/content/bifrost-aspire-server/Directory.Build.props",
        "templates/Bifrost.Templates/content/bifrost-aspire/Directory.Build.props",
        "templates/Bifrost.Templates/content/bifrost-pr-delivery/Directory.Build.props",
        "templates/Directory.Build.props",
        "templates/Directory.Build.targets",
        "tests/basileus-smoke/Directory.Build.props",
        "tests/basileus-smoke/Directory.Build.targets",
    };

    /// <summary>MSBuild property names, which are case-insensitive, that can turn off, replace or skip the analyzer import.</summary>
    private static readonly string[] OptOutTexts =
    [
        "EnableNETAnalyzers>false",
        "RunAnalyzers>false",
        "RunAnalyzersDuringBuild>false",
        "BifrostInternalAnalyzerProject",
        "_BifrostIsRing4Exclusion",
        "_BifrostProjectPath",
        "BifrostConventionRing",
        "ImportDirectoryBuild",
        "DirectoryBuildPropsPath",
        "DirectoryBuildTargetsPath",
    ];

    /// <summary>Every tracked .csproj belongs to exactly one of the four disjoint rings with zero missing or stale exclusions.</summary>
    [Test]
    public async Task EveryTrackedCsproj_IsClassifiedIntoExactFourRingPartition()
    {
        var tracked = RepoTree.TrackedFiles
            .Where(path => path.EndsWith(".csproj", StringComparison.Ordinal))
            .Order(StringComparer.Ordinal)
            .ToList();

        var report = Classify(tracked, ExactRing4Exclusions);

        await Assert.That(report.Unclassified).IsEmpty()
            .Because("every .csproj must belong to Ring 1, 2, 3, or exact-pinned Ring 4:\n" + string.Join("\n", report.Unclassified));
        await Assert.That(report.StaleExclusions).IsEmpty()
            .Because("stale Ring 4 exclusions must be removed immediately:\n" + string.Join("\n", report.StaleExclusions));
        await Assert.That(report.Ring1.Count).IsEqualTo(35);
        await Assert.That(report.Ring2.Count).IsEqualTo(43);
        await Assert.That(report.Ring3.Count).IsEqualTo(33);
        await Assert.That(report.Ring4.Count).IsEqualTo(21);
        await Assert.That(tracked.Count).IsEqualTo(132);
    }

    /// <summary>Broken controls: an unclassified .csproj and a stale Ring 4 exclusion both fail classification.</summary>
    [Test]
    public async Task BrokenControls_UnclassifiedProjectAndStaleExclusion_BothFail()
    {
        var tracked = RepoTree.TrackedFiles
            .Where(path => path.EndsWith(".csproj", StringComparison.Ordinal))
            .ToList();

        var withUnclassified = tracked.Append("mystery/Rogue/Rogue.csproj").ToList();
        var missingReport = Classify(withUnclassified, ExactRing4Exclusions);
        await Assert.That(missingReport.Unclassified).IsEquivalentTo(["mystery/Rogue/Rogue.csproj"]);

        var withStaleExclusion = new HashSet<string>(ExactRing4Exclusions, StringComparer.Ordinal)
        {
            "templates/Bifrost.Templates/Deleted.csproj",
        };
        var staleReport = Classify(tracked, withStaleExclusion);
        await Assert.That(staleReport.StaleExclusions).IsEquivalentTo(["templates/Bifrost.Templates/Deleted.csproj"]);
    }

    /// <summary>Every tracked project template and every C# source without a project is on an exact Ring 4 list.</summary>
    [Test]
    public async Task ProjectTemplatesAndProjectlessSources_AreExactPinned()
    {
        var templates = RepoTree.TrackedFiles.Where(IsProjectTemplate).ToList();

        await Assert.That(templates).IsEquivalentTo(ExactProjectTemplates)
            .Because("a project template builds without the analyzer, so its Ring 4 entry must be explicit");
        await Assert.That(ProjectlessDirectories(RepoTree.TrackedFiles)).IsEquivalentTo(ExactProjectlessDirectories)
            .Because("a C# source outside every project builds without the analyzer, so its Ring 4 entry must be explicit");
    }

    /// <summary>Broken controls: a loose source is found, and a source below a project or a linked root is not.</summary>
    [Test]
    public async Task BrokenControls_ALooseSourceIsFoundAndAnEnrolledSourceIsNot()
    {
        var found = ProjectlessDirectories(
        [
            "tests/Rogue/Program.cs",
            "tests/Rogue/Nested/Helper.cs",
            "tests/Enrolled/Enrolled.csproj",
            "tests/Enrolled/Nested/Case.cs",
            "tests/EnrolledSibling/Case.cs",
            "tests/Shared/Helper.cs",
            "Loose.cs",
        ]);

        await Assert.That(found).IsEquivalentTo([string.Empty, "tests/EnrolledSibling", "tests/Rogue", "tests/Rogue/Nested"]);
        await Assert.That(IsProjectTemplate("tests/Rogue/Rogue.csproj.in")).IsTrue();
        await Assert.That(IsProjectTemplate("tests/Enrolled/Enrolled.csproj")).IsFalse();
    }

    /// <summary>No Ring 1, Ring 2, or Ring 3 project opts out of the .NET or Bifrost analyzers.</summary>
    [Test]
    public async Task NoEnrolledProject_OptsOutOfBifrostAnalyzers()
    {
        var tracked = RepoTree.TrackedFiles
            .Where(path => path.EndsWith(".csproj", StringComparison.Ordinal))
            .ToList();
        var report = Classify(tracked, ExactRing4Exclusions);
        var imported = RepoTree.TrackedFiles.Where(IsSharedBuildFile);
        var enrolled = report.Ring1.Concat(report.Ring2).Concat(report.Ring3).Concat(imported);

        var optOuts = enrolled.Where(rel => OptsOut(File.ReadAllText(RepoTree.RequireFile(rel)))).ToList();

        await Assert.That(optOuts).IsEmpty()
            .Because("no Ring 1-3 project may disable or replace the .NET or Bifrost analyzers:\n" + string.Join("\n", optOuts));
    }

    /// <summary>Broken controls: each property that can drop the analyzer from one project is an opt-out, in any case.</summary>
    [Test]
    [Arguments("<EnableNETAnalyzers>false</EnableNETAnalyzers>")]
    [Arguments("<RunAnalyzers>false</RunAnalyzers>")]
    [Arguments("<RunAnalyzersDuringBuild>false</RunAnalyzersDuringBuild>")]
    [Arguments("<BifrostInternalAnalyzerProject>Other.csproj</BifrostInternalAnalyzerProject>")]
    [Arguments("<_BifrostIsRing4Exclusion>true</_BifrostIsRing4Exclusion>")]
    [Arguments("<_bifrostisring4exclusion>true</_bifrostisring4exclusion>")]
    [Arguments("<_BifrostProjectPath>templates/</_BifrostProjectPath>")]
    [Arguments("<BifrostConventionRing>Tool</BifrostConventionRing>")]
    [Arguments("<ImportDirectoryBuildTargets>false</ImportDirectoryBuildTargets>")]
    [Arguments("<ImportDirectoryBuildProps>false</ImportDirectoryBuildProps>")]
    [Arguments("<DirectoryBuildTargetsPath>other.targets</DirectoryBuildTargetsPath>")]
    public async Task BrokenControls_EachOptOutPropertyIsFound(string property)
    {
        await Assert.That(OptsOut("<Project><PropertyGroup>" + property + "</PropertyGroup></Project>")).IsTrue();
        await Assert.That(OptsOut("<Project><PropertyGroup><RunAnalyzers>true</RunAnalyzers></PropertyGroup></Project>")).IsFalse();
    }

    /// <summary>A nested Directory.Build file hides the root import of the analyzer, so the tracked set is exact.</summary>
    [Test]
    public async Task DirectoryBuildFiles_AreTheRootPairAndThePinnedRing4Files()
    {
        var tracked = RepoTree.TrackedFiles
            .Where(path => Path.GetFileName(path).StartsWith("Directory.Build.", StringComparison.OrdinalIgnoreCase))
            .ToList();
        var report = Classify(
            RepoTree.TrackedFiles.Where(path => path.EndsWith(".csproj", StringComparison.Ordinal)).ToList(),
            ExactRing4Exclusions);
        var hidden = tracked
            .Select(DirectoryOf)
            .Where(directory => !string.IsNullOrEmpty(directory))
            .SelectMany(directory => report.Ring1.Concat(report.Ring2).Concat(report.Ring3)
                .Where(project => project.StartsWith(directory + "/", StringComparison.Ordinal)))
            .ToList();

        await Assert.That(tracked).IsEquivalentTo(ExactDirectoryBuildFiles);
        await Assert.That(hidden).IsEmpty()
            .Because("a nested Directory.Build file may not stand above an enrolled project:\n" + string.Join("\n", hidden));
    }

    /// <summary>
    /// U-21 scopes use the assembly name passed to Roslyn. A probe may share an assembly name with a test project.
    /// Count each project once in the partition and each distinct name once in the corresponding rule.
    /// </summary>
    /// <remarks>
    /// BFI000 additionally enforces coverage against actual transitive compiler references.
    /// </remarks>
    [Test]
    public async Task ZeroArrowAndSubstrateRulesCoverAllEnrolledAssemblies()
    {
        var tracked = RepoTree.TrackedFiles.Where(path => path.EndsWith(".csproj", StringComparison.Ordinal)).ToList();
        var report = Classify(tracked, ExactRing4Exclusions);
        var products = report.Ring1.Select(AssemblyName).ToList();
        var productsAndTools = products.Concat(report.Ring3.Select(AssemblyName)).Distinct(StringComparer.Ordinal).ToList();
        var enrolled = productsAndTools.Concat(report.Ring2.Select(AssemblyName)).Distinct(StringComparer.Ordinal).ToList();
        using var document = JsonDocument.Parse(File.ReadAllText(RepoTree.RequireFile("eng/Bifrost.Analyzers/scopes.json")));
        var rules = document.RootElement.GetProperty("rules");

        await Assert.That(Projects(rules, "BFI019")).IsEquivalentTo(enrolled.Append("Bifrost.Analyzers").ToList());
        var hot = rules.GetProperty("BFI019").GetProperty("lists").GetProperty("hotPathProjects");
        await Assert.That(Names(hot)).IsEquivalentTo(["Bifrost", "Bifrost.Durable", "Bifrost.Server"]);
        await Assert.That(Projects(rules, "BFI021")).IsEquivalentTo(productsAndTools);
        var httpBody = rules.GetProperty("BFI021").GetProperty("lists").GetProperty("httpBodyProjects");
        await Assert.That(Names(httpBody)).IsEquivalentTo(products).Because("the BFI012 body ban covers every Ring 1 assembly");
        await Assert.That(Projects(rules, "BFI032")).IsEquivalentTo(enrolled.Append("Bifrost.Analyzers").ToList());
        var cleanBreakProducts = rules.GetProperty("BFI032").GetProperty("lists").GetProperty("productProjects");
        await Assert.That(Names(cleanBreakProducts)).IsEquivalentTo(products).Because("the BFI032 clean-break naming and V1/V2 ban covers every Ring 1 assembly");
        await Assert.That(Projects(rules, "BFI025")).IsEquivalentTo(["Bifrost.Generators", "Bifrost.Ontology.Generators", "Bifrost.Analyzers"]);

        foreach (var id in new[] { "BFI011", "BFI022", "BFI023", "BFI024", "BFI026", "BFI033", "BFI034", "BFI036" })
        {
            await Assert.That(Projects(rules, id)).IsEquivalentTo(products).Because(id + " covers every Ring 1 assembly");
        }

        var testsAndTools = report.Ring2.Concat(report.Ring3).Select(AssemblyName).Distinct(StringComparer.Ordinal).ToList();
        await Assert.That(Projects(rules, "BFI035")).IsEquivalentTo(testsAndTools)
            .Because("BFI035 covers every Ring 2 and Ring 3 assembly");

        var postgres = Projects(rules, "BFI020");
        var consumers = tracked.Except(report.Ring4).Where(ReferencesNpgsql).Select(AssemblyName);
        await Assert.That(consumers.Except(postgres, StringComparer.Ordinal).ToList()).IsEmpty();
        await Assert.That(postgres.Except(enrolled, StringComparer.Ordinal).ToList()).IsEmpty();
    }

    private static bool IsProjectTemplate(string path) =>
        path.Contains(".csproj.", StringComparison.OrdinalIgnoreCase);

    private static List<string> ProjectlessDirectories(IReadOnlyList<string> tracked)
    {
        var projects = tracked
            .Where(path => path.EndsWith(".csproj", StringComparison.Ordinal))
            .Select(DirectoryOf)
            .ToHashSet(StringComparer.Ordinal);
        return tracked
            .Where(path => path.EndsWith(".cs", StringComparison.Ordinal))
            .Where(path => !Array.Exists(LinkedSourceRoots, root => path.StartsWith(root, StringComparison.Ordinal)))
            .Select(DirectoryOf)
            .Distinct(StringComparer.Ordinal)
            .Where(directory => !HasEnclosingProject(directory, projects))
            .ToList();
    }

    private static bool HasEnclosingProject(string directory, HashSet<string> projects)
    {
        for (var current = directory; current.Length != 0; current = DirectoryOf(current))
        {
            if (projects.Contains(current))
            {
                return true;
            }
        }

        return false;
    }

    private static string DirectoryOf(string path)
    {
        var separator = path.LastIndexOf('/');
        return separator < 0 ? string.Empty : path[..separator];
    }

    private static bool OptsOut(string text) =>
        OptOutTexts.Any(option => text.Contains(option, StringComparison.OrdinalIgnoreCase));

    private static bool IsSharedBuildFile(string path) =>
        (path.EndsWith(".props", StringComparison.Ordinal) || path.EndsWith(".targets", StringComparison.Ordinal))
        && !ExactDirectoryBuildFiles.Contains(path)
        && path != "eng/Bifrost.Analyzers/Bifrost.Analyzers.targets";

    private static string AssemblyName(string path) =>
        XDocument.Load(RepoTree.RequireFile(path)).Descendants("AssemblyName").LastOrDefault()?.Value.Trim()
        ?? Path.GetFileNameWithoutExtension(path);

    private static bool ReferencesNpgsql(string path) =>
        XDocument.Load(RepoTree.RequireFile(path)).Descendants("PackageReference")
            .Any(reference => reference.Attribute("Include")?.Value.Contains("Npgsql", StringComparison.OrdinalIgnoreCase) == true);

    private static List<string> Projects(JsonElement rules, string id) =>
        Names(rules.GetProperty(id).GetProperty("projects"));

    private static List<string> Names(JsonElement values) =>
        values.EnumerateArray().Select(item => item.GetString() ?? string.Empty).ToList();

    private static PartitionReport Classify(IReadOnlyList<string> projects, HashSet<string> exclusions)
    {
        var ring1 = new List<string>();
        var ring2 = new List<string>();
        var ring3 = new List<string>();
        var ring4 = new List<string>();
        var unclassified = new List<string>();
        var seenExclusions = new HashSet<string>(StringComparer.Ordinal);

        foreach (var path in projects)
        {
            if (exclusions.Contains(path))
            {
                seenExclusions.Add(path);
                ring4.Add(path);
                continue;
            }

            if (path.StartsWith("src/", StringComparison.Ordinal))
            {
                ring1.Add(path);
            }
            else if (path.StartsWith("tests/", StringComparison.Ordinal)
                || (path.StartsWith("samples/", StringComparison.Ordinal) && path.EndsWith(".Tests.csproj", StringComparison.Ordinal)))
            {
                ring2.Add(path);
            }
            else if (path.StartsWith("eng/", StringComparison.Ordinal)
                || path.StartsWith("benchmarks/", StringComparison.Ordinal)
                || path.StartsWith("scripts/", StringComparison.Ordinal)
                || path.StartsWith("samples/", StringComparison.Ordinal)
                || path.StartsWith("contracts/", StringComparison.Ordinal)
                || path.StartsWith("verification/", StringComparison.Ordinal))
            {
                ring3.Add(path);
            }
            else
            {
                unclassified.Add(path);
            }
        }

        var stale = exclusions.Where(e => !seenExclusions.Contains(e)).Order(StringComparer.Ordinal).ToList();
        return new PartitionReport(ring1, ring2, ring3, ring4, unclassified, stale);
    }

    private sealed record PartitionReport(
        List<string> Ring1,
        List<string> Ring2,
        List<string> Ring3,
        List<string> Ring4,
        List<string> Unclassified,
        List<string> StaleExclusions);
}
