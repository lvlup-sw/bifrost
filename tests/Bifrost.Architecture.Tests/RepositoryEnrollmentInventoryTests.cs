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
        await Assert.That(report.Ring2.Count).IsEqualTo(42);
        await Assert.That(report.Ring3.Count).IsEqualTo(32);
        await Assert.That(report.Ring4.Count).IsEqualTo(21);
        await Assert.That(tracked.Count).IsEqualTo(130);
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

    /// <summary>No Ring 1, Ring 2, or Ring 3 project opts out of the internal BFI analyzer.</summary>
    [Test]
    public async Task NoEnrolledProject_OptsOutOfBifrostAnalyzers()
    {
        var tracked = RepoTree.TrackedFiles
            .Where(path => path.EndsWith(".csproj", StringComparison.Ordinal))
            .ToList();
        var report = Classify(tracked, ExactRing4Exclusions);
        var enrolled = report.Ring1.Concat(report.Ring2).Concat(report.Ring3).ToList();

        var optOuts = new List<string>();
        foreach (var rel in enrolled)
        {
            var text = File.ReadAllText(RepoTree.RequireFile(rel));
            if (text.Contains("RunAnalyzers>false", StringComparison.OrdinalIgnoreCase)
                || text.Contains("RunAnalyzersDuringBuild>false", StringComparison.OrdinalIgnoreCase)
                || text.Contains("BifrostInternalAnalyzerProject", StringComparison.Ordinal))
            {
                optOuts.Add(rel);
            }
        }

        await Assert.That(optOuts).IsEmpty()
            .Because("no Ring 1-3 project may disable or replace Bifrost.Analyzers:\n" + string.Join("\n", optOuts));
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
        await Assert.That(Projects(rules, "BFI025")).IsEquivalentTo(["Bifrost.Generators", "Bifrost.Ontology.Generators", "Bifrost.Analyzers"]);

        foreach (var id in new[] { "BFI011", "BFI022", "BFI023", "BFI024", "BFI026" })
        {
            await Assert.That(Projects(rules, id)).IsEquivalentTo(products).Because(id + " covers every Ring 1 assembly");
        }

        var postgres = Projects(rules, "BFI020");
        var consumers = tracked.Except(report.Ring4).Where(ReferencesNpgsql).Select(AssemblyName);
        await Assert.That(consumers.Except(postgres, StringComparer.Ordinal).ToList()).IsEmpty();
        await Assert.That(postgres.Except(enrolled, StringComparer.Ordinal).ToList()).IsEmpty();
    }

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
