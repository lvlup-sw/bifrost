// =============================================================================
// <copyright file="CatalogTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.RegularExpressions;
using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>The BFI catalog is the single source of ids, messages and invariants (U-5).</summary>
public sealed partial class CatalogTests
{
    [Test]
    public async Task CatalogRegistersBfi000ToBfi036WithUniqueIds()
    {
        var ids = BfiCatalog.All.Select(rule => rule.Id).ToList();

        await Assert.That(ids).IsEquivalentTo(Enumerable.Range(0, 37).Select(n => "BFI" + n.ToString("000", System.Globalization.CultureInfo.InvariantCulture)).ToList());
        await Assert.That(ids.Distinct(StringComparer.Ordinal).Count()).IsEqualTo(ids.Count);
    }

    [Test]
    public async Task AllThirtySixScopableRulesAreRegistered()
    {
        var expectedScopable = Enumerable.Range(1, 36)
            .Select(n => "BFI" + n.ToString("000", System.Globalization.CultureInfo.InvariantCulture))
            .ToList();
        var expectedSupported = Enumerable.Range(0, 37)
            .Select(n => "BFI" + n.ToString("000", System.Globalization.CultureInfo.InvariantCulture))
            .ToList();

        await Assert.That(BfiCatalog.ScopableIds().ToList()).IsEquivalentTo(expectedScopable);
        await Assert.That(new ConventionAnalyzer().SupportedDiagnostics.Select(d => d.Id).ToList()).IsEquivalentTo(expectedSupported);
    }

    /// <summary>BFI019 to BFI026 enforce U-21, BFI029 to BFI031 and BFI036 enforce U-22, BFI032 to BFI034 enforce U-23, and BFI035 enforces U-24.</summary>
    [Test]
    public async Task TheSubstrateRulesEnforceTheirOwnInvariant()
    {
        var invariants = BfiCatalog.All
            .Where(rule => string.CompareOrdinal(rule.Id, BfiCatalog.Bfi019) >= 0
                && string.CompareOrdinal(rule.Id, BfiCatalog.Bfi026) <= 0)
            .Select(rule => rule.Invariant)
            .ToList();

        await Assert.That(invariants.Count).IsEqualTo(8);
        await Assert.That(invariants.Distinct(StringComparer.Ordinal).ToList()).IsEquivalentTo([BfiCatalog.SubstrateInvariant]);

        var conservation = BfiCatalog.All
            .Where(rule => (string.CompareOrdinal(rule.Id, BfiCatalog.Bfi029) >= 0
                    && string.CompareOrdinal(rule.Id, BfiCatalog.Bfi031) <= 0)
                || rule.Id == BfiCatalog.Bfi036)
            .Select(rule => rule.Invariant)
            .ToList();

        await Assert.That(conservation.Count).IsEqualTo(4);
        await Assert.That(conservation.Distinct(StringComparer.Ordinal).ToList()).IsEquivalentTo([BfiCatalog.ConservationInvariant]);

        var cutover = BfiCatalog.All
            .Where(rule => string.CompareOrdinal(rule.Id, BfiCatalog.Bfi032) >= 0
                && string.CompareOrdinal(rule.Id, BfiCatalog.Bfi034) <= 0)
            .Select(rule => rule.Invariant)
            .ToList();

        await Assert.That(cutover.Count).IsEqualTo(3);
        await Assert.That(cutover.Distinct(StringComparer.Ordinal).ToList()).IsEquivalentTo([BfiCatalog.CutoverInvariant]);

        var verificationCost = BfiCatalog.All
            .Where(rule => rule.Id == BfiCatalog.Bfi035)
            .Select(rule => rule.Invariant)
            .ToList();

        await Assert.That(verificationCost).IsEquivalentTo([BfiCatalog.VerificationCostInvariant]);
    }

    [Test]
    public async Task EveryMessageNamesTheSymbolTheEntryPointAndTheInvariant()
    {
        foreach (var rule in BfiCatalog.All)
        {
            await Assert.That(rule.MessageFormat).Contains("{0}").Because(rule.Id + " must name the forbidden symbol");
            await Assert.That(rule.MessageFormat).Contains("{2}").Because(rule.Id + " must name the correct entry point");
            await Assert.That(rule.MessageFormat).EndsWith("(" + rule.Invariant + ")").Because(rule.Id + " must name its invariant");
            await Assert.That(InvariantId().IsMatch(rule.Invariant)).IsTrue();
            await Assert.That(rule.EntryPoint).IsNotEmpty();
            await Assert.That(rule.Descriptor.DefaultSeverity).IsEqualTo(Microsoft.CodeAnalysis.DiagnosticSeverity.Error);
        }
    }

    [Test]
    public async Task NoOtherAnalyzerOrTestSourceQuotesABfiId()
    {
        var roots = new[] { "eng/Bifrost.Analyzers", "tests/Bifrost.Analyzers.Tests" };
        var hits = roots
            .SelectMany(root => Directory.EnumerateFiles(Path.Combine(RepoRoot.Path, root), "*.cs", SearchOption.AllDirectories))
            .Where(path => !path.Contains(Path.DirectorySeparatorChar + "obj" + Path.DirectorySeparatorChar, StringComparison.Ordinal)
                && !path.Contains(Path.DirectorySeparatorChar + "bin" + Path.DirectorySeparatorChar, StringComparison.Ordinal)
                && Path.GetFileName(path) != "BfiCatalog.cs")
            .Where(path => BfiLiteral().IsMatch(File.ReadAllText(path)))
            .Select(path => Path.GetRelativePath(RepoRoot.Path, path))
            .ToList();

        await Assert.That(hits).IsEmpty().Because("U-5: BFI ids come from BfiCatalog only");
    }

    [GeneratedRegex(@"^U-\d+$", RegexOptions.CultureInvariant)]
    private static partial Regex InvariantId();

    [GeneratedRegex("\"BFI[0-9]{3}\"", RegexOptions.CultureInvariant)]
    private static partial Regex BfiLiteral();
}
