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
    public async Task CatalogRegistersBfi000ToBfi018WithUniqueIds()
    {
        var ids = BfiCatalog.All.Select(rule => rule.Id).ToList();

        await Assert.That(ids).IsEquivalentTo(Enumerable.Range(0, 19).Select(n => "BFI" + n.ToString("000", System.Globalization.CultureInfo.InvariantCulture)).ToList());
        await Assert.That(ids.Distinct(StringComparer.Ordinal).Count()).IsEqualTo(ids.Count);
    }

    [Test]
    public async Task AllEighteenScopableRulesAreImplementedInWave2()
    {
        var expectedScopable = Enumerable.Range(1, 18)
            .Select(n => "BFI" + n.ToString("000", System.Globalization.CultureInfo.InvariantCulture))
            .ToList();
        var expectedSupported = Enumerable.Range(0, 19)
            .Select(n => "BFI" + n.ToString("000", System.Globalization.CultureInfo.InvariantCulture))
            .ToList();

        await Assert.That(BfiCatalog.ScopableIds().ToList()).IsEquivalentTo(expectedScopable);
        await Assert.That(new ConventionAnalyzer().SupportedDiagnostics.Select(d => d.Id).ToList()).IsEquivalentTo(expectedSupported);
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
