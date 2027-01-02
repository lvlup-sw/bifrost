// =============================================================================
// <copyright file="CleanBreakRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>Unit tests for BFI032 (U-23): clean-break cutovers without [Obsolete], Legacy*, V1/V2 siblings, or out-discarding shims.</summary>
public sealed class CleanBreakRuleTests
{
    private static string DefaultScope => AnalyzerHarness.Scope(
        BfiCatalog.Bfi032,
        """
        "owners": ["Fixture.Product.LegacySchemaDrain"],
        "entryPoint": "a single clean-break declaration"
        """);

    [Test]
    public async Task RejectsObsoleteAttributeAcrossTypesAndMembers()
    {
        const string source = """
            using System;

            namespace Fixture.Product;

            [Obsolete("Use CurrentOptions instead.")]
            public sealed class OldOptions
            {
                [Obsolete("Removed.")]
                public int Count { get; set; }

                [Obsolete("Removed.")]
                public void Run() { }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, DefaultScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi032, BfiCatalog.Bfi032, BfiCatalog.Bfi032]);
    }

    [Test]
    public async Task RejectsObsoleteEvenInNonProductRingWhileAllowingTestMethodNames()
    {
        string testRingScope = AnalyzerHarness.Scope(
            BfiCatalog.Bfi032,
            """
            "lists": { "productProjects": ["Other.Product"] },
            "entryPoint": "a single clean-break declaration"
            """);

        const string source = """
            using System;

            namespace Fixture.Product;

            public sealed class ConformanceTests
            {
                public void RejectsLegacyFrame() { }

                [Obsolete("Do not mark tests obsolete.")]
                public void OldTest() { }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, testRingScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi032]);
    }

    [Test]
    public async Task RejectsUnownedLegacyBackcompatAndDeprecatedDeclarationsAndAllowsDeclaredDrainOwner()
    {
        const string source = """
            namespace Fixture.Product;

            internal static class LegacySchemaDrain
            {
                internal static void MigrateLegacyRows() { }
            }

            public sealed class LegacyWorkStatus
            {
                internal void ApplyBackcompatFallback() { }

                private int deprecatedMode;

                public int ReadMode() => this.deprecatedMode;
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, DefaultScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi032, BfiCatalog.Bfi032, BfiCatalog.Bfi032]);
    }

    [Test]
    public async Task RejectsCoexistingVersionedSiblingTypesAndAllowsSingleGeneration()
    {
        const string broken = """
            namespace Fixture.Product;

            public sealed record JobAttemptHistoryV1(int Count);
            public sealed record JobAttemptHistoryV2(int Count, int Finished);
            public sealed record ReceiptV1(string Id);
            """;

        var result = await AnalyzerHarness.RunAsync(broken, DefaultScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi032, BfiCatalog.Bfi032]);
    }

    [Test]
    public async Task RejectsInternalOutDiscardingSameOverloadShimAndAllowsDistinctSignatureOverload()
    {
        const string source = """
            namespace Fixture.Product;

            internal static class Planner
            {
                internal static int Plan(string key) => Plan(key, out _);

                internal static int Plan(string key, out bool cached)
                {
                    cached = key.Length > 0;
                    return key.Length;
                }

                internal static int Evaluate() => Evaluate("default", out _);

                internal static int Evaluate(string key, out bool cached)
                {
                    cached = false;
                    return key.Length;
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, DefaultScope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi032]);
    }
}
