// =============================================================================
// <copyright file="DurablePositionRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>BFI007: every declared durable position has its evidence, discovery and recovery binding (U-12).</summary>
public sealed class DurablePositionRuleTests
{
    private const string Bindings = """
        namespace Fixture.Product
        {
            internal sealed record SleepEvidence(string WakeToken);

            internal sealed record SignalEvidence(string Cursor);

            internal static class PositionBindings
            {
                public static void DiscoverSleeping() { }

                public static void RecoverSleeping() { }

                public static void DiscoverSignal() { }

                public static void RecoverSignal() { }
            }
        }

        """;

    private static readonly string Scope = AnalyzerHarness.Scope(BfiCatalog.Bfi007, "\"catalogs\": [\"Fixture.Product.Position\"]");

    [Test]
    public async Task CompleteRegistrationIsValid()
    {
        var result = await AnalyzerHarness.RunAsync(Bindings + """
            namespace Fixture.Product
            {
                using Bifrost.Conventions;

                [DurablePositionCatalog(typeof(PositionBindings))]
                internal enum Position
                {
                    [DurablePosition(Evidence = typeof(SleepEvidence), Discovery = nameof(PositionBindings.DiscoverSleeping), Recovery = nameof(PositionBindings.RecoverSleeping))]
                    Sleeping,

                    [DurablePosition(Evidence = typeof(SignalEvidence), Discovery = nameof(PositionBindings.DiscoverSignal), Recovery = nameof(PositionBindings.RecoverSignal))]
                    AwaitingSignal,
                }
            }
            """, Scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    [Test]
    public async Task MissingBindingsReportBfi007()
    {
        var result = await AnalyzerHarness.RunAsync(Bindings + """
            namespace Fixture.Product
            {
                using Bifrost.Conventions;

                [DurablePositionCatalog(typeof(PositionBindings))]
                internal enum Position
                {
                    [DurablePosition(Evidence = typeof(SleepEvidence), Discovery = nameof(PositionBindings.DiscoverSleeping))]
                    Sleeping,

                    [DurablePosition(Discovery = "DiscoverSignal", Recovery = "RecoverSignalLater")]
                    AwaitingSignal,

                    Paused,
                }
            }
            """, Scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo(Enumerable.Repeat(BfiCatalog.Bfi007, 4).ToList());
        var messages = result.Diagnostics.Select(d => d.GetMessage(System.Globalization.CultureInfo.InvariantCulture)).ToList();
        await Assert.That(messages).Contains(m => m.Contains("Position.Sleeping", StringComparison.Ordinal) && m.Contains("recovery", StringComparison.Ordinal));
        await Assert.That(messages).Contains(m => m.Contains("RecoverSignalLater", StringComparison.Ordinal));
    }

    [Test]
    public async Task RemovingTheCatalogMarkerFromAScopedCatalogReportsBfi007()
    {
        var result = await AnalyzerHarness.RunAsync(Bindings + """
            namespace Fixture.Product
            {
                internal enum Position
                {
                    Sleeping,
                }
            }
            """, Scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi007]);
    }

    [Test]
    public async Task UnresolvedCatalogNameReportsBfi000()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi007, "\"catalogs\": [\"Fixture.Product.MisspelledPosition\"]");

        var result = await AnalyzerHarness.RunAsync(Bindings, scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
        await Assert.That(result.Diagnostics[0].GetMessage(System.Globalization.CultureInfo.InvariantCulture))
            .Contains("Fixture.Product.MisspelledPosition");
    }
}
