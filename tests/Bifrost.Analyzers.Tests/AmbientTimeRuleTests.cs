// =============================================================================
// <copyright file="AmbientTimeRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>BFI005: designated deterministic code reads no ambient time or entropy (U-16).</summary>
public sealed class AmbientTimeRuleTests
{
    /// <summary>Gets the scope that the repository file starts with, made active for the fixture's planner.</summary>
    private static string Scope
    {
        get
        {
            var symbols = RepositoryScope.Symbols(BfiCatalog.Bfi005);
            return AnalyzerHarness.Scope(
                BfiCatalog.Bfi005,
                "\"deterministic\": [\"Fixture.Product.Planner\"], \"symbols\": [" + string.Join(", ", symbols.Select(s => "\"" + s + "\"")) + "]");
        }
    }

    [Test]
    public async Task RecordedInputsAreValidAndUndesignatedCodeIsOutOfScope()
    {
        var result = await AnalyzerHarness.RunAsync("""
            namespace Fixture.Product
            {
                using System;

                public sealed class Planner
                {
                    public DateTimeOffset Due(DateTimeOffset recordedNow, TimeSpan delay) => recordedNow + delay;

                    public Guid Next(Func<Guid> mint) => mint();
                }

                public sealed class Host
                {
                    public DateTimeOffset Now() => DateTimeOffset.UtcNow;

                    public DateTimeOffset Plan(Planner planner) => planner.Due(DateTimeOffset.UtcNow, TimeSpan.FromSeconds(1));
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    [Test]
    [Arguments("DateTime.UtcNow")]
    [Arguments("DateTime.Now")]
    [Arguments("DateTimeOffset.UtcNow")]
    [Arguments("DateTimeOffset.Now")]
    [Arguments("Guid.NewGuid()")]
    [Arguments("new Random().Next()")]
    [Arguments("Random.Shared.Next()")]
    [Arguments("Stopwatch.GetTimestamp()")]
    [Arguments("Stopwatch.StartNew().Elapsed")]
    [Arguments("TimeProvider.System.GetUtcNow()")]
    [Arguments("Environment.TickCount")]
    [Arguments("Environment.TickCount64")]
    [Arguments("((Func<Guid>)Guid.NewGuid)()")]
    [Arguments("new Func<long>(() => Environment.TickCount64)()")]
    public async Task AmbientReadInThePlannerReportsBfi005(string expression)
    {
        var result = await AnalyzerHarness.RunAsync($$"""
            namespace Fixture.Product
            {
                using System;
                using System.Diagnostics;

                public sealed class Planner
                {
                    public object Decide() => {{expression}};
                }
            }
            """, Scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsNotEmpty();
        await Assert.That(result.Ids.Distinct()).IsEquivalentTo([BfiCatalog.Bfi005]);
        await Assert.That(result.Diagnostics[0].GetMessage(System.Globalization.CultureInfo.InvariantCulture))
            .Contains("Fixture.Product.Planner");
    }
}
