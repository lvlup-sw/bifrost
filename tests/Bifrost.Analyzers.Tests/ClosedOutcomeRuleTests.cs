// =============================================================================
// <copyright file="ClosedOutcomeRuleTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>BFI009: a closed outcome is consumed through its required match, never through a fallback (U-19).</summary>
public sealed class ClosedOutcomeRuleTests
{
    private const string Outcomes = """
        namespace Fixture.Product
        {
            using System;
            using Bifrost.Conventions;

            [ClosedOutcome]
            public abstract class Outcome
            {
                private Outcome()
                {
                }

                public abstract T Match<T>(Func<Done, T> done, Func<Failed, T> failed);

                public sealed class Done : Outcome
                {
                    public override T Match<T>(Func<Done, T> done, Func<Failed, T> failed) => done(this);
                }

                public sealed class Failed : Outcome
                {
                    public override T Match<T>(Func<Done, T> done, Func<Failed, T> failed) => failed(this);
                }
            }

            public enum Verdict
            {
                Accepted,
                Rejected,
            }
        }

        """;

    private static readonly string Scope = AnalyzerHarness.Scope(BfiCatalog.Bfi009, "\"closedOutcomes\": [\"Fixture.Product.Verdict\"]");

    [Test]
    public async Task RequiredMatchAndTotalEnumMatchesAreValid()
    {
        var result = await AnalyzerHarness.RunAsync(Outcomes + """
            namespace Fixture.Product
            {
                using System;

                public static class Consumer
                {
                    public static int Settle(Outcome outcome) => outcome.Match(done => 1, failed => 2);

                    public static int Score(Verdict verdict) => verdict switch
                    {
                        Verdict.Accepted => 1,
                        Verdict.Rejected => 2,
                        _ => throw new ArgumentOutOfRangeException(nameof(verdict)),
                    };

                    public static int Either(Verdict verdict) => verdict switch
                    {
                        Verdict.Accepted or Verdict.Rejected => 1,
                        _ => throw new ArgumentOutOfRangeException(nameof(verdict)),
                    };

                    public static string Name(Verdict verdict)
                    {
                        switch (verdict)
                        {
                            case Verdict.Accepted:
                                return "accepted";
                            case Verdict.Rejected:
                                return "rejected";
                            default:
                                throw new ArgumentOutOfRangeException(nameof(verdict));
                        }
                    }

                    public static int Open(DayOfWeek day) => day switch
                    {
                        DayOfWeek.Monday => 1,
                        _ => 0,
                    };
                }
            }
            """, Scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEmpty();
    }

    [Test]
    public async Task FallbackArmsOverClosedOutcomesReportBfi009()
    {
        var result = await AnalyzerHarness.RunAsync(Outcomes + """
            namespace Fixture.Product
            {
                using System;

                public static class Consumer
                {
                    public static int Settle(Outcome outcome) => outcome switch
                    {
                        Outcome.Done => 1,
                        _ => 0,
                    };

                    public static int Catch(Outcome outcome) => outcome switch
                    {
                        Outcome.Failed => 2,
                        Outcome any => 1,
                    };

                    public static int Score(Verdict verdict) => verdict switch
                    {
                        Verdict.Accepted => 1,
                        _ => 0,
                    };

                    public static int Hidden(Verdict verdict) => verdict switch
                    {
                        Verdict.Accepted => 1,
                        _ => throw new ArgumentOutOfRangeException(nameof(verdict)),
                    };

                    public static string Name(Verdict verdict)
                    {
                        switch (verdict)
                        {
                            case Verdict.Accepted:
                                return "accepted";
                        }

                        return "other";
                    }
                }
            }
            """, Scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo(Enumerable.Repeat(BfiCatalog.Bfi009, 5).ToList());
        await Assert.That(result.Diagnostics.Select(d => d.GetMessage(System.Globalization.CultureInfo.InvariantCulture)))
            .Contains(m => m.Contains("no arm for Rejected", StringComparison.Ordinal) && m.Contains("(" + BfiCatalog.ClosedOutcome.Invariant + ")", StringComparison.Ordinal));
    }

    [Test]
    public async Task UnresolvedClosedOutcomeNameReportsBfi000()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi009, "\"closedOutcomes\": [\"Fixture.Product.MisspelledVerdict\"]");

        var result = await AnalyzerHarness.RunAsync(Outcomes, scope, markers: true);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi000]);
        await Assert.That(result.Diagnostics[0].GetMessage(System.Globalization.CultureInfo.InvariantCulture))
            .Contains("Fixture.Product.MisspelledVerdict");
    }
}
