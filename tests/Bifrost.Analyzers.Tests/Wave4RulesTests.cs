// =============================================================================
// <copyright file="Wave4RulesTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Analyzers.Tests.Fixtures;

namespace Bifrost.Analyzers.Tests;

/// <summary>
/// Positive and broken-control tests for the Wave 4 <see cref="BfiCatalog.AmbientTime"/> (<c>BFI005</c>)
/// wake-deadline padding check (#770 PR 4.1).
/// </summary>
public sealed class Wave4RulesTests
{
    [Test]
    public async Task RejectsPositiveTimeSpanPaddingPassedToWakeTimer()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi005, """
            "deterministic": ["Fixture.DeterministicDummy"],
            "symbols": ["System.DateTime.UtcNow"],
            "entryPoint": "TimeProvider"
            """);
        const string source = """
            using System;
            namespace Fixture;

            public static class DeterministicDummy
            {
            }

            public static class WakeHorizonPolicy
            {
                public static DateTimeOffset ExactTarget(DateTimeOffset dueAt, DateTimeOffset now) =>
                    dueAt <= now ? now : dueAt;

                public static DateTimeOffset RetryBackoffTarget(DateTimeOffset now, TimeSpan delay) =>
                    delay <= TimeSpan.Zero ? now : now + delay;
            }

            public sealed class PoolWakeHarness
            {
                public void ArmLocalWakeTimer(DateTimeOffset target, bool notifyPeers)
                {
                }

                public void BadInlinePadding(DateTimeOffset dueAt, DateTimeOffset now)
                {
                    this.ArmLocalWakeTimer(dueAt + TimeSpan.FromMilliseconds(15), notifyPeers: false);
                }

                public void BadLocalPadding(DateTimeOffset dueAt, DateTimeOffset now)
                {
                    DateTimeOffset target = dueAt <= now
                        ? now + TimeSpan.FromMilliseconds(15)
                        : dueAt + TimeSpan.FromMilliseconds(15);
                    this.ArmLocalWakeTimer(target, notifyPeers: false);
                }

                public void GoodExactTarget(DateTimeOffset dueAt, DateTimeOffset now)
                {
                    this.ArmLocalWakeTimer(WakeHorizonPolicy.ExactTarget(dueAt, now), notifyPeers: false);
                }

                public void GoodRetryBackoff(DateTimeOffset now)
                {
                    this.ArmLocalWakeTimer(WakeHorizonPolicy.RetryBackoffTarget(now, TimeSpan.FromSeconds(1)), notifyPeers: false);
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi005, BfiCatalog.Bfi005]);
    }

    [Test]
    public async Task RejectsLargerTimeUnitPaddingAndRespectsReachingDefinitionOrder()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi005, """
            "deterministic": ["Fixture.DeterministicDummy"],
            "symbols": ["System.DateTime.UtcNow"],
            "entryPoint": "TimeProvider"
            """);
        const string source = """
            using System;
            namespace Fixture;

            public static class DeterministicDummy
            {
            }

            public sealed class PoolWakeHarness
            {
                public void ArmLocalWakeTimer(DateTimeOffset target, bool notifyPeers)
                {
                }

                public void BadMinutesPadding(DateTimeOffset dueAt)
                {
                    this.ArmLocalWakeTimer(dueAt.AddMinutes(1), notifyPeers: false);
                }

                public void BadHoursTimeSpanPadding(DateTimeOffset dueAt)
                {
                    this.ArmLocalWakeTimer(dueAt + TimeSpan.FromHours(1), notifyPeers: false);
                }

                public void BadDaysPadding(DateTimeOffset dueAt)
                {
                    this.ArmLocalWakeTimer(dueAt.AddDays(1), notifyPeers: false);
                }

                public void GoodLaterReassignment(DateTimeOffset deadline)
                {
                    DateTimeOffset target = deadline;
                    this.ArmLocalWakeTimer(target, notifyPeers: false);
                    target = deadline.AddSeconds(1);
                    _ = target;
                }

                public void BadReachingReassignment(DateTimeOffset deadline)
                {
                    DateTimeOffset target = deadline;
                    target = deadline.AddMinutes(2);
                    this.ArmLocalWakeTimer(target, notifyPeers: false);
                }

                public void BadConditionalResetAfterPadding(DateTimeOffset deadline, bool reset)
                {
                    DateTimeOffset target = deadline + TimeSpan.FromMilliseconds(15);
                    if (reset)
                    {
                        target = deadline;
                    }

                    this.ArmLocalWakeTimer(target, notifyPeers: false);
                }
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi005, BfiCatalog.Bfi005, BfiCatalog.Bfi005, BfiCatalog.Bfi005, BfiCatalog.Bfi005]);
    }

    [Test]
    public async Task RejectsPgStatDatabaseXactCommitAndParallelWalLsnDiffInTests()
    {
        var scope = AnalyzerHarness.Scope(BfiCatalog.Bfi013, """
            "owners": ["Fixture.ApprovedBenchmarkCounters"],
            "entryPoint": "ExchangeCounter"
            """);
        string xactSql = "SELECT xact" + "_commit::bigint FROM pg_stat" + "_database WHERE datname = current_database()";
        string walSql = "SELECT pg_wal" + "_lsn_diff(pg_current_wal_lsn(), $1::pg_lsn)::bigint";
        string deadlockSql = "SELECT deadlocks FROM pg_stat" + "_database WHERE datname = current_database()";
        string source = $$"""
            using System;
            namespace Fixture;

            [AttributeUsage(AttributeTargets.Method)]
            public sealed class TestAttribute : Attribute { }

            [AttributeUsage(AttributeTargets.Method | AttributeTargets.Class)]
            public sealed class NotInParallelAttribute : Attribute { }

            public sealed class BadTestSuite
            {
                [Test]
                public string BadXactCommit() =>
                    "{{xactSql}}";

                [Test]
                public string BadParallelWal() =>
                    "{{walSql}}";

                [Test]
                [NotInParallel]
                public string GoodIsolatedWal() =>
                    "{{walSql}}";

                [Test]
                public string GoodDeadlockCheck() =>
                    "{{deadlockSql}}";
            }

            public static class ApprovedBenchmarkCounters
            {
                public static string ReadAllowedCounters() =>
                    "{{xactSql}}";
            }
            """;
        string benchmarkFilenameProbe = $$"""
            namespace Fixture;

            public sealed class UnapprovedBenchmarkNamedTest
            {
                public string BadXactInBenchmarkNamedFile() =>
                    "{{xactSql}}";
            }
            """;

        var result = await AnalyzerHarness.RunAsync(source, scope, others: [("FakeDrainBenchmark.cs", benchmarkFilenameProbe)]);

        await Assert.That(result.CompilerErrors).IsEmpty();
        await Assert.That(result.Ids).IsEquivalentTo([BfiCatalog.Bfi013, BfiCatalog.Bfi013, BfiCatalog.Bfi013]);
    }
}
