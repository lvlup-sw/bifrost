// =============================================================================
// <copyright file="RecoveryBenchmarkTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Benchmarks.Subsystems.Durable;

namespace Bifrost.Benchmarks.Tests;

/// <summary>Checks the recovery fixtures against the production snapshot readers.</summary>
[Property("Category", "Benchmark")]
public sealed class RecoveryBenchmarkTests
{
    [Test]
    public async Task SharedActivationAndPinnedReceiptsUseTheCurrentSnapshotFormat()
    {
        var benchmark = new DurableRecoveryAndEffectsBenchmarks();
        benchmark.Setup();

        await Assert.That(benchmark.ReadComponents_100SharedActivationRuns()).IsGreaterThan(0);
        await Assert.That(benchmark.SnapshotScan_500VisitsAnd500Results()).IsEqualTo(500);
    }
}
