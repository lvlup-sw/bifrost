// =============================================================================
// <copyright file="CacheBenchmarkTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Benchmarks.Subsystems.StepExecution;

namespace Bifrost.Benchmarks.Tests;

[Property("Category", "Benchmark")]
public sealed class CacheBenchmarkTests
{
    [Test]
    public async Task CacheOperationsRoundTripThroughBothCallShapes()
    {
        var bench = new CacheHitBenchmarks();
        await bench.SetupAsync();

        var expected = new TestCacheResult { Id = 1, Value = "Cached Value" };
        await Assert.That(await bench.TryGetCachedResultAsync_CacheHit()).IsEqualTo(expected);
        await Assert.That(await bench.WrappedHit()).IsEqualTo(expected);
        await Assert.That(await bench.TryGetCachedResultAsync_CacheMiss()).IsNull();
        await Assert.That(await bench.WrappedMiss()).IsNull();
        await bench.CacheResultAsync_Store();
        await bench.WrappedStore();
    }

    [Test]
    public async Task SnapshotReadsIsolateMutationsAndOnlyTheImmutableControlSharesResults()
    {
        var bench = new CacheAllocationBenchmarks();
        await bench.SetupAsync();

        var first = await bench.CacheHit_SteadyState_ZeroAlloc() ?? throw new InvalidOperationException("Missing hit.");
        var expected = new AllocationTestResult { Id = 42, Name = "Pre-cached Result", Timestamp = DateTimeOffset.UnixEpoch };
        await Assert.That(first).IsEqualTo(expected);
        first.Name = "changed";
        await Assert.That(await bench.WrappedHit()).IsEqualTo(expected);
        await Assert.That(bench.DecodeSnapshot()).IsEqualTo(expected);
        var shared = await bench.ImmutableHit();
        await Assert.That(shared.Name).IsEqualTo(expected.Name);
        await Assert.That(ReferenceEquals(shared, await bench.ImmutableHit())).IsTrue();
    }
}
