// Copyright (c) Levelup Software. All rights reserved.
// Licensed under the Business Source License 1.1. See LICENSE in the repository root.

using Bifrost.Benchmarks.Subsystems.StepExecution;

namespace Bifrost.Benchmarks.Tests;

public sealed class CacheBenchmarkTests
{
    [Test]
    public async Task AllocationBenchmarkReadsTheWarmedResult()
    {
        var benchmark = new CacheAllocationBenchmarks();
        await benchmark.SetupAsync();

        var result = await benchmark.CacheHit_SteadyState_ZeroAlloc();

        await Assert.That(result?.Id).IsEqualTo(42);
        await Assert.That(result?.Name).IsEqualTo("Pre-cached Result");
    }

    [Test]
    public async Task CacheBenchmarkExercisesHitMissAndStore()
    {
        var benchmark = new CacheHitBenchmarks();
        await benchmark.SetupAsync();

        var hit = await benchmark.TryGetCachedResultAsync_CacheHit();
        var miss = await benchmark.TryGetCachedResultAsync_CacheMiss();
        await benchmark.CacheResultAsync_Store();

        await Assert.That(hit).IsEqualTo(new TestCacheResult { Id = 1, Value = "Cached Value" });
        await Assert.That(miss).IsNull();
    }
}
