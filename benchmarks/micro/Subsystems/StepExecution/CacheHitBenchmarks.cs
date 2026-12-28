// =============================================================================
// <copyright file="CacheHitBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using BenchmarkDotNet.Attributes;

using Bifrost.Infrastructure.ExecutionLedgers;

using MemoryPack;

using Microsoft.Extensions.Logging.Abstractions;

namespace Bifrost.Benchmarks.Subsystems.StepExecution;

/// <summary>Measures ledger calls with and without an async Task wrapper.</summary>
[MemoryDiagnoser]
public class CacheHitBenchmarks
{
    private const string HitStep = "CachedStep";
    private const string HitHash = "abc123def456";
    private readonly TestCacheResult _resultToStore = new() { Id = 2, Value = "New Value" };
    private InMemoryStepExecutionLedger _ledger = null!;
    private string[] _storeKeys = null!;
    private int _nextKey;

    /// <summary>Prepares a hit and a rotating set of keys larger than the bounded cache.</summary>
    [GlobalSetup]
    public async Task SetupAsync()
    {
        _ledger = new InMemoryStepExecutionLedger(TimeProvider.System, NullLogger<InMemoryStepExecutionLedger>.Instance);
        var cached = new TestCacheResult { Id = 1, Value = "Cached Value" };
        await _ledger.CacheResultAsync(HitStep, HitHash, cached, null, CancellationToken.None);
        _storeKeys = Enumerable.Range(0, 4 * new StepExecutionLedgerOptions().CacheCapacity)
            .Select(static i => $"store{i}")
            .ToArray();
        _nextKey = 0;
    }

    /// <summary>Returns the ledger ValueTask for a hit.</summary>
    [Benchmark(Description = "Hit - ledger ValueTask")]
    public ValueTask<TestCacheResult?> TryGetCachedResultAsync_CacheHit() =>
        _ledger.TryGetCachedResultAsync<TestCacheResult>(HitStep, HitHash, CancellationToken.None);

    /// <summary>Includes the original hit wrapper.</summary>
    [Benchmark(Description = "Hit - Task wrapper")]
    public async Task<TestCacheResult?> WrappedHit() => await TryGetCachedResultAsync_CacheHit();

    /// <summary>Returns the ledger ValueTask for a miss.</summary>
    [Benchmark(Description = "Miss - ledger ValueTask")]
    public ValueTask<TestCacheResult?> TryGetCachedResultAsync_CacheMiss() =>
        _ledger.TryGetCachedResultAsync<TestCacheResult>("UncachedStep", "xyz789missing", CancellationToken.None);

    /// <summary>Includes the original miss wrapper.</summary>
    [Benchmark(Description = "Miss - Task wrapper")]
    public async Task<TestCacheResult?> WrappedMiss() => await TryGetCachedResultAsync_CacheMiss();

    /// <summary>Measures bounded cache churn without allocating a key in the timed path.</summary>
    [Benchmark(Description = "Store - ledger Task")]
    public Task CacheResultAsync_Store()
    {
        var key = _storeKeys[_nextKey];
        _nextKey = (_nextKey + 1) % _storeKeys.Length;
        return _ledger.CacheResultAsync("StoreStep", key, _resultToStore, TimeSpan.FromMinutes(5), CancellationToken.None);
    }

    /// <summary>Uses the same precomputed keys to isolate the async wrapper.</summary>
    [Benchmark(Description = "Store - Task wrapper")]
    public async Task WrappedStore() => await CacheResultAsync_Store();
}

/// <summary>
/// Test result type for cache benchmarks.
/// </summary>
/// <remarks>
/// Simple record type used to measure serialization overhead in cache operations.
/// </remarks>
[MemoryPackable]
public sealed partial record TestCacheResult
{
    /// <summary>
    /// Gets or sets the identifier.
    /// </summary>
    public int Id { get; set; }

    /// <summary>
    /// Gets or sets the value.
    /// </summary>
    public string Value { get; set; } = string.Empty;
}
