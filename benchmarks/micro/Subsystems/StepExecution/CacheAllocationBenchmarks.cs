// =============================================================================
// <copyright file="CacheAllocationBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using BenchmarkDotNet.Attributes;

using BitFaster.Caching;
using BitFaster.Caching.Lfu;
using BitFaster.Caching.Scheduler;

using Bifrost.Infrastructure.ExecutionLedgers;

using MemoryPack;

using Microsoft.Extensions.Logging.Abstractions;

namespace Bifrost.Benchmarks.Subsystems.StepExecution;

/// <summary>
/// Separates the cost of returning a Task, decoding a snapshot and looking up a shared immutable value.
/// </summary>
[MemoryDiagnoser]
public class CacheAllocationBenchmarks
{
    private const string StepName = "SteadyStateStep";
    private const string InputHash = "steadystate123";
    private InMemoryStepExecutionLedger _ledger = null!;
    private byte[] _snapshot = null!;
    private ICache<(string, string), FrozenResult> _typedCache = null!;

    /// <summary>Seeds both caches and warms the production read path.</summary>
    [GlobalSetup]
    public async Task SetupAsync()
    {
        _ledger = new InMemoryStepExecutionLedger(TimeProvider.System, NullLogger<InMemoryStepExecutionLedger>.Instance);
        var result = new AllocationTestResult
        {
            Id = 42,
            Name = "Pre-cached Result",
            Timestamp = DateTimeOffset.UnixEpoch,
        };
        _snapshot = MemoryPackSerializer.Serialize(result);
        await _ledger.CacheResultAsync(StepName, InputHash, result, null, CancellationToken.None);

        var options = new StepExecutionLedgerOptions();
        _typedCache = new ConcurrentLfuBuilder<(string, string), FrozenResult>()
            .WithConcurrencyLevel(Environment.ProcessorCount)
            .WithCapacity(options.CacheCapacity)
            .WithScheduler(new ForegroundScheduler())
            .WithExpireAfterWrite(options.ExpireAfterWrite.GetValueOrDefault())
            .Build();
        _typedCache.AddOrUpdate((StepName, InputHash), new FrozenResult(result.Id, result.Name, result.Timestamp));

        for (var i = 0; i < 100; i++)
        {
            if (await CacheHit_SteadyState_ZeroAlloc() != result)
            {
                throw new InvalidOperationException("The warm cache did not return the stored snapshot.");
            }
        }
    }

    /// <summary>Measures the ledger directly. Zero bytes is the historical target.</summary>
    [Benchmark(Description = "Steady hit - ledger ValueTask")]
    public ValueTask<AllocationTestResult?> CacheHit_SteadyState_ZeroAlloc() =>
        _ledger.TryGetCachedResultAsync<AllocationTestResult>(StepName, InputHash, CancellationToken.None);

    /// <summary>Includes the original async Task wrapper for comparison.</summary>
    [Benchmark(Description = "Steady hit - Task wrapper")]
    public async Task<AllocationTestResult?> WrappedHit() => await CacheHit_SteadyState_ZeroAlloc();

    /// <summary>Decodes the same payload without a cache lookup.</summary>
    [Benchmark(Description = "MemoryPack decode only")]
    public AllocationTestResult? DecodeSnapshot() => MemoryPackSerializer.Deserialize<AllocationTestResult>(_snapshot);

    /// <summary>Experimental L1 control. Sharing is safe only for a deeply immutable result.</summary>
    [Benchmark(Description = "Control - shared immutable LFU hit")]
    public ValueTask<FrozenResult> ImmutableHit() =>
        _typedCache.TryGet((StepName, InputHash), out var result)
            ? ValueTask.FromResult(result)
            : throw new InvalidOperationException("The typed cache entry is missing.");

    /// <summary>All fields can safely be shared across readers.</summary>
    public sealed record FrozenResult(int Id, string Name, DateTimeOffset Timestamp);
}

/// <summary>
/// Test result type for allocation benchmarks.
/// </summary>
/// <remarks>
/// A slightly more complex record type to measure realistic serialization overhead.
/// </remarks>
[MemoryPackable]
public sealed partial record AllocationTestResult
{
    /// <summary>
    /// Gets or sets the identifier.
    /// </summary>
    public int Id { get; set; }

    /// <summary>
    /// Gets or sets the name.
    /// </summary>
    public string Name { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the timestamp.
    /// </summary>
    public DateTimeOffset Timestamp { get; set; }
}
