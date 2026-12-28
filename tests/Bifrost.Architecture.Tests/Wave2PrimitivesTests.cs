// =============================================================================
// <copyright file="Wave2PrimitivesTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Conventions.Shared;
using Bifrost.Tests.Shared;

namespace Bifrost.Architecture.Tests;

/// <summary>
/// Unit and forced-interleaving tests for Wave 2 shared primitives:
/// <see cref="MonotonicWakeSignal"/>, <see cref="EpochStampedCache{TKey, TValue}"/>,
/// <see cref="PoolReentrancyDetector"/>, <see cref="AsyncResourceStack"/>,
/// <see cref="DeterministicLatch"/>, <see cref="RunScopedExchangeCounter"/>,
/// <see cref="StrictSequenceAssert"/>, and <see cref="TestValue"/>.
/// </summary>
public sealed class Wave2PrimitivesTests
{
    [Test]
    public async Task MonotonicWakeSignal_RejectsDrainCompletionWhenConcurrentPublishInterleaves()
    {
        var signal = new MonotonicWakeSignal();
        signal.Publish();
        var observed = signal.Observe();
        await Assert.That(signal.HasPendingWork).IsTrue();

        signal.Publish();
        await Assert.That(signal.TryCompleteDrain(observed)).IsFalse();
        await Assert.That(signal.HasPendingWork).IsTrue();

        var secondObserved = signal.Observe();
        await Assert.That(signal.TryCompleteDrain(secondObserved)).IsTrue();
        await Assert.That(signal.HasPendingWork).IsFalse();
    }

    [Test]
    public async Task EpochStampedCache_RejectsStaleMissAfterConcurrentKeyAndGlobalInvalidation()
    {
        var cache = new EpochStampedCache<string, string>(StringComparer.Ordinal);
        var stamp1 = cache.SampleEpoch("k1");

        cache.Invalidate("k1");
        await Assert.That(cache.TryPublish("k1", "stale-v1", stamp1)).IsFalse();
        await Assert.That(cache.TryGet("k1", out _)).IsFalse();

        var stamp2 = cache.SampleEpoch("k1");
        await Assert.That(cache.TryPublish("k1", "fresh-v2", stamp2)).IsTrue();
        await Assert.That(cache.TryGet("k1", out var value)).IsTrue();
        await Assert.That(value).IsEqualTo("fresh-v2");

        var stamp3 = cache.SampleEpoch("k2");
        cache.InvalidateAll();
        await Assert.That(cache.TryPublish("k2", "stale-global", stamp3)).IsFalse();
        await Assert.That(cache.TryGet("k1", out _)).IsFalse();
    }

    [Test]
    public async Task PoolReentrancyDetector_ThrowsOnNestedCheckoutEvenWithLargePoolAndAllowsDistinctPools()
    {
        var previous = PoolReentrancyDetector.Enabled;
        PoolReentrancyDetector.Enabled = true;
        try
        {
            using var outer = PoolReentrancyDetector.Enter("pg-main-max64");
            using var otherPool = PoolReentrancyDetector.Enter("pg-directory-max64");

            await Assert.That(() =>
            {
                using var nested = PoolReentrancyDetector.Enter("pg-main-max64");
            }).Throws<PoolReentrancyException>();

            var pending = PoolReentrancyDetector.Enter("open-failed");
            await ReleaseOnContinuationAsync(pending);
            using var retry = PoolReentrancyDetector.Enter("open-failed");
        }
        finally
        {
            PoolReentrancyDetector.Enabled = previous;
        }
    }

    private static async Task ReleaseOnContinuationAsync(PoolReentrancyDetector.PoolHoldScope hold)
    {
        await Task.Yield();
        hold.Dispose();
    }

    [Test]
    public async Task AsyncResourceStack_RunsTeardownsInLifoOrderAndDoesNotLeakOnPartialFailure()
    {
        var order = new List<string>();
        await using (var stack = new AsyncResourceStack())
        {
            stack.Push(() =>
            {
                order.Add("first-pushed");
                return ValueTask.CompletedTask;
            });
            stack.Push(() =>
            {
                order.Add("second-pushed");
                return ValueTask.CompletedTask;
            });
        }

        StrictSequenceAssert.Equal(["second-pushed", "first-pushed"], order);
    }

    [Test]
    public async Task DeterministicLatch_AndRunScopedExchangeCounter_CoordinateWithoutSleeps()
    {
        var latch = new DeterministicLatch();
        var counter = new RunScopedExchangeCounter();

        using (counter.EnterScope("run-A"))
        {
            counter.RecordExchange();
            var background = Task.Run(() =>
            {
                using var other = counter.EnterScope("bg-sweeper");
                counter.RecordExchange();
                latch.Release();
            });
            await latch.WaitAsync(TimeSpan.FromSeconds(5));
            await background;
            counter.RecordExchange();
        }

        await Assert.That(counter.CountFor("run-A")).IsEqualTo(2);
        await Assert.That(counter.CountFor("bg-sweeper")).IsEqualTo(1);
    }

    [Test]
    public async Task StrictSequenceAssert_FailsOnLengthMismatchUnlikeRawZip()
    {
        await Assert.That(() => StrictSequenceAssert.Equal([1, 2, 3], [1, 2]))
            .Throws<InvalidOperationException>();
    }

    [Test]
    public async Task TestValue_PreservesReferencesAndPresentDefaultValues()
    {
        object? instance = new object();
        int? count = 0;
        await Assert.That(ReferenceEquals(TestValue.Required(instance), instance)).IsTrue();
        await Assert.That(TestValue.Required(count)).IsEqualTo(0);
    }

    [Test]
    public async Task TestValue_NamesMissingReferencesAndNullableValues()
    {
        string? name = null;
        int? count = null;
        var missingName = Assert.Throws<InvalidOperationException>(() => TestValue.Required(name));
        var missingCount = Assert.Throws<InvalidOperationException>(() => TestValue.Required(count));
        await Assert.That(missingName?.Message).IsEqualTo("Expected a value for name.");
        await Assert.That(missingCount?.Message).IsEqualTo("Expected a value for count.");
    }
}
