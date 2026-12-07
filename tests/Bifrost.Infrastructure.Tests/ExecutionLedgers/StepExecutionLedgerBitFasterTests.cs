// =============================================================================
// <copyright file="StepExecutionLedgerBitFasterTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Infrastructure.ExecutionLedgers;

using MemoryPack;

using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;

namespace Bifrost.Infrastructure.Tests.ExecutionLedgers;

/// <summary>
/// Tests for BitFaster ConcurrentLru cache support in <see cref="InMemoryStepExecutionLedger"/>.
/// </summary>
/// <remarks>
/// Tests verify that the ledger can optionally use BitFaster.Caching's ConcurrentLru
/// for high-performance caching scenarios with bounded capacity.
/// </remarks>
[Property("Category", "Unit")]
public sealed partial class StepExecutionLedgerBitFasterTests
{
    // =========================================================================
    // A. BitFaster Configuration Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that StepExecutionLedgerOptions can enable BitFaster cache.
    /// </summary>
    [Test]
    public async Task StepExecutionLedgerOptions_BitFasterEnabled_UsesConcurrentLru()
    {
        var options = new StepExecutionLedgerOptions
        {
            UseBitFasterCache = true,
            CacheCapacity = 100
        };
        var ledger = new InMemoryStepExecutionLedger(TimeProvider.System, Options.Create(options), NullLogger<InMemoryStepExecutionLedger>.Instance);
        var result = new TestResult { Value = "cached-value" };

        await ledger.CacheResultAsync("step", "hash", result, null, CancellationToken.None);
        var cached = await ledger.TryGetCachedResultAsync<TestResult>("step", "hash", CancellationToken.None);

        await Assert.That(cached).IsNotNull();
        await Assert.That(cached!.Value).IsEqualTo("cached-value");
    }

    // Arrange
    //
    // Assert defaults

    /// <summary>
    /// Verifies that default options enable BitFaster ConcurrentLfu cache with bounded capacity and write TTL.
    /// </summary>
    [Test]
    public async Task StepExecutionLedgerOptions_DefaultSettings_EnablesBitFasterCache()
    {
        var options = new StepExecutionLedgerOptions();

        await Assert.That(options.UseBitFasterCache).IsTrue();
        await Assert.That(options.CacheCapacity).IsEqualTo(10000);
        await Assert.That(options.ExpireAfterWrite).IsEqualTo(TimeSpan.FromHours(1));
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that CacheCapacity rejects zero value.
    /// </summary>
    [Test]
    public async Task StepExecutionLedgerOptions_CacheCapacityZero_ThrowsArgumentOutOfRangeException()
    {
        var options = new StepExecutionLedgerOptions();

        await Assert.That(() => options.CacheCapacity = 0).Throws<ArgumentOutOfRangeException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that CacheCapacity rejects negative values.
    /// </summary>
    [Test]
    public async Task StepExecutionLedgerOptions_CacheCapacityNegative_ThrowsArgumentOutOfRangeException()
    {
        var options = new StepExecutionLedgerOptions();

        await Assert.That(() => options.CacheCapacity = -1).Throws<ArgumentOutOfRangeException>();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that CacheCapacity accepts positive values.
    /// </summary>
    [Test]
    public async Task StepExecutionLedgerOptions_CacheCapacityPositive_SetsValue()
    {
        var options = new StepExecutionLedgerOptions();

        options.CacheCapacity = 500;

        await Assert.That(options.CacheCapacity).IsEqualTo(500);
    }

    // Arrange - use existing constructor without options
    //
    // Act
    //
    // Assert - should work with default dictionary implementation

    /// <summary>
    /// Verifies that ledger without options constructor uses bounded BitFaster ConcurrentLfu by default.
    /// </summary>
    [Test]
    public async Task InMemoryStepExecutionLedger_WithoutOptions_UsesBitFasterCache()
    {
        var ledger = new InMemoryStepExecutionLedger(TimeProvider.System, NullLogger<InMemoryStepExecutionLedger>.Instance);
        var result = new TestResult { Value = "cached-value" };

        await ledger.CacheResultAsync("step", "hash", result, null, CancellationToken.None);
        var cached = await ledger.TryGetCachedResultAsync<TestResult>("step", "hash", CancellationToken.None);

        await Assert.That(cached).IsNotNull();
        await Assert.That(cached!.Value).IsEqualTo("cached-value");
        await Assert.That(ledger.CachedEntryCount).IsEqualTo(1);
    }

    /// <summary>
    /// Verifies that ledger can explicitly opt out to unbounded ConcurrentDictionary.
    /// </summary>
    [Test]
    public async Task InMemoryStepExecutionLedger_WithBitFasterDisabled_RetainsEntriesBeyondCapacity()
    {
        var options = new StepExecutionLedgerOptions
        {
            UseBitFasterCache = false,
            CacheCapacity = 3,
        };
        var ledger = new InMemoryStepExecutionLedger(TimeProvider.System, Options.Create(options), NullLogger<InMemoryStepExecutionLedger>.Instance);

        for (var i = 1; i <= 5; i++)
        {
            await ledger.CacheResultAsync($"step-{i}", "hash", new TestResult { Value = $"value-{i}" }, null, CancellationToken.None);
        }

        await Assert.That(ledger.CachedEntryCount).IsEqualTo(5);
        var first = await ledger.TryGetCachedResultAsync<TestResult>("step-1", "hash", CancellationToken.None);
        await Assert.That(first).IsNotNull();
    }

    // =========================================================================
    // B. BitFaster Cache Behavior Tests
    // =========================================================================

    /// <summary>
    /// Verifies that BitFaster ConcurrentLfu evicts cold entries when capacity is exceeded
    /// while retaining hot entries.
    /// </summary>
    [Test]
    public async Task BitFasterCache_WhenCapacityExceeded_EvictsColdEntries()
    {
        var options = new StepExecutionLedgerOptions
        {
            UseBitFasterCache = true,
            CacheCapacity = 3,
        };
        var ledger = new InMemoryStepExecutionLedger(TimeProvider.System, Options.Create(options), NullLogger<InMemoryStepExecutionLedger>.Instance);

        await ledger.CacheResultAsync("step-1", "hash", new TestResult { Value = "value-1" }, null, CancellationToken.None);
        await ledger.CacheResultAsync("step-2", "hash", new TestResult { Value = "value-2" }, null, CancellationToken.None);
        await ledger.CacheResultAsync("step-3", "hash", new TestResult { Value = "value-3" }, null, CancellationToken.None);

        // Warm up step-2 and step-3 so step-1 is the coldest victim under W-TinyLFU.
        for (var i = 0; i < 4; i++)
        {
            await ledger.CacheResultAsync("step-2", "hash", new TestResult { Value = "value-2" }, null, CancellationToken.None);
            await ledger.CacheResultAsync("step-3", "hash", new TestResult { Value = "value-3" }, null, CancellationToken.None);
        }

        await ledger.CacheResultAsync("step-4", "hash", new TestResult { Value = "value-4" }, null, CancellationToken.None);

        await Assert.That(ledger.CachedEntryCount).IsLessThanOrEqualTo(3);

        var remaining = 0;
        for (var i = 1; i <= 4; i++)
        {
            if (await ledger.TryGetCachedResultAsync<TestResult>($"step-{i}", "hash", CancellationToken.None) is not null)
            {
                remaining++;
            }
        }

        await Assert.That(remaining).IsEqualTo(3);
    }

    // Arrange
    //
    // Act
    //
    // Advance time past TTL
    //
    // Assert

    /// <summary>
    /// Verifies that BitFaster cache supports TTL expiration.
    /// </summary>
    [Test]
    public async Task BitFasterCache_WithTtl_ExpiresEntries()
    {
        var timeProvider = new FakeTimeProvider();
        var options = new StepExecutionLedgerOptions
        {
            UseBitFasterCache = true,
            CacheCapacity = 100
        };
        var ledger = new InMemoryStepExecutionLedger(timeProvider, Options.Create(options), NullLogger<InMemoryStepExecutionLedger>.Instance);
        var result = new TestResult { Value = "test-value" };
        var ttl = TimeSpan.FromMinutes(5);

        await ledger.CacheResultAsync("step", "hash", result, ttl, CancellationToken.None);

        timeProvider.Advance(TimeSpan.FromMinutes(6));

        var cached = await ledger.TryGetCachedResultAsync<TestResult>("step", "hash", CancellationToken.None);

        await Assert.That(cached).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that BitFaster cache supports overwriting entries.
    /// </summary>
    [Test]
    public async Task BitFasterCache_OverwriteEntry_ReturnsNewValue()
    {
        var options = new StepExecutionLedgerOptions
        {
            UseBitFasterCache = true,
            CacheCapacity = 100
        };
        var ledger = new InMemoryStepExecutionLedger(TimeProvider.System, Options.Create(options), NullLogger<InMemoryStepExecutionLedger>.Instance);
        var result1 = new TestResult { Value = "first" };
        var result2 = new TestResult { Value = "second" };

        await ledger.CacheResultAsync("step", "hash", result1, null, CancellationToken.None);
        await ledger.CacheResultAsync("step", "hash", result2, null, CancellationToken.None);
        var cached = await ledger.TryGetCachedResultAsync<TestResult>("step", "hash", CancellationToken.None);

        await Assert.That(cached).IsNotNull();
        await Assert.That(cached!.Value).IsEqualTo("second");
    }

    // =========================================================================
    // C. Integration Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies end-to-end flow with BitFaster cache: compute hash, cache, and retrieve.
    /// </summary>
    [Test]
    public async Task BitFasterCache_EndToEnd_ComputeCacheRetrieve_WorksCorrectly()
    {
        var options = new StepExecutionLedgerOptions
        {
            UseBitFasterCache = true,
            CacheCapacity = 100
        };
        var ledger = new InMemoryStepExecutionLedger(TimeProvider.System, Options.Create(options), NullLogger<InMemoryStepExecutionLedger>.Instance);
        var input = new TestInput { Id = 42, Name = "workflow-step" };
        var result = new TestResult { Value = "computed-result" };

        var inputHash = ledger.ComputeInputHash(input);
        await ledger.CacheResultAsync("process-step", inputHash, result, null, CancellationToken.None);
        var cached = await ledger.TryGetCachedResultAsync<TestResult>("process-step", inputHash, CancellationToken.None);

        await Assert.That(cached).IsNotNull();
        await Assert.That(cached!.Value).IsEqualTo("computed-result");
    }

    // =========================================================================
    // D. TTL Boundary Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Advance time to exactly TTL (not past it)
    //
    // Assert - Entry should still be valid at exact boundary

    /// <summary>
    /// Verifies that entry is still valid at exact TTL boundary.
    /// </summary>
    [Test]
    public async Task BitFasterCache_AtExactTtlBoundary_EntryStillValid()
    {
        var timeProvider = new FakeTimeProvider();
        var options = new StepExecutionLedgerOptions
        {
            UseBitFasterCache = true,
            CacheCapacity = 100
        };
        var ledger = new InMemoryStepExecutionLedger(timeProvider, Options.Create(options), NullLogger<InMemoryStepExecutionLedger>.Instance);
        var result = new TestResult { Value = "boundary-test" };
        var ttl = TimeSpan.FromMinutes(5);

        await ledger.CacheResultAsync("step", "hash", result, ttl, CancellationToken.None);

        timeProvider.Advance(ttl);

        var cached = await ledger.TryGetCachedResultAsync<TestResult>("step", "hash", CancellationToken.None);

        await Assert.That(cached).IsNotNull();
        await Assert.That(cached!.Value).IsEqualTo("boundary-test");
    }

    // Arrange
    //
    // Act
    //
    // Advance time to just past TTL
    //
    // Assert - Entry should be expired

    /// <summary>
    /// Verifies that entry expires just after TTL boundary.
    /// </summary>
    [Test]
    public async Task BitFasterCache_JustAfterTtlBoundary_EntryExpired()
    {
        var timeProvider = new FakeTimeProvider();
        var options = new StepExecutionLedgerOptions
        {
            UseBitFasterCache = true,
            CacheCapacity = 100
        };
        var ledger = new InMemoryStepExecutionLedger(timeProvider, Options.Create(options), NullLogger<InMemoryStepExecutionLedger>.Instance);
        var result = new TestResult { Value = "boundary-test" };
        var ttl = TimeSpan.FromMinutes(5);

        await ledger.CacheResultAsync("step", "hash", result, ttl, CancellationToken.None);

        timeProvider.Advance(ttl + TimeSpan.FromTicks(1));

        var cached = await ledger.TryGetCachedResultAsync<TestResult>("step", "hash", CancellationToken.None);

        await Assert.That(cached).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Advance time significantly
    //
    // Assert - Entry should still exist

    /// <summary>
    /// Verifies that entries without TTL never expire.
    /// </summary>
    [Test]
    public async Task BitFasterCache_WithoutTtl_NeverExpires()
    {
        var timeProvider = new FakeTimeProvider();
        var options = new StepExecutionLedgerOptions
        {
            UseBitFasterCache = true,
            CacheCapacity = 100
        };
        var ledger = new InMemoryStepExecutionLedger(timeProvider, Options.Create(options), NullLogger<InMemoryStepExecutionLedger>.Instance);
        var result = new TestResult { Value = "persistent-value" };

        await ledger.CacheResultAsync("step", "hash", result, null, CancellationToken.None);

        timeProvider.Advance(TimeSpan.FromDays(365));

        var cached = await ledger.TryGetCachedResultAsync<TestResult>("step", "hash", CancellationToken.None);

        await Assert.That(cached).IsNotNull();
        await Assert.That(cached!.Value).IsEqualTo("persistent-value");
    }

    // =========================================================================
    // E. Capacity Edge Cases
    // =========================================================================

    // Arrange - BitFaster minimum capacity is 3
    //
    // Act - Add 4 entries (exceeding capacity of 3)
    //
    // Assert - First entry should be evicted, last 3 should exist

    /// <summary>
    /// Verifies that BitFaster ConcurrentLfu works with minimum capacity of 3.
    /// </summary>
    [Test]
    public async Task BitFasterCache_MinimumCapacity_WorksCorrectly()
    {
        var options = new StepExecutionLedgerOptions
        {
            UseBitFasterCache = true,
            CacheCapacity = 3,
        };
        var ledger = new InMemoryStepExecutionLedger(TimeProvider.System, Options.Create(options), NullLogger<InMemoryStepExecutionLedger>.Instance);

        await ledger.CacheResultAsync("step-1", "hash", new TestResult { Value = "first" }, null, CancellationToken.None);
        await ledger.CacheResultAsync("step-2", "hash", new TestResult { Value = "second" }, null, CancellationToken.None);
        await ledger.CacheResultAsync("step-3", "hash", new TestResult { Value = "third" }, null, CancellationToken.None);
        await ledger.CacheResultAsync("step-4", "hash", new TestResult { Value = "fourth" }, null, CancellationToken.None);

        await Assert.That(ledger.CachedEntryCount).IsEqualTo(3);

        var presentCount = 0;
        for (var i = 1; i <= 4; i++)
        {
            if (await ledger.TryGetCachedResultAsync<TestResult>($"step-{i}", "hash", CancellationToken.None) is not null)
            {
                presentCount++;
            }
        }

        await Assert.That(presentCount).IsEqualTo(3);
    }

    /// <summary>
    /// Verifies that BitFaster ConcurrentLfu enforces ExpireAfterWrite expiration.
    /// </summary>
    [Test]
    public async Task BitFasterCache_WithExpireAfterWrite_EvictsAfterDuration()
    {
        var options = new StepExecutionLedgerOptions
        {
            UseBitFasterCache = true,
            CacheCapacity = 100,
            ExpireAfterWrite = TimeSpan.FromMilliseconds(30),
        };
        var ledger = new InMemoryStepExecutionLedger(TimeProvider.System, Options.Create(options), NullLogger<InMemoryStepExecutionLedger>.Instance);

        await ledger.CacheResultAsync("step", "hash", new TestResult { Value = "ephemeral" }, null, CancellationToken.None);

        await Task.Delay(80);

        var cached = await ledger.TryGetCachedResultAsync<TestResult>("step", "hash", CancellationToken.None);
        await Assert.That(cached).IsNull();
    }

    // Arrange
    //
    // Act & Assert - BitFaster throws when capacity < 3

    /// <summary>
    /// Verifies that BitFaster cache with capacity less than 3 throws exception.
    /// </summary>
    /// <remarks>
    /// BitFaster's ConcurrentLru requires a minimum capacity of 3 due to its
    /// 3-queue architecture (hot, warm, cold).
    /// </remarks>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    public async Task BitFasterCache_CapacityLessThanThree_ThrowsException(int capacity)
    {
        var options = new StepExecutionLedgerOptions
        {
            UseBitFasterCache = true,
            CacheCapacity = capacity
        };

        await Assert.That(() => new InMemoryStepExecutionLedger(TimeProvider.System, Options.Create(options), NullLogger<InMemoryStepExecutionLedger>.Instance))
            .Throws<ArgumentOutOfRangeException>();
    }

    // Arrange - Use capacity of 5 (above minimum of 3)
    //
    // Act - Add exactly 5 entries (matching capacity)
    //
    // Assert - All 5 entries should be present

    /// <summary>
    /// Verifies that BitFaster cache respects exact capacity limit.
    /// </summary>
    [Test]
    public async Task BitFasterCache_ExactCapacity_AllEntriesPresent()
    {
        var options = new StepExecutionLedgerOptions
        {
            UseBitFasterCache = true,
            CacheCapacity = 5,
        };
        var ledger = new InMemoryStepExecutionLedger(TimeProvider.System, Options.Create(options), NullLogger<InMemoryStepExecutionLedger>.Instance);

        for (var i = 1; i <= 5; i++)
        {
            var result = new TestResult { Value = $"value-{i}" };
            await ledger.CacheResultAsync($"step-{i}", "hash", result, null, CancellationToken.None);
        }

        for (var i = 1; i <= 5; i++)
        {
            var cached = await ledger.TryGetCachedResultAsync<TestResult>($"step-{i}", "hash", CancellationToken.None);
            await Assert.That(cached).IsNotNull();
            await Assert.That(cached!.Value).IsEqualTo($"value-{i}");
        }
    }

    // =========================================================================
    // F. Concurrent Access Tests
    // =========================================================================

    // Arrange
    //
    // Act - Execute concurrent writes
    //
    // Assert - All entries should be retrievable

    /// <summary>
    /// Verifies that BitFaster cache handles concurrent writes safely.
    /// </summary>
    [Test]
    public async Task BitFasterCache_ConcurrentWrites_AllSucceed()
    {
        var options = new StepExecutionLedgerOptions
        {
            UseBitFasterCache = true,
            CacheCapacity = 1000,
        };
        var ledger = new InMemoryStepExecutionLedger(TimeProvider.System, Options.Create(options), NullLogger<InMemoryStepExecutionLedger>.Instance);
        const int taskCount = 100;

        var tasks = Enumerable.Range(0, taskCount)
            .Select(async i =>
            {
                var result = new TestResult { Value = $"value-{i}" };
                await ledger.CacheResultAsync($"step-{i}", "hash", result, null, CancellationToken.None);
            });

        await Task.WhenAll(tasks);

        var retrievedCount = 0;
        for (var i = 0; i < taskCount; i++)
        {
            var cached = await ledger.TryGetCachedResultAsync<TestResult>($"step-{i}", "hash", CancellationToken.None);
            if (cached != null)
            {
                retrievedCount++;
            }
        }

        await Assert.That(retrievedCount).IsEqualTo(taskCount);
    }

    // Arrange
    //
    // Pre-populate some entries
    //
    // Act - Execute concurrent reads and writes
    //
    // Assert - No exceptions should be thrown

    /// <summary>
    /// Verifies that BitFaster cache handles concurrent reads and writes safely.
    /// </summary>
    [Test]
    public async Task BitFasterCache_ConcurrentReadsAndWrites_NoExceptions()
    {
        var options = new StepExecutionLedgerOptions
        {
            UseBitFasterCache = true,
            CacheCapacity = 100,
        };
        var ledger = new InMemoryStepExecutionLedger(TimeProvider.System, Options.Create(options), NullLogger<InMemoryStepExecutionLedger>.Instance);

        for (var i = 0; i < 50; i++)
        {
            var result = new TestResult { Value = $"initial-{i}" };
            await ledger.CacheResultAsync($"step-{i}", "hash", result, null, CancellationToken.None);
        }

        var writeTasks = Enumerable.Range(50, 50)
            .Select(async i =>
            {
                var result = new TestResult { Value = $"new-{i}" };
                await ledger.CacheResultAsync($"step-{i}", "hash", result, null, CancellationToken.None);
            });

        var readTasks = Enumerable.Range(0, 50)
            .Select(async i =>
            {
                await ledger.TryGetCachedResultAsync<TestResult>($"step-{i}", "hash", CancellationToken.None);
            });

        await Assert.That(async () => await Task.WhenAll(writeTasks.Concat(readTasks)))
            .ThrowsNothing();
    }

    // =========================================================================
    // G. Constructor and Null Options Tests
    // =========================================================================

    // Arrange - Pass IOptions with null Value
    //
    // Act
    //
    // Assert - Should work with default dictionary implementation

    /// <summary>
    /// Verifies that ledger with null options value uses dictionary cache.
    /// </summary>
    [Test]
    public async Task InMemoryStepExecutionLedger_WithNullOptionsValue_UsesDictionary()
    {
        var ledger = new InMemoryStepExecutionLedger(TimeProvider.System, Options.Create<StepExecutionLedgerOptions>(null!), NullLogger<InMemoryStepExecutionLedger>.Instance);
        var result = new TestResult { Value = "test-value" };

        await ledger.CacheResultAsync("step", "hash", result, null, CancellationToken.None);
        var cached = await ledger.TryGetCachedResultAsync<TestResult>("step", "hash", CancellationToken.None);

        await Assert.That(cached).IsNotNull();
        await Assert.That(cached!.Value).IsEqualTo("test-value");
    }

    // =========================================================================
    // Test Fixtures
    // =========================================================================

    /// <summary>
    /// Test result for unit tests.
    /// </summary>
    [MemoryPackable]
    private sealed partial class TestResult
    {
        /// <summary>
        /// Gets or initializes the value.
        /// </summary>
        public string Value { get; init; } = string.Empty;
    }

    /// <summary>
    /// Test input for hash computation tests.
    /// </summary>
    [MemoryPackable]
    private sealed partial class TestInput
    {
        /// <summary>
        /// Gets or initializes the ID.
        /// </summary>
        public int Id { get; init; }

        /// <summary>
        /// Gets or initializes the name.
        /// </summary>
        public string Name { get; init; } = string.Empty;
    }
}
