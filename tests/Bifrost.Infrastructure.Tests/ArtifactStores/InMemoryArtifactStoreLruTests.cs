// =============================================================================
// <copyright file="InMemoryArtifactStoreLruTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Microsoft.Extensions.Logging.Abstractions;

namespace Bifrost.Infrastructure.Tests.ArtifactStores;

/// <summary>
/// Tests for the LRU-bounded capacity behavior of <see cref="InMemoryArtifactStore"/>.
/// </summary>
[Property("Category", "Unit")]
public sealed class InMemoryArtifactStoreLruTests
{
    // Arrange & Act
    //
    // Assert - no exception

    /// <summary>
    /// Verifies that the store accepts ILogger and IOptions constructor parameters.
    /// </summary>
    [Test]
    public void Constructor_WithLoggerAndOptions_DoesNotThrow()
    {
        var store = new InMemoryArtifactStore(
            NullLogger<InMemoryArtifactStore>.Instance,
            Options.Create(new InMemoryArtifactStoreOptions()));
    }

    /// <summary>
    /// Verifies that the default options set MaxCapacity to 10_000.
    /// </summary>
    [Test]
    public async Task DefaultOptions_MaxCapacity_Is10000()
    {
        var options = new InMemoryArtifactStoreOptions();
        await Assert.That(options.MaxCapacity).IsEqualTo(10_000);
    }

    /// <summary>
    /// Verifies that MaxCapacity can be configured.
    /// </summary>
    [Test]
    public async Task Options_MaxCapacity_IsConfigurable()
    {
        var options = new InMemoryArtifactStoreOptions { MaxCapacity = 500 };
        await Assert.That(options.MaxCapacity).IsEqualTo(500);
    }

    // Arrange - small capacity for testing
    //
    // Act - store 10 items (capacity is 5)
    //
    // Assert - recent items should be retrievable
    //
    // Assert - oldest items should have been evicted

    /// <summary>
    /// Verifies that the store warns once when it first holds more than its capacity, and not on each later
    /// store. The earlier check counted the entries of the cache on every store and logged on every one.
    /// </summary>
    [Test]
    public async Task StoreAsync_ExceedsCapacity_WarnsOnce()
    {
        var logger = new CountingLogger();
        var store = new InMemoryArtifactStore(logger, Options.Create(new InMemoryArtifactStoreOptions { MaxCapacity = 5 }));

        for (int i = 0; i < 5; i++)
        {
            await store.StoreAsync(new TestArtifact { Data = $"data-{i}" }, "category", CancellationToken.None);
        }

        await Assert.That(logger.Warnings).IsEqualTo(0);

        for (int i = 5; i < 40; i++)
        {
            await store.StoreAsync(new TestArtifact { Data = $"data-{i}" }, "category", CancellationToken.None);
        }

        await Assert.That(logger.Warnings).IsEqualTo(1);
    }

    /// <summary>
    /// Verifies that the store evicts oldest items when capacity is exceeded.
    /// </summary>
    [Test]
    public async Task StoreAsync_ExceedsCapacity_EvictsOldestItems()
    {
        var store = new InMemoryArtifactStore(
            NullLogger<InMemoryArtifactStore>.Instance,
            Options.Create(new InMemoryArtifactStoreOptions { MaxCapacity = 5 }));

        var uris = new List<Uri>();

        for (int i = 0; i < 10; i++)
        {
            var artifact = new TestArtifact { Data = $"data-{i}" };
            var uri = await store.StoreAsync(artifact, "category", CancellationToken.None);
            uris.Add(uri);
        }

        var lastUri = uris[^1];
        var lastResult = await store.RetrieveAsync<TestArtifact>(lastUri, CancellationToken.None);
        await Assert.That(lastResult.Data).IsEqualTo("data-9");

        var firstUri = uris[0];
        await Assert.That(async () => await store.RetrieveAsync<TestArtifact>(firstUri, CancellationToken.None))
            .Throws<KeyNotFoundException>();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the store still works with basic store/retrieve when using LRU.
    /// </summary>
    [Test]
    public async Task StoreAndRetrieve_WithLru_RoundTrips()
    {
        var store = new InMemoryArtifactStore(
            NullLogger<InMemoryArtifactStore>.Instance,
            Options.Create(new InMemoryArtifactStoreOptions { MaxCapacity = 100 }));

        var artifact = new TestArtifact { Data = "hello-lru" };

        var uri = await store.StoreAsync(artifact, "test", CancellationToken.None);
        var result = await store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None);

        await Assert.That(result.Data).IsEqualTo("hello-lru");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that delete works correctly with the LRU store.
    /// </summary>
    [Test]
    public async Task DeleteAsync_WithLru_RemovesItem()
    {
        var store = new InMemoryArtifactStore(
            NullLogger<InMemoryArtifactStore>.Instance,
            Options.Create(new InMemoryArtifactStoreOptions { MaxCapacity = 100 }));

        var artifact = new TestArtifact { Data = "to-delete" };
        var uri = await store.StoreAsync(artifact, "test", CancellationToken.None);

        await store.DeleteAsync(uri, CancellationToken.None);

        await Assert.That(async () => await store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None))
            .Throws<KeyNotFoundException>();
    }

    /// <summary>
    /// Test artifact for unit tests.
    /// </summary>
    private sealed class TestArtifact
    {
        /// <summary>
        /// Gets or initializes the test data.
        /// </summary>
        public string Data { get; init; } = string.Empty;
    }

    private sealed class CountingLogger : ILogger<InMemoryArtifactStore>
    {
        private int warnings;

        public int Warnings => Volatile.Read(ref this.warnings);

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == LogLevel.Warning)
            {
                Interlocked.Increment(ref this.warnings);
            }
        }
    }
}
