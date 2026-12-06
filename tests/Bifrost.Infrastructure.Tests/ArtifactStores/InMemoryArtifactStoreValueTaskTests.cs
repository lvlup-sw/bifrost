// =============================================================================
// <copyright file="InMemoryArtifactStoreValueTaskTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Infrastructure.Tests.ArtifactStores;

/// <summary>
/// Tests verifying that <see cref="InMemoryArtifactStore"/> returns ValueTask for
/// allocation-free synchronous completion paths.
/// </summary>
/// <remarks>
/// <para>
/// ValueTask enables zero-allocation returns when the operation completes synchronously.
/// The in-memory implementation should always complete synchronously, allowing us to
/// verify that ValueTask is being used correctly for performance optimization.
/// </para>
/// <para>
/// Key verification: <see cref="ValueTask{TResult}.IsCompletedSuccessfully"/> is true
/// before awaiting, indicating synchronous completion without Task allocation.
/// </para>
/// </remarks>
[Property("Category", "Unit")]
public sealed class InMemoryArtifactStoreValueTaskTests
{
    // =========================================================================
    // A. StoreAsync ValueTask Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Assert - ValueTask should complete synchronously
    //
    // Verify we can still get the result

    /// <summary>
    /// Verifies that StoreAsync returns a ValueTask that completes synchronously.
    /// </summary>
    /// <remarks>
    /// When IsCompletedSuccessfully is true before awaiting, the ValueTask completed
    /// synchronously without allocating a Task object on the heap.
    /// </remarks>
    [Test]
    public async Task StoreAsync_Synchronous_NoTaskAllocation()
    {
        var store = new InMemoryArtifactStore();
        var artifact = new TestArtifact { Data = "test-data" };

        var valueTask = store.StoreAsync(artifact, "test-category", CancellationToken.None);

        await Assert.That(valueTask.IsCompletedSuccessfully).IsTrue();

        var result = await valueTask;
        await Assert.That(result).IsNotNull();
        await Assert.That(result.Scheme).IsEqualTo("memory");
    }

    // Arrange
    //
    // Act & Assert
    //
    // Consume the result to avoid warnings

    /// <summary>
    /// Verifies that multiple StoreAsync calls all complete synchronously.
    /// </summary>
    [Test]
    public async Task StoreAsync_MultipleCalls_AllCompleteSynchronously()
    {
        var store = new InMemoryArtifactStore();

        for (int i = 0; i < 10; i++)
        {
            var artifact = new TestArtifact { Data = $"data-{i}" };
            var valueTask = store.StoreAsync(artifact, "category", CancellationToken.None);

            await Assert.That(valueTask.IsCompletedSuccessfully).IsTrue();

            _ = await valueTask;
        }
    }

    // =========================================================================
    // B. RetrieveAsync ValueTask Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Assert - ValueTask should complete synchronously
    //
    // Verify we can still get the result

    /// <summary>
    /// Verifies that RetrieveAsync returns a ValueTask that completes synchronously.
    /// </summary>
    [Test]
    public async Task RetrieveAsync_Synchronous_NoTaskAllocation()
    {
        var store = new InMemoryArtifactStore();
        var artifact = new TestArtifact { Data = "test-data" };
        var uri = await store.StoreAsync(artifact, "category", CancellationToken.None);

        var valueTask = store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None);

        await Assert.That(valueTask.IsCompletedSuccessfully).IsTrue();

        var result = await valueTask;
        await Assert.That(result.Data).IsEqualTo("test-data");
    }

    // Arrange
    //
    // Act & Assert
    //
    // Consume the result to avoid warnings

    /// <summary>
    /// Verifies that multiple RetrieveAsync calls all complete synchronously.
    /// </summary>
    [Test]
    public async Task RetrieveAsync_MultipleCalls_AllCompleteSynchronously()
    {
        var store = new InMemoryArtifactStore();
        var artifact = new TestArtifact { Data = "test-data" };
        var uri = await store.StoreAsync(artifact, "category", CancellationToken.None);

        for (int i = 0; i < 10; i++)
        {
            var valueTask = store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None);

            await Assert.That(valueTask.IsCompletedSuccessfully).IsTrue();

            _ = await valueTask;
        }
    }

    // =========================================================================
    // C. DeleteAsync ValueTask Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Assert - ValueTask should complete synchronously
    //
    // Await to ensure completion

    /// <summary>
    /// Verifies that DeleteAsync returns a ValueTask that completes synchronously.
    /// </summary>
    [Test]
    public async Task DeleteAsync_Synchronous_NoTaskAllocation()
    {
        var store = new InMemoryArtifactStore();
        var artifact = new TestArtifact { Data = "test-data" };
        var uri = await store.StoreAsync(artifact, "category", CancellationToken.None);

        var valueTask = store.DeleteAsync(uri, CancellationToken.None);

        await Assert.That(valueTask.IsCompletedSuccessfully).IsTrue();

        await valueTask;
    }

    // Arrange
    //
    // Act
    //
    // Assert - ValueTask should complete synchronously even for non-existent artifacts
    //
    // Await to ensure completion

    /// <summary>
    /// Verifies that DeleteAsync for non-existent artifact completes synchronously.
    /// </summary>
    [Test]
    public async Task DeleteAsync_NonExistent_CompletesSynchronously()
    {
        var store = new InMemoryArtifactStore();
        var nonExistentUri = new Uri("memory://artifacts/nonexistent/12345");

        var valueTask = store.DeleteAsync(nonExistentUri, CancellationToken.None);

        await Assert.That(valueTask.IsCompletedSuccessfully).IsTrue();

        await valueTask;
    }

    // Arrange
    //
    // Act & Assert
    //
    // Await to ensure completion

    /// <summary>
    /// Verifies that multiple DeleteAsync calls all complete synchronously.
    /// </summary>
    [Test]
    public async Task DeleteAsync_MultipleCalls_AllCompleteSynchronously()
    {
        var store = new InMemoryArtifactStore();
        var uris = new List<Uri>();
        for (int i = 0; i < 10; i++)
        {
            var artifact = new TestArtifact { Data = $"data-{i}" };
            var uri = await store.StoreAsync(artifact, "category", CancellationToken.None);
            uris.Add(uri);
        }

        foreach (var uri in uris)
        {
            var valueTask = store.DeleteAsync(uri, CancellationToken.None);

            await Assert.That(valueTask.IsCompletedSuccessfully).IsTrue();

            await valueTask;
        }
    }

    // =========================================================================
    // D. Combined Operation ValueTask Tests
    // =========================================================================

    // Arrange
    //
    // Act & Assert - Store
    //
    // Act & Assert - Retrieve
    //
    // Act & Assert - Delete

    /// <summary>
    /// Verifies that a store-retrieve-delete cycle all complete synchronously.
    /// </summary>
    [Test]
    public async Task FullCycle_AllOperationsCompleteSynchronously()
    {
        var store = new InMemoryArtifactStore();
        var artifact = new TestArtifact { Data = "full-cycle-test" };

        var storeTask = store.StoreAsync(artifact, "category", CancellationToken.None);
        await Assert.That(storeTask.IsCompletedSuccessfully).IsTrue();
        var uri = await storeTask;

        var retrieveTask = store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None);
        await Assert.That(retrieveTask.IsCompletedSuccessfully).IsTrue();
        var retrieved = await retrieveTask;
        await Assert.That(retrieved.Data).IsEqualTo("full-cycle-test");

        var deleteTask = store.DeleteAsync(uri, CancellationToken.None);
        await Assert.That(deleteTask.IsCompletedSuccessfully).IsTrue();
        await deleteTask;
    }

    // =========================================================================
    // Test Fixtures
    // =========================================================================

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
}
