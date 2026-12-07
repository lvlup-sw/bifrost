// =============================================================================
// <copyright file="InMemoryArtifactStoreTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Bifrost.Infrastructure.Tests.ArtifactStores;

/// <summary>
/// Tests for the <see cref="InMemoryArtifactStore"/> class.
/// </summary>
/// <remarks>
/// Tests verify the in-memory implementation of the artifact store contract.
/// This implementation is suitable for testing and development scenarios.
/// </remarks>
[Property("Category", "Unit")]
public sealed class InMemoryArtifactStoreTests
{
    // =========================================================================
    // A. StoreAsync Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that StoreAsync returns a valid URI with memory scheme.
    /// </summary>
    [Test]
    public async Task StoreAsync_WithValidArtifact_ReturnsUriWithMemoryScheme()
    {
        var store = new InMemoryArtifactStore();
        var artifact = new TestArtifact { Data = "test-data" };

        var result = await store.StoreAsync(artifact, "test-category", CancellationToken.None);

        await Assert.That(result).IsNotNull();
        await Assert.That(result.Scheme).IsEqualTo("memory");
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that StoreAsync throws ArgumentNullException when artifact is null.
    /// </summary>
    [Test]
    public async Task StoreAsync_WithNullArtifact_ThrowsArgumentNullException()
    {
        var store = new InMemoryArtifactStore();

        await Assert.That(async () => await store.StoreAsync<TestArtifact>(null!, "category", CancellationToken.None))
            .Throws<ArgumentNullException>()
            .WithParameterName("artifact");
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that StoreAsync throws ArgumentException when category is null, empty, or whitespace.
    /// </summary>
    /// <param name="category">The invalid category value.</param>
    [Test]
    [Arguments(null)]
    [Arguments("")]
    [Arguments("   ")]
    public async Task StoreAsync_WithInvalidCategory_ThrowsArgumentException(string? category)
    {
        var store = new InMemoryArtifactStore();
        var artifact = new TestArtifact { Data = "test-data" };

        await Assert.That(async () => await store.StoreAsync(artifact, category!, CancellationToken.None))
            .Throws<ArgumentException>()
            .WithParameterName("category");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the returned URI contains the category in its path.
    /// </summary>
    [Test]
    public async Task StoreAsync_ReturnedUri_ContainsCategory()
    {
        var store = new InMemoryArtifactStore();
        var artifact = new TestArtifact { Data = "test-data" };

        var result = await store.StoreAsync(artifact, "my-category", CancellationToken.None);

        await Assert.That(result.ToString()).Contains("my-category");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that multiple store operations return unique URIs.
    /// </summary>
    [Test]
    public async Task StoreAsync_CalledMultipleTimes_ReturnsUniqueUris()
    {
        var store = new InMemoryArtifactStore();
        var artifact1 = new TestArtifact { Data = "data-1" };
        var artifact2 = new TestArtifact { Data = "data-2" };

        var uri1 = await store.StoreAsync(artifact1, "category", CancellationToken.None);
        var uri2 = await store.StoreAsync(artifact2, "category", CancellationToken.None);

        await Assert.That(uri1).IsNotEqualTo(uri2);
    }

    // =========================================================================
    // B. RetrieveAsync Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that RetrieveAsync returns the previously stored artifact.
    /// </summary>
    [Test]
    public async Task RetrieveAsync_WithValidReference_ReturnsStoredArtifact()
    {
        var store = new InMemoryArtifactStore();
        var artifact = new TestArtifact { Data = "test-data" };
        var uri = await store.StoreAsync(artifact, "category", CancellationToken.None);

        var result = await store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None);

        await Assert.That(result).IsNotNull();
        await Assert.That(result.Data).IsEqualTo("test-data");
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that RetrieveAsync throws ArgumentNullException when reference is null.
    /// </summary>
    [Test]
    public async Task RetrieveAsync_WithNullReference_ThrowsArgumentNullException()
    {
        var store = new InMemoryArtifactStore();

        await Assert.That(async () => await store.RetrieveAsync<TestArtifact>(null!, CancellationToken.None))
            .Throws<ArgumentNullException>()
            .WithParameterName("reference");
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that RetrieveAsync throws KeyNotFoundException when artifact not found.
    /// </summary>
    [Test]
    public async Task RetrieveAsync_WithNonExistentReference_ThrowsKeyNotFoundException()
    {
        var store = new InMemoryArtifactStore();
        var nonExistentUri = new Uri("memory://artifacts/nonexistent/12345");

        await Assert.That(async () => await store.RetrieveAsync<TestArtifact>(nonExistentUri, CancellationToken.None))
            .Throws<KeyNotFoundException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that RetrieveAsync throws KeyNotFoundException after artifact is deleted.
    /// </summary>
    [Test]
    public async Task RetrieveAsync_AfterDelete_ThrowsKeyNotFoundException()
    {
        var store = new InMemoryArtifactStore();
        var artifact = new TestArtifact { Data = "test-data" };
        var uri = await store.StoreAsync(artifact, "category", CancellationToken.None);
        await store.DeleteAsync(uri, CancellationToken.None);

        await Assert.That(async () => await store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None))
            .Throws<KeyNotFoundException>();
    }

    // =========================================================================
    // C. DeleteAsync Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Assert - Verify artifact is gone

    /// <summary>
    /// Verifies that DeleteAsync removes the artifact from the store.
    /// </summary>
    [Test]
    public async Task DeleteAsync_WithValidReference_RemovesArtifact()
    {
        var store = new InMemoryArtifactStore();
        var artifact = new TestArtifact { Data = "test-data" };
        var uri = await store.StoreAsync(artifact, "category", CancellationToken.None);

        await store.DeleteAsync(uri, CancellationToken.None);

        await Assert.That(async () => await store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None))
            .Throws<KeyNotFoundException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that DeleteAsync throws ArgumentNullException when reference is null.
    /// </summary>
    [Test]
    public async Task DeleteAsync_WithNullReference_ThrowsArgumentNullException()
    {
        var store = new InMemoryArtifactStore();

        await Assert.That(async () => await store.DeleteAsync(null!, CancellationToken.None))
            .Throws<ArgumentNullException>()
            .WithParameterName("reference");
    }

    // Arrange
    //
    // Act & Assert - Should not throw (idempotent)

    /// <summary>
    /// Verifies that DeleteAsync is idempotent - succeeds silently for non-existent artifact.
    /// </summary>
    [Test]
    public async Task DeleteAsync_WithNonExistentReference_SucceedsSilently()
    {
        var store = new InMemoryArtifactStore();
        var nonExistentUri = new Uri("memory://artifacts/nonexistent/12345");

        await store.DeleteAsync(nonExistentUri, CancellationToken.None);
    }

    // Arrange
    //
    // Act - Delete twice
    //
    // Assert - No exception means success (implicit assertion)

    /// <summary>
    /// Verifies that DeleteAsync is idempotent - calling twice succeeds silently.
    /// </summary>
    [Test]
    public async Task DeleteAsync_CalledTwice_SucceedsSilently()
    {
        var store = new InMemoryArtifactStore();
        var artifact = new TestArtifact { Data = "test-data" };
        var uri = await store.StoreAsync(artifact, "category", CancellationToken.None);

        await store.DeleteAsync(uri, CancellationToken.None);
        await store.DeleteAsync(uri, CancellationToken.None);
    }

    // =========================================================================
    // D. Concurrency Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Assert - All URIs are unique

    /// <summary>
    /// Verifies that concurrent store operations all succeed with unique URIs.
    /// </summary>
    [Test]
    public async Task StoreAsync_ConcurrentCalls_AllSucceedWithUniqueUris()
    {
        var store = new InMemoryArtifactStore();
        var tasks = new List<Task<Uri>>();

        for (int i = 0; i < 100; i++)
        {
            var artifact = new TestArtifact { Data = $"data-{i}" };
            tasks.Add(store.StoreAsync(artifact, "category", CancellationToken.None).AsTask());
        }

        var uris = await Task.WhenAll(tasks);

        var uniqueUris = uris.Distinct().ToList();
        await Assert.That(uniqueUris.Count).IsEqualTo(100);
    }

    // Arrange
    //
    // Act - Read same artifact 50 times concurrently
    //
    // Assert - All reads return the same data

    /// <summary>
    /// Verifies that concurrent retrieve operations on the same URI work correctly.
    /// </summary>
    [Test]
    public async Task RetrieveAsync_ConcurrentReads_AllReturnCorrectData()
    {
        var store = new InMemoryArtifactStore();
        var artifact = new TestArtifact { Data = "shared-data" };
        var uri = await store.StoreAsync(artifact, "category", CancellationToken.None);

        var tasks = new List<Task<TestArtifact>>();

        for (int i = 0; i < 50; i++)
        {
            tasks.Add(store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None).AsTask());
        }

        var results = await Task.WhenAll(tasks);

        foreach (var result in results)
        {
            await Assert.That(result.Data).IsEqualTo("shared-data");
        }
    }

    // Arrange
    //
    // Act - Store 20 artifacts
    //
    // Delete first 10 while reading last 10
    //
    // Assert - Retrieved artifacts have correct data

    /// <summary>
    /// Verifies that concurrent mixed operations (store, retrieve, delete) work correctly.
    /// </summary>
    [Test]
    public async Task ConcurrentMixedOperations_AllCompleteSuccessfully()
    {
        var store = new InMemoryArtifactStore();
        var storeTasks = new List<Task<Uri>>();
        var deleteTasks = new List<Task>();

        for (int i = 0; i < 20; i++)
        {
            var artifact = new TestArtifact { Data = $"data-{i}" };
            storeTasks.Add(store.StoreAsync(artifact, "category", CancellationToken.None).AsTask());
        }

        var uris = await Task.WhenAll(storeTasks);

        var retrieveTasks = new List<Task<TestArtifact>>();
        for (int i = 0; i < 10; i++)
        {
            deleteTasks.Add(store.DeleteAsync(uris[i], CancellationToken.None).AsTask());
            retrieveTasks.Add(store.RetrieveAsync<TestArtifact>(uris[i + 10], CancellationToken.None).AsTask());
        }

        await Task.WhenAll(deleteTasks);
        var retrieved = await Task.WhenAll(retrieveTasks);

        for (int i = 0; i < 10; i++)
        {
            await Assert.That(retrieved[i].Data).IsEqualTo($"data-{i + 10}");
        }
    }

    // =========================================================================
    // E. Complex Object Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies round-trip storage and retrieval of complex nested objects.
    /// </summary>
    [Test]
    public async Task RoundTrip_WithComplexNestedObject_PreservesAllData()
    {
        var store = new InMemoryArtifactStore();
        var artifact = new ComplexArtifact
        {
            Id = 42,
            Name = "Test Artifact",
            Tags = ["tag1", "tag2", "tag3"],
            Metadata = new Dictionary<string, string>
            {
                ["key1"] = "value1",
                ["key2"] = "value2",
            },
            Nested = new NestedData
            {
                Level = 1,
                Description = "Nested description",
                Timestamp = new DateTime(2025, 1, 15, 10, 30, 0, DateTimeKind.Utc),
            },
        };

        var uri = await store.StoreAsync(artifact, "complex", CancellationToken.None);
        var result = await store.RetrieveAsync<ComplexArtifact>(uri, CancellationToken.None);

        await Assert.That(result.Id).IsEqualTo(42);
        await Assert.That(result.Name).IsEqualTo("Test Artifact");
        await Assert.That(result.Tags).HasCount(3);
        await Assert.That(result.Metadata).ContainsKey("key1");
        await Assert.That(result.Nested).IsNotNull();
        await Assert.That(result.Nested!.Level).IsEqualTo(1);
        await Assert.That(result.Nested.Description).IsEqualTo("Nested description");
    }

    // Arrange
    //
    // 100KB of data
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies storage and retrieval of large artifacts.
    /// </summary>
    [Test]
    public async Task RoundTrip_WithLargeArtifact_SucceedsAndPreservesData()
    {
        var store = new InMemoryArtifactStore();
        var largeData = new string('x', 100_000);
        var artifact = new TestArtifact { Data = largeData };

        var uri = await store.StoreAsync(artifact, "large", CancellationToken.None);
        var result = await store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None);

        await Assert.That(result.Data).IsEqualTo(largeData);
        await Assert.That(result.Data.Length).IsEqualTo(100_000);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies storage of artifact with special characters in data.
    /// </summary>
    [Test]
    public async Task RoundTrip_WithSpecialCharacters_PreservesData()
    {
        var store = new InMemoryArtifactStore();
        var specialData = "Special chars: <>&\"'\\n\\t\u00e9\u00f1\u00fc emoji: \ud83d\ude00";
        var artifact = new TestArtifact { Data = specialData };

        var uri = await store.StoreAsync(artifact, "special", CancellationToken.None);
        var result = await store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None);

        await Assert.That(result.Data).IsEqualTo(specialData);
    }

    // =========================================================================
    // F. Category and URI Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that same content stored twice gets unique URIs.
    /// </summary>
    [Test]
    public async Task StoreAsync_SameContentTwice_GeneratesUniqueUris()
    {
        var store = new InMemoryArtifactStore();
        var artifact1 = new TestArtifact { Data = "identical-data" };
        var artifact2 = new TestArtifact { Data = "identical-data" };

        var uri1 = await store.StoreAsync(artifact1, "category", CancellationToken.None);
        var uri2 = await store.StoreAsync(artifact2, "category", CancellationToken.None);

        await Assert.That(uri1).IsNotEqualTo(uri2);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that different categories produce different URI paths.
    /// </summary>
    [Test]
    public async Task StoreAsync_DifferentCategories_ProduceDifferentPaths()
    {
        var store = new InMemoryArtifactStore();
        var artifact1 = new TestArtifact { Data = "data" };
        var artifact2 = new TestArtifact { Data = "data" };

        var uri1 = await store.StoreAsync(artifact1, "category-a", CancellationToken.None);
        var uri2 = await store.StoreAsync(artifact2, "category-b", CancellationToken.None);

        await Assert.That(uri1.ToString()).Contains("category-a");
        await Assert.That(uri2.ToString()).Contains("category-b");
        await Assert.That(uri1).IsNotEqualTo(uri2);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that artifacts from different categories are isolated.
    /// </summary>
    [Test]
    public async Task RetrieveAsync_FromDifferentCategories_ReturnsCorrectArtifacts()
    {
        var store = new InMemoryArtifactStore();
        var artifact1 = new TestArtifact { Data = "data-from-cat1" };
        var artifact2 = new TestArtifact { Data = "data-from-cat2" };

        var uri1 = await store.StoreAsync(artifact1, "cat1", CancellationToken.None);
        var uri2 = await store.StoreAsync(artifact2, "cat2", CancellationToken.None);

        var result1 = await store.RetrieveAsync<TestArtifact>(uri1, CancellationToken.None);
        var result2 = await store.RetrieveAsync<TestArtifact>(uri2, CancellationToken.None);

        await Assert.That(result1.Data).IsEqualTo("data-from-cat1");
        await Assert.That(result2.Data).IsEqualTo("data-from-cat2");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the URI format follows expected pattern.
    /// </summary>
    [Test]
    public async Task StoreAsync_ReturnsUri_WithExpectedFormat()
    {
        var store = new InMemoryArtifactStore();
        var artifact = new TestArtifact { Data = "test" };

        var uri = await store.StoreAsync(artifact, "my-category", CancellationToken.None);

        await Assert.That(uri.Scheme).IsEqualTo("memory");
        await Assert.That(uri.Host).IsEqualTo("artifacts");
        await Assert.That(uri.AbsolutePath).StartsWith("/my-category/");
    }

    // Arrange
    //
    // Create equivalent URI with different host but same path to test key extraction
    //
    // Act - Use altUri which has the same path but different host
    //
    // Assert - Should find the artifact since the path (key) is the same

    /// <summary>
    /// Verifies that retrieve works with URI that has different host format.
    /// </summary>
    [Test]
    public async Task RetrieveAsync_WithDifferentHost_ExtractsKeyFromPath()
    {
        var store = new InMemoryArtifactStore();
        var artifact = new TestArtifact { Data = "test-data" };
        var uri = await store.StoreAsync(artifact, "category", CancellationToken.None);

        var altUri = new Uri($"memory://alternate-host{uri.AbsolutePath}");

        var result = await store.RetrieveAsync<TestArtifact>(altUri, CancellationToken.None);

        await Assert.That(result).IsNotNull();
        await Assert.That(result.Data).IsEqualTo("test-data");
    }

    // =========================================================================
    // G. Edge Case Tests
    // =========================================================================

    // Arrange
    //
    // Act
    //
    // Assert - uri2 should still be retrievable

    /// <summary>
    /// Verifies that delete does not affect other artifacts.
    /// </summary>
    [Test]
    public async Task DeleteAsync_DoesNotAffectOtherArtifacts()
    {
        var store = new InMemoryArtifactStore();
        var artifact1 = new TestArtifact { Data = "data-1" };
        var artifact2 = new TestArtifact { Data = "data-2" };

        var uri1 = await store.StoreAsync(artifact1, "category", CancellationToken.None);
        var uri2 = await store.StoreAsync(artifact2, "category", CancellationToken.None);

        await store.DeleteAsync(uri1, CancellationToken.None);

        var result = await store.RetrieveAsync<TestArtifact>(uri2, CancellationToken.None);
        await Assert.That(result.Data).IsEqualTo("data-2");
    }

    // Arrange
    //
    // Act
    //
    // Assert - URI should be different (counter increments, doesn't reuse)

    /// <summary>
    /// Verifies that store after delete uses new URI (counter not reused).
    /// </summary>
    [Test]
    public async Task StoreAsync_AfterDelete_UsesNewUri()
    {
        var store = new InMemoryArtifactStore();
        var artifact1 = new TestArtifact { Data = "data-1" };
        var artifact2 = new TestArtifact { Data = "data-2" };

        var uri1 = await store.StoreAsync(artifact1, "category", CancellationToken.None);
        await store.DeleteAsync(uri1, CancellationToken.None);

        var uri2 = await store.StoreAsync(artifact2, "category", CancellationToken.None);

        await Assert.That(uri1).IsNotEqualTo(uri2);
    }

    // Arrange
    //
    // Act
    //
    // Assert - Both should have similar URIs (both start at counter 1)
    // but different store instances should be isolated

    /// <summary>
    /// Verifies that multiple stores maintain independent counters per instance.
    /// </summary>
    [Test]
    public async Task MultipleStoreInstances_HaveIndependentCounters()
    {
        var store1 = new InMemoryArtifactStore();
        var store2 = new InMemoryArtifactStore();
        var artifact = new TestArtifact { Data = "data" };

        var uri1 = await store1.StoreAsync(artifact, "category", CancellationToken.None);
        var uri2 = await store2.StoreAsync(artifact, "category", CancellationToken.None);

        await Assert.That(uri1.ToString()).Contains("category/1");
        await Assert.That(uri2.ToString()).Contains("category/1");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies retrieval with empty artifact data works correctly.
    /// </summary>
    [Test]
    public async Task RoundTrip_WithEmptyData_PreservesEmptyString()
    {
        var store = new InMemoryArtifactStore();
        var artifact = new TestArtifact { Data = string.Empty };

        var uri = await store.StoreAsync(artifact, "category", CancellationToken.None);
        var result = await store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None);

        await Assert.That(result.Data).IsEqualTo(string.Empty);
    }

    /// <summary>
    /// Verifies that non-canonical, query-bearing, fragment-bearing, or malformed URIs are rejected.
    /// </summary>
    [Test]
    [Arguments("memory://artifacts/category/01")]
    [Arguments("memory://artifacts/category/0")]
    [Arguments("memory://artifacts/category/-1")]
    [Arguments("memory://artifacts/category/1/")]
    [Arguments("memory://artifacts/category/1/extra")]
    [Arguments("memory://artifacts/category/1?")]
    [Arguments("memory://artifacts/category/1#")]
    [Arguments("memory://artifacts/category/1?k=v")]
    [Arguments("memory://artifacts/category/1#frag")]
    [Arguments("memory://artifacts//1")]
    [Arguments("memory://artifacts/category/")]
    [Arguments("memory://artifacts/./1")]
    public async Task RetrieveAsync_WithNonCanonicalOrMalformedUri_ThrowsKeyNotFoundException(string rawUri)
    {
        var store = new InMemoryArtifactStore();
        _ = await store.StoreAsync(new TestArtifact { Data = "first" }, "category", CancellationToken.None);
        var malformedUri = new Uri(rawUri);

        await Assert.That(async () => await store.RetrieveAsync<TestArtifact>(malformedUri, CancellationToken.None))
            .Throws<KeyNotFoundException>();
    }

    /// <summary>
    /// Verifies that a relative URI does not match any stored artifact and deletes idempotently.
    /// </summary>
    [Test]
    public async Task RetrieveAndDelete_WithRelativeUri_DoesNotMatchStoredArtifact()
    {
        var store = new InMemoryArtifactStore();
        var validUri = await store.StoreAsync(new TestArtifact { Data = "keep" }, "category", CancellationToken.None);
        var relativeUri = new Uri("/category/1", UriKind.Relative);

        await Assert.That(async () => await store.RetrieveAsync<TestArtifact>(relativeUri, CancellationToken.None))
            .Throws<KeyNotFoundException>();

        await store.DeleteAsync(relativeUri, CancellationToken.None);
        var kept = await store.RetrieveAsync<TestArtifact>(validUri, CancellationToken.None);
        await Assert.That(kept.Data).IsEqualTo("keep");
    }

    /// <summary>
    /// Verifies multi-byte UTF-8 JSON round-trip and unreserved category characters.
    /// </summary>
    [Test]
    public async Task RoundTrip_WithMultiByteUtf8AndUnreservedCategory_PreservesExactData()
    {
        var store = new InMemoryArtifactStore();
        var payload = "ASCII + \u4e2d\u6587 + \u0627\u0644\u0639\u0631\u0628\u064a\u0629 + \U0001F680\U0001F9EA";
        var artifact = new TestArtifact { Data = payload };

        var uri = await store.StoreAsync(artifact, "cat-1.2_~", CancellationToken.None);
        var retrieved = await store.RetrieveAsync<TestArtifact>(uri, CancellationToken.None);

        await Assert.That(retrieved.Data).IsEqualTo(payload);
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

    /// <summary>
    /// Complex artifact with nested data for round-trip tests.
    /// </summary>
    private sealed class ComplexArtifact
    {
        /// <summary>
        /// Gets or initializes the unique identifier.
        /// </summary>
        public int Id { get; init; }

        /// <summary>
        /// Gets or initializes the name.
        /// </summary>
        public string Name { get; init; } = string.Empty;

        /// <summary>
        /// Gets or initializes the tags.
        /// </summary>
        public List<string> Tags { get; init; } = [];

        /// <summary>
        /// Gets or initializes the metadata dictionary.
        /// </summary>
        public Dictionary<string, string> Metadata { get; init; } = [];

        /// <summary>
        /// Gets or initializes the nested data.
        /// </summary>
        public NestedData? Nested { get; init; }
    }

    /// <summary>
    /// Nested data for complex artifact tests.
    /// </summary>
    private sealed class NestedData
    {
        /// <summary>
        /// Gets or initializes the nesting level.
        /// </summary>
        public int Level { get; init; }

        /// <summary>
        /// Gets or initializes the description.
        /// </summary>
        public string Description { get; init; } = string.Empty;

        /// <summary>
        /// Gets or initializes the timestamp.
        /// </summary>
        public DateTime Timestamp { get; init; }
    }
}
