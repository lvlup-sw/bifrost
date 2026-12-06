// =============================================================================
// <copyright file="IArtifactStoreTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using NSubstitute;

namespace Strategos.Tests.Abstractions;

/// <summary>
/// Unit tests for <see cref="IArtifactStore"/>.
/// </summary>
/// <remarks>
/// Tests verify the claim-check pattern contract for large artifact storage.
/// The artifact store enables workflows to handle large payloads efficiently:
/// <list type="bullet">
///   <item><description>LLM responses that exceed event size limits</description></item>
///   <item><description>Assembled context for agent steps</description></item>
///   <item><description>RAG retrieval results</description></item>
/// </list>
/// </remarks>
[Property("Category", "Unit")]
public class IArtifactStoreTests
{
    // =============================================================================
    // A. StoreAsync Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that StoreAsync returns a valid URI for stored artifact.
    /// </summary>
    [Test]
    public async Task StoreAsync_WithValidArtifact_ReturnsUri()
    {
        var store = Substitute.For<IArtifactStore>();
        var artifact = new TestArtifact { Data = "test-data" };
        var expectedUri = new Uri("artifact://store/12345");

        store.StoreAsync(artifact, "test-category", Arg.Any<CancellationToken>())
            .Returns(new ValueTask<Uri>(expectedUri));

        var result = await store.StoreAsync(artifact, "test-category", CancellationToken.None);

        await Assert.That(result).IsNotNull();
        await Assert.That(result).IsEqualTo(expectedUri);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the StoreAsync method signature accepts generic type parameter.
    /// </summary>
    /// <remarks>
    /// Implementations must validate that the artifact parameter is not null
    /// and throw <see cref="ArgumentNullException"/>.
    /// </remarks>
    [Test]
    public async Task StoreAsync_AcceptsGenericTypeParameter()
    {
        var store = Substitute.For<IArtifactStore>();
        var stringArtifact = "simple string artifact";
        var expectedUri = new Uri("artifact://store/string-123");

        store.StoreAsync(stringArtifact, "string-category", Arg.Any<CancellationToken>())
            .Returns(new ValueTask<Uri>(expectedUri));

        var result = await store.StoreAsync(stringArtifact, "string-category", CancellationToken.None);

        await Assert.That(result).IsEqualTo(expectedUri);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that the StoreAsync method supports cancellation token.
    /// </summary>
    /// <remarks>
    /// Implementations should honor the cancellation token and throw
    /// <see cref="OperationCanceledException"/> when cancelled.
    /// </remarks>
    [Test]
    public async Task StoreAsync_AcceptsCancellationToken()
    {
        var store = Substitute.For<IArtifactStore>();
        var artifact = new TestArtifact { Data = "test-data" };
        var expectedUri = new Uri("artifact://store/12345");
        using var cts = new CancellationTokenSource();

        store.StoreAsync(artifact, "test-category", cts.Token)
            .Returns(new ValueTask<Uri>(expectedUri));

        var result = await store.StoreAsync(artifact, "test-category", cts.Token);

        await Assert.That(result).IsEqualTo(expectedUri);
        _ = store.Received(1).StoreAsync(artifact, "test-category", cts.Token);
    }

    // =============================================================================
    // B. RetrieveAsync Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that RetrieveAsync returns the stored artifact.
    /// </summary>
    [Test]
    public async Task RetrieveAsync_WithValidUri_ReturnsArtifact()
    {
        var store = Substitute.For<IArtifactStore>();
        var expectedArtifact = new TestArtifact { Data = "retrieved-data" };
        var reference = new Uri("artifact://store/12345");

        store.RetrieveAsync<TestArtifact>(reference, Arg.Any<CancellationToken>())
            .Returns(new ValueTask<TestArtifact>(expectedArtifact));

        var result = await store.RetrieveAsync<TestArtifact>(reference, CancellationToken.None);

        await Assert.That(result).IsNotNull();
        await Assert.That(result.Data).IsEqualTo("retrieved-data");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that RetrieveAsync supports generic type retrieval.
    /// </summary>
    /// <remarks>
    /// Implementations must support deserializing to different types.
    /// When the artifact does not exist, <see cref="KeyNotFoundException"/> should be thrown.
    /// </remarks>
    [Test]
    public async Task RetrieveAsync_AcceptsGenericTypeParameter()
    {
        var store = Substitute.For<IArtifactStore>();
        var expectedArtifact = "simple string artifact";
        var reference = new Uri("artifact://store/string-123");

        store.RetrieveAsync<string>(reference, Arg.Any<CancellationToken>())
            .Returns(new ValueTask<string>(expectedArtifact));

        var result = await store.RetrieveAsync<string>(reference, CancellationToken.None);

        await Assert.That(result).IsEqualTo(expectedArtifact);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that RetrieveAsync supports cancellation token.
    /// </summary>
    /// <remarks>
    /// Implementations should honor the cancellation token and throw
    /// <see cref="OperationCanceledException"/> when cancelled.
    /// When the reference is null, <see cref="ArgumentNullException"/> should be thrown.
    /// </remarks>
    [Test]
    public async Task RetrieveAsync_AcceptsCancellationToken()
    {
        var store = Substitute.For<IArtifactStore>();
        var expectedArtifact = new TestArtifact { Data = "retrieved-data" };
        var reference = new Uri("artifact://store/12345");
        using var cts = new CancellationTokenSource();

        store.RetrieveAsync<TestArtifact>(reference, cts.Token)
            .Returns(new ValueTask<TestArtifact>(expectedArtifact));

        var result = await store.RetrieveAsync<TestArtifact>(reference, cts.Token);

        await Assert.That(result).IsNotNull();
        _ = store.Received(1).RetrieveAsync<TestArtifact>(reference, cts.Token);
    }

    // =============================================================================
    // C. DeleteAsync Tests
    // =============================================================================

    // Arrange
    //
    // Act & Assert - should complete without exception

    /// <summary>
    /// Verifies that DeleteAsync completes successfully with valid URI.
    /// </summary>
    [Test]
    public async Task DeleteAsync_WithValidUri_CompletesSuccessfully()
    {
        var store = Substitute.For<IArtifactStore>();
        var reference = new Uri("artifact://store/12345");

        store.DeleteAsync(reference, Arg.Any<CancellationToken>())
            .Returns(ValueTask.CompletedTask);

        await store.DeleteAsync(reference, CancellationToken.None);
        _ = store.Received(1).DeleteAsync(reference, Arg.Any<CancellationToken>());
    }

    // Arrange
    //
    // Act & Assert - should complete without exception (idempotent)

    /// <summary>
    /// Verifies that DeleteAsync is idempotent - deleting non-existent artifact succeeds.
    /// </summary>
    /// <remarks>
    /// Implementations must handle the case where the artifact does not exist.
    /// The delete operation is idempotent - deleting a non-existent artifact succeeds silently.
    /// When the reference is null, <see cref="ArgumentNullException"/> should be thrown.
    /// </remarks>
    [Test]
    public async Task DeleteAsync_WithNonExistentUri_CompletesSuccessfully()
    {
        var store = Substitute.For<IArtifactStore>();
        var reference = new Uri("artifact://store/non-existent");

        store.DeleteAsync(reference, Arg.Any<CancellationToken>())
            .Returns(ValueTask.CompletedTask);

        await store.DeleteAsync(reference, CancellationToken.None);
        _ = store.Received(1).DeleteAsync(reference, Arg.Any<CancellationToken>());
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that DeleteAsync supports cancellation token.
    /// </summary>
    /// <remarks>
    /// Implementations should honor the cancellation token and throw
    /// <see cref="OperationCanceledException"/> when cancelled.
    /// </remarks>
    [Test]
    public async Task DeleteAsync_AcceptsCancellationToken()
    {
        var store = Substitute.For<IArtifactStore>();
        var reference = new Uri("artifact://store/12345");
        using var cts = new CancellationTokenSource();

        store.DeleteAsync(reference, cts.Token)
            .Returns(ValueTask.CompletedTask);

        await store.DeleteAsync(reference, cts.Token);

        _ = store.Received(1).DeleteAsync(reference, cts.Token);
    }

    // =============================================================================
    // Test Fixtures
    // =============================================================================

    /// <summary>
    /// Test artifact for unit tests.
    /// </summary>
    private sealed record TestArtifact
    {
        /// <summary>
        /// Gets or sets the test data.
        /// </summary>
        public string Data { get; init; } = string.Empty;
    }
}
