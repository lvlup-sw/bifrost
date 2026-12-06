// =============================================================================
// <copyright file="RetrievalResultTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Agents.Tests.Models;

/// <summary>
/// Unit tests for the <see cref="RetrievalResult"/> record.
/// </summary>
[Property("Category", "Unit")]
public class RetrievalResultTests
{
    // =============================================================================
    // A. Construction Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that content is stored correctly.
    /// </summary>
    [Test]
    public async Task RetrievalResult_WithContent_StoresContent()
    {
        var content = "This is retrieved content";

        var result = new RetrievalResult(content, 0.85);

        await Assert.That(result.Content).IsEqualTo(content);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that score is stored correctly.
    /// </summary>
    [Test]
    public async Task RetrievalResult_WithScore_StoresScore()
    {
        var score = 0.95;

        var result = new RetrievalResult("content", score);

        await Assert.That(result.Score).IsEqualTo(score);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that metadata is stored correctly.
    /// </summary>
    [Test]
    public async Task RetrievalResult_WithMetadata_StoresMetadata()
    {
        var metadata = new Dictionary<string, object?>
        {
            ["source"] = "knowledge-base",
            ["page"] = 42,
        };

        var result = new RetrievalResult("content", 0.9, "doc-123", metadata);

        await Assert.That(result.Metadata).IsNotNull();
        await Assert.That(result.Metadata!["source"]).IsEqualTo("knowledge-base");
        await Assert.That(result.Metadata!["page"]).IsEqualTo(42);
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that null metadata is accepted.
    /// </summary>
    [Test]
    public async Task RetrievalResult_WithNullMetadata_AcceptsNull()
    {
        var result = new RetrievalResult("content", 0.9, null, null);

        await Assert.That(result.Metadata).IsNull();
    }

    // =============================================================================
    // B. Source ID Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that source ID is stored correctly.
    /// </summary>
    [Test]
    public async Task RetrievalResult_WithSourceId_StoresSourceId()
    {
        var sourceId = "document-abc-123";

        var result = new RetrievalResult("content", 0.9, sourceId);

        await Assert.That(result.SourceId).IsEqualTo(sourceId);
    }

    // Arrange & Act
    //
    // Assert

    /// <summary>
    /// Verifies that null source ID is accepted.
    /// </summary>
    [Test]
    public async Task RetrievalResult_WithNullSourceId_AcceptsNull()
    {
        var result = new RetrievalResult("content", 0.9);

        await Assert.That(result.SourceId).IsNull();
    }

    // =============================================================================
    // C. Record Equality Tests
    // =============================================================================

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that records with same values are equal.
    /// </summary>
    [Test]
    public async Task Equals_WithSameValues_ReturnsTrue()
    {
        var result1 = new RetrievalResult("content", 0.9, "source-1");
        var result2 = new RetrievalResult("content", 0.9, "source-1");

        await Assert.That(result1).IsEqualTo(result2);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that records with different content are not equal.
    /// </summary>
    [Test]
    public async Task Equals_WithDifferentContent_ReturnsFalse()
    {
        var result1 = new RetrievalResult("content-1", 0.9);
        var result2 = new RetrievalResult("content-2", 0.9);

        await Assert.That(result1).IsNotEqualTo(result2);
    }
}
