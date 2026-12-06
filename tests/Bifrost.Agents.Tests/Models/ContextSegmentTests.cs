// =============================================================================
// <copyright file="ContextSegmentTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Agents.Tests.Models;

/// <summary>
/// Unit tests for the <see cref="ContextSegment"/> hierarchy.
/// </summary>
[Property("Category", "Unit")]
public class ContextSegmentTests
{
    // =============================================================================
    // A. Base Class Tests
    // =============================================================================

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that ContextSegment is abstract and cannot be instantiated directly.
    /// </summary>
    [Test]
    public async Task ContextSegment_IsAbstract_CannotInstantiate()
    {
        var segmentType = typeof(ContextSegment);

        await Assert.That(segmentType.IsAbstract).IsTrue();
    }

    // =============================================================================
    // B. StateContextSegment Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that StateContextSegment returns value string via ToPromptString.
    /// </summary>
    [Test]
    public async Task StateContextSegment_ToPromptString_ReturnsValueString()
    {
        var segment = new StateContextSegment("userName", "John Doe");

        var result = segment.ToPromptString();

        await Assert.That(result).IsEqualTo("John Doe");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that StateContextSegment with null value returns empty string.
    /// </summary>
    [Test]
    public async Task StateContextSegment_WithNullValue_ReturnsEmptyString()
    {
        var segment = new StateContextSegment("nullField", null);

        var result = segment.ToPromptString();

        await Assert.That(result).IsEqualTo(string.Empty);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that StateContextSegment stores name correctly.
    /// </summary>
    [Test]
    public async Task StateContextSegment_StoresName()
    {
        var segment = new StateContextSegment("fieldName", "value");

        await Assert.That(segment.Name).IsEqualTo("fieldName");
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that StateContextSegment stores value correctly.
    /// </summary>
    [Test]
    public async Task StateContextSegment_StoresValue()
    {
        var value = new { Key = "test" };
        var segment = new StateContextSegment("field", value);

        await Assert.That(segment.Value).IsEqualTo(value);
    }

    // =============================================================================
    // C. LiteralContextSegment Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that LiteralContextSegment returns literal value via ToPromptString.
    /// </summary>
    [Test]
    public async Task LiteralContextSegment_ToPromptString_ReturnsLiteral()
    {
        var literal = "This is a literal context value.";
        var segment = new LiteralContextSegment(literal);

        var result = segment.ToPromptString();

        await Assert.That(result).IsEqualTo(literal);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that LiteralContextSegment stores value correctly.
    /// </summary>
    [Test]
    public async Task LiteralContextSegment_StoresValue()
    {
        var value = "Test literal";
        var segment = new LiteralContextSegment(value);

        await Assert.That(segment.Value).IsEqualTo(value);
    }

    // =============================================================================
    // D. RetrievalContextSegment Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that RetrievalContextSegment joins results correctly via ToPromptString.
    /// </summary>
    [Test]
    public async Task RetrievalContextSegment_ToPromptString_JoinsResults()
    {
        var results = new List<RetrievalResult>
        {
            new("First document content", 0.95),
            new("Second document content", 0.85),
            new("Third document content", 0.75),
        };
        var segment = new RetrievalContextSegment("knowledge-base", results);

        var result = segment.ToPromptString();

        await Assert.That(result).Contains("First document content");
        await Assert.That(result).Contains("Second document content");
        await Assert.That(result).Contains("Third document content");
        await Assert.That(result).Contains("\n---\n");
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that RetrievalContextSegment stores collection name.
    /// </summary>
    [Test]
    public async Task RetrievalContextSegment_StoresCollectionName()
    {
        var segment = new RetrievalContextSegment("my-collection", []);

        await Assert.That(segment.CollectionName).IsEqualTo("my-collection");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that RetrievalContextSegment with empty results returns empty string.
    /// </summary>
    [Test]
    public async Task RetrievalContextSegment_WithEmptyResults_ReturnsEmptyString()
    {
        var segment = new RetrievalContextSegment("collection", []);

        var result = segment.ToPromptString();

        await Assert.That(result).IsEqualTo(string.Empty);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that RetrievalContextSegment with single result returns content without separator.
    /// </summary>
    [Test]
    public async Task RetrievalContextSegment_WithSingleResult_ReturnsContentWithoutSeparator()
    {
        var results = new List<RetrievalResult>
        {
            new("Single document content", 0.95),
        };
        var segment = new RetrievalContextSegment("collection", results);

        var result = segment.ToPromptString();

        await Assert.That(result).IsEqualTo("Single document content");
        await Assert.That(result).DoesNotContain("---");
    }
}
