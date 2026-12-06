// =============================================================================
// <copyright file="MockTaskAnalyzerTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using AgenticCoder.Services;

namespace AgenticCoder.Tests.Services;

/// <summary>
/// Unit tests for <see cref="MockTaskAnalyzer"/>.
/// </summary>
[Property("Category", "Unit")]
public class MockTaskAnalyzerTests
{
    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AnalyzeTaskAsync handles null taskDescription without throwing.
    /// </summary>
    [Test]
    public async Task AnalyzeTaskAsync_NullTaskDescription_DoesNotThrow()
    {
        var analyzer = new MockTaskAnalyzer();

        var result = await analyzer.AnalyzeTaskAsync(null!, CancellationToken.None);

        await Assert.That(result).IsNotNull();
        await Assert.That(result.IsValid).IsFalse();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AnalyzeTaskAsync handles empty taskDescription.
    /// </summary>
    [Test]
    public async Task AnalyzeTaskAsync_EmptyTaskDescription_ReturnsInvalid()
    {
        var analyzer = new MockTaskAnalyzer();

        var result = await analyzer.AnalyzeTaskAsync(string.Empty, CancellationToken.None);

        await Assert.That(result).IsNotNull();
        await Assert.That(result.IsValid).IsFalse();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AnalyzeTaskAsync handles whitespace-only taskDescription.
    /// </summary>
    [Test]
    public async Task AnalyzeTaskAsync_WhitespaceTaskDescription_ReturnsInvalid()
    {
        var analyzer = new MockTaskAnalyzer();

        var result = await analyzer.AnalyzeTaskAsync("   ", CancellationToken.None);

        await Assert.That(result).IsNotNull();
        await Assert.That(result.IsValid).IsFalse();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AnalyzeTaskAsync returns valid result for valid task description.
    /// </summary>
    [Test]
    public async Task AnalyzeTaskAsync_ValidTaskDescription_ReturnsValid()
    {
        var analyzer = new MockTaskAnalyzer();

        var result = await analyzer.AnalyzeTaskAsync("Implement a feature", CancellationToken.None);

        await Assert.That(result).IsNotNull();
        await Assert.That(result.IsValid).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AnalyzeTaskAsync returns Low complexity for short descriptions.
    /// </summary>
    [Test]
    public async Task AnalyzeTaskAsync_ShortDescription_ReturnsLowComplexity()
    {
        var analyzer = new MockTaskAnalyzer();

        var result = await analyzer.AnalyzeTaskAsync("Short task", CancellationToken.None);

        await Assert.That(result.Complexity).IsEqualTo("Low");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AnalyzeTaskAsync returns High complexity for long descriptions.
    /// </summary>
    [Test]
    public async Task AnalyzeTaskAsync_LongDescription_ReturnsHighComplexity()
    {
        var analyzer = new MockTaskAnalyzer();
        var longDescription = new string('a', 101);

        var result = await analyzer.AnalyzeTaskAsync(longDescription, CancellationToken.None);

        await Assert.That(result.Complexity).IsEqualTo("High");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AnalyzeTaskAsync adds FizzBuzz requirements when description contains FizzBuzz.
    /// </summary>
    [Test]
    public async Task AnalyzeTaskAsync_FizzBuzzDescription_AddsFizzBuzzRequirements()
    {
        var analyzer = new MockTaskAnalyzer();

        var result = await analyzer.AnalyzeTaskAsync("Implement FizzBuzz function", CancellationToken.None);

        await Assert.That(result.Requirements).Contains("Return 'Fizz' for multiples of 3");
        await Assert.That(result.Requirements).Contains("Return 'Buzz' for multiples of 5");
    }
}
