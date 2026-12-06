// =============================================================================
// <copyright file="ApprovalOptionDefinitionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Tests.Definitions;

/// <summary>
/// Unit tests for <see cref="ApprovalOptionDefinition"/>.
/// </summary>
[Property("Category", "Unit")]
public class ApprovalOptionDefinitionTests
{
    // =============================================================================
    // A. Construction Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that constructor with valid params creates instance.
    /// </summary>
    [Test]
    public async Task Constructor_WithValidParams_CreatesInstance()
    {
        var option = new ApprovalOptionDefinition("approve", "Approve", "Approve the request");

        await Assert.That(option.OptionId).IsEqualTo("approve");
        await Assert.That(option.Label).IsEqualTo("Approve");
        await Assert.That(option.Description).IsEqualTo("Approve the request");
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that IsDefault defaults to false.
    /// </summary>
    [Test]
    public async Task Constructor_IsDefault_DefaultsToFalse()
    {
        var option = new ApprovalOptionDefinition("approve", "Approve", "Approve the request");

        await Assert.That(option.IsDefault).IsFalse();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that IsDefault can be set to true.
    /// </summary>
    [Test]
    public async Task Constructor_WithIsDefaultTrue_SetsIsDefault()
    {
        var option = new ApprovalOptionDefinition("approve", "Approve", "Approve the request", IsDefault: true);

        await Assert.That(option.IsDefault).IsTrue();
    }

    // =============================================================================
    // B. Immutability Tests
    // =============================================================================

    // Arrange
    //
    // Act - Use record with syntax
    //
    // Assert

    /// <summary>
    /// Verifies that ApprovalOptionDefinition is an immutable record.
    /// </summary>
    [Test]
    public async Task ApprovalOptionDefinition_IsImmutableRecord()
    {
        var original = new ApprovalOptionDefinition("approve", "Approve", "Approve the request");

        var modified = original with { IsDefault = true };

        await Assert.That(original.IsDefault).IsFalse();
        await Assert.That(modified.IsDefault).IsTrue();
        await Assert.That(original).IsNotEqualTo(modified);
    }

    // =============================================================================
    // C. Equality Tests
    // =============================================================================

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that two options with same values are equal.
    /// </summary>
    [Test]
    public async Task Equals_SameValues_ReturnsTrue()
    {
        var option1 = new ApprovalOptionDefinition("approve", "Approve", "Approve the request", true);
        var option2 = new ApprovalOptionDefinition("approve", "Approve", "Approve the request", true);

        await Assert.That(option1).IsEqualTo(option2);
    }

    // Arrange
    //
    // Assert

    /// <summary>
    /// Verifies that two options with different values are not equal.
    /// </summary>
    [Test]
    public async Task Equals_DifferentValues_ReturnsFalse()
    {
        var option1 = new ApprovalOptionDefinition("approve", "Approve", "Approve the request");
        var option2 = new ApprovalOptionDefinition("reject", "Reject", "Reject the request");

        await Assert.That(option1).IsNotEqualTo(option2);
    }
}
