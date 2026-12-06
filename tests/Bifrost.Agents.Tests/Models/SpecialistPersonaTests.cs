// =============================================================================
// <copyright file="SpecialistPersonaTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Agents.Tests.Models;

/// <summary>
/// Unit tests for the <see cref="SpecialistPersona"/> record.
/// </summary>
[Property("Category", "Unit")]
public class SpecialistPersonaTests
{
    // =============================================================================
    // A. Construction Tests (4 tests)
    // =============================================================================

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task Constructor_WithValidParameters_CreatesPersona()
    {
        var persona = new SpecialistPersona(
            SpecialistType.Coder,
            "Test system prompt",
            0.85);

        await Assert.That(persona.Type).IsEqualTo(SpecialistType.Coder);
        await Assert.That(persona.SystemPrompt).IsEqualTo("Test system prompt");
        await Assert.That(persona.SuccessConfidence).IsEqualTo(0.85);
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task Constructor_WithDefaultConfidence_Uses0Point9()
    {
        var persona = new SpecialistPersona(
            SpecialistType.Analyst,
            "Analysis prompt");

        await Assert.That(persona.SuccessConfidence).IsEqualTo(0.9);
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task Constructor_WithMinConfidence_Succeeds()
    {
        var persona = new SpecialistPersona(
            SpecialistType.Coder,
            "Test prompt",
            0.0);

        await Assert.That(persona.SuccessConfidence).IsEqualTo(0.0);
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task Constructor_WithMaxConfidence_Succeeds()
    {
        var persona = new SpecialistPersona(
            SpecialistType.Coder,
            "Test prompt",
            1.0);

        await Assert.That(persona.SuccessConfidence).IsEqualTo(1.0);
    }

    // =============================================================================
    // B. Validation Tests (3 tests)
    // =============================================================================

    // Arrange
    //
    // Act & Assert
    [Test]
    public async Task Validate_WithValidPersona_DoesNotThrow()
    {
        var persona = new SpecialistPersona(
            SpecialistType.Coder,
            "Valid prompt",
            0.9);

        await Assert.That(() => persona.Validate()).ThrowsNothing();
    }

    // Arrange
    //
    // Act & Assert
    [Test]
    public async Task Validate_WithNullSystemPrompt_ThrowsArgumentException()
    {
        var persona = new SpecialistPersona(
            SpecialistType.Coder,
            null!,
            0.9);

        await Assert.That(() => persona.Validate())
            .Throws<ArgumentException>();
    }

    // Arrange
    //
    // Act & Assert
    [Test]
    public async Task Validate_WithEmptySystemPrompt_ThrowsArgumentException()
    {
        var persona = new SpecialistPersona(
            SpecialistType.Coder,
            string.Empty,
            0.9);

        await Assert.That(() => persona.Validate())
            .Throws<ArgumentException>();
    }

    // Arrange
    //
    // Act & Assert
    [Test]
    public async Task Validate_WithConfidenceBelowZero_ThrowsArgumentOutOfRangeException()
    {
        var persona = new SpecialistPersona(
            SpecialistType.Coder,
            "Valid prompt",
            -0.1);

        await Assert.That(() => persona.Validate())
            .Throws<ArgumentOutOfRangeException>();
    }

    // Arrange
    //
    // Act & Assert
    [Test]
    public async Task Validate_WithConfidenceAboveOne_ThrowsArgumentOutOfRangeException()
    {
        var persona = new SpecialistPersona(
            SpecialistType.Coder,
            "Valid prompt",
            1.1);

        await Assert.That(() => persona.Validate())
            .Throws<ArgumentOutOfRangeException>();
    }

    // =============================================================================
    // C. Predefined Persona Tests (4 tests)
    // =============================================================================

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task Coder_ReturnsValidPersona()
    {
        var persona = SpecialistPersona.Coder;

        await Assert.That(persona.Type).IsEqualTo(SpecialistType.Coder);
        await Assert.That(persona.SystemPrompt).IsNotNull().And.IsNotEmpty();
        await Assert.That(persona.SuccessConfidence).IsEqualTo(0.9);
        await Assert.That(() => persona.Validate()).ThrowsNothing();
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task Analyst_ReturnsValidPersona()
    {
        var persona = SpecialistPersona.Analyst;

        await Assert.That(persona.Type).IsEqualTo(SpecialistType.Analyst);
        await Assert.That(persona.SystemPrompt).IsNotNull().And.IsNotEmpty();
        await Assert.That(persona.SuccessConfidence).IsEqualTo(0.9);
        await Assert.That(() => persona.Validate()).ThrowsNothing();
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task Coder_SystemPromptContainsPythonInstructions()
    {
        var persona = SpecialistPersona.Coder;

        await Assert.That(persona.SystemPrompt).Contains("Python");
        await Assert.That(persona.SystemPrompt).Contains("print");
    }

    // Arrange & Act
    //
    // Assert
    [Test]
    public async Task Analyst_SystemPromptContainsDataAnalysisInstructions()
    {
        var persona = SpecialistPersona.Analyst;

        await Assert.That(persona.SystemPrompt).Contains("data analyst");
        await Assert.That(persona.SystemPrompt).Contains("pandas");
        await Assert.That(persona.SystemPrompt).Contains("numpy");
    }

    // =============================================================================
    // D. Record Equality Tests (2 tests)
    // =============================================================================

    // Arrange
    //
    // Act & Assert
    [Test]
    public async Task Equals_WithSameValues_ReturnsTrue()
    {
        var persona1 = new SpecialistPersona(
            SpecialistType.Coder,
            "Test prompt",
            0.9);
        var persona2 = new SpecialistPersona(
            SpecialistType.Coder,
            "Test prompt",
            0.9);

        await Assert.That(persona1).IsEqualTo(persona2);
    }

    // Arrange
    //
    // Act & Assert
    [Test]
    public async Task Equals_WithDifferentPrompt_ReturnsFalse()
    {
        var persona1 = new SpecialistPersona(
            SpecialistType.Coder,
            "Test prompt 1",
            0.9);
        var persona2 = new SpecialistPersona(
            SpecialistType.Coder,
            "Test prompt 2",
            0.9);

        await Assert.That(persona1).IsNotEqualTo(persona2);
    }
}
