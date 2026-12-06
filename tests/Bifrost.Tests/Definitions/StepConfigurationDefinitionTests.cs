// =============================================================================
// <copyright file="StepConfigurationDefinitionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Tests.Definitions;

/// <summary>
/// Unit tests for <see cref="StepConfigurationDefinition"/>.
/// </summary>
[Property("Category", "Unit")]
public class StepConfigurationDefinitionTests
{
    // =============================================================================
    // A. Empty Configuration Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Empty returns an empty configuration.
    /// </summary>
    [Test]
    public async Task Empty_ReturnsEmptyConfiguration()
    {
        var config = StepConfigurationDefinition.Empty;

        await Assert.That(config.ConfidenceThreshold).IsNull();
        await Assert.That(config.OnLowConfidence).IsNull();
        await Assert.That(config.Compensation).IsNull();
        await Assert.That(config.Retry).IsNull();
        await Assert.That(config.Timeout).IsNull();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Empty is a singleton instance.
    /// </summary>
    [Test]
    public async Task Empty_IsSingletonInstance()
    {
        var empty1 = StepConfigurationDefinition.Empty;
        var empty2 = StepConfigurationDefinition.Empty;

        await Assert.That(ReferenceEquals(empty1, empty2)).IsTrue();
    }

    // =============================================================================
    // B. WithConfidence Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithConfidence sets the threshold.
    /// </summary>
    [Test]
    public async Task WithConfidence_SetsThreshold()
    {
        var config = StepConfigurationDefinition.WithConfidence(0.85);

        await Assert.That(config.ConfidenceThreshold).IsEqualTo(0.85);
    }

    // Act & Assert

    /// <summary>
    /// Verifies that WithConfidence throws for value below 0.
    /// </summary>
    [Test]
    public async Task WithConfidence_BelowZero_ThrowsArgumentOutOfRangeException()
    {
        await Assert.That(() => StepConfigurationDefinition.WithConfidence(-0.1))
            .Throws<ArgumentOutOfRangeException>();
    }

    // Act & Assert

    /// <summary>
    /// Verifies that WithConfidence throws for value above 1.
    /// </summary>
    [Test]
    public async Task WithConfidence_AboveOne_ThrowsArgumentOutOfRangeException()
    {
        await Assert.That(() => StepConfigurationDefinition.WithConfidence(1.1))
            .Throws<ArgumentOutOfRangeException>();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithConfidence accepts boundary value 0.
    /// </summary>
    [Test]
    public async Task WithConfidence_WithZero_Succeeds()
    {
        var config = StepConfigurationDefinition.WithConfidence(0.0);

        await Assert.That(config.ConfidenceThreshold).IsEqualTo(0.0);
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithConfidence accepts boundary value 1.
    /// </summary>
    [Test]
    public async Task WithConfidence_WithOne_Succeeds()
    {
        var config = StepConfigurationDefinition.WithConfidence(1.0);

        await Assert.That(config.ConfidenceThreshold).IsEqualTo(1.0);
    }

    // =============================================================================
    // C. WithRetry Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithRetry sets the retry configuration.
    /// </summary>
    [Test]
    public async Task WithRetry_SetsRetryConfig()
    {
        var retry = RetryConfiguration.Create(3);
        var config = StepConfigurationDefinition.Empty;

        var updated = config.WithRetry(retry);

        await Assert.That(updated.Retry).IsNotNull();
        await Assert.That(updated.Retry!.MaxAttempts).IsEqualTo(3);
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that WithRetry throws for null retry configuration.
    /// </summary>
    [Test]
    public async Task WithRetry_WithNull_ThrowsArgumentNullException()
    {
        var config = StepConfigurationDefinition.Empty;

        await Assert.That(() => config.WithRetry(null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // D. WithCompensation Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithCompensation sets the compensation configuration.
    /// </summary>
    [Test]
    public async Task WithCompensation_SetsCompensationConfig()
    {
        var compensation = CompensationConfiguration.Create<TestStepConfigStep>();
        var config = StepConfigurationDefinition.Empty;

        var updated = config.WithCompensation(compensation);

        await Assert.That(updated.Compensation).IsNotNull();
        await Assert.That(updated.Compensation!.CompensationStepType).IsEqualTo(typeof(TestStepConfigStep));
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that WithCompensation throws for null compensation.
    /// </summary>
    [Test]
    public async Task WithCompensation_WithNull_ThrowsArgumentNullException()
    {
        var config = StepConfigurationDefinition.Empty;

        await Assert.That(() => config.WithCompensation(null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // E. WithLowConfidenceHandler Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithLowConfidenceHandler sets the handler.
    /// </summary>
    [Test]
    public async Task WithLowConfidenceHandler_SetsHandler()
    {
        var handler = LowConfidenceHandlerDefinition.Create([]);
        var config = StepConfigurationDefinition.Empty;

        var updated = config.WithLowConfidenceHandler(handler);

        await Assert.That(updated.OnLowConfidence).IsNotNull();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that WithLowConfidenceHandler throws for null handler.
    /// </summary>
    [Test]
    public async Task WithLowConfidenceHandler_WithNull_ThrowsArgumentNullException()
    {
        var config = StepConfigurationDefinition.Empty;

        await Assert.That(() => config.WithLowConfidenceHandler(null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // F. WithTimeout Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithTimeout sets the timeout value.
    /// </summary>
    [Test]
    public async Task WithTimeout_SetsTimeout()
    {
        var config = StepConfigurationDefinition.Empty;
        var timeout = TimeSpan.FromMinutes(5);

        var updated = config.WithTimeout(timeout);

        await Assert.That(updated.Timeout).IsEqualTo(TimeSpan.FromMinutes(5));
    }

    // =============================================================================
    // G. Fluent Chaining Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that fluent methods can be chained.
    /// </summary>
    [Test]
    public async Task FluentChaining_CombinesAllConfigurations()
    {
        var retry = RetryConfiguration.Create(3);
        var compensation = CompensationConfiguration.Create<TestStepConfigStep>();
        var handler = LowConfidenceHandlerDefinition.Create([]);

        var config = StepConfigurationDefinition
            .WithConfidence(0.85)
            .WithRetry(retry)
            .WithCompensation(compensation)
            .WithLowConfidenceHandler(handler)
            .WithTimeout(TimeSpan.FromMinutes(2));

        await Assert.That(config.ConfidenceThreshold).IsEqualTo(0.85);
        await Assert.That(config.Retry!.MaxAttempts).IsEqualTo(3);
        await Assert.That(config.Compensation!.CompensationStepType).IsEqualTo(typeof(TestStepConfigStep));
        await Assert.That(config.OnLowConfidence).IsNotNull();
        await Assert.That(config.Timeout).IsEqualTo(TimeSpan.FromMinutes(2));
    }

    // =============================================================================
    // H. Immutability Tests
    // =============================================================================

    // Arrange
    //
    // Act - Use record with syntax
    //
    // Assert

    /// <summary>
    /// Verifies that StepConfigurationDefinition is an immutable record.
    /// </summary>
    [Test]
    public async Task StepConfigurationDefinition_IsImmutableRecord()
    {
        var original = StepConfigurationDefinition.WithConfidence(0.85);

        var modified = original with { ConfidenceThreshold = 0.90 };

        await Assert.That(original.ConfidenceThreshold).IsEqualTo(0.85);
        await Assert.That(modified.ConfidenceThreshold).IsEqualTo(0.90);
        await Assert.That(original).IsNotEqualTo(modified);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that builder methods preserve original instance.
    /// </summary>
    [Test]
    public async Task BuilderMethods_PreserveOriginalInstance()
    {
        var original = StepConfigurationDefinition.Empty;
        var retry = RetryConfiguration.Create(3);

        var updated = original.WithRetry(retry);

        await Assert.That(original.Retry).IsNull();
        await Assert.That(updated.Retry).IsNotNull();
    }

    // =============================================================================
    // I. WithValidation Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Empty has null Validation.
    /// </summary>
    [Test]
    public async Task Empty_HasNullValidation()
    {
        var config = StepConfigurationDefinition.Empty;

        await Assert.That(config.Validation).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithValidation sets the validation configuration.
    /// </summary>
    [Test]
    public async Task WithValidation_SetsValidation()
    {
        var validation = ValidationDefinition.Create("state.Items.Any()", "Must have items");
        var config = StepConfigurationDefinition.Empty;

        var updated = config.WithValidation(validation);

        await Assert.That(updated.Validation).IsNotNull();
        await Assert.That(updated.Validation!.PredicateExpression).IsEqualTo("state.Items.Any()");
        await Assert.That(updated.Validation!.ErrorMessage).IsEqualTo("Must have items");
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that WithValidation throws for null validation.
    /// </summary>
    [Test]
    public async Task WithValidation_WithNull_ThrowsArgumentNullException()
    {
        var config = StepConfigurationDefinition.Empty;

        await Assert.That(() => config.WithValidation(null!))
            .Throws<ArgumentNullException>();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithValidation preserves other configurations.
    /// </summary>
    [Test]
    public async Task WithValidation_PreservesOtherConfigurations()
    {
        var retry = RetryConfiguration.Create(3);
        var validation = ValidationDefinition.Create("state.Value > 0", "Value must be positive");
        var config = StepConfigurationDefinition
            .WithConfidence(0.85)
            .WithRetry(retry);

        var updated = config.WithValidation(validation);

        await Assert.That(updated.ConfidenceThreshold).IsEqualTo(0.85);
        await Assert.That(updated.Retry!.MaxAttempts).IsEqualTo(3);
        await Assert.That(updated.Validation).IsNotNull();
    }
}

/// <summary>
/// Test step class for unit testing.
/// </summary>
internal sealed class TestStepConfigStep
{
}
