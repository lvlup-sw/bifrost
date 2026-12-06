// =============================================================================
// <copyright file="StepDefinitionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Definitions;

namespace Strategos.Tests.Definitions;

/// <summary>
/// Unit tests for <see cref="StepDefinition"/>.
/// </summary>
[Property("Category", "Unit")]
public class StepDefinitionTests
{
    // =============================================================================
    // A. Factory Method Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create captures the step type name.
    /// </summary>
    [Test]
    public async Task Create_WithStepType_CapturesTypeName()
    {
        var stepType = typeof(TestValidateOrderStep);

        var definition = StepDefinition.Create(stepType);

        await Assert.That(definition.StepTypeName).IsEqualTo("TestValidateOrderStep");
    }

    // Arrange
    //
    // Act
    //
    // Assert - Should strip "Step" suffix and convert to phase name

    /// <summary>
    /// Verifies that Create derives the phase name from the type name.
    /// </summary>
    [Test]
    public async Task Create_WithStepType_DerivesPhaseName()
    {
        var stepType = typeof(TestValidateOrderStep);

        var definition = StepDefinition.Create(stepType);

        await Assert.That(definition.StepName).IsEqualTo("TestValidateOrder");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create uses custom name when provided.
    /// </summary>
    [Test]
    public async Task Create_WithCustomName_UsesCustomName()
    {
        var stepType = typeof(TestValidateOrderStep);
        const string customName = "validate-order";

        var definition = StepDefinition.Create(stepType, customName);

        await Assert.That(definition.StepName).IsEqualTo("validate-order");
    }

    // Act & Assert

    /// <summary>
    /// Verifies that Create throws for null step type.
    /// </summary>
    [Test]
    public async Task Create_WithNullType_ThrowsArgumentNullException()
    {
        await Assert.That(() => StepDefinition.Create(null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // B. Property Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that StepDefinition generates a unique StepId.
    /// </summary>
    [Test]
    public async Task Create_GeneratesUniqueStepId()
    {
        var stepType = typeof(TestValidateOrderStep);

        var definition1 = StepDefinition.Create(stepType);
        var definition2 = StepDefinition.Create(stepType);

        await Assert.That(definition1.StepId).IsNotNull();
        await Assert.That(definition1.StepId).IsNotEqualTo(definition2.StepId);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that StepType property returns the provided type.
    /// </summary>
    [Test]
    public async Task StepType_ReturnsProvidedType()
    {
        var stepType = typeof(TestValidateOrderStep);

        var definition = StepDefinition.Create(stepType);

        await Assert.That(definition.StepType).IsEqualTo(stepType);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that IsTerminal defaults to false.
    /// </summary>
    [Test]
    public async Task IsTerminal_DefaultsToFalse()
    {
        var stepType = typeof(TestValidateOrderStep);

        var definition = StepDefinition.Create(stepType);

        await Assert.That(definition.IsTerminal).IsFalse();
    }

    // =============================================================================
    // C. Immutability Tests
    // =============================================================================

    // Arrange
    //
    // Act - Use record with syntax
    //
    // Assert

    /// <summary>
    /// Verifies that StepDefinition is an immutable record.
    /// </summary>
    [Test]
    public async Task StepDefinition_IsImmutableRecord()
    {
        var stepType = typeof(TestValidateOrderStep);
        var original = StepDefinition.Create(stepType);

        var modified = original with { IsTerminal = true };

        await Assert.That(original.IsTerminal).IsFalse();
        await Assert.That(modified.IsTerminal).IsTrue();
        await Assert.That(original).IsNotEqualTo(modified);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AsTerminal creates a new instance with IsTerminal set to true.
    /// </summary>
    [Test]
    public async Task AsTerminal_ReturnsNewInstanceWithIsTerminalTrue()
    {
        var stepType = typeof(TestValidateOrderStep);
        var original = StepDefinition.Create(stepType);

        var terminal = original.AsTerminal();

        await Assert.That(original.IsTerminal).IsFalse();
        await Assert.That(terminal.IsTerminal).IsTrue();
        await Assert.That(terminal.StepId).IsEqualTo(original.StepId);
    }

    // =============================================================================
    // D. Configuration Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Configuration defaults to null.
    /// </summary>
    [Test]
    public async Task Configuration_DefaultsToNull()
    {
        var stepType = typeof(TestValidateOrderStep);

        var definition = StepDefinition.Create(stepType);

        await Assert.That(definition.Configuration).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithConfiguration sets the configuration.
    /// </summary>
    [Test]
    public async Task WithConfiguration_SetsConfiguration()
    {
        var definition = StepDefinition.Create(typeof(TestValidateOrderStep));
        var config = StepConfigurationDefinition.WithConfidence(0.85);

        var updated = definition.WithConfiguration(config);

        await Assert.That(updated.Configuration).IsNotNull();
        await Assert.That(updated.Configuration!.ConfidenceThreshold).IsEqualTo(0.85);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithConfiguration preserves original instance.
    /// </summary>
    [Test]
    public async Task WithConfiguration_PreservesOriginal()
    {
        var original = StepDefinition.Create(typeof(TestValidateOrderStep));
        var config = StepConfigurationDefinition.WithConfidence(0.85);

        var updated = original.WithConfiguration(config);

        await Assert.That(original.Configuration).IsNull();
        await Assert.That(updated.Configuration).IsNotNull();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that WithConfiguration throws for null configuration.
    /// </summary>
    [Test]
    public async Task WithConfiguration_WithNull_ThrowsArgumentNullException()
    {
        var definition = StepDefinition.Create(typeof(TestValidateOrderStep));

        await Assert.That(() => definition.WithConfiguration(null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // E. Loop Body Step Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that IsLoopBodyStep defaults to false.
    /// </summary>
    [Test]
    public async Task IsLoopBodyStep_DefaultsToFalse()
    {
        var stepType = typeof(TestValidateOrderStep);

        var definition = StepDefinition.Create(stepType);

        await Assert.That(definition.IsLoopBodyStep).IsFalse();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ParentLoopId defaults to null.
    /// </summary>
    [Test]
    public async Task ParentLoopId_DefaultsToNull()
    {
        var stepType = typeof(TestValidateOrderStep);

        var definition = StepDefinition.Create(stepType);

        await Assert.That(definition.ParentLoopId).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AsLoopBodyStep sets both IsLoopBodyStep and ParentLoopId.
    /// </summary>
    [Test]
    public async Task AsLoopBodyStep_SetsLoopProperties()
    {
        var definition = StepDefinition.Create(typeof(TestValidateOrderStep));
        const string loopId = "loop-123";

        var updated = definition.AsLoopBodyStep(loopId);

        await Assert.That(updated.IsLoopBodyStep).IsTrue();
        await Assert.That(updated.ParentLoopId).IsEqualTo("loop-123");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that AsLoopBodyStep preserves original instance.
    /// </summary>
    [Test]
    public async Task AsLoopBodyStep_PreservesOriginal()
    {
        var original = StepDefinition.Create(typeof(TestValidateOrderStep));

        var updated = original.AsLoopBodyStep("loop-123");

        await Assert.That(original.IsLoopBodyStep).IsFalse();
        await Assert.That(original.ParentLoopId).IsNull();
        await Assert.That(updated.IsLoopBodyStep).IsTrue();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that AsLoopBodyStep throws for null loop ID.
    /// </summary>
    [Test]
    public async Task AsLoopBodyStep_WithNullLoopId_ThrowsArgumentNullException()
    {
        var definition = StepDefinition.Create(typeof(TestValidateOrderStep));

        await Assert.That(() => definition.AsLoopBodyStep(null!))
            .Throws<ArgumentNullException>();
    }
}

/// <summary>
/// Test step class for unit testing.
/// </summary>
internal sealed class TestValidateOrderStep
{
}
