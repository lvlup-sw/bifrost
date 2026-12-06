// =============================================================================
// <copyright file="LowConfidenceHandlerDefinitionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Tests.Definitions;

/// <summary>
/// Unit tests for <see cref="LowConfidenceHandlerDefinition"/>.
/// </summary>
[Property("Category", "Unit")]
public class LowConfidenceHandlerDefinitionTests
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
    /// Verifies that Create with steps captures the handler steps.
    /// </summary>
    [Test]
    public async Task Create_WithSteps_CapturesSteps()
    {
        var steps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(TestEnrichContextStep)),
            StepDefinition.Create(typeof(TestHumanReviewStep)),
        };

        var handler = LowConfidenceHandlerDefinition.Create(steps);

        await Assert.That(handler.HandlerSteps.Count).IsEqualTo(2);
        await Assert.That(handler.HandlerSteps[0].StepTypeName).IsEqualTo("TestEnrichContextStep");
        await Assert.That(handler.HandlerSteps[1].StepTypeName).IsEqualTo("TestHumanReviewStep");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create with empty steps succeeds (just rejoin).
    /// </summary>
    [Test]
    public async Task Create_WithEmptySteps_Succeeds()
    {
        var steps = new List<StepDefinition>();

        var handler = LowConfidenceHandlerDefinition.Create(steps);

        await Assert.That(handler.HandlerSteps.Count).IsEqualTo(0);
    }

    // Act & Assert

    /// <summary>
    /// Verifies that Create throws for null steps.
    /// </summary>
    [Test]
    public async Task Create_WithNullSteps_ThrowsArgumentNullException()
    {
        await Assert.That(() => LowConfidenceHandlerDefinition.Create(null!))
            .Throws<ArgumentNullException>();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create generates a unique HandlerId.
    /// </summary>
    [Test]
    public async Task Create_GeneratesUniqueHandlerId()
    {
        var steps = new List<StepDefinition>();

        var handler1 = LowConfidenceHandlerDefinition.Create(steps);
        var handler2 = LowConfidenceHandlerDefinition.Create(steps);

        await Assert.That(handler1.HandlerId).IsNotNull();
        await Assert.That(handler1.HandlerId).IsNotEqualTo(handler2.HandlerId);
    }

    // =============================================================================
    // B. Default Value Tests
    // =============================================================================

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that IsTerminal defaults to false.
    /// </summary>
    [Test]
    public async Task Create_IsTerminal_DefaultsToFalse()
    {
        var handler = LowConfidenceHandlerDefinition.Create([]);

        await Assert.That(handler.IsTerminal).IsFalse();
    }

    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that RejoinStepId defaults to null.
    /// </summary>
    [Test]
    public async Task Create_RejoinStepId_DefaultsToNull()
    {
        var handler = LowConfidenceHandlerDefinition.Create([]);

        await Assert.That(handler.RejoinStepId).IsNull();
    }

    // =============================================================================
    // C. Terminal Handler Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create as terminal sets IsTerminal to true.
    /// </summary>
    [Test]
    public async Task Create_AsTerminal_SetsIsTerminal()
    {
        var steps = new List<StepDefinition>();

        var handler = LowConfidenceHandlerDefinition.Create(steps, isTerminal: true);

        await Assert.That(handler.IsTerminal).IsTrue();
    }

    // =============================================================================
    // D. WithRejoin Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithRejoin sets the RejoinStepId.
    /// </summary>
    [Test]
    public async Task WithRejoin_SetsRejoinStepId()
    {
        var handler = LowConfidenceHandlerDefinition.Create([]);
        const string stepId = "step-123";

        var updated = handler.WithRejoin(stepId);

        await Assert.That(updated.RejoinStepId).IsEqualTo("step-123");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithRejoin preserves the original instance.
    /// </summary>
    [Test]
    public async Task WithRejoin_PreservesOriginal()
    {
        var original = LowConfidenceHandlerDefinition.Create([]);

        var updated = original.WithRejoin("step-123");

        await Assert.That(original.RejoinStepId).IsNull();
        await Assert.That(updated.RejoinStepId).IsNotNull();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that WithRejoin throws for null step ID.
    /// </summary>
    [Test]
    public async Task WithRejoin_WithNullStepId_ThrowsArgumentNullException()
    {
        var handler = LowConfidenceHandlerDefinition.Create([]);

        await Assert.That(() => handler.WithRejoin(null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // E. Immutability Tests
    // =============================================================================

    // Arrange
    //
    // Act - Use record with syntax
    //
    // Assert

    /// <summary>
    /// Verifies that LowConfidenceHandlerDefinition is an immutable record.
    /// </summary>
    [Test]
    public async Task LowConfidenceHandlerDefinition_IsImmutableRecord()
    {
        var original = LowConfidenceHandlerDefinition.Create([]);

        var modified = original with { IsTerminal = true };

        await Assert.That(original.IsTerminal).IsFalse();
        await Assert.That(modified.IsTerminal).IsTrue();
        await Assert.That(original).IsNotEqualTo(modified);
    }
}

/// <summary>
/// Test step class for unit testing.
/// </summary>
internal sealed class TestEnrichContextStep
{
}

/// <summary>
/// Test step class for unit testing.
/// </summary>
internal sealed class TestHumanReviewStep
{
}
