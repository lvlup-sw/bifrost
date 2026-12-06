// =============================================================================
// <copyright file="LoopDefinitionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Tests.Definitions;

/// <summary>
/// Unit tests for <see cref="LoopDefinition"/>.
/// </summary>
[Property("Category", "Unit")]
public class LoopDefinitionTests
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
    /// Verifies that Create with valid params returns a definition.
    /// </summary>
    [Test]
    public async Task Create_WithValidParams_ReturnsDefinition()
    {
        const string loopName = "Refinement";
        const string fromStepId = "step-123";
        const int maxIterations = 5;
        var bodySteps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(TestCritiqueStep)),
            StepDefinition.Create(typeof(TestRefineStep)),
        };

        var loop = LoopDefinition.Create(loopName, fromStepId, maxIterations, bodySteps);

        await Assert.That(loop.LoopName).IsEqualTo("Refinement");
        await Assert.That(loop.FromStepId).IsEqualTo("step-123");
        await Assert.That(loop.MaxIterations).IsEqualTo(5);
        await Assert.That(loop.BodySteps.Count).IsEqualTo(2);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create generates a unique LoopId.
    /// </summary>
    [Test]
    public async Task Create_GeneratesUniqueLoopId()
    {
        var bodySteps = new List<StepDefinition> { StepDefinition.Create(typeof(TestCritiqueStep)) };

        var loop1 = LoopDefinition.Create("Loop1", "step-1", 5, bodySteps);
        var loop2 = LoopDefinition.Create("Loop2", "step-2", 5, bodySteps);

        await Assert.That(loop1.LoopId).IsNotNull();
        await Assert.That(loop1.LoopId).IsNotEqualTo(loop2.LoopId);
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that Create throws for null loop name.
    /// </summary>
    [Test]
    public async Task Create_WithNullLoopName_ThrowsArgumentNullException()
    {
        var bodySteps = new List<StepDefinition> { StepDefinition.Create(typeof(TestCritiqueStep)) };

        await Assert.That(() => LoopDefinition.Create(null!, "step-1", 5, bodySteps))
            .Throws<ArgumentNullException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that Create throws for null from step ID.
    /// </summary>
    [Test]
    public async Task Create_WithNullFromStepId_ThrowsArgumentNullException()
    {
        var bodySteps = new List<StepDefinition> { StepDefinition.Create(typeof(TestCritiqueStep)) };

        await Assert.That(() => LoopDefinition.Create("Loop", null!, 5, bodySteps))
            .Throws<ArgumentNullException>();
    }

    // Act & Assert

    /// <summary>
    /// Verifies that Create throws for null body steps.
    /// </summary>
    [Test]
    public async Task Create_WithNullBodySteps_ThrowsArgumentNullException()
    {
        await Assert.That(() => LoopDefinition.Create("Loop", "step-1", 5, null!))
            .Throws<ArgumentNullException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that Create throws for zero max iterations.
    /// </summary>
    [Test]
    public async Task Create_WithZeroMaxIterations_ThrowsArgumentOutOfRangeException()
    {
        var bodySteps = new List<StepDefinition> { StepDefinition.Create(typeof(TestCritiqueStep)) };

        await Assert.That(() => LoopDefinition.Create("Loop", "step-1", 0, bodySteps))
            .Throws<ArgumentOutOfRangeException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that Create throws for negative max iterations.
    /// </summary>
    [Test]
    public async Task Create_WithNegativeMaxIterations_ThrowsArgumentOutOfRangeException()
    {
        var bodySteps = new List<StepDefinition> { StepDefinition.Create(typeof(TestCritiqueStep)) };

        await Assert.That(() => LoopDefinition.Create("Loop", "step-1", -1, bodySteps))
            .Throws<ArgumentOutOfRangeException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that Create throws for empty body steps.
    /// </summary>
    [Test]
    public async Task Create_WithEmptyBodySteps_ThrowsArgumentException()
    {
        var bodySteps = new List<StepDefinition>();

        await Assert.That(() => LoopDefinition.Create("Loop", "step-1", 5, bodySteps))
            .Throws<ArgumentException>();
    }

    // =============================================================================
    // B. Default Value Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that ContinuationStepId defaults to null.
    /// </summary>
    [Test]
    public async Task Create_ContinuationStepId_DefaultsToNull()
    {
        var bodySteps = new List<StepDefinition> { StepDefinition.Create(typeof(TestCritiqueStep)) };

        var loop = LoopDefinition.Create("Loop", "step-1", 5, bodySteps);

        await Assert.That(loop.ContinuationStepId).IsNull();
    }

    // =============================================================================
    // C. WithContinuation Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithContinuation sets the continuation step ID.
    /// </summary>
    [Test]
    public async Task WithContinuation_SetsContinuationStepId()
    {
        var bodySteps = new List<StepDefinition> { StepDefinition.Create(typeof(TestCritiqueStep)) };
        var loop = LoopDefinition.Create("Loop", "step-1", 5, bodySteps);

        var updated = loop.WithContinuation("step-next");

        await Assert.That(updated.ContinuationStepId).IsEqualTo("step-next");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that WithContinuation preserves original instance.
    /// </summary>
    [Test]
    public async Task WithContinuation_PreservesOriginal()
    {
        var bodySteps = new List<StepDefinition> { StepDefinition.Create(typeof(TestCritiqueStep)) };
        var original = LoopDefinition.Create("Loop", "step-1", 5, bodySteps);

        var updated = original.WithContinuation("step-next");

        await Assert.That(original.ContinuationStepId).IsNull();
        await Assert.That(updated.ContinuationStepId).IsNotNull();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that WithContinuation throws for null step ID.
    /// </summary>
    [Test]
    public async Task WithContinuation_WithNullStepId_ThrowsArgumentNullException()
    {
        var bodySteps = new List<StepDefinition> { StepDefinition.Create(typeof(TestCritiqueStep)) };
        var loop = LoopDefinition.Create("Loop", "step-1", 5, bodySteps);

        await Assert.That(() => loop.WithContinuation(null!))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // D. Immutability Tests
    // =============================================================================

    // Arrange
    //
    // Act - Use record with syntax
    //
    // Assert

    /// <summary>
    /// Verifies that LoopDefinition is an immutable record.
    /// </summary>
    [Test]
    public async Task LoopDefinition_IsImmutableRecord()
    {
        var bodySteps = new List<StepDefinition> { StepDefinition.Create(typeof(TestCritiqueStep)) };
        var original = LoopDefinition.Create("Loop", "step-1", 5, bodySteps);

        var modified = original with { MaxIterations = 10 };

        await Assert.That(original.MaxIterations).IsEqualTo(5);
        await Assert.That(modified.MaxIterations).IsEqualTo(10);
        await Assert.That(original).IsNotEqualTo(modified);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that body steps list is preserved correctly.
    /// </summary>
    [Test]
    public async Task BodySteps_PreservesStepOrder()
    {
        var bodySteps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(TestCritiqueStep)),
            StepDefinition.Create(typeof(TestRefineStep)),
        };

        var loop = LoopDefinition.Create("Loop", "step-1", 5, bodySteps);

        await Assert.That(loop.BodySteps[0].StepTypeName).IsEqualTo("TestCritiqueStep");
        await Assert.That(loop.BodySteps[1].StepTypeName).IsEqualTo("TestRefineStep");
    }
}

/// <summary>
/// Test step class for loop testing.
/// </summary>
internal sealed class TestCritiqueStep
{
}

/// <summary>
/// Test step class for loop testing.
/// </summary>
internal sealed class TestRefineStep
{
}
