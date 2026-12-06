// =============================================================================
// <copyright file="ForkPathDefinitionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Tests.Definitions;

/// <summary>
/// Unit tests for <see cref="ForkPathDefinition"/> record.
/// </summary>
/// <remarks>
/// Tests verify:
/// <list type="bullet">
///   <item><description>Create factory method produces valid definitions</description></item>
///   <item><description>Guard clauses validate inputs</description></item>
///   <item><description>Properties are correctly initialized</description></item>
/// </list>
/// </remarks>
[Property("Category", "Unit")]
public class ForkPathDefinitionTests
{
    // =============================================================================
    // A. Create Factory Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create returns a non-null definition with valid inputs.
    /// </summary>
    [Test]
    public async Task Create_WithValidInputs_ReturnsDefinition()
    {
        var steps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(ProcessStep)),
        };

        var definition = ForkPathDefinition.Create(
            pathIndex: 0,
            steps: steps);

        await Assert.That(definition).IsNotNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create generates a unique PathId.
    /// </summary>
    [Test]
    public async Task Create_GeneratesUniquePathId()
    {
        var steps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(ProcessStep)),
        };

        var definition1 = ForkPathDefinition.Create(pathIndex: 0, steps: steps);
        var definition2 = ForkPathDefinition.Create(pathIndex: 1, steps: steps);

        await Assert.That(definition1.PathId).IsNotEqualTo(definition2.PathId);
    }

    // Act & Assert

    /// <summary>
    /// Verifies that Create with null steps throws ArgumentNullException.
    /// </summary>
    [Test]
    public async Task Create_WithNullSteps_ThrowsArgumentNullException()
    {
        await Assert.That(() => ForkPathDefinition.Create(
            pathIndex: 0,
            steps: null!))
            .Throws<ArgumentNullException>();
    }

    // Act & Assert

    /// <summary>
    /// Verifies that Create with empty steps throws ArgumentException.
    /// </summary>
    [Test]
    public async Task Create_WithEmptySteps_ThrowsArgumentException()
    {
        await Assert.That(() => ForkPathDefinition.Create(
            pathIndex: 0,
            steps: []))
            .Throws<ArgumentException>();
    }

    // Arrange
    //
    // Act & Assert

    /// <summary>
    /// Verifies that Create with negative pathIndex throws ArgumentOutOfRangeException.
    /// </summary>
    [Test]
    public async Task Create_WithNegativePathIndex_ThrowsArgumentOutOfRangeException()
    {
        var steps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(ProcessStep)),
        };

        await Assert.That(() => ForkPathDefinition.Create(
            pathIndex: -1,
            steps: steps))
            .Throws<ArgumentOutOfRangeException>();
    }

    // =============================================================================
    // B. PathIndex Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create stores pathIndex correctly.
    /// </summary>
    [Test]
    public async Task Create_WithPathIndex_StoresPathIndexCorrectly()
    {
        var steps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(ProcessStep)),
        };

        var definition = ForkPathDefinition.Create(pathIndex: 2, steps: steps);

        await Assert.That(definition.PathIndex).IsEqualTo(2);
    }

    // =============================================================================
    // C. Steps Collection Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create stores steps correctly.
    /// </summary>
    [Test]
    public async Task Create_WithSteps_StoresStepsCorrectly()
    {
        var steps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(ProcessStep)),
            StepDefinition.Create(typeof(CompleteStep)),
        };

        var definition = ForkPathDefinition.Create(pathIndex: 0, steps: steps);

        await Assert.That(definition.Steps).HasCount().EqualTo(2);
        await Assert.That(definition.Steps[0].StepType).IsEqualTo(typeof(ProcessStep));
        await Assert.That(definition.Steps[1].StepType).IsEqualTo(typeof(CompleteStep));
    }

    // =============================================================================
    // D. FailureHandler Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create without failure handler sets FailureHandler to null.
    /// </summary>
    [Test]
    public async Task Create_WithoutFailureHandler_HasNullFailureHandler()
    {
        var steps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(ProcessStep)),
        };

        var definition = ForkPathDefinition.Create(pathIndex: 0, steps: steps);

        await Assert.That(definition.FailureHandler).IsNull();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create with failure handler stores it correctly.
    /// </summary>
    [Test]
    public async Task Create_WithFailureHandler_StoresFailureHandler()
    {
        var steps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(ProcessStep)),
        };
        var failureSteps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(LogFailureStep)),
        };
        var failureHandler = FailureHandlerDefinition.Create(
            FailureHandlerScope.Step,
            failureSteps,
            isTerminal: true);

        var definition = ForkPathDefinition.Create(
            pathIndex: 0,
            steps: steps,
            failureHandler: failureHandler);

        await Assert.That(definition.FailureHandler).IsNotNull();
        await Assert.That(definition.FailureHandler!.IsTerminal).IsTrue();
    }
}
