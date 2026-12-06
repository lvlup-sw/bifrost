// =============================================================================
// <copyright file="FailureHandlerDefinitionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Tests.Definitions;

/// <summary>
/// Unit tests for <see cref="FailureHandlerDefinition"/> record.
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
public class FailureHandlerDefinitionTests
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
    /// Verifies that Create returns a non-null definition.
    /// </summary>
    [Test]
    public async Task Create_WithValidInputs_ReturnsDefinition()
    {
        var steps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(LogFailureStep)),
        };

        var definition = FailureHandlerDefinition.Create(
            FailureHandlerScope.Workflow,
            steps,
            isTerminal: true);

        await Assert.That(definition).IsNotNull();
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
        var steps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(LogFailureStep)),
        };

        var definition1 = FailureHandlerDefinition.Create(
            FailureHandlerScope.Workflow,
            steps,
            isTerminal: true);

        var definition2 = FailureHandlerDefinition.Create(
            FailureHandlerScope.Workflow,
            steps,
            isTerminal: true);

        await Assert.That(definition1.HandlerId).IsNotEqualTo(definition2.HandlerId);
    }

    // Act & Assert

    /// <summary>
    /// Verifies that Create with null steps throws ArgumentNullException.
    /// </summary>
    [Test]
    public async Task Create_WithNullSteps_ThrowsArgumentNullException()
    {
        await Assert.That(() => FailureHandlerDefinition.Create(
            FailureHandlerScope.Workflow,
            null!,
            isTerminal: true))
            .Throws<ArgumentNullException>();
    }

    // =============================================================================
    // B. Scope Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create sets Workflow scope correctly.
    /// </summary>
    [Test]
    public async Task Create_WithWorkflowScope_SetsScopeCorrectly()
    {
        var steps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(LogFailureStep)),
        };

        var definition = FailureHandlerDefinition.Create(
            FailureHandlerScope.Workflow,
            steps,
            isTerminal: true);

        await Assert.That(definition.Scope).IsEqualTo(FailureHandlerScope.Workflow);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create sets Step scope correctly.
    /// </summary>
    [Test]
    public async Task Create_WithStepScope_SetsScopeCorrectly()
    {
        var steps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(RefundStep)),
        };

        var definition = FailureHandlerDefinition.Create(
            FailureHandlerScope.Step,
            steps,
            isTerminal: false,
            triggerStepId: "step-123");

        await Assert.That(definition.Scope).IsEqualTo(FailureHandlerScope.Step);
    }

    // =============================================================================
    // C. TriggerStepId Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create with Step scope stores TriggerStepId.
    /// </summary>
    [Test]
    public async Task Create_WithStepScope_StoresTriggerStepId()
    {
        var steps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(RefundStep)),
        };
        const string triggerStepId = "step-123";

        var definition = FailureHandlerDefinition.Create(
            FailureHandlerScope.Step,
            steps,
            isTerminal: false,
            triggerStepId: triggerStepId);

        await Assert.That(definition.TriggerStepId).IsEqualTo(triggerStepId);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Workflow scope has null TriggerStepId.
    /// </summary>
    [Test]
    public async Task Create_WithWorkflowScope_HasNullTriggerStepId()
    {
        var steps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(LogFailureStep)),
        };

        var definition = FailureHandlerDefinition.Create(
            FailureHandlerScope.Workflow,
            steps,
            isTerminal: true);

        await Assert.That(definition.TriggerStepId).IsNull();
    }

    // =============================================================================
    // D. Steps Collection Tests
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
            StepDefinition.Create(typeof(LogFailureStep)),
            StepDefinition.Create(typeof(NotifyAdminStep)),
        };

        var definition = FailureHandlerDefinition.Create(
            FailureHandlerScope.Workflow,
            steps,
            isTerminal: true);

        await Assert.That(definition.Steps).HasCount().EqualTo(2);
        await Assert.That(definition.Steps[0].StepType).IsEqualTo(typeof(LogFailureStep));
        await Assert.That(definition.Steps[1].StepType).IsEqualTo(typeof(NotifyAdminStep));
    }

    // =============================================================================
    // E. IsTerminal Tests
    // =============================================================================

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create sets IsTerminal to true when specified.
    /// </summary>
    [Test]
    public async Task Create_WithIsTerminalTrue_SetsIsTerminal()
    {
        var steps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(LogFailureStep)),
        };

        var definition = FailureHandlerDefinition.Create(
            FailureHandlerScope.Workflow,
            steps,
            isTerminal: true);

        await Assert.That(definition.IsTerminal).IsTrue();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Create sets IsTerminal to false when specified.
    /// </summary>
    [Test]
    public async Task Create_WithIsTerminalFalse_SetsIsTerminal()
    {
        var steps = new List<StepDefinition>
        {
            StepDefinition.Create(typeof(RefundStep)),
        };

        var definition = FailureHandlerDefinition.Create(
            FailureHandlerScope.Step,
            steps,
            isTerminal: false);

        await Assert.That(definition.IsTerminal).IsFalse();
    }
}
