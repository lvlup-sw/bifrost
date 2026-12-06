// =============================================================================
// <copyright file="CoderStateTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Abstractions;
using AgenticCoder.State;

namespace AgenticCoder.Tests.State;

/// <summary>
/// Unit tests for <see cref="CoderState"/>.
/// </summary>
[Property("Category", "Unit")]
public class CoderStateTests
{
    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that CoderState implements IWorkflowState.
    /// </summary>
    [Test]
    public async Task CoderState_Implements_IWorkflowState()
    {
        var workflowId = Guid.NewGuid();

        var state = new CoderState
        {
            WorkflowId = workflowId,
            TaskDescription = "Implement FizzBuzz",
        };

        await Assert.That(state).IsAssignableTo<IWorkflowState>();
        await Assert.That(state.WorkflowId).IsEqualTo(workflowId);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that CoderState has required properties.
    /// </summary>
    [Test]
    public async Task CoderState_HasRequiredProperties()
    {
        var workflowId = Guid.NewGuid();
        var plan = "Step 1: Write function. Step 2: Add tests.";

        var state = new CoderState
        {
            WorkflowId = workflowId,
            TaskDescription = "Implement FizzBuzz",
            Plan = plan,
        };

        await Assert.That(state.TaskDescription).IsEqualTo("Implement FizzBuzz");
        await Assert.That(state.Plan).IsEqualTo(plan);
        await Assert.That(state.Attempts).IsEmpty();
        await Assert.That(state.LatestTestResults).IsNull();
        await Assert.That(state.AttemptCount).IsEqualTo(0);
        await Assert.That(state.HumanApproved).IsFalse();
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that Attempts collection can be appended.
    /// </summary>
    [Test]
    public async Task CoderState_Attempts_CanBeAppended()
    {
        var attempt = new CodeAttempt(
            "public int Add(int a, int b) => a + b;",
            "Simple implementation for addition",
            DateTimeOffset.UtcNow);

        var state = new CoderState
        {
            WorkflowId = Guid.NewGuid(),
            TaskDescription = "Implement Add function",
            Attempts = [attempt],
        };

        await Assert.That(state.Attempts).HasCount().EqualTo(1);
        await Assert.That(state.Attempts[0].Code).IsEqualTo("public int Add(int a, int b) => a + b;");
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that TestResults can be set.
    /// </summary>
    [Test]
    public async Task CoderState_TestResults_CanBeSet()
    {
        var testResults = new TestResults(false, ["Test_Add_ReturnsSum: Expected 5, got 4"]);

        var state = new CoderState
        {
            WorkflowId = Guid.NewGuid(),
            TaskDescription = "Implement Add function",
            LatestTestResults = testResults,
        };

        await Assert.That(state.LatestTestResults).IsNotNull();
        await Assert.That(state.LatestTestResults!.Passed).IsFalse();
        await Assert.That(state.LatestTestResults.Failures).HasCount().EqualTo(1);
    }

    // Arrange
    //
    // Act
    //
    // Assert

    /// <summary>
    /// Verifies that CoderState is immutable.
    /// </summary>
    [Test]
    public async Task CoderState_IsImmutable_WithExpression()
    {
        var originalState = new CoderState
        {
            WorkflowId = Guid.NewGuid(),
            TaskDescription = "Original task",
            AttemptCount = 0,
        };

        var updatedState = originalState with { AttemptCount = 1 };

        await Assert.That(originalState.AttemptCount).IsEqualTo(0);
        await Assert.That(updatedState.AttemptCount).IsEqualTo(1);
        await Assert.That(originalState.TaskDescription).IsEqualTo(updatedState.TaskDescription);
    }
}
